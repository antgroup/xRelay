// SPDX-License-Identifier: MIT
#include "transport/websocket/WebSocketTransport.h"
#include <algorithm>
#include <array>
#include <cstring>

std::shared_ptr<WebSocketMessage> WebSocketBudget::acquire(std::vector<uint8_t> data, bool control, size_t extraBytes)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!open_ || extraBytes > maxBytes_ - bytes_ || data.size() > maxBytes_ - bytes_ - extraBytes || messages_ >= maxMessages_)
        return {};
    const size_t charge = data.size() + extraBytes;
    // Ordinary data cannot consume the cancellation reserve. Control still
    // shares the same absolute connection limit, including queued owner tasks.
    if (!control && (reservedBytes_ > maxBytes_ || reservedMessages_ > maxMessages_ || bytes_ > maxBytes_ - reservedBytes_ ||
                     charge > maxBytes_ - reservedBytes_ - bytes_ || messages_ >= maxMessages_ - reservedMessages_))
        return {};
    auto message = std::shared_ptr<WebSocketMessage>(new WebSocketMessage(std::move(data), shared_from_this(), charge));
    bytes_ += charge;
    ++messages_;
    return message;
}
void WebSocketBudget::release(size_t bytes)
{
    std::lock_guard<std::mutex> lock(mutex_);
    bytes_ -= bytes;
    --messages_;
}
void WebSocketBudget::close()
{
    std::lock_guard<std::mutex> lock(mutex_);
    open_ = false;
}
WebSocketMessage::WebSocketMessage(std::vector<uint8_t> value, std::shared_ptr<WebSocketBudget> budget, size_t reservedBytes)
    : data(std::move(value)), budget_(std::move(budget)), reservedBytes_(reservedBytes)
{
}
WebSocketMessage::~WebSocketMessage()
{
    budget_->release(reservedBytes_);
    if (onConsumed)
        onConsumed();
}

WebSocketTransport::WebSocketTransport(uint64_t id, lws* wsi, const WebSocketConfig& config, Receive receive)
    : connId_(id), wsi_(wsi), config_(config), receive_(std::move(receive)),
      txBudget_(std::make_shared<WebSocketBudget>(config.maxPendingBytes,
                                                  config.maxPendingMessages,
                                                  std::min<size_t>(64 * 1024, static_cast<size_t>(config.maxPendingBytes) / 4),
                                                  std::min<size_t>(16, static_cast<size_t>(config.maxPendingMessages) / 2))),
      rxBudget_(std::make_shared<WebSocketBudget>(config.maxPendingBytes, config.maxPendingMessages))
{
}

std::shared_ptr<WebSocketMessage> WebSocketTransport::prepareSend(std::vector<uint8_t> data)
{
    if (data.size() > static_cast<size_t>(config_.maxMessageBytes))
        return {};
    return txBudget_->acquire(std::move(data));
}

std::shared_ptr<WebSocketMessage> WebSocketTransport::prepareTask(std::vector<uint8_t> data, size_t extraBytes)
{
    return txBudget_->acquire(std::move(data), false, extraBytes);
}

std::shared_ptr<WebSocketMessage> WebSocketTransport::prepareControl(std::vector<uint8_t> data)
{
    if (data.size() > static_cast<size_t>(config_.maxMessageBytes))
        return {};
    return txBudget_->acquire(std::move(data), true);
}

void WebSocketTransport::discardPending(uint64_t cancelKey)
{
    for (auto it = sending_.begin(); it != sending_.end();) {
        if ((*it)->cancelable && (*it)->cancelKey == cancelKey && (*it)->offset == 0)
            it = sending_.erase(it);
        else
            ++it;
    }
    if (sending_.empty())
        writeDeadline_ = 0;
    armTimer();
}

void WebSocketTransport::send(std::shared_ptr<WebSocketMessage> message)
{
    if (!wsi_ || closing_)
        return;
    if (message->connectionControl && !applicationWritesEnabled_) {
        auto pos = std::find_if(sending_.begin(), sending_.end(), [](const auto& pending) { return !pending->connectionControl; });
        sending_.insert(pos, std::move(message));
    }
    else
        sending_.push_back(std::move(message));
    if (canWrite()) {
        if (!writeDeadline_)
            writeDeadline_ = lws_now_usecs() + config_.timeoutSecs * LWS_US_PER_SEC;
        lws_callback_on_writable(wsi_);
    }
    armTimer();
}

void WebSocketTransport::setApplicationWritesEnabled(bool enabled)
{
    if (applicationWritesEnabled_ == enabled)
        return;
    applicationWritesEnabled_ = enabled;
    if (!wsi_ || closing_)
        return;
    // The server holds application writes from WS establishment until SETUP.
    // This owner timer remains effective while the business reactor is busy.
    setupDeadline_ = enabled ? 0 : lws_now_usecs() + 5 * LWS_US_PER_SEC;
    writeDeadline_ = enabled && !sending_.empty() ? lws_now_usecs() + config_.timeoutSecs * LWS_US_PER_SEC : 0;
    if (enabled && !sending_.empty())
        lws_callback_on_writable(wsi_);
    armTimer();
}

int WebSocketTransport::fail(lws_close_status status, const char* reason)
{
    if (!closing_) {
        closeReason_ = reason ? reason : "";
        close(status);
    }
    // Initiate the close from SERVER_WRITEABLE. Returning -1 from RECEIVE can
    // take the library's receive-error teardown before it flushes our close code.
    return 0;
}

int WebSocketTransport::onReceive(const void* data, size_t size)
{
    if (closing_)
        return 0;
    if (!receivingMessage_) {
        if (!lws_frame_is_binary(wsi_))
            return fail(static_cast<lws_close_status>(4001), "binary messages only");
        receivingMessage_ = true;
        receiveDeadline_ = lws_now_usecs() + config_.timeoutSecs * LWS_US_PER_SEC;
    }
    if (size > static_cast<size_t>(config_.maxMessageBytes) - receiving_.size())
        return fail(static_cast<lws_close_status>(4002), "message limit");
    if (size) {
        auto* bytes = static_cast<const uint8_t*>(data);
        receiving_.insert(receiving_.end(), bytes, bytes + size);
    }
    if (lws_is_final_fragment(wsi_) && !lws_remaining_packet_payload(wsi_)) {
        receivingMessage_ = false;
        receiveDeadline_ = 0;
        auto message = rxBudget_->acquire(std::move(receiving_));
        receiving_.clear();
        if (!message)
            return fail(static_cast<lws_close_status>(4003), "receive queue full");
        receive_(connId_, std::move(message));
    }
    armTimer();
    return 0;
}

int WebSocketTransport::onWritable()
{
    if (closing_) {
        // LWS may call us again while awaiting the peer's close ACK. A second
        // -1 would force immediate teardown instead of completing the handshake.
        if (closeStarted_)
            return 0;
        closeStarted_ = true;
        lws_close_reason(wsi_, closeStatus_, reinterpret_cast<unsigned char*>(closeReason_.data()), closeReason_.size());
        return -1;
    }
    if (!canWrite())
        return 0;
    auto& message = *sending_.front();
    constexpr size_t chunkSize = 4096;
    std::array<unsigned char, LWS_PRE + chunkSize> buffer{};
    size_t len = std::min(chunkSize, message.data.size() - message.offset);
    bool first = message.offset == 0;
    bool last = message.offset + len == message.data.size();
    if (len)
        std::memcpy(buffer.data() + LWS_PRE, message.data.data() + message.offset, len);
    int flags = lws_write_ws_flags(LWS_WRITE_BINARY, first, last);
    int result = lws_write(wsi_, buffer.data() + LWS_PRE, len, static_cast<lws_write_protocol>(flags));
    // LWS owns any internally buffered remainder. Never retry a short write.
    if (result < 0 || static_cast<size_t>(result) < len)
        return -1;
    message.offset += len;
    if (last)
        sending_.pop_front();
    writeDeadline_ = canWrite() ? lws_now_usecs() + config_.timeoutSecs * LWS_US_PER_SEC : 0;
    if (canWrite())
        lws_callback_on_writable(wsi_);
    armTimer();
    return 0;
}

void WebSocketTransport::armTimer()
{
    if (!wsi_)
        return;
    lws_usec_t deadline = receiveDeadline_;
    if (setupDeadline_ && (!deadline || setupDeadline_ < deadline))
        deadline = setupDeadline_;
    if (writeDeadline_ && (!deadline || writeDeadline_ < deadline))
        deadline = writeDeadline_;
    if (!deadline)
        lws_set_timer_usecs(wsi_, LWS_SET_TIMER_USEC_CANCEL);
    else {
        auto now = lws_now_usecs();
        lws_set_timer_usecs(wsi_, deadline > now ? deadline - now : 1);
    }
}
int WebSocketTransport::onTimer()
{
    if (closing_)
        return 0;
    auto now = lws_now_usecs();
    if (setupDeadline_ && now >= setupDeadline_)
        return fail(static_cast<lws_close_status>(4005), "setup timeout");
    if ((receiveDeadline_ && now >= receiveDeadline_) || (writeDeadline_ && now >= writeDeadline_))
        return fail(static_cast<lws_close_status>(4005), "message timeout");
    armTimer();
    return 0;
}
void WebSocketTransport::close(lws_close_status status)
{
    if (!wsi_ || closing_)
        return;
    closing_ = true;
    closeStatus_ = status;
    closeReason_.resize(std::min<size_t>(closeReason_.size(), 123));
    txBudget_->close();
    rxBudget_->close();
    setupDeadline_ = receiveDeadline_ = writeDeadline_ = 0;
    lws_set_timer_usecs(wsi_, LWS_SET_TIMER_USEC_CANCEL);
    lws_close_reason(wsi_, closeStatus_, reinterpret_cast<unsigned char*>(closeReason_.data()), closeReason_.size());
    lws_callback_on_writable(wsi_);
}
void WebSocketTransport::onClosed()
{
    wsi_ = nullptr;
    txBudget_->close();
    rxBudget_->close();
    sending_.clear();
    receiving_.clear();
}
