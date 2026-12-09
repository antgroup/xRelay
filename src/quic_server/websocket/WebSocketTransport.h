// SPDX-License-Identifier: MIT
#pragma once
#include "../QServerDef.h"
#include "WebSocketConfig.h"
#include <deque>
#include <functional>
#include <libwebsockets.h>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

// Reservation travels with a message across queues. Destruction releases it,
// including rejected posts and shutdown, so queued tasks are included in limits.
class WebSocketMessage;
class WebSocketBudget : public std::enable_shared_from_this<WebSocketBudget> {
public:
    WebSocketBudget(size_t bytes, size_t messages, size_t reservedBytes = 0, size_t reservedMessages = 0)
        : maxBytes_(bytes), maxMessages_(messages), reservedBytes_(reservedBytes), reservedMessages_(reservedMessages) {}
    std::shared_ptr<WebSocketMessage> acquire(std::vector<uint8_t> data, bool control = false, size_t extraBytes = 0);
    void close();

private:
    friend class WebSocketMessage;
    void release(size_t bytes);
    std::mutex mutex_;
    size_t bytes_ = 0, messages_ = 0;
    const size_t maxBytes_, maxMessages_, reservedBytes_, reservedMessages_;
    bool open_ = true;
};
class WebSocketMessage {
public:
    ~WebSocketMessage();
    std::vector<uint8_t> data;
    size_t offset = 0;
    uint64_t cancelKey = 0;
    bool cancelable = false;
    bool connectionControl = false;  // PING/PONG can be sent while SETUP is pending.
    bool receivedBeforeSetup = false;
    std::function<void()> onConsumed;
    // RX stream accounting follows the original receipt through upper callbacks.
    std::shared_ptr<void> streamReservation;

private:
    friend class WebSocketBudget;
    WebSocketMessage(std::vector<uint8_t> value, std::shared_ptr<WebSocketBudget> budget, size_t reservedBytes);
    std::shared_ptr<WebSocketBudget> budget_;
    const size_t reservedBytes_;
};

class WebSocketTransport {
public:
    using Receive = std::function<void(uint64_t, std::shared_ptr<WebSocketMessage>)>;
    WebSocketTransport(uint64_t id, lws* wsi, const WebSocketConfig& config, Receive receive);
    uint64_t getConnId() const
    {
        return connId_;
    }
    bool isClosed() const
    {
        return wsi_ == nullptr;
    }                                                                          // owner thread only
    std::shared_ptr<WebSocketMessage> prepareSend(std::vector<uint8_t> data);  // any thread
    std::shared_ptr<WebSocketMessage> prepareTask(std::vector<uint8_t> data, size_t extraBytes);
    std::shared_ptr<WebSocketMessage> prepareControl(std::vector<uint8_t> data);
    void discardPending(uint64_t cancelKey);
    void send(std::shared_ptr<WebSocketMessage> message);                      // owner thread
    void setApplicationWritesEnabled(bool enabled);                          // owner thread
    int onReceive(const void* data, size_t size);
    int onWritable();
    int onTimer();
    void close(lws_close_status status = LWS_CLOSE_STATUS_NORMAL);
    void onClosed();

private:
    bool canWrite() const
    {
        return !sending_.empty() && (applicationWritesEnabled_ || sending_.front()->connectionControl);
    }
    void armTimer();
    int fail(lws_close_status status, const char* reason);
    uint64_t connId_;
    lws* wsi_;
    const WebSocketConfig config_;
    Receive receive_;
    std::shared_ptr<WebSocketBudget> txBudget_, rxBudget_;
    std::vector<uint8_t> receiving_;
    std::deque<std::shared_ptr<WebSocketMessage>> sending_;
    lws_usec_t setupDeadline_ = 0, receiveDeadline_ = 0, writeDeadline_ = 0;
    bool receivingMessage_ = false, closing_ = false, closeStarted_ = false;
    bool applicationWritesEnabled_ = true;
    lws_close_status closeStatus_ = LWS_CLOSE_STATUS_NORMAL;
    std::string closeReason_;
};
