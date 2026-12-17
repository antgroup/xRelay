// SPDX-License-Identifier: MIT
#include "relay/biz/BizChannel.h"

#include "relay/Session.h"
#include "relay/biz/BizSession.h"
#include "relay/biz/QuicVarint.h"
#include "util/Logger.h"
#include <cstring>
#include <new>
#include <utility>

namespace {

constexpr size_t kMaxOpenPayloadLength = 182;
constexpr size_t kMaxOpenErrorPayloadLength = 528;
constexpr size_t kMaxClosePayloadLength = 536;
constexpr size_t kMaxCloseOkPayloadLength = 8;
constexpr size_t kMaxFrameHeaderLength = 16;

bool isBizMessageType(uint64_t type)
{
    return type >= static_cast<uint64_t>(BizMsgType::OPEN) && type <= static_cast<uint64_t>(BizMsgType::CLOSE_OK);
}

}  // namespace

BizChannel::BizChannel(BizSession& session, StreamId streamId) : session_(session), streamId_(streamId), buffer_(kControlBufferMaxLength) {}

BizChannel::~BizChannel()
{
    clearReceiveBuffer();
}

ErrorCode BizChannel::onStreamData(const uint8_t* data, size_t length, bool end)
{
    if ((!data && length > 0) || parseState_ == ParseState::STREAM_FIN_DELIVERED) {
        return failProtocol("data after stream FIN");
    }

    size_t unread = writePos_ - readPos_;
    if (length > 0) {
        if (!session_.acquireReceiveBytes(length)) {
            return ErrorCode::INTERNAL_ERROR;
        }
        if (readPos_ > 0) {
            std::memmove(buffer_.data(), buffer_.data() + readPos_, unread);
            readPos_ = 0;
            writePos_ = unread;
        }
        if (!ensureReceiveCapacity(writePos_ + length)) {
            session_.releaseReceiveBytes(length);
            status_ = Status::FAILED;
            clearReceiveBuffer();
            return ErrorCode::INTERNAL_ERROR;
        }
        std::memcpy(buffer_.data() + writePos_, data, length);
        writePos_ += length;
    }

    ErrorCode code = ErrorCode::NO_ERROR;
    while (code == ErrorCode::NO_ERROR && (readPos_ < writePos_ || (parseState_ == ParseState::MESSAGE_PAYLOAD && currentPayloadLength_ == 0))) {
        switch (parseState_) {
            case ParseState::MESSAGE_TYPE: {
                uint64_t type = 0;
                const int ret = QuicVarint::readVint(buffer_.data() + readPos_, buffer_.data() + writePos_, &type);
                if (ret <= 0) {
                    code = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
                if (!isBizMessageType(type)) {
                    return failProtocol("unknown business message type");
                }
                consumeReceiveBytes(static_cast<size_t>(ret));
                currentType_ = static_cast<BizMsgType>(type);
                parseState_ = ParseState::MESSAGE_LENGTH;
                break;
            }
            case ParseState::MESSAGE_LENGTH: {
                uint64_t payloadLength = 0;
                const int ret = QuicVarint::readVint(buffer_.data() + readPos_, buffer_.data() + writePos_, &payloadLength);
                if (ret <= 0) {
                    code = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
                if (payloadLength > maxPayloadLength(currentType_)) {
                    return failProtocol("business message payload too large");
                }
                consumeReceiveBytes(static_cast<size_t>(ret));
                currentPayloadLength_ = payloadLength;
                parseState_ = ParseState::MESSAGE_PAYLOAD;
                break;
            }
            case ParseState::MESSAGE_PAYLOAD: {
                if (currentPayloadLength_ > writePos_ - readPos_) {
                    code = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
                BizMessage message;
                code = codec_.parseMessage(currentType_, buffer_.data() + readPos_, static_cast<size_t>(currentPayloadLength_), message);
                if (code != ErrorCode::NO_ERROR) {
                    if (status_ == Status::CREATED && currentType_ == BizMsgType::OPEN) {
                        code = rejectOpen(BidiErrorCode::INVALID_OPEN);
                    }
                    else {
                        return failProtocol("invalid business message payload");
                    }
                }
                consumeReceiveBytes(static_cast<size_t>(currentPayloadLength_));
                currentType_ = BizMsgType::UNKNOWN;
                currentPayloadLength_ = 0;
                parseState_ = ParseState::MESSAGE_TYPE;
                if (status_ != Status::FAILED) {
                    code = handleMessage(std::move(message));
                }
                break;
            }
            case ParseState::STREAM_FIN_DELIVERED:
                return failProtocol("data after stream FIN");
        }
    }

    if (readPos_ == writePos_) {
        readPos_ = 0;
        writePos_ = 0;
        if (buffer_.size() > kControlBufferMaxLength) {
            std::vector<uint8_t>(kControlBufferMaxLength).swap(buffer_);
        }
    }
    if (code == ErrorCode::PARSE_UNDERFLOW && !end) {
        code = ErrorCode::NO_ERROR;
    }
    if (end) {
        const bool atMessageBoundary = readPos_ == writePos_ && parseState_ == ParseState::MESSAGE_TYPE;
        if (!atMessageBoundary || (status_ != Status::CLOSED && status_ != Status::FAILED)) {
            return failProtocol("FIN before business channel close");
        }
        parseState_ = ParseState::STREAM_FIN_DELIVERED;
    }
    return code;
}

ErrorCode BizChannel::handleMessage(BizMessage message)
{
    if (status_ == Status::CREATED) {
        if (message.type != BizMsgType::OPEN) {
            return rejectOpen(BidiErrorCode::PROTOCOL_VIOLATION);
        }
        return handleOpen(std::move(message));
    }

    if (status_ == Status::OPENED && message.type == BizMsgType::DATA) {
        return handleData(std::move(message));
    }
    if (status_ != Status::OPENED && status_ != Status::CLOSING) {
        return failProtocol("message received after channel close");
    }

    if (message.type == BizMsgType::DATA && localCloseSent_ && !remoteCloseReceived_) {
        ++receivedMessageCount_;
        return ErrorCode::NO_ERROR;
    }
    if (message.type == BizMsgType::CLOSE) {
        if (remoteCloseReceived_ || message.finalMessageCount != receivedMessageCount_) {
            return failProtocol("unexpected CLOSE or final message count mismatch");
        }
        remoteCloseReceived_ = true;
        status_ = localCloseSent_ ? Status::CLOSING : Status::CLOSED;
        BizMessage response;
        response.type = BizMsgType::CLOSE_OK;
        response.finalMessageCount = sentMessageCount_;
        if (!sendMessage(response, true)) {
            return ErrorCode::INTERNAL_ERROR;
        }
        transportEndSent_ = true;
        return ErrorCode::NO_ERROR;
    }
    if (message.type == BizMsgType::CLOSE_OK && status_ == Status::CLOSING && localCloseSent_) {
        if (message.finalMessageCount != receivedMessageCount_) {
            return failProtocol("CLOSE_OK final message count mismatch");
        }
        status_ = Status::CLOSED;
        auto& connection = session_.session_;
        if (!transportEndSent_ && connection.transport_->sendStream(connection.connId_, streamId_, nullptr, 0, true) <= 0) {
            return ErrorCode::INTERNAL_ERROR;
        }
        transportEndSent_ = true;
        return ErrorCode::NO_ERROR;
    }
    return failProtocol("unexpected business channel message");
}

ErrorCode BizChannel::handleOpen(BizMessage message)
{
    if (!session_.session_.isSetupOk()) {
        return failProtocol("OPEN received before SETUP completed");
    }
    fullTrackName_ = std::move(message.fullTrackName);
    const auto result = message.version == BIDI_CHANNEL_VERSION ? session_.onBizOpen(*this, *fullTrackName_) : BidiErrorCode::UNSUPPORTED_VERSION;
    if (result != BidiErrorCode::NO_ERROR) {
        return rejectOpen(result);
    }

    BizMessage response;
    response.type = BizMsgType::OPEN_OK;
    if (!sendMessage(response, false)) {
        return ErrorCode::INTERNAL_ERROR;
    }
    status_ = Status::OPENED;
    session_.onBizReady(*fullTrackName_);
    return ErrorCode::NO_ERROR;
}

ErrorCode BizChannel::rejectOpen(BidiErrorCode errorCode)
{
    BizMessage response;
    response.type = BizMsgType::OPEN_ERROR;
    response.errorCode = errorCode;
    status_ = Status::FAILED;
    return sendMessage(response, true) ? ErrorCode::NO_ERROR : ErrorCode::INTERNAL_ERROR;
}

ErrorCode BizChannel::handleData(BizMessage message)
{
    message.fullTrackName = *fullTrackName_;
    ++receivedMessageCount_;
    const auto result = session_.onBizData(*this, message);
    if (result == BidiErrorCode::NO_ERROR) {
        return ErrorCode::NO_ERROR;
    }

    BizMessage close;
    close.type = BizMsgType::CLOSE;
    close.errorCode = result;
    close.finalMessageCount = sentMessageCount_;
    close.reason = "business DATA rejected";
    localCloseSent_ = true;
    status_ = Status::CLOSING;
    return sendMessage(close, false) ? ErrorCode::NO_ERROR : ErrorCode::INTERNAL_ERROR;
}

bool BizChannel::sendMessage(const BizMessage& message, bool fin)
{
    auto& connection = session_.session_;
    const size_t capacity = message.type == BizMsgType::DATA ?
                                message.payloadLength + message.from.size() + message.to.size() + kMaxFrameHeaderLength :
                                kControlBufferMaxLength;
    std::vector<uint8_t> encoded(capacity);
    ErrorCode code = ErrorCode::NO_ERROR;
    int length = 0;
    switch (message.type) {
        case BizMsgType::OPEN_OK:
            length = codec_.writeBizOpenOk(encoded.data(), encoded.size(), code);
            break;
        case BizMsgType::OPEN_ERROR:
            length = codec_.writeBizOpenError(encoded.data(), encoded.size(), message.errorCode, message.reason, code);
            break;
        case BizMsgType::DATA:
            length =
                codec_.writeBizData(encoded.data(), encoded.size(), message.from, message.to, message.payload.get(), message.payloadLength, code);
            break;
        case BizMsgType::CLOSE:
            length = codec_.writeBizClose(encoded.data(), encoded.size(), message.errorCode, message.finalMessageCount, message.reason, code);
            break;
        case BizMsgType::CLOSE_OK:
            length = codec_.writeBizCloseOk(encoded.data(), encoded.size(), message.finalMessageCount, code);
            break;
        default:
            return false;
    }
    return length > 0 && connection.transport_->sendStream(connection.connId_, streamId_, encoded.data(), length, fin) > 0;
}

bool BizChannel::isClosing() const
{
    return status_ == Status::CLOSING || status_ == Status::CLOSED || status_ == Status::FAILED;
}

bool BizChannel::isReady() const
{
    return status_ == Status::OPENED;
}

void BizChannel::abort()
{
    status_ = Status::FAILED;
    clearReceiveBuffer();
}

void BizChannel::consumeReceiveBytes(size_t length)
{
    readPos_ += length;
    session_.releaseReceiveBytes(length);
}

void BizChannel::clearReceiveBuffer()
{
    session_.releaseReceiveBytes(writePos_ - readPos_);
    readPos_ = writePos_ = 0;
}

bool BizChannel::ensureReceiveCapacity(size_t required)
{
    if (required <= buffer_.size()) {
        return true;
    }
    try {
        buffer_.resize(required);
    }
    catch (const std::bad_alloc&) {
        return false;
    }
    return true;
}

ErrorCode BizChannel::failProtocol(const char* reason)
{
    MOQ_LOG_WARN("{}[BizChannel] streamId:{} protocol error: {}", session_.session_.logPrefix_, streamId_, reason);
    return ErrorCode::PROTOCOL_VIOLATION;
}

size_t BizChannel::maxPayloadLength(BizMsgType type) const
{
    switch (type) {
        case BizMsgType::OPEN:
            return kMaxOpenPayloadLength;
        case BizMsgType::OPEN_OK:
            return 0;
        case BizMsgType::OPEN_ERROR:
            return kMaxOpenErrorPayloadLength;
        case BizMsgType::CLOSE:
            return kMaxClosePayloadLength;
        case BizMsgType::CLOSE_OK:
            return kMaxCloseOkPayloadLength;
        case BizMsgType::DATA:
            return BIDI_MAX_DATA_PAYLOAD_LENGTH;
        case BizMsgType::UNKNOWN:
            return 0;
    }
    return 0;
}
