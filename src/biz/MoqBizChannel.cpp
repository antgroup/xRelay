// SPDX-License-Identifier: MIT
#include "MoqBizChannel.h"

#include "MoqBizSession.h"
#include "MoqLogger.h"
#include "MoqSession.h"
#include "QuicUtil.h"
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
    return type >= static_cast<uint64_t>(MoqBizMsgType::OPEN) && type <= static_cast<uint64_t>(MoqBizMsgType::CLOSE_OK);
}

}  // namespace

MoqBizChannel::MoqBizChannel(MoqBizSession& session, StreamId streamId) : session_(session), streamId_(streamId), buffer_(kControlBufferMaxLength) {}

MoqBizChannel::~MoqBizChannel()
{
    clearReceiveBuffer();
}

ErrorCode MoqBizChannel::process(const uint8_t* data, size_t length, bool end)
{
    if ((!data && length > 0) || parseState_ == ParseState::STREAM_FIN_DELIVERED) {
        return failProtocol("data after stream FIN");
    }

    size_t unread = wpos_ - rpos_;
    if (length > 0) {
        if (!session_.acquireReceiveBytes(length)) {
            return ErrorCode::INTERNAL_ERROR;
        }
        if (rpos_ > 0) {
            std::memmove(buffer_.data(), buffer_.data() + rpos_, unread);
            rpos_ = 0;
            wpos_ = unread;
        }
        if (!ensureReceiveCapacity(wpos_ + length)) {
            session_.releaseReceiveBytes(length);
            status_ = Status::FAILED;
            clearReceiveBuffer();
            return ErrorCode::INTERNAL_ERROR;
        }
        std::memcpy(buffer_.data() + wpos_, data, length);
        wpos_ += length;
    }

    ErrorCode code = ErrorCode::NO_ERROR;
    while (code == ErrorCode::NO_ERROR && (rpos_ < wpos_ || (parseState_ == ParseState::MESSAGE_PAYLOAD && currentPayloadLength_ == 0))) {
        switch (parseState_) {
            case ParseState::MESSAGE_TYPE: {
                uint64_t type = 0;
                const int ret = QuicUtil::readVint(buffer_.data() + rpos_, buffer_.data() + wpos_, &type);
                if (ret <= 0) {
                    code = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
                if (!isBizMessageType(type)) {
                    return failProtocol("unknown business message type");
                }
                consumeReceiveBytes(static_cast<size_t>(ret));
                currentType_ = static_cast<MoqBizMsgType>(type);
                parseState_ = ParseState::MESSAGE_LENGTH;
                break;
            }
            case ParseState::MESSAGE_LENGTH: {
                uint64_t payloadLength = 0;
                const int ret = QuicUtil::readVint(buffer_.data() + rpos_, buffer_.data() + wpos_, &payloadLength);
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
                if (currentPayloadLength_ > wpos_ - rpos_) {
                    code = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
                MoqBizMessage message;
                code = parser_.parseMessage(currentType_, buffer_.data() + rpos_, static_cast<size_t>(currentPayloadLength_), message);
                if (code != ErrorCode::NO_ERROR) {
                    if (status_ == Status::CREATED && currentType_ == MoqBizMsgType::OPEN) {
                        code = rejectOpen(BidiErrorCode::INVALID_OPEN);
                    }
                    else {
                        return failProtocol("invalid business message payload");
                    }
                }
                consumeReceiveBytes(static_cast<size_t>(currentPayloadLength_));
                currentType_ = MoqBizMsgType::UNKNOWN;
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

    if (rpos_ == wpos_) {
        rpos_ = 0;
        wpos_ = 0;
        if (buffer_.size() > kControlBufferMaxLength) {
            std::vector<uint8_t>(kControlBufferMaxLength).swap(buffer_);
        }
    }
    if (code == ErrorCode::PARSE_UNDERFLOW && !end) {
        code = ErrorCode::NO_ERROR;
    }
    if (end) {
        const bool atMessageBoundary = rpos_ == wpos_ && parseState_ == ParseState::MESSAGE_TYPE;
        if (!atMessageBoundary || (status_ != Status::CLOSED && status_ != Status::FAILED)) {
            return failProtocol("FIN before business channel close");
        }
        parseState_ = ParseState::STREAM_FIN_DELIVERED;
    }
    return code;
}

ErrorCode MoqBizChannel::handleMessage(MoqBizMessage message)
{
    if (status_ == Status::CREATED) {
        if (message.type != MoqBizMsgType::OPEN) {
            return rejectOpen(BidiErrorCode::PROTOCOL_VIOLATION);
        }
        return handleOpen(std::move(message));
    }

    if (status_ == Status::OPENED && message.type == MoqBizMsgType::DATA) {
        return handleData(std::move(message));
    }
    if (status_ != Status::OPENED && status_ != Status::CLOSING) {
        return failProtocol("message received after channel close");
    }

    if (message.type == MoqBizMsgType::DATA && localCloseSent_ && !remoteCloseReceived_) {
        ++receivedMessageCount_;
        return ErrorCode::NO_ERROR;
    }
    if (message.type == MoqBizMsgType::CLOSE) {
        if (remoteCloseReceived_ || message.finalMessageCount != receivedMessageCount_) {
            return failProtocol("unexpected CLOSE or final message count mismatch");
        }
        remoteCloseReceived_ = true;
        status_ = localCloseSent_ ? Status::CLOSING : Status::CLOSED;
        MoqBizMessage response;
        response.type = MoqBizMsgType::CLOSE_OK;
        response.finalMessageCount = sentMessageCount_;
        if (!sendMessage(response, true)) {
            return ErrorCode::INTERNAL_ERROR;
        }
        transportEndSent_ = true;
        return ErrorCode::NO_ERROR;
    }
    if (message.type == MoqBizMsgType::CLOSE_OK && status_ == Status::CLOSING && localCloseSent_) {
        if (message.finalMessageCount != receivedMessageCount_) {
            return failProtocol("CLOSE_OK final message count mismatch");
        }
        status_ = Status::CLOSED;
        auto& connection = session_.session_;
        if (!transportEndSent_ && connection.qService_->sendStream(connection.connId_, streamId_, nullptr, 0, true) <= 0) {
            return ErrorCode::INTERNAL_ERROR;
        }
        transportEndSent_ = true;
        return ErrorCode::NO_ERROR;
    }
    return failProtocol("unexpected business channel message");
}

ErrorCode MoqBizChannel::handleOpen(MoqBizMessage message)
{
    if (!session_.session_.isSetupOk()) {
        return failProtocol("OPEN received before SETUP completed");
    }
    fullTrackName_ = std::move(message.fullTrackName);
    const auto result = message.version == BIDI_CHANNEL_VERSION ? session_.onBizOpen(*this, *fullTrackName_) : BidiErrorCode::UNSUPPORTED_VERSION;
    if (result != BidiErrorCode::NO_ERROR) {
        return rejectOpen(result);
    }

    MoqBizMessage response;
    response.type = MoqBizMsgType::OPEN_OK;
    if (!sendMessage(response, false)) {
        return ErrorCode::INTERNAL_ERROR;
    }
    status_ = Status::OPENED;
    session_.onBizReady(*fullTrackName_);
    return ErrorCode::NO_ERROR;
}

ErrorCode MoqBizChannel::rejectOpen(BidiErrorCode errorCode)
{
    MoqBizMessage response;
    response.type = MoqBizMsgType::OPEN_ERROR;
    response.errorCode = errorCode;
    status_ = Status::FAILED;
    return sendMessage(response, true) ? ErrorCode::NO_ERROR : ErrorCode::INTERNAL_ERROR;
}

ErrorCode MoqBizChannel::handleData(MoqBizMessage message)
{
    message.fullTrackName = *fullTrackName_;
    ++receivedMessageCount_;
    const auto result = session_.onBizData(*this, message);
    if (result == BidiErrorCode::NO_ERROR) {
        return ErrorCode::NO_ERROR;
    }

    MoqBizMessage close;
    close.type = MoqBizMsgType::CLOSE;
    close.errorCode = result;
    close.finalMessageCount = sentMessageCount_;
    close.reason = "business DATA rejected";
    localCloseSent_ = true;
    status_ = Status::CLOSING;
    return sendMessage(close, false) ? ErrorCode::NO_ERROR : ErrorCode::INTERNAL_ERROR;
}

bool MoqBizChannel::sendMessage(const MoqBizMessage& message, bool fin)
{
    auto& connection = session_.session_;
    auto& writer = *connection.msgWriter_;
    const size_t capacity = message.type == MoqBizMsgType::DATA ?
                                message.payloadLength + message.from.size() + message.to.size() + kMaxFrameHeaderLength :
                                kControlBufferMaxLength;
    std::vector<uint8_t> encoded(capacity);
    ErrorCode code = ErrorCode::NO_ERROR;
    int length = 0;
    switch (message.type) {
        case MoqBizMsgType::OPEN_OK:
            length = writer.writeBizOpenOk(encoded.data(), encoded.size(), code);
            break;
        case MoqBizMsgType::OPEN_ERROR:
            length = writer.writeBizOpenError(encoded.data(), encoded.size(), message.errorCode, message.reason, code);
            break;
        case MoqBizMsgType::DATA:
            length =
                writer.writeBizData(encoded.data(), encoded.size(), message.from, message.to, message.payload.get(), message.payloadLength, code);
            break;
        case MoqBizMsgType::CLOSE:
            length = writer.writeBizClose(encoded.data(), encoded.size(), message.errorCode, message.finalMessageCount, message.reason, code);
            break;
        case MoqBizMsgType::CLOSE_OK:
            length = writer.writeBizCloseOk(encoded.data(), encoded.size(), message.finalMessageCount, code);
            break;
        default:
            return false;
    }
    return length > 0 && connection.qService_->sendStream(connection.connId_, streamId_, encoded.data(), length, fin) > 0;
}

bool MoqBizChannel::isClosing() const
{
    return status_ == Status::CLOSING || status_ == Status::CLOSED || status_ == Status::FAILED;
}

bool MoqBizChannel::isReady() const
{
    return status_ == Status::OPENED;
}

void MoqBizChannel::abort()
{
    status_ = Status::FAILED;
    clearReceiveBuffer();
}

void MoqBizChannel::consumeReceiveBytes(size_t length)
{
    rpos_ += length;
    session_.releaseReceiveBytes(length);
}

void MoqBizChannel::clearReceiveBuffer()
{
    session_.releaseReceiveBytes(wpos_ - rpos_);
    rpos_ = wpos_ = 0;
}

bool MoqBizChannel::ensureReceiveCapacity(size_t required)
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

ErrorCode MoqBizChannel::failProtocol(const char* reason)
{
    MOQ_LOG_WARN("{}[BizChannel] streamId:{} protocol error: {}", session_.session_.logPreffix_, streamId_, reason);
    return ErrorCode::PROTOCOL_VIOLATION;
}

size_t MoqBizChannel::maxPayloadLength(MoqBizMsgType type) const
{
    switch (type) {
        case MoqBizMsgType::OPEN:
            return kMaxOpenPayloadLength;
        case MoqBizMsgType::OPEN_OK:
            return 0;
        case MoqBizMsgType::OPEN_ERROR:
            return kMaxOpenErrorPayloadLength;
        case MoqBizMsgType::CLOSE:
            return kMaxClosePayloadLength;
        case MoqBizMsgType::CLOSE_OK:
            return kMaxCloseOkPayloadLength;
        case MoqBizMsgType::DATA:
            return BIDI_MAX_DATA_PAYLOAD_LENGTH;
        case MoqBizMsgType::UNKNOWN:
            return 0;
    }
    return 0;
}
