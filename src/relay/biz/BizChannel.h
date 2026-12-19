// SPDX-License-Identifier: MIT
#pragma once

#include "relay/biz/BizCodec.h"
#include "transport/Stream.h"
#include <memory>
#include <optional>
#include <vector>

class BizSession;
class BizTrack;

// Owns framing, message counts, and the wire state of one Biz stream.
class BizChannel {
public:
    BizChannel(BizSession& session, StreamId streamId);
    ~BizChannel();

private:
    friend class BizSession;

    enum class ParseState { MESSAGE_TYPE, MESSAGE_LENGTH, MESSAGE_PAYLOAD, STREAM_FIN_DELIVERED };
    enum class Status { CREATED, OPENED, CLOSING, CLOSED, FAILED };

    ErrorCode onStreamData(const uint8_t* data, size_t length, bool fin);
    ErrorCode handleMessage(BizMessage message);
    ErrorCode handleOpen(BizMessage message);
    ErrorCode rejectOpen(BidiErrorCode errorCode);
    ErrorCode handleData(BizMessage message);
    bool sendMessage(const BizMessage& message, bool fin);
    bool isClosing() const;
    bool isReady() const;
    void abort();
    void consumeReceiveBytes(size_t length);
    void clearReceiveBuffer();
    bool ensureReceiveCapacity(size_t required);
    ErrorCode failProtocol(const char* reason);
    size_t maxPayloadLength(BizMsgType type) const;

    static constexpr size_t kControlBufferMaxLength = 1024;
    BizSession& session_;
    StreamId streamId_;
    std::optional<FullTrackName> fullTrackName_;
    std::shared_ptr<BizTrack> track_;
    BizCodec codec_;
    std::vector<uint8_t> buffer_;
    size_t readPos_ = 0;
    size_t writePos_ = 0;
    ParseState parseState_ = ParseState::MESSAGE_TYPE;
    Status status_ = Status::CREATED;
    BizMsgType currentType_ = BizMsgType::UNKNOWN;
    uint64_t currentPayloadLength_ = 0;
    uint64_t sentMessageCount_ = 0;
    uint64_t receivedMessageCount_ = 0;
    bool localCloseSent_ = false;
    bool remoteCloseReceived_ = false;
    bool transportEndSent_ = false;
};
