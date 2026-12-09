// SPDX-License-Identifier: MIT
#pragma once

#include "MStream.h"
#include "MoqBizParser.h"
#include <memory>
#include <optional>
#include <vector>

class MoqBizSession;
class MoqBizTrack;

// Owns framing, message counts, and the wire state of one Biz stream.
class MoqBizChannel {
public:
    MoqBizChannel(MoqBizSession& session, StreamId streamId);
    ~MoqBizChannel();

private:
    friend class MoqBizSession;

    enum class ParseState { MESSAGE_TYPE, MESSAGE_LENGTH, MESSAGE_PAYLOAD, STREAM_FIN_DELIVERED };
    enum class Status { CREATED, OPENED, CLOSING, CLOSED, FAILED };

    ErrorCode process(const uint8_t* data, size_t length, bool fin);
    ErrorCode handleMessage(MoqBizMessage message);
    ErrorCode handleOpen(MoqBizMessage message);
    ErrorCode rejectOpen(BidiErrorCode errorCode);
    ErrorCode handleData(MoqBizMessage message);
    bool sendMessage(const MoqBizMessage& message, bool fin);
    bool isClosing() const;
    bool isReady() const;
    void abort();
    void consumeReceiveBytes(size_t length);
    void clearReceiveBuffer();
    bool ensureReceiveCapacity(size_t required);
    ErrorCode failProtocol(const char* reason);
    size_t maxPayloadLength(MoqBizMsgType type) const;

    static constexpr size_t kControlBufferMaxLength = 1024;
    MoqBizSession& session_;
    StreamId streamId_;
    std::optional<FullTrackName> fullTrackName_;
    std::shared_ptr<MoqBizTrack> track_;
    MoqBizParser parser_;
    std::vector<uint8_t> buffer_;
    size_t rpos_ = 0;
    size_t wpos_ = 0;
    ParseState parseState_ = ParseState::MESSAGE_TYPE;
    Status status_ = Status::CREATED;
    MoqBizMsgType currentType_ = MoqBizMsgType::UNKNOWN;
    uint64_t currentPayloadLength_ = 0;
    uint64_t sentMessageCount_ = 0;
    uint64_t receivedMessageCount_ = 0;
    bool localCloseSent_ = false;
    bool remoteCloseReceived_ = false;
    bool transportEndSent_ = false;
};
