// SPDX-License-Identifier: MIT
#pragma once

#include "MStream.h"
#include "MoqCallback.h"
#include "MoqCode.h"
#include "MoqMessage.h"
#include "MoqWire.h"
#include <memory>
#include <utility>
#include <variant>

// Each peer owns a unidirectional control stream. The SETUP type is also
// the stream discriminator, so it is included in the first decoded frame.
namespace moq {
class ControlStream {
public:
    MessageDecoder decoder;
    bool setupReceived = false;
    bool goAwayReceived = false;
    bool accept(const Message& message);
};
}  // namespace moq

class MoqRequestStream {
public:
    moq::MessageDecoder decoder;
    std::optional<moq::Type> request;
    bool goAwayReceived = false;
    bool accept(const moq::Message& message);
};

struct MoqSignalInfo
{
    MoqMsgType type;
    uint64_t length;
    std::variant<ServerSetup,
                 ClientSetup,
                 PublishNamespace,
                 PublishNamespaceDone,
                 Publish,
                 PublishOk,
                 PublishDone,
                 SubscribeNamespace,
                 SubscribeNamespaceOk,
                 UnSubscribeNamespace,
                 Subscribe,
                 SubscribeOk,
                 SubscribeUpdate,
                 UnSubscribe,
                 RequestError,
                 GoAway,
                 MaxRequestId,
                 RequestsBlocked,
                 Fetch,
                 FetchOk,
                 FetchCancel>
        content;
};

class MoqControlStream {
public:
    explicit MoqControlStream(uint64_t version);

    enum class ProcessResult { NeedInput, Stopped, ProtocolViolation };

    // Deliver each complete frame synchronously. A false callback result stops
    // this call before the next frame is parsed.
    template <typename OnFrame>
    ProcessResult process(const uint8_t* data, size_t size, OnFrame&& onFrame)
    {
        if (!append(data, size)) {
            return ProcessResult::ProtocolViolation;
        }
        auto result = parseNextFrame();
        while (result == ErrorCode::GETCOMPLETED_INFO) {
            if (!onFrame(std::move(info_), rpos_ != wpos_)) {
                return ProcessResult::Stopped;
            }
            result = parseNextFrame();
        }
        return result == ErrorCode::NO_ERROR ? ProcessResult::NeedInput : ProcessResult::ProtocolViolation;
    }

private:
    bool append(const uint8_t* data, size_t size);
    ErrorCode parseNextFrame();

    enum class ParseState {
        MSG_TYPE,     // Parsing the message type.
        MSG_LENGTH,   // Parsing the message length.
        MSG_PAYLOAD,  // Parsing payload fields.
    };

    int parseMsg(const uint8_t* buf, size_t bufLen, MoqMsgType type, ErrorCode& code);

    MoqMsgParser parser_;
    std::unique_ptr<uint8_t[]> buffer_;
    uint32_t rpos_ = 0;
    uint32_t wpos_ = 0;
    MoqSignalInfo info_;
    ParseState parseState_ = ParseState::MSG_TYPE;
};

#define MEDIA_BUFFER_NAX_LEN (1024 * 64)
class MoqMediaStream {
public:
    MoqMediaStream(StreamId streamId, MediaCallback* cbk, const std::string& logPrefffix);
    virtual ~MoqMediaStream();
    void startSubgroup(uint64_t type);
    void setSelectVersion(const uint64_t version);
    ErrorCode process(const uint8_t* buf, size_t bufLen, uint8_t fin);
    void resetObjectHeader();

    enum class ParseState {
        STREAM_HEADER_TYPE,
        OBJECT_STREAM,
        WAIT_ALIAS,
        FETCH_HEADER,
        MULTI_OBJECT_HEADER,
        OBJECT_PAYLOAD,
        STREAM_FIN_DELIVERED,
        // OBJECT_PAYLOAD_NO_LENGTH
    };
    SubgroupHeader subgroupHeader_{};
    SubgroupObjectHeader currentObjectHeader_{};
    FetchObjectHeader currentFetchObjectHeader_{};
    uint64_t fetchRequestId_ = 0;
    ParseState parseState_ = ParseState::STREAM_HEADER_TYPE;
    StreamType streamType_ = StreamType::SUBGROUP_HEADER_SG;
    SubgroupOptions subgroupOptions_;
    bool subgroupBeginDelivered_ = false;
    bool finReceived_ = false;
    std::string logPreffix_;
    uint8_t buffer_[MEDIA_BUFFER_NAX_LEN] = {0};
    uint32_t rpos_ = 0;
    uint32_t wpos_ = 0;
    ErrorCode connError_ = ErrorCode::NO_ERROR;
    uint64_t selectedVersion_ = 0;
    MediaCallback* mediaObs_ = nullptr;
    std::unique_ptr<MoqMsgParser> parser_;
    StreamId streamId_ = 0;
};
