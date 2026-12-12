// SPDX-License-Identifier: MIT
#pragma once

#include "MStream.h"
#include "MoqCallback.h"
#include "MoqCode.h"
#include "MoqMessage.h"
#include "MoqWire.h"
#include <optional>
#include <variant>

// Each peer owns a unidirectional control stream. The SETUP type is also
// the stream discriminator, so it is included in the first decoded frame.
namespace moq {
class ControlStream {
public:
    MessageDecoder decoder;
    bool setupReceived = false;
    bool businessEnabled = false;
    bool goAwayReceived = false;
    bool accept(const Message& message);
};
}  // namespace moq

class MoqRequestStream {
public:
    moq::MessageDecoder decoder;
    std::optional<moq::Type> request;
    bool goAwayReceived = false;
    bool locallyInitiated = false;
    bool business = false;
    bool pendingBizPrefix = false;
    bool publishDone = false;
    bool accept(const moq::Message& message);
};

#define MEDIA_BUFFER_NAX_LEN (1024 * 64)
class MoqMediaStream {
public:
    MoqMediaStream(StreamId streamId, uint64_t type, MediaCallback* cbk, const std::string& logPrefix);
    virtual ~MoqMediaStream();
    ErrorCode process(const uint8_t* buf, size_t bufLen, uint8_t fin);

    enum class ParseState {
        OBJECT_STREAM,
        WAIT_ALIAS,
        FETCH_HEADER,
        MULTI_OBJECT_HEADER,
        OBJECT_PAYLOAD,
        STREAM_FIN_DELIVERED,
    };
    SubgroupHeader subgroupHeader_{};
    SubgroupObjectHeader currentObjectHeader_{};
    moq::FetchDecoder fetchDecoder_;
    FetchObjectHeader currentFetchObjectHeader_{};
    uint64_t fetchRequestId_ = 0;
    ParseState parseState_ = ParseState::OBJECT_STREAM;
    StreamType streamType_ = StreamType::SUBGROUP_HEADER_SG;
    SubgroupOptions subgroupOptions_;
    bool subgroupBeginDelivered_ = false;
    bool finReceived_ = false;
    std::string logPreffix_;
    uint8_t buffer_[MEDIA_BUFFER_NAX_LEN] = {0};
    uint32_t rpos_ = 0;
    uint32_t wpos_ = 0;
    ErrorCode connError_ = ErrorCode::NO_ERROR;
    MediaCallback* mediaObs_ = nullptr;
    MoqMsgParser parser_;
    StreamId streamId_ = 0;
};
