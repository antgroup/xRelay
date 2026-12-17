// SPDX-License-Identifier: MIT
#pragma once

#include "protocol/MediaCallback.h"
#include "protocol/MoqCode.h"
#include "protocol/MoqCodec.h"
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
    bool terminalReceived = false;
    bool accept(const moq::Message& message);
};

#define MEDIA_BUFFER_NAX_LEN (1024 * 64)
class MoqMediaStream {
public:
    MoqMediaStream(uint64_t streamId, uint64_t type, MediaCallback* cbk, const std::string& logPrefix);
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
    std::string logPrefix_;
    MediaCallback* mediaObserver_ = nullptr;
    uint64_t streamId_ = 0;

    StreamType streamType_ = StreamType::SUBGROUP_HEADER_SG;
    ParseState parseState_ = ParseState::OBJECT_STREAM;
    bool finReceived_ = false;

    SubgroupOptions subgroupOptions_;
    bool subgroupBeginDelivered_ = false;
    SubgroupHeader subgroupHeader_{};
    SubgroupObjectHeader currentObjectHeader_{};
    moq::SubgroupDecoder subgroupDecoder_;

    moq::FetchDecoder fetchDecoder_;
    FetchObjectHeader currentFetchObjectHeader_{};
    uint64_t fetchRequestId_ = 0;

    uint8_t buffer_[MEDIA_BUFFER_NAX_LEN] = {0};
    uint32_t readPos_ = 0;
    uint32_t writePos_ = 0;
    ErrorCode connError_ = ErrorCode::NO_ERROR;
};
