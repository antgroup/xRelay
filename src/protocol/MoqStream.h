// SPDX-License-Identifier: MIT
#pragma once

#include "protocol/MediaCallback.h"
#include "protocol/MoqCode.h"
#include "protocol/MoqCodec.h"
#include <functional>
#include <optional>
#include <variant>
#include <vector>

using MoqMessageCallback = std::function<bool(moq::Message&&, size_t)>;

// Each peer owns a unidirectional control stream. The SETUP type is also
// the stream discriminator, so it is included in the first decoded frame.
class MoqControlStream {
public:
    explicit MoqControlStream(moq::Codec codec) : decoder_(codec) {}
    enum class Result { Ok, Closed, InvalidFrame, InvalidMessage, DataAfterSetup };

    Result process(const uint8_t* data, size_t size, bool fin, bool setupOnly, const MoqMessageCallback& deliver);

    bool setupReceived = false;
    bool businessEnabled = false;

private:
    bool accept(const moq::Message& message);

    moq::MessageDecoder decoder_;
    bool goAwayReceived_ = false;
};

class MoqRequestStream {
public:
    explicit MoqRequestStream(moq::Codec codec, std::optional<moq::Type> localRequest = std::nullopt)
        : decoder_(codec), request_(localRequest), locallyInitiated_(localRequest.has_value())
    {
    }
    enum class Result { Ok, ResetStream, InvalidFrame, InvalidMessage, InvalidGoAway };

    Result process(const uint8_t* data, size_t size, bool fin, const MoqMessageCallback& deliver);
    bool canStartBiz() const
    {
        return !request_ && !business;
    }

    bool business = false;
    bool pendingBizPrefix = false;

private:
    bool accept(const moq::Message& message);
    bool peerPublishes() const
    {
        return request_ == (locallyInitiated_ ? moq::Type::SUBSCRIBE : moq::Type::PUBLISH);
    }

    moq::MessageDecoder decoder_;
    std::optional<moq::Type> request_;
    const bool locallyInitiated_;
    enum class Phase { Initial, Active, Terminal };
    Phase phase_ = Phase::Initial;
    bool goAwayReceived_ = false;
};

class MoqMediaStream {
public:
    static constexpr size_t kMaxHeaderBytes = 64 * 1024;
    static constexpr size_t kMaxWaitingBytes = 64 * 1024;

    MoqMediaStream(moq::Codec codec, uint64_t streamId, uint64_t type, MediaCallback* cbk, const std::string& logPrefix);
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

private:
    bool readHeader(const uint8_t*& data, size_t& size);
    size_t decodeHeader(const uint8_t* data, size_t size);

    std::vector<uint8_t> partialHeader_;
    uint64_t missing_ = 1;
    std::vector<uint8_t> waitingData_;
    ErrorCode connError_ = ErrorCode::NO_ERROR;
};
