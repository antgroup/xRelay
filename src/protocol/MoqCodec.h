// SPDX-License-Identifier: MIT
#pragma once

#include "protocol/MoqTypes.h"
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>

namespace moq {
constexpr uint8_t SG_HAS_PROPERTIES = 0x1;
constexpr uint8_t SG_SUBGROUP_VALUE = 0x2;
constexpr uint8_t SG_HAS_SUBGROUP_ID = 0x4;
constexpr uint8_t SG_HAS_END_OF_GROUP = 0x8;
constexpr uint8_t SG_PRIORITY_NOT_PRESENT = 0x20;
inline bool isValidSubgroupType(uint64_t streamType)
{
    if ((streamType & 0x10) == 0) {  // subgroup bit
        return false;
    }
    if ((streamType & 0x06) == 0x06) {  // invalid subgroup type
        return false;
    }
    return streamType <= 0x7D;
}

inline SubgroupOptions getSubgroupOptions(StreamType streamType)
{
    SubgroupOptions options;
    auto streamTypeInt = static_cast<int>(streamType);

    options.hasProperties = streamTypeInt & SG_HAS_PROPERTIES;
    options.subgroupIdFormat = streamTypeInt & SG_HAS_SUBGROUP_ID  ? SubgroupIDFormat::Present :
                               (streamTypeInt & SG_SUBGROUP_VALUE) ? SubgroupIDFormat::FirstObject :
                                                                     SubgroupIDFormat::Zero;
    options.hasEndOfGroup = static_cast<int>(streamType) & SG_HAS_END_OF_GROUP;
    options.priorityPresent = !(streamTypeInt & SG_PRIORITY_NOT_PRESENT);
    return options;
}

inline StreamType getSubgroupStreamType(SubgroupIDFormat format, bool includeProperties, bool endOfGroup, bool priorityPresent = true)
{
    return StreamType(static_cast<int>(StreamType::SUBGROUP_HEADER_MASK) | (format == SubgroupIDFormat::Present ? SG_HAS_SUBGROUP_ID : 0) |
                      (format == SubgroupIDFormat::FirstObject ? SG_SUBGROUP_VALUE : 0) | (includeProperties ? SG_HAS_PROPERTIES : 0) |
                      (endOfGroup ? SG_HAS_END_OF_GROUP : 0) | (!priorityPresent ? SG_PRIORITY_NOT_PRESENT : 0));
}

// MOQT draft-22 section 8.1. QUIC transport and Biz keep their own encoding.
size_t readVi64(const uint8_t* data, size_t size, uint64_t& value);
size_t writeVi64(uint8_t* data, size_t capacity, uint64_t value);

enum class Type : uint64_t {
    SETUP = 0x2f00,
    GOAWAY = 0x10,
    SUBSCRIBE = 0x03,
    SUBSCRIBE_OK = 0x04,
    PUBLISH_STATE_NOTIFY = 0x22,
    PUBLISH = 0x1d,
    PUBLISH_DONE = 0x0b,
    FETCH = 0x16,
    FETCH_OK = 0x18,
    TRACK_STATUS = 0x0d,
    PUBLISH_NAMESPACE = 0x06,
    SUBSCRIBE_NAMESPACE = 0x50,
    SUBSCRIBE_TRACKS = 0x51,
    NAMESPACE = 0x08,
    NAMESPACE_DONE = 0x0e,
    PUBLISH_SKIPPED = 0x0f,
    REQUEST_UPDATE = 0x02,
    REQUEST_OK = 0x07,
    REQUEST_ERROR = 0x05,
};

constexpr bool isResponse(Type type)
{
    return type == Type::REQUEST_OK || type == Type::REQUEST_ERROR || type == Type::SUBSCRIBE_OK || type == Type::FETCH_OK;
}

constexpr Type responseType(Type request)
{
    switch (request) {
        case Type::SUBSCRIBE:
            return Type::SUBSCRIBE_OK;
        case Type::FETCH:
            return Type::FETCH_OK;
        default:
            return Type::REQUEST_OK;
    }
}

constexpr bool isResponseTo(Type request, Type response)
{
    return response == Type::REQUEST_ERROR || response == responseType(request);
}

enum class RequestErrorCode : uint64_t {
    INTERNAL_ERROR = 0,
    UNAUTHORIZED = 1,
    TIMEOUT = 2,
    NOT_SUPPORTED = 3,
    MALFORMED_AUTH_TOKEN = 4,
    EXPIRED_AUTH_TOKEN = 5,
    GOING_AWAY = 6,
    EXCESSIVE_LOAD = 9,
    DOES_NOT_EXIST = 0x10,
    INVALID_RANGE = 0x11,
    MALFORMED_TRACK = 0x12,
    UNINTERESTED = 0x20,
    PREFIX_OVERLAP = 0x30,
    NAMESPACE_TOO_LARGE = 0x31,
    UNSUPPORTED_EXTENSION = 0x33,
    REDIRECT = 0x34,
    CONFLICTING_FILTERS = 0x35,
    INVALID_FILTER = 0x36,
};

class AuthTokenCache {
public:
    static constexpr uint64_t capacity = 16384;
    ErrorCode process(const std::vector<std::string_view>& tokens, bool setup);

private:
    using Token = std::pair<uint64_t, std::string>;
    std::unordered_map<uint64_t, Token> aliases_;
    size_t used_ = 0;
};

constexpr uint64_t kMaxFilterRanges = 64;
constexpr bool isRangeFilter(ParameterType type)
{
    return type >= ParameterType::SUBGROUP_FILTER && type <= ParameterType::TRACK_PROPERTY_FILTER;
}

struct RangeFilters
{
    struct Rule
    {
        ParameterType type;
        uint8_t set;
        uint64_t property = 0;
        std::vector<std::pair<uint64_t, uint64_t>> ranges;
    };
    std::vector<Rule> rules;

    bool matches(const Properties& track,
                 const Properties* object = nullptr,
                 std::optional<uint64_t> subgroup = {},
                 uint64_t objectId = 0,
                 uint64_t priority = 128) const;
};
bool applyRangeFilters(const Parameters& parameters, Filters& filters, bool update = false);

enum class FillResult { Ok, InvalidFilter, Malformed };

struct Setup
{
    std::vector<KeyValue> options;
};
struct GoAway
{
    std::string uri;
    uint64_t timeout = 0;
};
struct TrackRequest
{
    uint64_t requestId = 0;
    FullTrackName name;
    Parameters parameters;
};
struct NamespaceRequest
{
    uint64_t requestId = 0;
    TrackNamespace prefix;
    Parameters parameters;
};
struct Update
{
    uint64_t requestId = 0;
    Parameters parameters;
};
struct Redirect
{
    std::string uri;
    FullTrackName name;
};
struct RequestError
{
    RequestErrorCode code = RequestErrorCode::INTERNAL_ERROR;
    uint64_t retryInterval = 0;
    std::string reason;
    std::optional<Redirect> redirect;
};
struct PublishDone
{
    uint64_t status = 0;
    uint64_t streamCount = 0;
    std::string reason;
};

struct Message
{
    Type type = Type::SETUP;
    std::variant<Setup,
                 GoAway,
                 Subscribe,
                 TrackRequest,
                 Publish,
                 Fetch,
                 NamespaceRequest,
                 Update,
                 SubscribeOk,
                 RequestOk,
                 FetchOk,
                 RequestError,
                 PublishDone,
                 TrackNamespace,
                 FullTrackName,
                 Parameters>
        body;
};

// Delta references are local to a single incoming or outgoing FETCH stream.
struct FetchHistory
{
    void record(const FetchObjectHeader& object);

    std::optional<AbsoluteLocation> location;
    std::optional<uint64_t> subgroupId;
    std::optional<uint8_t> priority;
};

// A draft-22 range marker encodes a group delta, even for a gap of one object.
constexpr bool canEncodeFetchRangeEnd(const std::optional<AbsoluteLocation>& previous, uint64_t group)
{
    return !previous || previous->group != group;
}

// A session and its transport owner use the same negotiated version.
// Partial frames and delta history belong to individual streams.
class Codec {
public:
    explicit constexpr Codec(Version version) : version_(version) {}
    constexpr Version version() const
    {
        return version_;
    }

    bool hasUnsupportedTrackProperties(const Properties& properties) const;

    size_t maxMessageSize() const;
    // Encoders return zero for invalid input or insufficient space.
    size_t encodeMessage(uint8_t* data, size_t capacity, const Message& message) const;
    // Consume one frame. On failure consumed is zero and message is unchanged.
    ErrorCode decodeMessage(const uint8_t* data, size_t size, Message& message, size_t& consumed) const;
    FillResult decodeFill(const std::string& bytes, Filters inherited, Fill& fill) const;

    size_t encodeSubgroupHeader(uint8_t* data, size_t capacity, const SubgroupHeader& header) const;
    size_t encodeObjectHeader(uint8_t* data, size_t capacity, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) const;
    size_t encodeDatagram(uint8_t* data, size_t capacity, const DatagramObjectHeader& header, const uint8_t* payload, size_t size) const;
    size_t decodeDatagram(const uint8_t* data, size_t size, DatagramObjectHeader& header) const;
    size_t encodeFetchHeader(uint8_t* data, size_t capacity, uint64_t requestId) const;
    size_t
    encodeFetchObjectHeader(uint8_t* data, size_t capacity, const FetchObjectHeader& object, const FetchHistory& previous, GroupOrder order) const;
    size_t decodeProperties(const uint8_t* data, size_t size, Properties& properties, ErrorCode& error, uint64_t* missing = nullptr) const;

private:
    friend class MessageDecoder;
    struct FrameHeader
    {
        // While the header is incomplete, required is the next read boundary.
        size_t required;
        size_t bodyOffset = 0;
        Type type = Type::SETUP;
    };
    FrameHeader readFrameHeader(const uint8_t* data, size_t size) const;

    const Version version_;
};

// One decoder per control or request stream. A callback that returns false
// stops dispatch immediately. Only a partial frame needs to be retained.
class MessageDecoder {
public:
    enum class Result { NeedInput, Stopped, ProtocolViolation };

    explicit MessageDecoder(Codec codec) : codec_(codec) {}

    bool pending() const
    {
        return !partial_.empty();
    }
    template <class OnMessage>
    Result process(const uint8_t* data, size_t size, bool fin, OnMessage&& onMessage)
    {
        if (size && !data)
            return Result::ProtocolViolation;
        while (size) {
            Message message;
            size_t wireSize = 0;
            const auto code = next(data, size, message, wireSize);
            if (code == ErrorCode::PARSE_UNDERFLOW)
                break;
            if (code != ErrorCode::NO_ERROR)
                return Result::ProtocolViolation;
            if (!onMessage(std::move(message), wireSize))
                return Result::Stopped;
        }
        return fin && !partial_.empty() ? Result::ProtocolViolation : Result::NeedInput;
    }

private:
    ErrorCode next(const uint8_t*& data, size_t& size, Message& message, size_t& wireSize);
    Codec codec_;
    std::vector<uint8_t> partial_;
};

class SubgroupDecoder {
public:
    explicit SubgroupDecoder(Codec codec) : codec_(codec) {}

    int parseSubgroupHeader(const uint8_t* buf, uint64_t bufLen, SubgroupHeader& subgroupHeader, const SubgroupOptions& options, ErrorCode& code);
    int parseSubgroupObjectHeader(const uint8_t* buf,
                                  uint64_t bufLen,
                                  SubgroupObjectHeader& objectHeader,
                                  const SubgroupOptions& options,
                                  ErrorCode& code,
                                  uint64_t* missing = nullptr);

private:
    int parseObjectStatusAndLength(const uint8_t* buf, uint64_t bufLen, SubgroupObjectHeader& objectHeader, ErrorCode& code);
    Codec codec_;
    std::optional<uint64_t> previousObjectId_;
};

class FetchDecoder {
public:
    explicit FetchDecoder(Codec codec) : codec_(codec) {}
    // Commit delta state only after receiving the entire header.
    size_t decode(const uint8_t* data, size_t size, FetchObjectHeader& object, ErrorCode& error, uint64_t* missing = nullptr);

    bool descending = false;

private:
    Codec codec_;
    FetchHistory previous_;
};
}  // namespace moq
