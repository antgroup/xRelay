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

enum class ParameterType : uint64_t {
    OBJECT_DELIVERY_TIMEOUT = 0x02,
    AUTHORIZATION_TOKEN = 0x03,
    RENDEZVOUS_TIMEOUT = 0x04,
    SUBGROUP_DELIVERY_TIMEOUT = 0x06,
    EXPIRES = 0x08,
    LARGEST_OBJECT = 0x09,
    FILL_TIMEOUT = 0x0a,
    FORWARD = 0x10,
    SUBSCRIBER_PRIORITY = 0x20,
    LOCATION_FILTER = 0x21,
    GROUP_ORDER = 0x22,
    FILL_PARAMETERS = 0x23,
    SUBGROUP_FILTER = 0x25,
    OBJECTID_FILTER = 0x26,
    PRIORITY_FILTER = 0x27,
    OBJECT_PROPERTY_FILTER = 0x28,
    TRACK_PROPERTY_FILTER = 0x29,
    NEW_GROUP_REQUEST = 0x32,
    TRACK_NAMESPACE_PREFIX = 0x34,
    INCLUDE_PROPERTIES = 0x35,
};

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

struct Parameter
{
    ParameterType type;
    std::variant<uint64_t, std::string, AbsoluteLocation, LocationFilter, TrackNamespace> value;
};
using Parameters = std::vector<Parameter>;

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
FillResult decodeFill(const std::string& bytes, Filters inherited, Fill& fill);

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
struct Publish : TrackRequest
{
    TrackAlias alias;
    Properties properties;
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
struct SubscribeOk
{
    TrackAlias alias;
    Parameters parameters;
    Properties properties;
};
struct RequestOk
{
    Parameters parameters;
    Properties properties;
};
struct FetchOk
{
    uint8_t endOfTrack = 0;
    AbsoluteLocation end;
    Properties properties;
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
                 TrackRequest,
                 Publish,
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

size_t decodeProperties(const uint8_t* data, size_t size, Properties& properties, ErrorCode& error);

// Return the number of bytes written, or zero for invalid input or insufficient space.
size_t encodeMessage(uint8_t* data, size_t capacity, const Message& message);

// Consume exactly one frame. Incomplete input returns PARSE_UNDERFLOW.
// On failure consumed is zero and message is unchanged.
ErrorCode decodeMessage(const uint8_t* data, size_t size, Message& message, size_t& consumed);
// One decoder per control or request stream. A callback that returns false
// stops dispatch immediately. Only a partial frame needs to be retained.
class MessageDecoder {
public:
    enum class Result { NeedInput, Stopped, ProtocolViolation };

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
    std::vector<uint8_t> partial_;
};

size_t encodeSubgroupHeader(uint8_t* data, size_t capacity, const SubgroupHeader& header);
size_t encodeObjectHeader(uint8_t* data, size_t capacity, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object);
class SubgroupDecoder {
public:
    int parseSubgroupHeader(const uint8_t* buf, uint64_t bufLen, SubgroupHeader& subgroupHeader, const SubgroupOptions& options, ErrorCode& code);
    int parseSubgroupObjectHeader(const uint8_t* buf,
                                  uint64_t bufLen,
                                  SubgroupObjectHeader& objectHeader,
                                  const SubgroupOptions& options,
                                  ErrorCode& code);

private:
    int parseObjectStatusAndLength(const uint8_t* buf, uint64_t bufLen, SubgroupObjectHeader& objectHeader, ErrorCode& code);
    std::optional<uint64_t> previousObjectId_;
};

size_t encodeDatagram(uint8_t* data, size_t capacity, const DatagramObjectHeader& header, const uint8_t* payload, size_t size);
size_t decodeDatagram(const uint8_t* data, size_t size, DatagramObjectHeader& header);

struct FetchDecoder
{
    // Commit delta state only after receiving the entire header.
    bool descending = false;
    bool haveLocation = false;
    bool havePriority = false;
    bool haveSubgroup = false;
    size_t decode(const uint8_t* data, size_t size, FetchObjectHeader& previous, ErrorCode& error);
};
bool rebaseFetchHeader(FetchObjectHeader& object, const std::optional<AbsoluteLocation>& previous, bool descending);
}  // namespace moq
