// SPDX-License-Identifier: MIT
#ifndef MOQ_INTER_COMMON_H
#define MOQ_INTER_COMMON_H

#include "protocol/MoqCode.h"
#include <chrono>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

// BIDI v3 business stream messages. These types are carried on a dedicated
// QUIC bidirectional stream, not on the MoQ signal stream.
enum class BizMsgType : uint64_t {
    OPEN = 0x60,
    OPEN_OK = 0x61,
    OPEN_ERROR = 0x62,
    DATA = 0x63,
    CLOSE = 0x64,
    CLOSE_OK = 0x65,
    UNKNOWN = 0xFF,
};

enum class BidiErrorCode : uint64_t {
    NO_ERROR = 0,
    UNSUPPORTED_VERSION = 1,
    INVALID_OPEN = 2,
    ALREADY_EXISTS = 3,
    RESOURCE_LIMIT = 4,
    PROTOCOL_VIOLATION = 5,
    INTERNAL = 6,
};

enum class StreamType : uint64_t {
    FETCH_HEADER = 0x5,

    SUBGROUP_HEADER_MASK = 0x10,
    SUBGROUP_HEADER_SG_ZERO = 0x10,
    SUBGROUP_HEADER_SG_FIRST = 0x12,
    SUBGROUP_HEADER_SG = 0x14,
    SUBGROUP_HEADER_SG_ZERO_EOG = 0x18,
    SUBGROUP_HEADER_SG_FIRST_EOG = 0x1A,
    SUBGROUP_HEADER_SG_EOG = 0x1C,
};

// BIDI v3 capability negotiated as a vi64 SETUP option.
constexpr uint64_t PARAM_KEY_BIDI_CHANNEL = 0xB0;
constexpr uint64_t BIDI_CHANNEL_VERSION = 3;
constexpr size_t BIDI_MAX_IDENTITY_LENGTH = 128;
constexpr size_t BIDI_MAX_DATA_LENGTH = 10 * 1024 * 1024;
// Two length-prefixed identities use at most an eight-byte QUIC varint each.
constexpr size_t BIDI_MAX_DATA_PAYLOAD_LENGTH = BIDI_MAX_DATA_LENGTH + 2 * (8 + BIDI_MAX_IDENTITY_LENGTH);

constexpr uint64_t PARAM_KEY_AUTH_TOKEN = 0x03;

struct TrackNamespace
{
    std::vector<std::string> segments;

    TrackNamespace() = default;
    explicit TrackNamespace(std::vector<std::string> tns)
    {
        segments = std::move(tns);
    }

    bool operator==(const TrackNamespace& other) const
    {
        return segments == other.segments;
    }
    bool operator<(const TrackNamespace& other) const
    {
        return segments < other.segments;
    }
    const std::string& operator[](size_t i) const
    {
        return segments[i];
    }

    std::string describe() const
    {
        std::string result;
        if (segments.empty()) {
            return result;
        }

        // Iterate through all elements except the last one
        for (size_t i = 0; i < segments.size() - 1; ++i) {
            result += segments[i];
            result += '/';
        }

        // Add the last element without a trailing slash
        result += segments.back();
        return result;
    }
    bool empty() const
    {
        return segments.empty() || (segments.size() == 1 && segments[0].empty());
    }
    size_t size() const
    {
        return segments.size();
    }
    void append(std::string token)
    {
        segments.emplace_back(std::move(token));
    }
    bool startsWith(const TrackNamespace& other) const
    {
        if (other.segments.size() > segments.size()) {
            return false;
        }
        for (size_t i = 0; i < other.segments.size(); ++i) {
            if (other.segments[i] != segments[i]) {
                return false;
            }
        }
        return true;
    }
    void trimEnd()
    {
        segments.pop_back();
    }

    struct hash
    {
        size_t operator()(const TrackNamespace& tn) const
        {
            const auto& vec = tn.segments;
            if (vec.empty()) {
                return 0;
            }

            size_t seed = 0;
            std::hash<std::string> hasher;

            for (const auto& str : vec) {
                seed ^= hasher(str) + 0x9e3779b9 + (seed << 6) + (seed >> 2);
            }
            return seed;
        }
    };
};

struct TrackAlias
{
    /* implicit */ TrackAlias(uint64_t v) : value(v) {}
    TrackAlias() = default;
    uint64_t value{0};
    bool operator==(const TrackAlias& a) const
    {
        return value == a.value;
    }
    bool operator!=(const TrackAlias& a) const
    {
        return !(*this == a);
    }
    struct hash
    {
        size_t operator()(const TrackAlias& a) const
        {
            return std::hash<uint64_t>{}(a.value);
        }
    };
};

struct FullTrackName
{
    TrackNamespace trackNamespace;
    std::string trackName;
    bool operator==(const FullTrackName& other) const
    {
        return trackNamespace == other.trackNamespace && trackName == other.trackName;
    }
    bool operator!=(const FullTrackName& other) const
    {
        return !(*this == other);
    }
    bool operator<(const FullTrackName& other) const
    {
        return trackNamespace < other.trackNamespace || (trackNamespace == other.trackNamespace && trackName < other.trackName);
    }
    std::string describe() const
    {
        if (trackNamespace.empty()) {
            return trackName;
        }
        return trackNamespace.describe() + '/' + trackName;
    }
    struct hash
    {
        size_t operator()(const FullTrackName& ftn) const
        {
            // Use the same hash-combining strategy as before.
            size_t seed = 0;

            // Hash the first field: trackNamespace.
            auto nsHash = TrackNamespace::hash{}(ftn.trackNamespace);
            seed ^= nsHash + 0x9e3779b9 + (seed << 6) + (seed >> 2);

            // Hash the second field: trackName.
            auto tnHash = std::hash<std::string>{}(ftn.trackName);
            seed ^= tnHash + 0x9e3779b9 + (seed << 6) + (seed >> 2);

            return seed;
        }
    };
};

struct BizMessage
{
    BizMsgType type = BizMsgType::UNKNOWN;
    uint64_t version = 0;
    FullTrackName fullTrackName;
    std::string from;
    std::string to;
    std::shared_ptr<uint8_t[]> payload;
    size_t payloadLength = 0;
    BidiErrorCode errorCode = BidiErrorCode::NO_ERROR;
    uint64_t finalMessageCount = 0;
    std::string reason;
};

struct AbsoluteLocation
{
    uint64_t group{0};
    uint64_t object{0};

    AbsoluteLocation() = default;
    constexpr AbsoluteLocation(uint64_t g, uint64_t o) : group(g), object(o) {}

    bool operator==(const AbsoluteLocation& other) const
    {
        return group == other.group && object == other.object;
    }

    bool operator!=(const AbsoluteLocation& other) const
    {
        return !(*this == other);
    }

    bool operator<(const AbsoluteLocation& other) const
    {
        if (group < other.group) {
            return true;
        }
        else if (group == other.group) {
            return object < other.object;
        }
        return false;
    }

    bool operator<=(const AbsoluteLocation& other) const
    {
        return *this < other || *this == other;
    }

    bool operator>(const AbsoluteLocation& other) const
    {
        return !(*this <= other);
    }

    bool operator>=(const AbsoluteLocation& other) const
    {
        return !(*this < other);
    }

    friend std::ostream& operator<<(std::ostream& os, const AbsoluteLocation& loc)
    {
        os << loc.describe();
        return os;
    }

    std::string describe() const
    {
        return "{" + std::to_string(group) + "," + std::to_string(object) + "}";
    }
};

enum class GroupOrder : uint8_t { Default = 0x0, OldestFirst = 0x1, NewestFirst = 0x2 };

namespace moq {
enum class Version : uint8_t { Draft22 = 22 };

// On the wire, each list starts its own delta sequence. Keep absolute types
// and own all bytes so that decoded messages can cross the Transport queue.
struct KeyValue
{
    uint64_t type;
    std::variant<uint64_t, std::string> value;
};
struct LocationFilter
{
    enum class Kind : uint64_t { None, RelativeStart, AbsoluteStart, GroupEnd, AbsoluteRange, NextObject };
    Kind kind = Kind::None;
    AbsoluteLocation start;
    AbsoluteLocation end;

    bool validRange() const
    {
        return kind != Kind::AbsoluteRange || start <= end;
    }

    void resolveRelativeStart(const std::optional<AbsoluteLocation>& largest)
    {
        if (kind != Kind::RelativeStart)
            return;
        const auto count = start.group;
        uint64_t group = 0;
        if (largest) {
            if (!count)
                group = largest->group == UINT64_MAX ? UINT64_MAX : largest->group + 1;
            else if (largest->group >= count - 1)
                group = largest->group - (count - 1);
        }
        start = {group, 0};
        kind = Kind::AbsoluteStart;
    }
};

struct RangeFilters;
using Filters = std::shared_ptr<const RangeFilters>;
constexpr uint64_t kDefaultPublisherPriority = 0x0e;
constexpr uint64_t kDynamicGroups = 0x30;
using Properties = std::vector<KeyValue>;
struct DeliveryTimeouts
{
    std::optional<uint64_t> object;
    std::optional<uint64_t> subgroup;
    void read(const Properties& properties)
    {
        for (const auto& p : properties) {
            if (p.type == 2)
                object = std::get<uint64_t>(p.value);
            else if (p.type == 6)
                subgroup = std::get<uint64_t>(p.value);
        }
    }
    static uint64_t shorter(uint64_t a, uint64_t b)
    {
        return !a || (b && b < a) ? b : a;
    }
};
using Clock = std::chrono::steady_clock;
inline Clock::time_point deadline(Clock::time_point received, uint64_t ms)
{
    if (!ms || received == Clock::time_point{} ||
        ms >= static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::time_point::max() - received).count()))
        return Clock::time_point::max();
    return received + std::chrono::milliseconds(ms);
}
struct Fill
{
    std::optional<LocationFilter> location;
    std::optional<uint8_t> priority;
    std::optional<GroupOrder> order;
    std::optional<uint64_t> timeout;
    Filters filters;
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

struct Parameter
{
    ParameterType type;
    std::variant<uint64_t, std::string, AbsoluteLocation, LocationFilter, TrackNamespace> value;
};
using Parameters = std::vector<Parameter>;

struct Subscribe
{
    uint64_t requestId = 0;
    FullTrackName fullTrackName;
    uint8_t priority = 128;
    GroupOrder groupOrder = GroupOrder::Default;
    bool forward = true;
    bool includeProperties = true;
    uint64_t rendezvousTimeoutMs = 0;
    std::optional<uint64_t> newGroup;
    DeliveryTimeouts timeouts;
    // A repeated location filter is a request error, so preserve it until admission.
    std::vector<LocationFilter> locationFilters;
    std::optional<std::string> fillParameters;
    // Repeated authorization tokens and range filters are evaluated per request.
    Parameters parameters;
};

struct SubscribeOk
{
    TrackAlias trackAlias{0};
    std::optional<AbsoluteLocation> largest;
    Properties properties;
    std::optional<uint64_t> expires;
};

struct Publish
{
    uint64_t requestId = 0;
    FullTrackName fullTrackName;
    TrackAlias trackAlias{0};
    uint8_t priority = 128;
    GroupOrder groupOrder = GroupOrder::Default;
    bool forward = true;
    std::optional<uint64_t> expires;
    std::optional<AbsoluteLocation> largest;
    std::optional<LocationFilter> filter;
    DeliveryTimeouts timeouts;
    Parameters parameters;
    Properties properties;
};

// The request stream identifies which request a REQUEST_OK acknowledges.
struct RequestOk
{
    std::optional<uint64_t> expires;
    std::optional<AbsoluteLocation> largest;
    Properties properties;
};
using PublishOk = RequestOk;

struct Fetch
{
    uint64_t requestId = 0;
    FullTrackName fullTrackName;
    uint8_t priority = 128;
    GroupOrder groupOrder = GroupOrder::Default;
    bool includeProperties = true;
    std::optional<uint64_t> fillTimeout;
    std::vector<LocationFilter> locationFilters;
    Parameters parameters;
};

struct FetchOk
{
    uint8_t endOfTrack = 0;
    AbsoluteLocation endLocation;
    Properties properties;
};
}  // namespace moq

enum class ObjectStatus : uint64_t {
    NORMAL = 0,
    OBJECT_NOT_EXIST = 1,
    GROUP_NOT_EXIST = 2,
    END_OF_GROUP = 3,
    END_OF_TRACK = 4,
};

enum class SubgroupIDFormat : uint8_t { Present, Zero, FirstObject };
struct SubgroupOptions
{
    bool hasProperties{false};
    SubgroupIDFormat subgroupIdFormat{SubgroupIDFormat::Present};
    bool hasEndOfGroup{false};
    bool priorityPresent{true};
};

struct SubgroupObjectHeader
{
    uint64_t objectIdDelta;
    uint64_t objectId;
    uint64_t payloadLength;
    uint64_t payloadLeft;
    std::optional<ObjectStatus> objectStatus;
    moq::Properties properties;
    std::string logString() const
    {
        std::stringstream ss;
        ss << "objectId:" << objectId;
        ss << ",properties:" << properties.size();
        ss << ",payloadLength:" << payloadLength;
        if (objectStatus.has_value()) {
            ss << ",objectStatus:" << (uint64_t)objectStatus.value();
        }
        return ss.str();
    }
};

struct SubgroupHeader
{
    uint64_t type;
    TrackAlias trackAlias;
    uint64_t groupId;
    uint64_t subgroupId;  // Already known to be a subgroup.
    std::optional<uint64_t> priority;
    moq::DeliveryTimeouts firstObject;
    moq::Clock::time_point receivedAt{};
    moq::Clock::time_point deadline = moq::Clock::time_point::max();
    std::string logString() const
    {
        std::stringstream ss;
        ss << "alias:" << trackAlias.value << ",groupId:" << groupId << ",subgroupId:" << subgroupId;
        return ss.str();
    }
};

struct DatagramObjectHeader
{
    TrackAlias trackAlias;
    uint64_t groupId;
    uint64_t objectId;
    std::optional<uint64_t> priority{128};
    ObjectStatus objectStatus{ObjectStatus::NORMAL};
    std::optional<uint64_t> length = 0;
    moq::Properties properties;
    bool endOfGroup = false;
    moq::Clock::time_point receivedAt{};
    moq::Clock::time_point deadline = moq::Clock::time_point::max();
    std::string logString() const
    {
        std::stringstream ss;
        ss << "alias:" << trackAlias.value << ",groupId:" << groupId << ",objectId:" << objectId;
        return ss.str();
    }
};

struct FetchObjectHeader
{
    enum class Type { Subgroup, Datagram, EndOfNonExistentRange, EndOfUnknownRange, EndOfTimedOutRange };

    bool isRangeEnd() const
    {
        return type != Type::Subgroup && type != Type::Datagram;
    }

    Type type = Type::Subgroup;
    uint64_t groupId{0};
    uint64_t subgroupId{0};
    uint64_t objectId{0};
    uint8_t priority{128};
    uint64_t payloadLength{0};
    uint64_t payloadLeft{0};
    moq::Properties properties;
};

#endif
