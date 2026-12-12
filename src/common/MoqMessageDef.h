// SPDX-License-Identifier: MIT
#ifndef MOQ_INTER_COMMON_H
#define MOQ_INTER_COMMON_H

#include "MoqCode.h"
#include "QuicUtil.h"
#include <chrono>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

enum class MoqMsgType : uint64_t {
    // Reserved
    RESERVED_SETUP_V00 = 0x01,
    RESERVED_CLIENT_SETUP_LE_V10 = 0x40,
    RESERVED_SERVER_SETUP_LE_V10 = 0x41,

    // Core control messages
    CLIENT_SETUP = 0x20,
    SERVER_SETUP = 0x21,
    GOAWAY = 0x10,
    MAX_REQUEST_ID = 0x15,
    REQUESTS_BLOCKED = 0x1A,

    // Subscribe flow
    SUBSCRIBE = 0x03,
    SUBSCRIBE_OK = 0x04,
    SUBSCRIBE_ERROR = 0x05,
    SUBSCRIBE_UPDATE = 0x02,
    UNSUBSCRIBE = 0x0A,
    PUBLISH_DONE = 0x0B,

    // Publish flow
    PUBLISH = 0x1D,
    PUBLISH_OK = 0x1E,
    PUBLISH_ERROR = 0x1F,

    // Fetch flow
    FETCH = 0x16,
    FETCH_OK = 0x18,
    FETCH_ERROR = 0x19,
    FETCH_CANCEL = 0x17,

    // Track status
    TRACK_STATUS = 0x0D,
    TRACK_STATUS_OK = 0x0E,
    TRACK_STATUS_ERROR = 0x0F,

    // Namespace publish flow
    PUBLISH_NAMESPACE = 0x06,
    PUBLISH_NAMESPACE_OK = 0x07,
    PUBLISH_NAMESPACE_ERROR = 0x08,
    PUBLISH_NAMESPACE_DONE = 0x09,
    PUBLISH_NAMESPACE_CANCEL = 0x0C,

    // Namespace subscribe flow
    SUBSCRIBE_NAMESPACE = 0x11,
    SUBSCRIBE_NAMESPACE_OK = 0x12,
    SUBSCRIBE_NAMESPACE_ERROR = 0x13,
    UNSUBSCRIBE_NAMESPACE = 0x14,

    UNKNOWN = 0xFF,
};

// BIDI v3 business stream messages. These types are carried on a dedicated
// QUIC bidirectional stream, not on the MoQ signal stream.
enum class MoqBizMsgType : uint64_t {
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

inline constexpr uint64_t kNativeMoqVersion = 22;
inline constexpr uint64_t kRelayMoqVersion = 0xff00000e;

enum class StreamType : uint64_t {
    FETCH_HEADER = 0x5,

    SUBGROUP_HEADER_MASK = 0x10,
    SUBGROUP_HEADER_SG_ZERO = 0x10,
    SUBGROUP_HEADER_SG_ZERO_EXT = 0x11,
    SUBGROUP_HEADER_SG_FIRST = 0x12,
    SUBGROUP_HEADER_SG_FIRST_EXT = 0x13,
    SUBGROUP_HEADER_SG = 0x14,
    SUBGROUP_HEADER_SG_EXT = 0x15,
    SUBGROUP_HEADER_SG_ZERO_EOG = 0x18,
    SUBGROUP_HEADER_SG_ZERO_EXT_EOG = 0x19,
    SUBGROUP_HEADER_SG_FIRST_EOG = 0x1A,
    SUBGROUP_HEADER_SG_FIRST_EXT_EOG = 0x1B,
    SUBGROUP_HEADER_SG_EOG = 0x1C,
    SUBGROUP_HEADER_SG_EXT_EOG = 0x1D,
};

enum class DatagramType : uint64_t {
    OBJECT_DATAGRAM_NO_EXT = 0x0,
    OBJECT_DATAGRAM_EXT = 0x1,
    OBJECT_DATAGRAM_NO_EXT_EOG = 0x2,
    OBJECT_DATAGRAM_EXT_EOG = 0x3,
    OBJECT_DATAGRAM_NO_EXT_ID_ZERO = 0x4,
    OBJECT_DATAGRAM_EXT_ID_ZERO = 0x5,
    OBJECT_DATAGRAM_NO_EXT_EOG_ID_ZERO = 0x6,
    OBJECT_DATAGRAM_EXT_EOG_ID_ZERO = 0x7,
    OBJECT_DATAGRAM_STATUS = 0x20,
    OBJECT_DATAGRAM_STATUS_EXT = 0x21,
    OBJECT_DATAGRAM_STATUS_ID_ZERO = 0x24,
    OBJECT_DATAGRAM_STATUS_EXT_ID_ZERO = 0x25,

    // Version 15+ datagram types without priority
    OBJECT_DATAGRAM_NO_EXT_NO_PRI = 0x8,
    OBJECT_DATAGRAM_EXT_NO_PRI = 0x9,
    OBJECT_DATAGRAM_NO_EXT_EOG_NO_PRI = 0xA,
    OBJECT_DATAGRAM_EXT_EOG_NO_PRI = 0xB,
    OBJECT_DATAGRAM_NO_EXT_ID_ZERO_NO_PRI = 0xC,
    OBJECT_DATAGRAM_EXT_ID_ZERO_NO_PRI = 0xD,
    OBJECT_DATAGRAM_NO_EXT_EOG_ID_ZERO_NO_PRI = 0xE,
    OBJECT_DATAGRAM_EXT_EOG_ID_ZERO_NO_PRI = 0xF,
    OBJECT_DATAGRAM_STATUS_NO_PRI = 0x28,
    OBJECT_DATAGRAM_STATUS_EXT_NO_PRI = 0x29,
    OBJECT_DATAGRAM_STATUS_ID_ZERO_NO_PRI = 0x2C,
    OBJECT_DATAGRAM_STATUS_EXT_ID_ZERO_NO_PRI = 0x2D,
};

constexpr uint8_t DG_HAS_EXTENSIONS = 0x1;
constexpr uint8_t DG_HAS_END_OF_GROUP = 0x2;
constexpr uint8_t DG_OBJECT_ID_ZERO = 0x4;
constexpr uint8_t DG_PRIORITY_NOT_PRESENT = 0x8;
constexpr uint8_t DG_IS_STATUS = 0x20;

// BIDI v3 capability negotiation. The parameter key is even, so the existing
// Setup parameter codec carries its value as a QUIC varint.
constexpr uint64_t PARAM_KEY_BIDI_CHANNEL = 0xB0;
constexpr uint64_t BIDI_CHANNEL_VERSION = 3;
constexpr size_t BIDI_MAX_IDENTITY_LENGTH = 128;
constexpr size_t BIDI_MAX_DATA_LENGTH = 10 * 1024 * 1024;
// Two length-prefixed identities use at most an eight-byte QUIC varint each.
constexpr size_t BIDI_MAX_DATA_PAYLOAD_LENGTH = BIDI_MAX_DATA_LENGTH + 2 * (8 + BIDI_MAX_IDENTITY_LENGTH);

constexpr uint64_t PARAM_KEY_AUTH_TOKEN = 0x03;

enum class ParseResult {
    CONTINUE,
    BLOCKED,
    ERROR_TERMINATE,
};

struct TrackNamespace
{
    std::vector<std::string> trackNamespace;

    TrackNamespace() = default;
    explicit TrackNamespace(std::vector<std::string> tns)
    {
        trackNamespace = std::move(tns);
    }

    bool operator==(const TrackNamespace& other) const
    {
        return trackNamespace == other.trackNamespace;
    }
    bool operator<(const TrackNamespace& other) const
    {
        return trackNamespace < other.trackNamespace;
    }
    const std::string& operator[](size_t i) const
    {
        return trackNamespace[i];
    }

    std::string describe() const
    {
        std::string result;
        if (trackNamespace.empty()) {
            return result;
        }

        // Iterate through all elements except the last one
        for (size_t i = 0; i < trackNamespace.size() - 1; ++i) {
            result += trackNamespace[i];
            result += '/';
        }

        // Add the last element without a trailing slash
        result += trackNamespace.back();
        return result;
    }
    bool empty() const
    {
        return trackNamespace.empty() || (trackNamespace.size() == 1 && trackNamespace[0].empty());
    }
    size_t size() const
    {
        return trackNamespace.size();
    }
    void append(std::string token)
    {
        trackNamespace.emplace_back(std::move(token));
    }
    bool startsWith(const TrackNamespace& other) const
    {
        if (other.trackNamespace.size() > trackNamespace.size()) {
            return false;
        }
        for (size_t i = 0; i < other.trackNamespace.size(); ++i) {
            if (other.trackNamespace[i] != trackNamespace[i]) {
                return false;
            }
        }
        return true;
    }
    void trimEnd()
    {
        trackNamespace.pop_back();
    }

    struct hash
    {
        size_t operator()(const TrackNamespace& tn) const
        {
            const auto& vec = tn.trackNamespace;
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

struct MoqBizMessage
{
    MoqBizMsgType type = MoqBizMsgType::UNKNOWN;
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

enum class LocationType : uint8_t {
    NextGroupStart = 1,
    LargestObject = 2,
    AbsoluteStart = 3,
    AbsoluteRange = 4,
    LargestGroup = 250,
};

struct AuthToken
{
    uint64_t tokenType;
    std::string tokenValue;
    std::optional<uint64_t> alias;
    // Alias semantics: Register caches the token and uses an alias; DontRegister does not cache it.
    static constexpr uint64_t Register = 1;
    static constexpr std::optional<uint64_t> DontRegister = std::nullopt;
};

struct SubscriptionFilter
{
    LocationType filterType{LocationType::AbsoluteStart};
    std::optional<AbsoluteLocation> location;
    std::optional<uint64_t> endGroup;

    SubscriptionFilter() = default;
    SubscriptionFilter(LocationType ft, std::optional<AbsoluteLocation> loc, std::optional<uint64_t> eg)
        : filterType(ft), location(loc), endGroup(std::move(eg))
    {
    }
};

struct Parameter
{
    uint64_t key = 0;
    std::string asString;
    uint64_t asUint64 = 0;
    AuthToken asAuthToken;
    SubscriptionFilter asSubscriptionFilter;
    std::optional<AbsoluteLocation> largestObject;

    // String parameter
    Parameter(uint64_t keyIn, const std::string& str) : key(keyIn), asString(str), asUint64(0), asAuthToken(), asSubscriptionFilter(), largestObject()
    {
    }

    // uint64_t parameter
    Parameter(uint64_t keyIn, uint64_t uint64) : key(keyIn), asString(), asUint64(uint64), asAuthToken(), asSubscriptionFilter(), largestObject() {}

    // AuthToken parameter
    Parameter(uint64_t keyIn, const AuthToken& token)
        : key(keyIn), asString(), asUint64(0), asAuthToken(token), asSubscriptionFilter(), largestObject()
    {
    }

    // SubscriptionFilter parameter
    Parameter(uint64_t keyIn, const SubscriptionFilter& filter)
        : key(keyIn), asString(), asUint64(0), asAuthToken(), asSubscriptionFilter(filter), largestObject()
    {
    }

    // LargestObject parameter (folly::Optional<AbsoluteLocation>)
    Parameter(uint64_t keyIn, const std::optional<AbsoluteLocation>& loc)
        : key(keyIn), asString(), asUint64(0), asAuthToken(), asSubscriptionFilter(), largestObject(loc)
    {
    }

    // Default constructor
    Parameter() = default;

    size_t byteSize() const
    {
        size_t size = 0;
        size += QuicUtil::getVarintLen(key);
        if (key & 0x1) {
            size += QuicUtil::getVarintLen(asString.size());
            size += asString.size();
        }
        else {
            size += QuicUtil::getVarintLen(asUint64);
        }
        return size;
    }
};

class Parameters {
public:
    using const_iterator = std::vector<Parameter>::const_iterator;

    Parameters() = default;

    /* implicit */ Parameters(std::initializer_list<Parameter> params) : params_(params) {}

    const Parameter& getParam(size_t position) const
    {
        return params_.at(position);
    }

    const Parameter& at(size_t position) const
    {
        return params_.at(position);
    }

    void insertParam(Parameter&& param)
    {
        params_.emplace_back(std::move(param));
    }

    void insertParam(const Parameter& param)
    {
        params_.emplace_back(param);
    }

    void insertParam(size_t position, Parameter&& param)
    {
        // CHECK_LE(position, params_.size());
        params_.insert(params_.begin() + position, std::move(param));
    }

    void eraseParam(size_t position)
    {
        // CHECK_LT(position, params_.size());
        params_.erase(params_.begin() + position);
    }

    void modifyString(size_t position, const std::string& newValue)
    {
        params_.at(position).asString = newValue;
    }

    //   void eraseAllParamsOfType(TrackRequestParamKey key) {
    //     const auto targetKey = static_cast<uint64_t>(key);
    //     params_.erase(
    //         std::remove_if(
    //             params_.begin(),
    //             params_.end(),
    //             [targetKey](const Parameter& param) {
    //               return param.key == targetKey;
    //             }),
    //         params_.end());
    //   }

    void modifyParam(size_t position, const std::string& newString, uint64_t newInt64, AuthToken newAuthToken)
    {
        params_.at(position).asString = newString;
        params_.at(position).asUint64 = newInt64;
        params_.at(position).asAuthToken = std::move(newAuthToken);
    }

    const_iterator begin() const
    {
        return params_.begin();
    }

    const_iterator end() const
    {
        return params_.end();
    }

    size_t size() const
    {
        return params_.size();
    }

    size_t byteSize() const
    {
        size_t size = 0;
        size += QuicUtil::getVarintLen(params_.size());
        for (const auto& parameter : params_) {
            size += parameter.byteSize();
        }
        return size;
    }

    bool empty() const
    {
        return params_.empty();
    }

private:
    std::vector<Parameter> params_;
};

inline bool isValidGroupOrder(uint8_t value)
{
    return value <= 2;  // The maximum valid value is 0x2.
}
enum class GroupOrder : uint8_t { Default = 0x0, OldestFirst = 0x1, NewestFirst = 0x2 };

struct ClientSetup
{
    std::vector<uint64_t> supportedVersions;
    Parameters params;
};

struct ServerSetup
{
    uint64_t selectedVersion = 0;
    Parameters params;
};

struct Publish
{
    uint64_t requestId{0};
    FullTrackName fullTrackName;
    TrackAlias trackAlias{0};
    GroupOrder groupOrder{GroupOrder::Default};
    std::optional<AbsoluteLocation> largest;
    bool forward{true};
    Parameters params;
    std::string tiid;
};

struct PublishOk
{
    uint64_t requestId;
    bool forward;
    uint8_t subscriberPriority;
    GroupOrder groupOrder;
    LocationType locType;
    std::optional<AbsoluteLocation> start;
    std::optional<uint64_t> endGroup;
    Parameters params;
};

struct PublishDone
{
    uint64_t requestId;
    PublishDoneStatusCode statusCode;
    uint64_t streamCount{0};
    std::string reasonPhrase;

    // Nonstandard; used only to pass parameters to the Relay.
    std::optional<FullTrackName> fullTrackName;
};

struct Subscribe
{
    uint64_t requestId{0};
    FullTrackName fullTrackName;
    uint8_t priority{128};
    GroupOrder groupOrder;
    bool forward{true};  // Only used in draft-12 and above
    LocationType locType;
    std::optional<AbsoluteLocation> start;
    uint64_t endGroup;
    Parameters params;
    std::string tiid;
    std::string subiid;
};

struct SubscribeOk
{
    uint64_t requestId;
    TrackAlias trackAlias;
    std::chrono::milliseconds expires;
    GroupOrder groupOrder;
    std::optional<AbsoluteLocation> largest;
    Parameters params;
};

struct UnSubscribe
{
    uint64_t requestId;
};

enum class FetchType : uint64_t {
    Standalone = 0x1,
    RelativeJoining = 0x2,
    AbsoluteJoining = 0x3,
};

struct FetchStandalone
{
    FullTrackName fullTrackName;
    AbsoluteLocation startLocation;
    AbsoluteLocation endLocation;
};

struct FetchJoining
{
    uint64_t joiningRequestId{0};
    uint64_t joiningStart{0};
};

struct Fetch
{
    uint64_t requestId{0};
    uint8_t subscriberPriority{128};
    GroupOrder groupOrder{GroupOrder::Default};
    FetchType fetchType{FetchType::Standalone};
    std::optional<FetchStandalone> standalone;
    std::optional<FetchJoining> joining;
    Parameters params;
};

struct FetchOk
{
    uint64_t requestId{0};
    GroupOrder groupOrder{GroupOrder::OldestFirst};
    bool endOfTrack{false};
    AbsoluteLocation endLocation;
    Parameters params;
};

struct FetchCancel
{
    uint64_t requestId{0};
};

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
    bool hasExtensions{false};
    SubgroupIDFormat subgroupIdFormat{SubgroupIDFormat::Present};
    bool hasEndOfGroup{false};
    bool priorityPresent{true};
};

struct Extension
{
    // Even type => holds value in intValue
    // Odd type => holds value in arrayValue
    uint64_t type;
    uint64_t intValue;
    std::vector<uint8_t> arrayValue;
};

class Extensions {
public:
    std::vector<Extension> mutableExtensions_;
    std::vector<Extension> immutableExtensions_;
    bool empty() const
    {
        return mutableExtensions_.empty() && immutableExtensions_.empty();
    }
};

// struct ObjectHeader
// {
//     ObjectHeader() = default;
//     uint64_t group;
//     uint64_t subgroup{0};  // meaningless for Datagram
//     uint64_t id;
//     std::optional<uint8_t> priority{128};
//     ObjectStatus status{ObjectStatus::NORMAL};
//     Extensions extensions;
//     std::optional<uint64_t> length{std::nullopt};
// };

// struct SubgroupHeader
// {
//     TrackAlias trackAlias;
//     ObjectHeader objectHeader;
// };

struct SubgroupObjectHeader
{
    uint64_t objectIdDelta;
    uint64_t objectId;
    std::optional<uint64_t> extentionLength;
    Extensions extensions;
    uint64_t payloadLength;
    uint64_t left;
    std::optional<ObjectStatus> objectStatus;
    // Relay-only; not serialized on the wire.
    std::string logString() const
    {
        std::stringstream ss;
        ss << "objectId:" << objectId;
        if (extentionLength.has_value())
            ss << ",extentionLength:" << extentionLength.value();
        ss << ",Extensions size:" << extensions.mutableExtensions_.size() + extensions.immutableExtensions_.size();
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
    uint64_t subGroupId;  // Already known to be a subgroup.
    std::optional<uint64_t> priority;
    std::string logString() const
    {
        std::stringstream ss;
        ss << "alias:" << trackAlias.value << ",groupId:" << groupId << ",subGroupId:" << subGroupId;
        return ss.str();
    }
};

struct DatagramObjectHeader
{
    TrackAlias trackAlias;
    uint64_t groupId;
    uint64_t objectId;
    std::optional<uint64_t> priority{128};
    Extensions extensions;
    ObjectStatus objectStatus{ObjectStatus::NORMAL};
    std::optional<uint64_t> length = 0;
    std::string logString() const
    {
        std::stringstream ss;
        ss << "alias:" << trackAlias.value << ",groupId:" << groupId << ",objectId:" << objectId;
        return ss.str();
    }
};

struct FetchObjectHeader
{
    uint64_t groupId{0};
    uint64_t subGroupId{0};
    uint64_t objectId{0};
    uint8_t priority{128};
    Extensions extensions;
    uint64_t payloadLength{0};
    uint64_t left{0};
    std::optional<ObjectStatus> objectStatus;
};

struct SubscribeRange
{
    AbsoluteLocation start;
    AbsoluteLocation end;
};

struct PublishNamespace
{
    uint64_t requestId;
    TrackNamespace trackNamespace;
    Parameters params;
};

struct PublishNamespaceDone
{
    TrackNamespace trackNamespace;
};

struct PublishNamespaceCancel
{
    TrackNamespace trackNamespace;
    RequestErrorCode errorCode;
    std::string reasonPhrase;
};

struct SubscribeNamespace
{
    uint64_t requestId;
    TrackNamespace trackNamespacePrefix;
    Parameters params;
};

struct UnSubscribeNamespace
{
    // Keeping both to maintain compatibility between v15 and v15-
    std::optional<uint64_t> requestId;
    std::optional<TrackNamespace> trackNamespacePrefix;
};

struct SubscribeUpdate
{
    uint64_t requestId{0};
    uint64_t subscriptionRequestId{0};
    std::optional<AbsoluteLocation> start;
    std::optional<uint64_t> endGroup;
    uint8_t priority{128};
    std::optional<bool> forward;
    Parameters params;
};

struct RequestOk
{
    uint64_t requestId;
};

using SubscribeNamespaceOk = RequestOk;
using PublishNamespaceOk = RequestOk;

struct MaxRequestId
{
    uint64_t requestId{0};
};

struct RequestsBlocked
{
    uint64_t maxRequestId{0};
};

struct RequestError
{
    uint64_t requestId;
    RequestErrorCode errorCode;
    std::string reasonPhrase;
};

using SubscribeError = RequestError;
using PublishError = RequestError;
using SubscribeNamespaceError = RequestError;
using PublishNamespaceError = RequestError;
struct GoAway
{
    std::string newSessionUri;  // Empty in the current implementation.
};

#endif
