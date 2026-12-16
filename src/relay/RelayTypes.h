// SPDX-License-Identifier: MIT
#pragma once

#include "protocol/MoqTypes.h"
#include "util/Logger.h"
#include <CJsonObject.hpp>

enum class RequestErrorCode : uint32_t {
    // Shared error codes (same semantic meaning across request types)
    INTERNAL_ERROR = 0,
    UNAUTHORIZED = 1,
    TIMEOUT = 2,
    NOT_SUPPORTED = 3,
    TRACK_NOT_EXIST = 4,
    INVALID_RANGE = 5,

    // Fetch-specific codes
    NO_OBJECTS = 6,

    // SubscribeAnnounces-specific codes
    NAMESPACE_PREFIX_UNKNOWN = 7,  // Same value as TRACK_NOT_EXIST

    // Announce-specific codes
    UNINTERESTED = 8,  // Same value as TRACK_NOT_EXIST

    NO_ERROR = 9,
    UNSUPPORTED_EXTENSION = 0x33,
    RELAY_MIGRATING = 10,  // Relay migration is in progress; reject new requests.
    CONN_NOT_EXIST = 11,
    TOO_MANY_REQUESTS = 12,  // Relay is overloaded; reject new requests.
    // Special values
    CANCELLED = std::numeric_limits<uint32_t>::max(),
};

struct Publish
{
    uint64_t requestId{0};
    FullTrackName fullTrackName;
    TrackAlias trackAlias{0};
    GroupOrder groupOrder{GroupOrder::Default};
    std::optional<AbsoluteLocation> largest;
    bool forward{true};
    RelayParameters params;
    std::string tiid;
    moq::Properties properties;
    moq::Filters filters;
    moq::DeliveryTimeouts timeouts;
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
    bool forward{true};
    LocationType locType;
    std::optional<AbsoluteLocation> start;
    uint64_t endGroup;
    RelayParameters params;
    std::string tiid;
    std::string subiid;
    moq::LocationFilter filter;
    moq::Filters filters;
    uint64_t rendezvousTimeoutMs = 0;
    std::optional<uint64_t> newGroup;
    std::optional<moq::Fill> fill;
    moq::DeliveryTimeouts timeouts;
};

struct SubscribeOk
{
    uint64_t requestId;
    TrackAlias trackAlias;
    std::chrono::milliseconds expires;
    GroupOrder groupOrder;
    std::optional<AbsoluteLocation> largest;
    RelayParameters params;
    moq::Properties properties;
};

struct UnSubscribe
{
    uint64_t requestId;
};

struct FetchRange
{
    FullTrackName fullTrackName;
    AbsoluteLocation startLocation;
    AbsoluteLocation endLocation;
    std::optional<moq::LocationFilter> filter;
    moq::Filters filters;
    std::optional<uint64_t> fillSubscription;
    std::optional<uint64_t> timeout;
};

struct Fetch
{
    uint64_t requestId{0};
    uint8_t subscriberPriority{128};
    GroupOrder groupOrder{GroupOrder::Default};
    FetchRange range;
};

struct FetchOk
{
    uint64_t requestId{0};
    GroupOrder groupOrder{GroupOrder::OldestFirst};
    bool endOfTrack{false};
    AbsoluteLocation endLocation;
    moq::Properties properties;
};

struct FetchCancel
{
    uint64_t requestId{0};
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
    RelayParameters params;
};

struct PublishNamespaceDone
{
    TrackNamespace trackNamespace;
};

struct SubscribeNamespace
{
    uint64_t requestId;
    TrackNamespace trackNamespacePrefix;
    RelayParameters params;
    bool discoveryOnly = false;
    bool forward = true;
    moq::Filters filters;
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
    moq::Filters filters;
    bool changeFilters = false;
    std::optional<uint8_t> subscriberPriority;
    std::optional<moq::LocationFilter> filter;
    std::optional<uint64_t> newGroup;
    std::optional<moq::Fill> fill;
    moq::DeliveryTimeouts timeouts;
};

struct RequestOk
{
    uint64_t requestId;
};

using SubscribeNamespaceOk = RequestOk;
using PublishNamespaceOk = RequestOk;

struct RequestError
{
    uint64_t requestId;
    RequestErrorCode errorCode;
    std::string reasonPhrase;
};

struct GoAway
{
    std::string newSessionUri;
    uint64_t timeoutMs = 0;
};

constexpr uint64_t kEightByteLimit = (UINT64_C(1) << (7 * 8)) - 1;
constexpr AbsoluteLocation kLocationMin;
constexpr AbsoluteLocation kLocationMax{kEightByteLimit, kEightByteLimit};
constexpr uint64_t PARAM_KEY_SEQ_TIMESTAMP = 0xA3;

namespace relay {
inline int64_t currentTimeMillis()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

// FNV-1a 64-bit hash, stable across platforms,
// for mapping strings to deterministic 64-bit keys.
inline uint64_t hashString(const std::string& str)
{
    constexpr uint64_t kFnvOffsetBasis = 1469598103934665603ULL;
    constexpr uint64_t kFnvPrime = 1099511628211ULL;
    uint64_t hash = kFnvOffsetBasis;
    for (const unsigned char ch : str) {
        hash ^= ch;
        hash *= kFnvPrime;
    }
    return hash;
}

// Encode six-character IDs in base36 (0-9a-z), with 36^6, approximately 2.18e9, possible values.
// hash6: map FNV-1a to six base36 characters, stable across Relays for the same string (track-level subscription/cascade identity).
inline std::string hash6(const std::string& str)
{
    constexpr char kBase36[] = "0123456789abcdefghijklmnopqrstuvwxyz";
    constexpr uint64_t kMod = 2176782336ULL;  // 36^6
    uint64_t v = hashString(str) % kMod;
    std::string out(6, '0');
    for (int i = 5; i >= 0; --i) {
        out[i] = kBase36[v % 36];
        v /= 36;
    }
    return out;
}

inline std::optional<uint64_t> extractSeqTimestamp(const RelayParameters& params)
{
    for (const auto& [key, value] : params) {
        if (key != PARAM_KEY_SEQ_TIMESTAMP) {
            continue;
        }

        neb::CJsonObject obj;
        if (!obj.Parse(value)) {
            MOQ_LOG_WARN("[RelayTypes][extractSeqTimestamp] parse failed:{}", value);
            return std::nullopt;
        }

        uint64_t seqTimestamp = 0;
        if (!obj.Get("seqTimestamp", seqTimestamp)) {
            MOQ_LOG_WARN("[RelayTypes][extractSeqTimestamp] have no seqTimestamp");
            return std::nullopt;
        }
        if (seqTimestamp == 0) {
            MOQ_LOG_WARN("[RelayTypes][extractSeqTimestamp] invalid zero seqTimestamp");
            return std::nullopt;
        }
        return seqTimestamp;
    }
    return std::nullopt;
}

inline void upsertSeqTimestamp(RelayParameters& params, uint64_t seqTimestamp)
{
    for (auto& [key, value] : params) {
        if (key != PARAM_KEY_SEQ_TIMESTAMP) {
            continue;
        }

        neb::CJsonObject obj;
        if (!value.empty()) {
            obj.Parse(value);
        }
        uint64_t oldSeqTimestamp = 0;
        if (obj.Get("seqTimestamp", oldSeqTimestamp)) {
            obj.Replace("seqTimestamp", static_cast<uint64>(seqTimestamp));
        }
        else {
            obj.Add("seqTimestamp", static_cast<uint64>(seqTimestamp));
        }
        value = obj.ToString();
        return;
    }

    neb::CJsonObject obj;
    obj.Add("seqTimestamp", static_cast<uint64>(seqTimestamp));
    params.emplace_back(PARAM_KEY_SEQ_TIMESTAMP, obj.ToString());
}

inline SubscribeRange toSubscribeRange(std::optional<AbsoluteLocation> start,
                                       std::optional<AbsoluteLocation> end,
                                       LocationType locType,
                                       std::optional<AbsoluteLocation> largest)
{
    SubscribeRange result;
    result.end = kLocationMax;
    switch (locType) {
        case LocationType::NextGroupStart:
            result.start.group = (largest.has_value() ? largest->group + 1 : kLocationMin.group);
            result.start.object = 0;
            break;
        case LocationType::LargestObject:
            result.start.group = largest.value_or(kLocationMin).group;
            result.start.object = largest ? largest->object + 1 : kLocationMin.object;
            break;
        case LocationType::AbsoluteRange:
            // moxygen uses exclusive end objects, so no need to subtract 1 here
            result.end = *end;
        case LocationType::AbsoluteStart:
            result.start.group = start->group;
            result.start.object = start->object;
            if (largest && result.start < *largest) {
                result.start = AbsoluteLocation{largest->group, largest->object + 1};
            }
            break;
        case LocationType::LargestGroup:
            result.start.group = largest.value_or(kLocationMin).group;
            result.start.object = 0;
            break;
    }
    return result;
}

inline SubscribeRange toSubscribeRange(const Subscribe& sub, std::optional<AbsoluteLocation> largest)
{
    std::optional<AbsoluteLocation> end;
    if (sub.endGroup > 0) {
        end = AbsoluteLocation({sub.endGroup, 0});
    }
    return toSubscribeRange(sub.start, end, sub.locType, std::move(largest));
}

}  // namespace relay
