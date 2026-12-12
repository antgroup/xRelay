// SPDX-License-Identifier: MIT
#pragma once

#include "MoqMessageDef.h"
#include <utility>
#include <variant>

namespace moq {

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

// On the wire, each list starts its own delta sequence. Keep absolute types
// and own all bytes so that decoded messages can cross the QService queue.
struct KeyValue
{
    uint64_t type;
    std::variant<uint64_t, std::string> value;
};
using Properties = std::vector<KeyValue>;

struct LocationFilter
{
    enum class Kind : uint64_t { None, RelativeStart, AbsoluteStart, GroupEnd, AbsoluteRange, NextObject };
    Kind kind = Kind::None;
    AbsoluteLocation start;
    AbsoluteLocation end;
};

struct Parameter
{
    ParameterType type;
    std::variant<uint64_t, std::string, AbsoluteLocation, LocationFilter, TrackNamespace> value;
};
using Parameters = std::vector<Parameter>;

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
}  // namespace moq
