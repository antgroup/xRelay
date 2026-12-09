// SPDX-License-Identifier: MIT
#ifndef MOQ_CODE_H
#define MOQ_CODE_H

#include <cstdint>  // Provides uint32_t, uint8_t, etc.
#include <limits>   // Provides std::numeric_limits.

enum class ErrorCode : uint32_t {
    NO_ERROR = 0,
    INTERNAL_ERROR = 1,
    UNAUTHORIZED = 2,
    PROTOCOL_VIOLATION = 3,
    INVALID_REQUEST_ID = 4,
    DUPLICATE_TRACK_ALIAS = 5,
    KEY_VALUE_FORMATTING_ERROR = 6,
    TOO_MANY_REQUESTS = 7,
    INVALID_PATH = 8,
    MALFORMED_PATH = 9,
    GOAWAY_TIMEOUT = 0x10,
    CONTROL_MESSAGE_TIMEOUT = 0x11,
    DATA_STREAM_TIMEOUT = 0x12,
    AUTH_TOKEN_CACHE_OVERFLOW = 0x13,
    DUPLICATE_AUTH_TOKEN_ALIAS = 0x14,
    VERSION_NEGOTIATION_FAILED = 0x15,
    MALFORMED_AUTH_TOKEN = 0x16,
    UNKNOWN_AUTH_TOKEN_ALIAS = 0x17,
    EXPIRED_AUTH_TOKEN = 0x18,
    INVALID_AUTHORITY = 0x19,
    MALFORMED_AUTHORITY = 0x1A,
    GETCOMPLETED_INFO = 0x1B,
    PARSE_UNDERFLOW = std::numeric_limits<uint32_t>::max(),
};

enum class PublishErrorCode {
    NO_ERROR = 0,
    API_ERROR = 1,       // Semantic error (APIs called out of order)
    WRITE_ERROR = 2,     // The underlying write failed
    CANCELLED = 3,       // The subgroup was/should be reset
    TOO_FAR_BEHIND = 5,  // Subscriber exceeded buffer limit (subscribe only)
    BLOCKED = 4,         // Consumer cannot accept more data (fetch only),
                         //  or out of stream credit (subscribe and fetch)
};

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
    RELAY_MIGRATING = 10,  // Relay migration is in progress; reject new requests.
    CONN_NOT_EXIST = 11,
    TOO_MANY_REQUESTS = 12,  // Relay is overloaded; reject new requests.
    // Special values
    CANCELLED = std::numeric_limits<uint32_t>::max(),
};
using SubscribeErrorCode = RequestErrorCode;

enum class FetchErrorCode : uint32_t {
    INTERNAL_ERROR = 0,
    UNAUTHORIZED = 1,
    TIMEOUT = 2,
    NOT_SUPPORTED = 3,
    TRACK_DOES_NOT_EXIST = 4,
    INVALID_RANGE = 5,
    NO_OBJECTS = 6,
    INVALID_JOINING_REQUEST_ID = 7,
    UNKNOWN_STATUS_IN_RANGE = 8,
    MALFORMED_TRACK = 9,
    NO_ERROR = std::numeric_limits<uint32_t>::max(),
};

enum class PublishDoneStatusCode : uint32_t {
    INTERNAL_ERROR = 0x0,
    UNAUTHORIZED = 0x1,
    TRACK_ENDED = 0x2,
    SUBSCRIPTION_ENDED = 0x3,
    GOING_AWAY = 0x4,
    EXPIRED = 0x5,
    TOO_FAR_BEHIND = 0x6,
    UPDATE_FAILED = 0x8,
    //
    SESSION_CLOSED = std::numeric_limits<uint32_t>::max()
};

enum class ResetStreamErrorCode : uint32_t {
    INTERNAL_ERROR = 0,
    DELIVERY_TIMEOUT = 1,
    SESSION_CLOSED = 2,
    CANCELLED = 3,  // received UNSUBSCRIBE / FETCH_CANCEL / STOP_SENDING
};

enum class SessionCloseErrorCode : uint32_t {
    NO_ERROR = 0,
    INTERNAL_ERROR = 1,
    UNAUTHORIZED = 2,
    PROTOCOL_VIOLATION = 3,
    INVALID_REQUEST_ID = 4,
    DUPLICATE_TRACK_ALIAS = 5,
    KEY_VALUE_FORMATTING_ERROR = 6,
    TOO_MANY_REQUESTS = 7,
    INVALID_PATH = 8,
    MALFORMED_PATH = 9,
    GOAWAY_TIMEOUT = 0x10,
    CONTROL_MESSAGE_TIMEOUT = 0x11,
    DATA_STREAM_TIMEOUT = 0x12,
    AUTH_TOKEN_CACHE_OVERFLOW = 0x13,
    DUPLICATE_AUTH_TOKEN_ALIAS = 0x14,
    VERSION_NEGOTIATION_FAILED = 0x15,
    MALFORMED_AUTH_TOKEN = 0x16,
    UNKNOWN_AUTH_TOKEN_ALIAS = 0x17,
    EXPIRED_AUTH_TOKEN = 0x18,
    INVALID_AUTHORITY = 0x19,
    MALFORMED_AUTHORITY = 0x1A,

    PARSE_UNDERFLOW = std::numeric_limits<uint32_t>::max(),
};
#endif
