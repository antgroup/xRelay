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
    MALFORMED_AUTH_TOKEN = 0x16,
    UNKNOWN_AUTH_TOKEN_ALIAS = 0x17,
    EXPIRED_AUTH_TOKEN = 0x18,
    INVALID_AUTHORITY = 0x19,
    MALFORMED_AUTHORITY = 0x1A,
    PARSE_UNDERFLOW = std::numeric_limits<uint32_t>::max(),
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
    CANCELLED = 1,
    DELIVERY_TIMEOUT = 2,
    SESSION_CLOSED = 3,
    GOING_AWAY = 4,
    UNKNOWN_OBJECT_STATUS = 6,
};

#endif
