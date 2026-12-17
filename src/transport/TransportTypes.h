// SPDX-License-Identifier: MIT
#ifndef _QSERVER_DEF_H_
#define _QSERVER_DEF_H_

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

// A single immutable fragment of a subgroup object. An empty fragment can carry FIN.
using SharedPayload = std::shared_ptr<const std::vector<uint8_t>>;

inline SharedPayload copyObjectPayload(const uint8_t* data, size_t size)
{
    if (!size)
        return std::make_shared<const std::vector<uint8_t>>();
    return std::make_shared<const std::vector<uint8_t>>(data, data + size);
}

inline constexpr char kMoqAlpn[] = "moqt-22";

typedef enum QuicEngineType { StreamEngineTypeXquic, StreamEngineTypeMOxygen, StreamEngineTypeWebSocket } QuicEngineType;

typedef enum QuicConnType { QuicConnTypeQuicRaw, QuicConnTypeWt, QuicConnTypeWebSocket } QuicConnType;

typedef enum ConnectionError {

} ConnectionError;

typedef enum MCStreamType {
    MCInvlidValue,
    MCUniStream,
    MCBidiStream,
} MCStreamType;

#endif  //_QSERVER_DEF_H_
