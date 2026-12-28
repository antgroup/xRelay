// SPDX-License-Identifier: MIT
#ifndef _QSERVER_DEF_H_
#define _QSERVER_DEF_H_

#include "protocol/MoqTypes.h"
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

// One MoQT version, with distinct identifiers for QUIC/WT and the WS adapter.
struct MoqProtocol
{
    moq::Version version;
    const char* alpn;
    const char* webSocket;
};
inline constexpr MoqProtocol kMoqProtocol{moq::Version::Draft22, "moqt-22", "xlink-moq22-wss-v1"};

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
