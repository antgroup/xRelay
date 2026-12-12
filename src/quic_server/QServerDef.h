// SPDX-License-Identifier: MIT
#ifndef _QSERVER_DEF_H_
#define _QSERVER_DEF_H_

#include <cstdint>
#include <functional>

inline constexpr char kMoqAlpn[] = "moqt-22";

typedef enum QuicEngineType { MStreamEngineTypeXquic, MStreamEngineTypeMOxygen, MStreamEngineTypeWebSocket } QuicEngineType;

typedef enum QuicConnType { QuicConnTypeQuicRaw, QuicConnTypeWt, QuicConnTypeWebSocket } QuicConnType;

typedef enum MConnectionError {

} MConnectionError;

typedef enum MCStreamType {
    MCInvlidValue,
    MCUniStream,
    MCBidiStream,
} MCStreamType;

#endif  //_QSERVER_DEF_H_
