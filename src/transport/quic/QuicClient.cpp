// SPDX-License-Identifier: MIT
#include "transport/quic/QuicClient.h"
#include "transport/quic/XQuicClient.h"

// QuicClient factory implementation.
QuicClient* QuicClient::create(const QuicClientConfig& cfg)
{
    if (cfg.type == StreamEngineTypeXquic) {
        return new XQuicClientImpl(cfg);
    }
    TRANSPORT_LOG_ERROR("[QuicClient] unsupported engine type: %d", cfg.type);
    return nullptr;
}
