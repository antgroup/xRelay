// SPDX-License-Identifier: MIT
#include "transport/quic/QuicServer.h"
#include "transport/quic/XQuicServer.h"

QuicServer* QuicServer::create(const QuicServerConfig& config)
{
    if (config.type == StreamEngineTypeXquic)
        return new XquicServerImpl(config);
    else
        return nullptr;
}