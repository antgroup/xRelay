// SPDX-License-Identifier: MIT
#include "QServer.h"
#include "xquic/XQuicServer.h"

QServer* QServer::create(const QServerConfig& config)
{
    if (config.type == MStreamEngineTypeXquic)
        return new XquicServerImpl(config);
    else
        return nullptr;
}