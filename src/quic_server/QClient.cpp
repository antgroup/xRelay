// SPDX-License-Identifier: MIT
#include "QClient.h"
#include "xquic/XQuicClient.h"

// QClient factory implementation.
QClient* QClient::create(const QClientConfig& cfg)
{
    if (cfg.type == MStreamEngineTypeXquic) {
        return new XQuicClientImpl(cfg);
    }
    QS_LOG_ERROR("[QClient] unsupported engine type: %d", cfg.type);
    return nullptr;
}
