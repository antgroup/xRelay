// SPDX-License-Identifier: MIT
#pragma once
#include <string>
#include <vector>

struct WebSocketConfig
{
    int resolvedThreads() const;

    int listenPort = 0;  // disabled
    std::string listenAddr = "127.0.0.1";
    std::string path = "/ws";
    bool tls = true;
    int serviceThreads = 0;  // 0: available CPUs, capped by the compiled SMP limit; fixed at startup
    int maxConnections = 1023;
    int maxMessageBytes = 1024 * 1024;      // local resource limit, not a wire constant
    int maxPendingBytes = 2 * 1024 * 1024;  // per connection, per direction
    int maxPendingMessages = 128;           // also bounds empty messages
    int maxStreams = 256;
    int maxStreamPendingBytes = 256 * 1024;
    std::vector<std::string> allowedOrigins;  // empty: no Origin restriction
    int timeoutSecs = 30;                     // handshake, incomplete message, stalled write
};
