// SPDX-License-Identifier: MIT
#include "RelayConfig.h"
#include "relay/Relay.h"
#include "transport/Transport.h"
#include "transport/TransportLog.h"
#include "transport/TransportTypes.h"
#include "util/Logger.h"
#include <atomic>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdarg>
#include <iostream>
#include <optional>
#include <string>
#include <thread>

#define _RELAY_CONFIG_FILE_ "../etc/relay.cfg"

static std::atomic<bool> running{false};

void transportLogHandler(int level, const char* fmt, ...)
{
    char buf[4096];
    va_list args;
    va_start(args, fmt);
    vsnprintf(buf, sizeof(buf), fmt, args);
    va_end(args);
    switch (level) {
        case 0:
            QUIC_LOG_DEBUG("{}", buf);
            break;
        case 1:
            QUIC_LOG_INFO("{}", buf);
            break;
        case 2:
            QUIC_LOG_WARN("{}", buf);
            break;
        case 3:
            QUIC_LOG_ERROR("{}", buf);
            break;
    }
}

void handleSignal(int signal)
{
    if (signal == SIGTERM || signal == SIGINT) {
        running.store(false);
    }
}

static void printStartupConfig(const RelayConfig& cfg)
{
    const auto& quic = cfg.transport_;
    const auto& ws = quic.websocket;
    const auto& log = cfg.log_;
    std::cout << "[Relay] id=" << cfg.relayId_ << " maxConnections=" << cfg.maxConnections_ << " maxSessionResources=" << cfg.maxSessionResources_
              << '\n';
    if (quic.listenPort)
        std::cout << "[QUIC] listen=" << quic.listenAddr << ':' << quic.listenPort << " threads=" << quic.quicThreads << '\n';
    else
        std::cout << "[QUIC] disabled\n";
    if (ws.listenPort)
        std::cout << "[WebSocket] listen=" << (ws.tls ? "wss://" : "ws://") << ws.listenAddr << ':' << ws.listenPort << ws.path
                  << " threads=" << ws.serviceThreads << " maxConnections=" << ws.maxConnections << " allowedOrigins=" << ws.allowedOrigins.size()
                  << '\n';
    else
        std::cout << "[WebSocket] disabled\n";
    std::cout << "[Log] dir=" << log.dir << " keepDays=" << log.keepDays << " maxFiles=" << log.maxFiles << " relayLevel=" << log.relayLevel
              << " xquicLevel=" << log.xquicLevel << std::endl;
}

int main(int argc, char* argv[])
{
    // Parse command-line arguments: --port <port> --wsPort <port> --relayId <relayId> --ip <ip>
    std::optional<int> portArg;
    std::optional<int> wsPortArg;
    std::string relayIdArg;
    std::string ipArg;
    std::string configPath = _RELAY_CONFIG_FILE_;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--port" || arg == "--wsPort") {
            if (i + 1 >= argc) {
                std::cerr << arg << " requires a port in 0..65535 (0 disables the listener)" << std::endl;
                return 2;
            }
            const std::string value = argv[++i];
            int port = -1;
            const auto result = std::from_chars(value.data(), value.data() + value.size(), port);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || port < 0 || port > 65535) {
                std::cerr << "Invalid " << arg << ": expected a port in 0..65535 (0 disables the listener)" << std::endl;
                return 2;
            }
            (arg == "--port" ? portArg : wsPortArg) = port;
        }
        else if ((arg == "--relayId") && i + 1 < argc) {
            relayIdArg = argv[++i];
        }
        else if (arg == "--config" && i + 1 < argc) {
            configPath = argv[++i];
        }
        else if ((arg == "--ip") && i + 1 < argc) {
            ipArg = argv[++i];
        }
    }

    RelayConfig rconfig(configPath);
    if (!rconfig.parse()) {
        std::cerr << "Invalid configuration " << configPath << ": " << rconfig.error() << std::endl;
        return -1;
    }

    // Override configuration with command-line arguments.
    if (portArg.has_value()) {
        rconfig.transport_.listenPort = *portArg;
    }
    if (!relayIdArg.empty()) {
        rconfig.relayId_ = relayIdArg;
    }
    if (wsPortArg.has_value()) {
        rconfig.transport_.websocket.listenPort = *wsPortArg;
    }
    if (!ipArg.empty()) {
        rconfig.transport_.listenAddr = ipArg;
    }

    struct sigaction sa;
    sa.sa_handler = handleSignal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGTERM, &sa, nullptr);
    sigaction(SIGINT, &sa, nullptr);

    if (!Logger::instance().init(rconfig.log_.relayLevel, "", rconfig.log_.dir)) {
        std::cerr << "Failed to initialize Log.dir: " << rconfig.log_.dir << std::endl;
        return 1;
    }
    setTransportLogger(transportLogHandler);
    auto& config = rconfig.transport_;
    if (config.listenPort)
        config.quicThreads = config.resolvedQuicThreads();
    if (config.websocket.listenPort)
        config.websocket.serviceThreads = config.websocket.resolvedThreads();
    auto relay = std::make_shared<Relay>(rconfig);

    TransportConfig transportConfig = rconfig.transport_;
    transportConfig.obs = relay.get();
    transportConfig.setLogLevel(rconfig.log_.xquicLevel);

    Transport* transport = Transport::create(transportConfig);

    relay->setTransport(transport);
    if (!transport->start()) {
        std::cerr << "Failed to start Transport" << std::endl;
        relay->stop();
        relay->setTransport(nullptr);
        delete transport;
        return -1;
    }

    printStartupConfig(rconfig);
    running.store(true);
    int cleanupCounter = 0;
    while (running) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        if (++cleanupCounter >= 60) {
            cleanupCounter = 0;
            Logger::instance().cleanupOldLogs(rconfig.log_.keepDays);
            Logger::instance().cleanupExcessLogs(rconfig.log_.maxFiles);
        }
    }

    // Stop and join transport callbacks while Relay observers remain alive.
    // Engine teardown closes streams before notifying connection destruction.
    relay->stop();
    relay->setTransport(nullptr);
    delete transport;

    relay.reset();
    return 0;
}
