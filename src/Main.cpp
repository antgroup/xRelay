// SPDX-License-Identifier: MIT
#include "MoqLogger.h"
#include "MoqRelay.h"
#include "QServerDef.h"
#include "QService.h"
#include "RelayConfig.h"
#include "quic_server/util/Logger.h"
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

void qsLogHandler(int level, const char* fmt, ...)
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
        char dir[PATH_MAX] = {0};
        getcwd(dir, PATH_MAX);
        std::string fullpath = configPath;
        std::cerr << "parse config failed: " << fullpath << std::endl;
        return -1;
    }

    // Override configuration with command-line arguments.
    if (portArg.has_value()) {
        rconfig.qconfig_.listenPort = *portArg;
        std::cout << "Override port from CLI: " << *portArg << std::endl;
    }
    if (!relayIdArg.empty()) {
        rconfig.relayId_ = relayIdArg;
        std::cout << "Override relayId from CLI: " << relayIdArg << std::endl;
    }
    if (wsPortArg.has_value()) {
        rconfig.qconfig_.websocket.listenPort = *wsPortArg;
        std::cout << "Override wsPort from CLI: " << rconfig.qconfig_.websocket.listenPort << std::endl;
    }
    if (!ipArg.empty()) {
        rconfig.qconfig_.listenAddr = ipArg;
        std::cout << "Override ip from CLI: " << ipArg << std::endl;
    }

    struct sigaction sa;
    sa.sa_handler = handleSignal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGTERM, &sa, nullptr);
    sigaction(SIGINT, &sa, nullptr);

    MoqLogger::instance().init(rconfig.logRelayLevel_, "", rconfig.logDir_);
    qsSetLogger(qsLogHandler);
    auto relay = std::make_shared<MoqRelay>(rconfig);

    QServiceConfig qconfig = rconfig.qconfig_;
    qconfig.obs = relay.get();
    qconfig.setLogLevel(rconfig.logXquicLevel_);

    QService* service = QService::create(qconfig);

    relay->setQservice(service);
    if (!service->start()) {
        std::cerr << "Failed to start QService" << std::endl;
        relay->stop();
        relay->setQservice(nullptr);
        delete service;
        return -1;
    }

    running.store(true);
    int cleanupCounter = 0;
    while (running) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        if (++cleanupCounter >= 60) {
            cleanupCounter = 0;
            MoqLogger::instance().cleanupOldLogs(rconfig.logKeepTime_);
            MoqLogger::instance().cleanupExcessLogs(rconfig.logMaxCount_);
        }
    }

    // Stop and join transport callbacks while Relay observers remain alive.
    // Engine teardown closes streams before notifying connection destruction.
    relay->stop();
    relay->setQservice(nullptr);
    delete service;

    relay.reset();
    return 0;
}
