// SPDX-License-Identifier: MIT
#include "transport/Transport.h"
#include "transport/TransportLog.h"
#include "transport/TransportTypes.h"
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <stdarg.h>
#include <thread>
#include <unordered_map>

static std::atomic<bool> g_running{true};

static void transportLogHandler(int level, const char* fmt, ...)
{
    if (level > 3)
        return;
    char buf[4096];
    va_list args;
    va_start(args, fmt);
    vsnprintf(buf, sizeof(buf), fmt, args);
    va_end(args);
    fprintf(stderr, "[QUIC] %s\n", buf);
}

class DemoServiceObserver : public TransportObserver, public ConnectionObserver, public std::enable_shared_from_this<DemoServiceObserver> {
public:
    Transport* service = nullptr;

    std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t connId, ConnectionType type, moq::Version version) override
    {
        std::cout << "New connection: " << connId << " type=" << static_cast<int>(type) << " MoQT draft=" << static_cast<int>(version) << std::endl;
        service->setSessionReady(connId);
        return weak_from_this();
    }

    void onConnectionDestroy(uint64_t connId) override
    {
        streamTypes_.erase(connId);
        std::cout << "Connection destroyed: " << connId << std::endl;
    }

    void onStreamCreate(uint64_t connId, StreamId streamId, MCStreamType type, CreateDir, bool) override
    {
        streamTypes_[connId][streamId] = type;
    }

    void onStreamData(uint64_t connId, StreamId streamId, const uint8_t* data, size_t len, bool end, bool) override
    {
        auto conn = streamTypes_.find(connId);
        if (conn == streamTypes_.end())
            return;
        auto stream = conn->second.find(streamId);
        if (stream != conn->second.end() && stream->second == MCBidiStream) {
            if (service->sendStream(connId, streamId, data, len, end) < 0) {
                std::cerr << "Echo failed on stream " << streamId << std::endl;
            }
        }
    }

    void onStreamClose(uint64_t connId, StreamId streamId, const StreamCloseStats& stats) override
    {
        auto conn = streamTypes_.find(connId);
        if (conn != streamTypes_.end())
            conn->second.erase(streamId);
        std::cout << "Stream closed: " << streamId << " lifetime=" << stats.lifetimeUs / 1000.0 << "ms" << std::endl;
    }

private:
    std::unordered_map<uint64_t, std::unordered_map<StreamId, MCStreamType>> streamTypes_;
};

static void signalHandler(int)
{
    g_running.store(false);
}

int main(int argc, char* argv[])
{
    signal(SIGINT, signalHandler);
    signal(SIGTERM, signalHandler);
    setTransportLogger(transportLogHandler);

    auto obs = std::make_shared<DemoServiceObserver>();

    TransportConfig cfg;
    cfg.type = StreamEngineTypeXquic;
    cfg.listenAddr = "0.0.0.0";
    cfg.listenPort = 11000;
    cfg.certFile = "cert/certificate.pem";
    cfg.certKeyFile = "cert/certificate.key";
    cfg.logLevel = 5;
    cfg.obs = obs.get();

    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "-p") == 0 && i + 1 < argc)
            cfg.listenPort = atoi(argv[++i]);
        else if (strcmp(argv[i], "-c") == 0 && i + 1 < argc)
            cfg.certFile = argv[++i];
        else if (strcmp(argv[i], "-k") == 0 && i + 1 < argc)
            cfg.certKeyFile = argv[++i];
        else {
            std::cout << "Usage: " << argv[0] << " [-p port] [-c certificate] [-k private_key]" << std::endl;
            return strcmp(argv[i], "-h") == 0 ? 0 : 1;
        }
    }
    Transport* service = Transport::create(cfg);
    obs->service = service;
    if (!service || !service->start()) {
        std::cerr << "Failed to start Transport" << std::endl;
        delete service;
        return 1;
    }

    std::cout << "Transport started on port " << cfg.listenPort << std::endl;

    while (g_running.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    std::cout << "Shutting down..." << std::endl;
    service->stop();
    delete service;
    return 0;
}
