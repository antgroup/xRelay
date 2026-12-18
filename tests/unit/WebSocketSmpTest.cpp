// SPDX-License-Identifier: MIT
#include "TestCertificate.h"
#include "protocol/MoqCodec.h"
#include "transport/Transport.h"
#include "transport/websocket/WebSocketServer.h"
#include "util/Util.h"
#include <algorithm>
#include <arpa/inet.h>
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <future>
#include <gtest/gtest.h>
#include <map>
#include <openssl/rand.h>
#include <openssl/ssl.h>
#include <set>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>

using namespace std::chrono_literals;
namespace {
constexpr moq::Codec kCodec{moq::Version::Draft22};
struct Client
{
    int fd = -1;
    bssl::UniquePtr<SSL_CTX> tlsContext;
    bssl::UniquePtr<SSL> tls;
    ~Client()
    {
        tls.reset();
        if (fd >= 0)
            close(fd);
    }
    ssize_t write(const void* data, size_t size)
    {
        return tls ? SSL_write(tls.get(), data, size) : send(fd, data, size, MSG_NOSIGNAL);
    }
    ssize_t read(void* data, size_t size)
    {
        return tls ? SSL_read(tls.get(), data, size) : recv(fd, data, size, 0);
    }
    bool connect(int port, bool secure = false, const std::string& protocol = "xlink-moq22-wss-v1")
    {
        fd = socket(AF_INET, SOCK_STREAM, 0);
        timeval timeout{3, 0};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(port);
        if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
            return false;
        if (secure) {
            tlsContext.reset(SSL_CTX_new(TLS_client_method()));
            // Ephemeral self-signed fixture only. The MoQ E2E runner verifies its CA.
            SSL_CTX_set_verify(tlsContext.get(), SSL_VERIFY_NONE, nullptr);
            tls.reset(SSL_new(tlsContext.get()));
            SSL_set_fd(tls.get(), fd);
            if (SSL_connect(tls.get()) != 1)
                return false;
        }
        unsigned char nonce[16];
        if (RAND_bytes(nonce, sizeof(nonce)) != 1)
            return false;
        const std::string request = "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                                    "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: " +
                                    Util::base64Encode(nonce, sizeof(nonce), false) + "\r\nSec-WebSocket-Protocol: " + protocol + "\r\n\r\n";
        if (write(request.data(), request.size()) != static_cast<ssize_t>(request.size()))
            return false;
        std::string response;
        char byte;
        while (response.find("\r\n\r\n") == std::string::npos && response.size() < 4096) {
            if (read(&byte, 1) != 1)
                return false;
            response += byte;
        }
        return response.find(" 101 ") != std::string::npos;
    }
    bool ping()
    {
        const unsigned char ping[] = {0x82, 0x83, 1, 2, 3, 4, 0, 0x42, 0x43};  // PING timestamp=64
        if (write(ping, sizeof(ping)) != sizeof(ping))
            return false;
        unsigned char pong[5]{};
        size_t offset = 0;
        while (offset < sizeof(pong)) {
            const auto n = read(pong + offset, sizeof(pong) - offset);
            if (n <= 0)
                return false;
            offset += n;
        }
        return pong[0] == 0x82 && pong[1] == 3 && pong[2] == 2 && pong[3] == 0x40 && pong[4] == 0x40;
    }
};

class WebSocketSmpTest : public ::testing::Test {
protected:
    std::mutex mutex;
    std::condition_variable changed;
    std::map<uint64_t, std::thread::id> peers;
    std::unique_ptr<WebSocketServer> server;
    WebSocketConfig config;
    std::string certFile, keyFile;
    void SetUp() override
    {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        ASSERT_EQ(bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
        socklen_t len = sizeof(addr);
        ASSERT_EQ(getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len), 0);
        config.listenPort = ntohs(addr.sin_port);
        close(fd);
        config.listenAddr = "127.0.0.1";
        config.serviceThreads = 2;
        config.tls = false;
    }
    void TearDown() override
    {
        if (server)
            server->stop();
    }
    void start()
    {
        WebSocketServer::Observer obs;
        obs.onCreate = [this](Connection& conn) {
            std::lock_guard<std::mutex> lock(mutex);
            peers.emplace(conn.getConnId(), std::this_thread::get_id());
            changed.notify_all();
        };
        obs.onDestroy = [this](uint64_t id) { server->releaseConnId(id); };
        server = std::make_unique<WebSocketServer>(config, certFile, keyFile, 1, std::move(obs));
        ASSERT_TRUE(server->start());
    }
    bool waitPeers(size_t count)
    {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, 3s, [&] { return peers.size() == count; });
    }
};
}  // namespace

TEST_F(WebSocketSmpTest, TypedSetupKeepsWsReceiveBudgetUntilApplicationCallbackReturns)
{
    struct BlockingSetup : TransportObserver, ConnectionObserver, std::enable_shared_from_this<BlockingSetup>
    {
        std::promise<void> entered, release;
        size_t moqStreamLimit() const override
        {
            return 16;
        }
        std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t, ConnectionType, moq::Version version) override
        {
            EXPECT_EQ(moq::Version::Draft22, version);
            return weak_from_this();
        }
        void onConnectionDestroy(uint64_t) override {}
        void onMoqMessage(StreamId, const moq::Message& message) override
        {
            EXPECT_EQ(message.type, moq::Type::SETUP);
            entered.set_value();
            release.get_future().wait_for(6s);
        }
    };
    auto observer = std::make_shared<BlockingSetup>();
    uint8_t bytes[128];
    const auto size = kCodec.encodeMessage(bytes, sizeof(bytes), {moq::Type::SETUP, moq::Setup{{{7, std::string("test-client")}}}});
    ASSERT_GT(size, 0);
    std::vector<uint8_t> setupMessage;
    ASSERT_EQ(WebSocketCodec::encode({WebSocketCodec::Type::Stream, 2, 0, bytes, static_cast<size_t>(size)}, setupMessage),
              WebSocketCodec::Error::None);
    ASSERT_LT(setupMessage.size(), 126u);
    config.maxMessageBytes = std::max<size_t>(10, setupMessage.size());
    config.maxPendingBytes = config.maxMessageBytes;
    TransportConfig serviceConfig;
    serviceConfig.websocket = config;
    serviceConfig.obs = observer.get();
    std::unique_ptr<Transport> service(Transport::create(serviceConfig));
    ASSERT_TRUE(service->start());
    Client client;
    ASSERT_TRUE(client.connect(config.listenPort));
    const unsigned char mask[] = {1, 2, 3, 4};
    std::vector<uint8_t> frame{0x82, static_cast<uint8_t>(0x80 | setupMessage.size()), 1, 2, 3, 4};
    for (size_t i = 0; i < setupMessage.size(); ++i)
        frame.push_back(setupMessage[i] ^ mask[i % 4]);
    ASSERT_EQ(client.write(frame.data(), frame.size()), static_cast<ssize_t>(frame.size()));
    ASSERT_EQ(observer->entered.get_future().wait_for(3s), std::future_status::ready);

    // A valid application PING fits by itself. The blocked SETUP still owns the receive budget.
    const uint8_t ping[] = {0x82, 0x83, 1, 2, 3, 4, 0, 0x42, 0x43};
    ASSERT_EQ(client.write(ping, sizeof(ping)), static_cast<ssize_t>(sizeof(ping)));
    uint8_t closeHeader[4]{};
    const auto read = recv(client.fd, closeHeader, sizeof(closeHeader), MSG_WAITALL);
    observer->release.set_value();
    ASSERT_EQ(read, static_cast<ssize_t>(sizeof(closeHeader)));
    EXPECT_EQ(closeHeader[0], 0x88);  // Server close frame, status 4003 (receive queue full).
    EXPECT_EQ((closeHeader[2] << 8) | closeHeader[3], 4003);
}

TEST_F(WebSocketSmpTest, SharedSubgroupWritesRetainPayloadAndChargeEachTask)
{
    struct Observer : TransportObserver, ConnectionObserver, std::enable_shared_from_this<Observer>
    {
        std::promise<uint64_t> connected;
        mutable std::promise<void> entered, release;
        mutable std::atomic<bool> blocked{false};
        std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t id, ConnectionType, moq::Version version) override
        {
            EXPECT_EQ(moq::Version::Draft22, version);
            connected.set_value(id);
            return weak_from_this();
        }
        void onConnectionDestroy(uint64_t) override {}
        size_t moqStreamLimit() const override
        {
            if (!blocked.exchange(true)) {
                entered.set_value();
                release.get_future().wait_for(6s);
            }
            return 16;
        }
    };
    auto observer = std::make_shared<Observer>();
    auto connected = observer->connected.get_future();
    config.maxMessageBytes = config.maxPendingBytes = 1024;
    TransportConfig cfg;
    cfg.websocket = config;
    cfg.obs = observer.get();
    std::unique_ptr<Transport> service(Transport::create(cfg));
    ASSERT_TRUE(service->start());
    Client client;
    ASSERT_TRUE(client.connect(config.listenPort));
    ASSERT_EQ(connected.wait_for(3s), std::future_status::ready);
    const auto id = connected.get();

    // Hold the transport owner in the incoming stream callback while writes queue.
    const uint8_t setup[] = {0xaf, 0, 0, 0};
    std::vector<uint8_t> message;
    ASSERT_EQ(WebSocketCodec::encode({WebSocketCodec::Type::Stream, 2, 0, setup, sizeof(setup)}, message), WebSocketCodec::Error::None);
    std::vector<uint8_t> frame{0x82, static_cast<uint8_t>(0x80 | message.size()), 1, 2, 3, 4};
    for (size_t i = 0; i < message.size(); ++i)
        frame.push_back(message[i] ^ frame[2 + i % 4]);
    ASSERT_EQ(client.write(frame.data(), frame.size()), static_cast<ssize_t>(frame.size()));
    ASSERT_EQ(observer->entered.get_future().wait_for(3s), std::future_status::ready);

    SubgroupHeader group{};
    const auto empty = copyObjectPayload(nullptr, 0);
    EXPECT_EQ(0, service->relayObjectPayload(id, group, empty, false));
    EXPECT_GT(service->relayObjectPayload(id, group, empty, true), 0);
    auto fragment = std::make_shared<const std::vector<uint8_t>>(400, 42);
    std::weak_ptr<const std::vector<uint8_t>> lifetime = fragment;
    // 768 bytes remain for ordinary writes after the control reserve.
    EXPECT_EQ(400, service->relayObjectPayload(id, group, fragment, false));
    EXPECT_LT(service->relayObjectPayload(id, group, fragment, false), 0);
    fragment.reset();
    EXPECT_FALSE(lifetime.expired());
    observer->release.set_value();
    service->stop();
    EXPECT_TRUE(lifetime.expired());
}

TEST_F(WebSocketSmpTest, OpenReturnsReservedIdsAndReportsAnOwnerRejection)
{
    struct Observer : TransportObserver, ConnectionObserver, std::enable_shared_from_this<Observer>
    {
        std::promise<uint64_t> connected;
        std::promise<StreamId> rejected;
        bool reported = false;
        std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t id, ConnectionType, moq::Version version) override
        {
            EXPECT_EQ(moq::Version::Draft22, version);
            connected.set_value(id);
            return weak_from_this();
        }
        void onConnectionDestroy(uint64_t) override {}
        void onStreamClose(uint64_t, StreamId stream, const StreamCloseStats&) override
        {
            if (!reported) {
                reported = true;
                rejected.set_value(stream);
            }
        }
    };
    auto observer = std::make_shared<Observer>();
    auto connected = observer->connected.get_future();
    auto rejected = observer->rejected.get_future();
    config.maxStreams = 1;
    config.maxMessageBytes = 128;
    TransportConfig serviceConfig;
    serviceConfig.websocket = config;
    serviceConfig.obs = observer.get();
    std::unique_ptr<Transport> service(Transport::create(serviceConfig));
    ASSERT_TRUE(service->start());
    Client client;
    ASSERT_TRUE(client.connect(config.listenPort));
    ASSERT_EQ(connected.wait_for(3s), std::future_status::ready);
    const auto id = connected.get();
    service->setSessionReady(id);
    const uint8_t byte = 1;
    ASSERT_GT(service->sendStream(id, 9999, &byte, 1, false), 0);
    EXPECT_TRUE(service->canCreateNewOutgoingStream(id, MCUniStream));
    EXPECT_TRUE(client.ping());
    const auto first = service->openStream(id, MCUniStream);
    const auto second = service->openStream(id, MCUniStream);
    ASSERT_NE(first, 0u);
    ASSERT_NE(second, 0u);
    ASSERT_NE(second, first);
    ASSERT_EQ(rejected.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(rejected.get(), second);

    DatagramObjectHeader header{};
    header.groupId = 1;
    header.priority = 1;
    std::vector<uint8_t> datagram(config.maxMessageBytes, 7);
    header.length = datagram.size();
    EXPECT_LT(service->relayDatagram(id, header, datagram.data(), datagram.size()), 0);
    EXPECT_FALSE(service->isConnectionClosed(id));

    // Admission fits, but the encoded header exceeds the wire limit.
    datagram.pop_back();
    header.length = datagram.size();
    ASSERT_GT(service->relayDatagram(id, header, datagram.data(), datagram.size()), 0);
    EXPECT_TRUE(service->isConnectionClosed(id));
}

TEST_F(WebSocketSmpTest, CertificateReplacementPreservesLiveConnections)
{
    Certificate first, second;
    ASSERT_TRUE(first.generate(1));
    ASSERT_TRUE(second.generate(2));
    config.tls = true;
    TransportConfig serviceConfig;
    serviceConfig.websocket = config;
    serviceConfig.certFile = first.certPath;
    serviceConfig.certKeyFile = first.keyPath;
    std::unique_ptr<Transport> service(Transport::create(serviceConfig));
    ASSERT_TRUE(service->start());
    std::vector<std::unique_ptr<Client>> clients;
    for (int i = 0; i < 8; ++i) {
        clients.push_back(std::make_unique<Client>());
        ASSERT_TRUE(clients.back()->connect(config.listenPort, true));
        ASSERT_TRUE(clients.back()->ping());
    }
    auto traffic = std::async(std::launch::async, [&] {
        for (int i = 0; i < 10; ++i)
            for (auto& client : clients)
                if (!client->ping())
                    return false;
        return true;
    });
    auto invalid = std::make_shared<std::promise<bool>>();
    auto invalidResult = invalid->get_future();
    ASSERT_TRUE(service->runInReactor([&, invalid] { invalid->set_value(service->updateCert("invalid certificate", second.key)); }));
    ASSERT_EQ(invalidResult.wait_for(3s), std::future_status::ready);
    EXPECT_FALSE(invalidResult.get());
    EXPECT_TRUE(service->updateCert(second.cert, second.key));
    auto fence = std::make_shared<std::promise<void>>();
    auto updated = fence->get_future();
    ASSERT_TRUE(service->runInReactor([fence] { fence->set_value(); }));
    ASSERT_EQ(updated.wait_for(3s), std::future_status::ready);
    EXPECT_TRUE(traffic.get());
    Client fresh;
    ASSERT_TRUE(fresh.connect(config.listenPort, true));
    bssl::UniquePtr<X509> received(SSL_get_peer_certificate(fresh.tls.get()));
    ASSERT_TRUE(received);
    EXPECT_EQ(ASN1_INTEGER_get(X509_get_serialNumber(received.get())), 2);
    EXPECT_TRUE(fresh.ping());
    service->stop();
}

TEST_F(WebSocketSmpTest, CertificateUpdateStopsBeforeWssWhenTheQuicShardFails)
{
    Certificate first, second;
    ASSERT_TRUE(first.generate(1));
    ASSERT_TRUE(second.generate(2));
    config.tls = true;
    TransportConfig serviceConfig;
    serviceConfig.listenAddr = config.listenAddr;
    serviceConfig.listenPort = config.listenPort;
    serviceConfig.quicThreads = 2;
    serviceConfig.websocket = config;
    serviceConfig.certFile = first.certPath;
    serviceConfig.certKeyFile = first.keyPath;
    std::unique_ptr<Transport> service(Transport::create(serviceConfig));
    ASSERT_TRUE(service->start());

    // Force the write to fail without changing the certificate already loaded by WSS.
    ASSERT_EQ(unlink(first.certPath.c_str()), 0);
    ASSERT_EQ(mkdir(first.certPath.c_str(), 0700), 0);
    auto completed = std::make_shared<std::promise<bool>>();
    auto result = completed->get_future();
    const bool submitted = service->runInReactor([&, completed] { completed->set_value(service->updateCert(second.cert, second.key)); });
    const bool ready = submitted && result.wait_for(3s) == std::future_status::ready;
    EXPECT_EQ(rmdir(first.certPath.c_str()), 0);
    ASSERT_TRUE(ready);
    EXPECT_FALSE(result.get());

    Client fresh;
    ASSERT_TRUE(fresh.connect(config.listenPort, true));
    bssl::UniquePtr<X509> received(SSL_get_peer_certificate(fresh.tls.get()));
    ASSERT_TRUE(received);
    EXPECT_EQ(ASN1_INTEGER_get(X509_get_serialNumber(received.get())), 1);
}

TEST_F(WebSocketSmpTest, RejectsUnknownSubprotocolBeforeCreatingConnection)
{
    start();
    Client unsupported;
    EXPECT_FALSE(unsupported.connect(config.listenPort, false, "xlink-moq-unsupported"));
    Client supported;
    ASSERT_TRUE(supported.connect(config.listenPort));
    ASSERT_TRUE(supported.ping());
    std::lock_guard<std::mutex> lock(mutex);
    EXPECT_EQ(1u, peers.size());
}

TEST_F(WebSocketSmpTest, ConnectionsHaveStableOwnersAndRunInParallel)
{
    start();
    std::vector<std::unique_ptr<Client>> clients;
    for (int i = 0; i < 12; ++i) {
        clients.push_back(std::make_unique<Client>());
        ASSERT_TRUE(clients.back()->connect(config.listenPort));
        ASSERT_TRUE(clients.back()->ping());
    }
    ASSERT_TRUE(waitPeers(clients.size()));
    std::map<uint64_t, std::thread::id> snapshot;
    {
        std::lock_guard<std::mutex> lock(mutex);
        snapshot = peers;
    }
    std::set<std::thread::id> owners;
    for (const auto& peer : snapshot) {
        owners.insert(peer.second);
        EXPECT_EQ(server->query(peer.first, [](WebSocketConnection&) { return std::this_thread::get_id(); }, std::thread::id{}), peer.second);
    }
    ASSERT_EQ(owners.size(), 2u);
    auto first = snapshot.begin();
    auto other = std::find_if(snapshot.begin(), snapshot.end(), [&](const auto& p) { return p.second != first->second; });
    ASSERT_NE(other, snapshot.end());
    std::promise<void> entered, resume;
    auto gate = resume.get_future().share();
    auto started = entered.get_future();
    ASSERT_TRUE(server->submit(first->first, {}, [&](WebSocketConnection&, const std::vector<uint8_t>&) {
        entered.set_value();
        gate.wait();
    }));
    const bool running = started.wait_for(3s) == std::future_status::ready;
    EXPECT_TRUE(running);
    auto query = std::async(std::launch::async, [&] {
        return server->query(other->first, [](WebSocketConnection&) { return std::this_thread::get_id(); }, std::thread::id{});
    });
    EXPECT_EQ(query.wait_for(2s), std::future_status::ready);
    resume.set_value();
    EXPECT_EQ(query.get(), other->second);
    // stop with live sockets: callbacks, pending tasks and timers must release safely.
    server->stop();
}

TEST_F(WebSocketSmpTest, ConcurrentHandshakeKeepsGlobalConnectionLimit)
{
    config.maxConnections = 6;
    start();
    std::vector<std::unique_ptr<Client>> clients;
    std::vector<std::future<bool>> results;
    for (int i = 0; i < 24; ++i) {
        clients.push_back(std::make_unique<Client>());
        results.push_back(std::async(std::launch::async, [&, c = clients.back().get()] { return c->connect(config.listenPort) && c->ping(); }));
    }
    size_t accepted = 0;
    for (auto& result : results)
        accepted += result.get();
    EXPECT_EQ(accepted, 6u);
    ASSERT_TRUE(waitPeers(6));
    {
        std::lock_guard<std::mutex> lock(mutex);
        EXPECT_EQ(peers.size(), 6u);
    }
}

TEST_F(WebSocketSmpTest, RejectsThreadCountAboveCompiledLimit)
{
    config.serviceThreads = LWS_MAX_SMP + 1;
    server = std::make_unique<WebSocketServer>(config, "", "", 1, WebSocketServer::Observer{});
    EXPECT_FALSE(server->start());
}
