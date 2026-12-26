// SPDX-License-Identifier: MIT
#include "TestCertificate.h"
#include "relay/Relay.h"
#include "transport/Transport.h"
#include "transport/io/UdpServer.h"
#include "transport/quic/QuicUdpBatch.h"
#include "transport/quic/ShardCid.h"
#include "transport/websocket/ConnIdPool.h"
#include "util/Logger.h"
#include <algorithm>
#include <arpa/inet.h>
#include <condition_variable>
#include <future>
#include <gtest/gtest.h>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <vector>

namespace {
constexpr moq::Codec kCodec{moq::Version::Draft22};
using namespace std::chrono_literals;

uint16_t availableLoopbackUdpPort()
{
    const int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0)
        return 0;
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(address);
    const bool bound =
        bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0 && getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length) == 0;
    close(fd);
    return bound ? ntohs(address.sin_port) : 0;
}

struct QueueGate
{
    std::promise<void> release;
    std::shared_future<void> gate = release.get_future();
    std::promise<void> entered;
    uint64_t connectionId = 0;
    std::atomic<unsigned> executed{0};
    std::atomic<bool> sawPayload{false};
};

class Peer : public TransportObserver {
public:
    std::unique_ptr<Transport> service;
    std::atomic<QueueGate*> mediaGate{nullptr};
    bool decodeMoq = false;
    std::mutex mutex;
    std::condition_variable changed;
    std::set<uint64_t> connected, closed, received;
    std::thread::id applicationThread;
    ~Peer()
    {
        if (service)
            service->stop();
    }
    size_t moqStreamLimit() const override
    {
        return decodeMoq ? 256 : 0;
    }

    struct Receiver final : ConnectionObserver
    {
        Receiver(Peer& peer, uint64_t id) : peer(peer), connection(id) {}
        Peer& peer;
        uint64_t connection;
        void onMoqMessage(StreamId stream, const moq::Message& message) override
        {
            EXPECT_TRUE(peer.service->isOnApplicationThread());
            if (message.type == moq::Type::SETUP) {
                peer.service->bindInboundAlias(connection, 1, 1);
                const uint8_t setup[] = {0xaf, 0, 0, 0};
                peer.service->sendStream(connection, peer.service->openStream(connection, MCUniStream), setup, sizeof(setup), false);
            }
            else {
                ASSERT_EQ(message.type, moq::Type::TRACK_STATUS);
                const uint8_t byte = 42;
                peer.service->sendStream(connection, stream, &byte, 1, true);
            }
        }
        std::optional<MediaStreamContext> subgroup;
        void onSubgroupBegin(MediaStreamContext stream, const SubgroupHeader&, const SubgroupOptions&, uint64_t) override
        {
            subgroup = stream;
        }
        void onObjectBegin(MediaStreamContext stream,
                           const SubgroupHeader& group,
                           const SubgroupObjectHeader& object,
                           const SharedPayload& payload,
                           bool complete,
                           bool fin) override
        {
            auto* gate = peer.mediaGate.load();
            if (gate->executed.fetch_add(1) == 0) {
                EXPECT_TRUE(peer.service->isOnApplicationThread());
                ASSERT_TRUE(subgroup);
                EXPECT_EQ(stream.id, subgroup->id);
                EXPECT_EQ(stream.beforeSetup, subgroup->beforeSetup);
                gate->connectionId = connection;
                gate->entered.set_value();
                gate->gate.wait_for(12s);
            }
            onObjectPayload(stream, group, object, payload, complete, fin);
        }
        void onObjectPayload(MediaStreamContext stream, const SubgroupHeader&, const SubgroupObjectHeader&, const SharedPayload& payload, bool, bool)
            override
        {
            auto* gate = peer.mediaGate.load();
            if (!payload->empty() && !gate->sawPayload.exchange(true)) {
                // The owner has already closed the saturated peer before the application resumes.
                EXPECT_EQ(connection, gate->connectionId);
                ASSERT_TRUE(subgroup);
                EXPECT_EQ(stream.id, subgroup->id);
                EXPECT_EQ(stream.beforeSetup, subgroup->beforeSetup);
                ASSERT_EQ(payload->size(), 1u);
                EXPECT_EQ(payload->front(), 42u);
            }
        }
        void onStreamData(uint64_t id, StreamId stream, const uint8_t* data, size_t size, bool end, bool) override
        {
            EXPECT_EQ(id, connection);
            if ((size == 1 && *data == 42) || (size == 4 && *data == 0xaf))
                peer.record(peer.received, id);
        }
    };
    std::map<uint64_t, std::shared_ptr<Receiver>> receivers;

    std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t id, ConnectionType, moq::Version version) override
    {
        EXPECT_EQ(moq::Version::Draft22, version);
        std::lock_guard<std::mutex> lock(mutex);
        applicationThread = std::this_thread::get_id();
        closed.erase(id);
        connected.insert(id);
        changed.notify_all();
        auto receiver = std::make_shared<Receiver>(*this, id);
        receivers.emplace(id, receiver);
        return receiver;
    }
    void onConnectionDestroy(uint64_t id) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        EXPECT_EQ(std::this_thread::get_id(), applicationThread);
        EXPECT_EQ(receivers.erase(id), 1u);
        connected.erase(id);
        received.erase(id);
        closed.insert(id);
        changed.notify_all();
    }
    void record(std::set<uint64_t>& ids, uint64_t id)
    {
        std::lock_guard<std::mutex> lock(mutex);
        ids.insert(id);
        changed.notify_all();
    }
    bool wait(std::set<uint64_t>& ids, uint64_t id)
    {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, 4s, [&] { return ids.count(id); });
    }
    bool send(uint64_t id)
    {
        auto& control = controlStreams[id];
        if (!control) {
            control = service->openStream(id, MCUniStream);
            const uint8_t setup[] = {0xaf, 0, 0, 0};
            return control && service->sendStream(id, control, setup, sizeof(setup), false) == sizeof(setup);
        }
        const auto stream = service->openStream(id, MCBidiStream);
        const uint8_t status[] = {0x0d, 0, 4, 0, 0, 0, 0};
        return stream && service->sendStream(id, stream, status, sizeof(status), true) == sizeof(status);
    }
    std::map<uint64_t, StreamId> controlStreams;

    bool sendSubgroup(uint64_t id)
    {
        // Explicit subgroup ID, alias 1, group 0, subgroup 0, priority 128.
        std::vector<uint8_t> data{0x14, 1, 0, 0, 128};
        for (size_t i = 0; i < 65536; ++i)
            data.insert(data.end(), {0, 1, 42});
        auto stream = service->openStream(id, MCUniStream);
        return stream && service->sendStream(id, stream, data.data(), data.size(), true) == static_cast<ssize_t>(data.size());
    }
};

TEST(TransportQueueTest, FullApplicationQueueClosesPeerRecoversAndDrainsOnStop)
{
    Logger::instance().init(spdlog::level::off, "_queue_test", "/tmp");
    Certificate certificate;
    ASSERT_TRUE(certificate.generate(1));
    const auto port = availableLoopbackUdpPort();
    ASSERT_NE(port, 0);

    QueueGate disconnect, shutdown;
    Peer server, client;
    TransportConfig config;
    config.certFile = certificate.certPath;
    config.certKeyFile = certificate.keyPath;
    config.listenPort = port;
    config.quicThreads = 2;
    config.obs = &server;
    server.decodeMoq = true;
    server.service.reset(Transport::create(config));
    ASSERT_TRUE(server.service->start());
    TransportConnConfig destination;
    destination.serverAddr = "127.0.0.1";
    destination.serverPort = config.listenPort;
    config.listenPort = 0;
    config.obs = &client;
    client.service.reset(Transport::create(config));
    ASSERT_TRUE(client.service->start());
    auto connect = [&] {
        auto id = client.service->connect(destination);
        client.controlStreams.erase(id);
        return id;
    };
    auto healthy = connect();
    ASSERT_TRUE(client.wait(client.connected, healthy));
    auto queried = std::make_shared<std::promise<ConnStats>>();
    auto stats = queried->get_future();
    ASSERT_TRUE(client.service->getConnStats(healthy, [&, queried](ConnStats result) {
        EXPECT_TRUE(client.service->isOnApplicationThread());
        queried->set_value(std::move(result));
    }));
    ASSERT_EQ(stats.wait_for(4s), std::future_status::ready);
    EXPECT_FALSE(stats.get().remoteAddr.empty());
    ASSERT_TRUE(client.send(healthy));
    ASSERT_TRUE(client.wait(client.received, healthy));
    for (auto* gate : {&disconnect, &shutdown}) {
        server.mediaGate = gate;
        auto slow = connect();
        ASSERT_TRUE(client.wait(client.connected, slow));
        ASSERT_TRUE(client.send(slow));
        ASSERT_TRUE(client.wait(client.received, slow));
        ASSERT_TRUE(client.sendSubgroup(slow));
        ASSERT_EQ(gate->entered.get_future().wait_for(4s), std::future_status::ready);
        // The owner must close the sender while the application is still blocked.
        ASSERT_TRUE(client.wait(client.closed, slow));
        // Business tasks share the remaining space in the same application queue.
        size_t admitted = 0;
        while (admitted < 1024 && server.service->runInReactor([] {}))
            ++admitted;
        EXPECT_LT(admitted, 1024u);
        std::future<void> stopped;
        if (gate == &shutdown) {
            stopped = std::async(std::launch::async, [&] { server.service->stop(); });
            EXPECT_EQ(stopped.wait_for(100ms), std::future_status::timeout);
        }
        gate->release.set_value();
        EXPECT_TRUE(server.wait(server.closed, gate->connectionId));
        if (stopped.valid()) {
            ASSERT_EQ(stopped.wait_for(4s), std::future_status::ready);
            stopped.get();
        }
        else {
            {
                std::lock_guard<std::mutex> lock(client.mutex);
                client.received.erase(healthy);
            }
            ASSERT_TRUE(client.send(healthy));
            ASSERT_TRUE(client.wait(client.received, healthy));
            auto fresh = connect();
            ASSERT_TRUE(client.wait(client.connected, fresh));
            ASSERT_TRUE(client.send(fresh));
            ASSERT_TRUE(client.wait(client.received, fresh));
        }
        // Some events were accepted and drained, but the queue rejected the rest.
        EXPECT_TRUE(gate->sawPayload.load());
        EXPECT_GT(gate->executed.load(), 1000u);
        EXPECT_LT(gate->executed.load(), 65536u);
    }
}

class LoopbackObserver : public TransportObserver, public ConnectionObserver, public std::enable_shared_from_this<LoopbackObserver> {
public:
    Transport* service = nullptr;
    std::promise<uint64_t> connected;

    std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t id, ConnectionType type, moq::Version version) override
    {
        EXPECT_EQ(moq::Version::Draft22, version);
        EXPECT_EQ(type, ConnectionType::Quic);
        connected.set_value(id);
        return weak_from_this();
    }
    void onConnectionDestroy(uint64_t) override {}
};

struct QuicLoopback
{
    Certificate certificate;
    std::unique_ptr<Transport> server, client;
    uint64_t connection = 0;

    void start(LoopbackObserver& serverObserver, LoopbackObserver& clientObserver)
    {
        ASSERT_TRUE(certificate.generate(1));
        const auto port = availableLoopbackUdpPort();
        ASSERT_NE(port, 0);
        auto serverConnected = serverObserver.connected.get_future();
        auto clientConnected = clientObserver.connected.get_future();

        TransportConfig config;
        config.listenPort = port;
        config.quicThreads = 1;
        config.certFile = certificate.certPath;
        config.certKeyFile = certificate.keyPath;
        config.obs = &serverObserver;
        server.reset(Transport::create(config));
        ASSERT_NE(server, nullptr);
        serverObserver.service = server.get();
        ASSERT_TRUE(server->start());

        TransportConfig clientConfig;
        clientConfig.obs = &clientObserver;
        client.reset(Transport::create(clientConfig));
        ASSERT_NE(client, nullptr);
        clientObserver.service = client.get();
        ASSERT_TRUE(client->start());
        TransportConnConfig destination;
        destination.serverAddr = "127.0.0.1";
        destination.serverPort = port;
        connection = client->connect(destination);
        ASSERT_NE(connection, 0u);
        ASSERT_EQ(clientConnected.wait_for(4s), std::future_status::ready);
        ASSERT_EQ(clientConnected.get(), connection);
        ASSERT_EQ(serverConnected.wait_for(4s), std::future_status::ready);
        ASSERT_NE(serverConnected.get(), 0u);
    }
};

TEST(TransportQueueTest, MoqListenerRejectsUnrecognizedAlpn)
{
    Logger::instance().init(spdlog::level::off, "_native_test", "/tmp");
    Certificate certificate;
    ASSERT_TRUE(certificate.generate(1));
    Relay relay{RelayConfig("")};
    TransportConfig config;
    config.listenPort = availableLoopbackUdpPort();
    ASSERT_NE(config.listenPort, 0);
    config.quicThreads = 1;
    config.certFile = certificate.certPath;
    config.certKeyFile = certificate.keyPath;
    config.obs = &relay;
    config.quicProName = "moqt-unsupported";
    std::unique_ptr<Transport> server(Transport::create(config));
    ASSERT_NE(server, nullptr);
    EXPECT_FALSE(server->start());
}

TEST(TransportQueueTest, NativeSetupAndIndependentRequestsOverQuic)
{
    class Server final : public Relay {
    public:
        using Relay::Relay;
        std::promise<void> ready;
        void onClientSetup(Session*) override
        {
            ready.set_value();
        }
    };
    class Client final : public LoopbackObserver {
    public:
        std::promise<void> closed, setup;
        std::promise<StreamId> first, second;
        std::map<StreamId, moq::MessageDecoder> decoders;
        std::set<StreamId> replies;
        StreamId control = 0;
        void onConnectionDestroy(uint64_t) override
        {
            closed.set_value();
        }
        void onStreamCreate(uint64_t, StreamId id, MCStreamType type, CreateDir dir, bool) override
        {
            if (dir == CreateDir::Passive) {
                EXPECT_EQ(type, MCUniStream);
                EXPECT_EQ(control, 0u);
                control = id;
            }
        }
        void onStreamData(uint64_t, StreamId id, const uint8_t* bytes, size_t size, bool fin, bool) override
        {
            auto result = decoders.try_emplace(id, kCodec).first->second.process(bytes, size, fin, [&](moq::Message&& frame, size_t) {
                if (id == control) {
                    EXPECT_EQ(frame.type, moq::Type::SETUP);
                    setup.set_value();
                }
                else {
                    EXPECT_EQ(frame.type, moq::Type::REQUEST_ERROR);
                    if (auto* error = std::get_if<moq::RequestError>(&frame.body)) {
                        EXPECT_EQ(error->code, moq::RequestErrorCode::DOES_NOT_EXIST);
                    }
                    EXPECT_TRUE(replies.insert(id).second);
                }
                return true;
            });
            EXPECT_EQ(result, moq::MessageDecoder::Result::NeedInput);
            if (fin) {
                EXPECT_NE(id, control);
                ASSERT_TRUE(replies.count(id));
                (replies.size() == 1 ? first : second).set_value(id);
            }
        }
    };
    auto observer = std::make_shared<Client>();

    Logger::instance().init(spdlog::level::off, "_native_test", "/tmp");
    Certificate certificate;
    ASSERT_TRUE(certificate.generate(1));
    auto relay = std::make_shared<Server>(RelayConfig(""));
    TransportConfig config;
    config.listenPort = availableLoopbackUdpPort();
    ASSERT_NE(config.listenPort, 0);
    config.quicThreads = 1;
    config.certFile = certificate.certPath;
    config.certKeyFile = certificate.keyPath;
    config.obs = relay.get();
    std::unique_ptr<Transport> server(Transport::create(config));
    relay->setTransport(server.get());
    ASSERT_TRUE(server->start());
    TransportConfig clientConfig;
    clientConfig.obs = observer.get();
    std::unique_ptr<Transport> client(Transport::create(clientConfig));
    ASSERT_TRUE(client->start());
    TransportConnConfig destination;
    destination.serverAddr = "127.0.0.1";
    destination.serverPort = config.listenPort;
    destination.alpn = "moqt-22";
    const auto conn = client->connect(destination);
    ASSERT_NE(conn, 0u);
    ASSERT_EQ(observer->connected.get_future().wait_for(4s), std::future_status::ready);
    ASSERT_EQ(observer->setup.get_future().wait_for(4s), std::future_status::ready);
    const auto control = client->openStream(conn, MCUniStream);
    const uint8_t setup[] = {0xaf, 0, 0, 0};
    ASSERT_EQ(client->sendStream(conn, control, setup, sizeof(setup), false), 4);
    ASSERT_EQ(relay->ready.get_future().wait_for(4s), std::future_status::ready);
    const auto a = client->openStream(conn, MCBidiStream);
    const auto b = client->openStream(conn, MCBidiStream);
    ASSERT_NE(a, b);
    const uint8_t status[] = {0x0d, 0, 4, 0, 0, 0, 0};
    const uint8_t other[] = {0x0d, 0, 4, 2, 0, 0, 0};
    ASSERT_EQ(client->sendStream(conn, a, status, 2, false), 2);
    // A GOAWAY on b only concerns b. It must not drain the whole session.
    const uint8_t goAway[] = {0x10, 0, 2, 0, 0};
    ASSERT_EQ(client->sendStream(conn, b, other, sizeof(other), false), 7);
    ASSERT_EQ(client->sendStream(conn, b, goAway, sizeof(goAway), true), 5);
    auto first = observer->first.get_future();
    ASSERT_EQ(first.wait_for(4s), std::future_status::ready);
    EXPECT_EQ(first.get(), b);
    ASSERT_EQ(client->sendStream(conn, a, status + 2, 5, true), 5);
    auto second = observer->second.get_future();
    ASSERT_EQ(second.wait_for(4s), std::future_status::ready);
    EXPECT_EQ(second.get(), a);
    client->sendStream(conn, control, nullptr, 0, true);
    EXPECT_EQ(observer->closed.get_future().wait_for(4s), std::future_status::ready);
    client->stop();
    relay->stop();
    relay->setTransport(nullptr);
}

class NativeQuicTest : public ::testing::Test {
protected:
    using Bytes = std::vector<uint8_t>;
    struct Server final : Relay
    {
        using Relay::Relay;
        std::promise<void> ready;
        int setups = 0;
        void onClientSetup(Session*) override
        {
            if (++setups == 2)
                ready.set_value();
        }
    };
    struct Client final : LoopbackObserver
    {
        std::unique_ptr<Transport> endpoint;
        uint64_t conn = 0;
        std::mutex mutex;
        std::condition_variable changed;
        std::map<StreamId, Bytes> received;
        std::set<StreamId> finished;
        std::set<StreamId> closed;
        void onStreamClose(uint64_t, StreamId id, const StreamCloseStats&) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            closed.insert(id);
            changed.notify_all();
        }
        Bytes datagram;

        ~Client() override
        {
            if (endpoint)
                endpoint->stop();
        }
        void start(const TransportConnConfig& destination)
        {
            TransportConfig config;
            config.obs = this;
            endpoint.reset(Transport::create(config));
            ASSERT_TRUE(endpoint->start());
            conn = endpoint->connect(destination);
            ASSERT_NE(conn, 0u);
            ASSERT_EQ(connected.get_future().wait_for(4s), std::future_status::ready);
            send(endpoint->openStream(conn, MCUniStream), {0xaf, 0, 0, 0});
        }
        void send(StreamId id, const Bytes& bytes, bool fin = false)
        {
            ASSERT_NE(id, 0u);
            ASSERT_EQ(endpoint->sendStream(conn, id, bytes.data(), bytes.size(), fin), static_cast<ssize_t>(bytes.size()));
        }
        void onStreamData(uint64_t, StreamId id, const uint8_t* data, size_t size, bool fin, bool) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (size)
                received[id].insert(received[id].end(), data, data + size);
            if (fin)
                finished.insert(id);
            changed.notify_all();
        }
        void onDatagramRead(uint64_t, const uint8_t* data, size_t size, uint64_t, bool) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            datagram.assign(data, data + size);
            changed.notify_all();
        }
        bool wait(const std::function<bool()>& predicate)
        {
            std::unique_lock<std::mutex> lock(mutex);
            return changed.wait_for(lock, 4s, predicate);
        }
        StreamId request(const Bytes& bytes)
        {
            const auto id = endpoint->openStream(conn, MCBidiStream);
            send(id, bytes);
            return id;
        }
        StreamId receiveRequest(const Bytes& bytes)
        {
            StreamId stream = 0;
            wait([&] {
                for (const auto& [id, data] : received) {
                    if (data == bytes) {
                        stream = id;
                        return true;
                    }
                }
                return false;
            });
            if (!stream) {
                std::lock_guard<std::mutex> lock(mutex);
                ADD_FAILURE() << "Expected " << ::testing::PrintToString(bytes) << " in " << ::testing::PrintToString(received);
            }
            return stream;
        }
        bool expect(StreamId id, const Bytes& bytes)
        {
            return wait([&] { return received[id] == bytes; });
        }
    };

    Certificate certificate;
    std::shared_ptr<Server> relay;
    std::unique_ptr<Transport> server;
    std::shared_ptr<Client> pub = std::make_shared<Client>();
    std::shared_ptr<Client> sub = std::make_shared<Client>();

    void SetUp() override
    {
        Logger::instance().init(spdlog::level::off, "_native_forward_test", "/tmp");
        ASSERT_TRUE(certificate.generate(1));
        relay = std::make_shared<Server>(RelayConfig(""));
        TransportConfig config;
        config.listenPort = availableLoopbackUdpPort();
        ASSERT_NE(config.listenPort, 0);
        config.quicThreads = 2;
        config.certFile = certificate.certPath;
        config.certKeyFile = certificate.keyPath;
        config.obs = relay.get();
        server.reset(Transport::create(config));
        relay->setTransport(server.get());
        ASSERT_TRUE(server->start());
        TransportConnConfig destination;
        destination.serverAddr = "127.0.0.1";
        destination.serverPort = config.listenPort;
        ASSERT_NO_FATAL_FAILURE(pub->start(destination));
        ASSERT_NO_FATAL_FAILURE(sub->start(destination));
        ASSERT_EQ(relay->ready.get_future().wait_for(4s), std::future_status::ready);
    }

    void TearDown() override
    {
        if (relay) {
            relay->stop();
            relay->setTransport(nullptr);
        }
    }
};

TEST_F(NativeQuicTest, NativePublishSubscribeAndForwardOverQuic)
{
    // Independent wire vectors. Publish a/v with alias 128 and a track property.
    const auto p = pub->endpoint->openStream(pub->conn, MCBidiStream);
    pub->send(p, {0x1d, 0, 11, 0, 1, 1, 'a', 1, 'v', 0x80, 0x80, 0, 0x0e, 1});
    ASSERT_TRUE(pub->expect(p, {7, 0, 1, 0, 2, 0, 4, 1, 1, 0x10, 0}));
    pub->send(p, {7, 0, 1, 0});
    const auto s = sub->endpoint->openStream(sub->conn, MCBidiStream);
    sub->send(s, {3, 0, 9, 0, 1, 1, 'a', 1, 'v', 1, 0x10, 0});
    ASSERT_TRUE(sub->expect(s, {4, 0, 4, 0, 0, 0x0e, 1}));
    // Wait for the application to process the paused group before resuming
    // on another connection. The final stream count must exclude this group.
    pub->send(pub->endpoint->openStream(pub->conn, MCUniStream), {0x14, 0x80, 0x80, 98, 0, 128, 0, 1, 'x'}, true);
    const auto deadline = std::chrono::steady_clock::now() + 4s;
    for (;;) {
        auto processed = std::make_shared<std::promise<bool>>();
        ASSERT_TRUE(server->runInReactor([relay = relay, processed] {
            const auto status = relay->trackStatus({TrackNamespace({"a"}), "v"});
            processed->set_value(status && status->largest);
        }));
        auto result = processed->get_future();
        ASSERT_EQ(result.wait_until(deadline), std::future_status::ready);
        if (result.get())
            break;
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        std::this_thread::sleep_for(1ms);
    }
    sub->send(s, {2, 0, 4, 2, 1, 0x10, 1}, true);
    ASSERT_TRUE(sub->expect(s, {4, 0, 4, 0, 0, 0x0e, 1, 7, 0, 1, 0}));

    ASSERT_TRUE(pub->expect(p, {7, 0, 1, 0, 2, 0, 4, 1, 1, 0x10, 0, 2, 0, 4, 3, 1, 0x10, 1}));
    pub->send(p, {7, 0, 1, 0});

    // Both delivery modes must use the subscriber's alias.
    const auto media = pub->endpoint->openStream(pub->conn, MCUniStream);
    pub->send(media, {0x35, 0x80, 0x80, 99, 0, 0x81, 0, 2, 2, 7, 2, 'o', 'k'}, true);
    const Bytes expected{0x35, 0, 99, 0, 0x81, 0, 2, 2, 7, 2, 'o', 'k'};
    ASSERT_TRUE(sub->wait(
        [&] { return std::any_of(sub->finished.begin(), sub->finished.end(), [&](StreamId id) { return sub->received[id] == expected; }); }));
    const Bytes datagram{0x0c, 0x80, 0x80, 100, 'd'};
    ASSERT_NE(pub->endpoint->sendDatagram(pub->conn, datagram.data(), datagram.size()), static_cast<DatagramId>(-1));
    ASSERT_TRUE(sub->wait([&] { return sub->datagram == Bytes{0x0c, 0, 100, 'd'}; }));

    pub->send(p, {0xb, 0, 3, 2, 2, 0}, true);
    ASSERT_TRUE(sub->wait([&] { return sub->finished.count(s); }));
    {
        std::lock_guard<std::mutex> lock(sub->mutex);
        const auto& replies = sub->received[s];
        ASSERT_GT(replies.size(), 11u);
        moq::Message done;
        size_t consumed = 0;
        ASSERT_EQ(kCodec.decodeMessage(replies.data() + 11, replies.size() - 11, done, consumed), ErrorCode::NO_ERROR);
        ASSERT_EQ(done.type, moq::Type::PUBLISH_DONE);
        EXPECT_EQ(std::get<moq::PublishDone>(done.body).streamCount, 1u);
        EXPECT_EQ(consumed, replies.size() - 11);
    }
}

TEST_F(NativeQuicTest, NativeNamespaceRoutingAndFetchOverQuic)
{
    const auto ns = pub->request({6, 0, 7, 0, 2, 1, 'a', 1, 'b', 0});
    ASSERT_TRUE(pub->expect(ns, {7, 0, 1, 0}));
    const auto discovery = sub->request({0x50, 0, 5, 0, 1, 1, 'a', 0});
    ASSERT_TRUE(sub->expect(discovery, {7, 0, 1, 0, 8, 0, 3, 1, 1, 'b'}));
    const auto overlap = sub->request({0x50, 0, 7, 2, 2, 1, 'a', 1, 'b', 0});
    ASSERT_TRUE(sub->expect(overlap, {5, 0, 3, 0x30, 0, 0}));

    // No local publisher yet. SUBSCRIBE must go to the namespace owner.
    const auto subscription = sub->request({3, 0, 9, 4, 2, 1, 'a', 1, 'b', 1, 'v', 0});
    const auto upstream = pub->receiveRequest({3, 0, 9, 1, 2, 1, 'a', 1, 'b', 1, 'v', 0});
    ASSERT_NE(upstream, 0u);
    pub->send(upstream, {4, 0, 4, 8, 0, 0xe, 1});
    ASSERT_TRUE(sub->expect(subscription, {4, 0, 4, 0, 0, 0xe, 1}));
    const auto status = sub->request({0xd, 0, 9, 6, 2, 1, 'a', 1, 'b', 1, 'v', 0});
    ASSERT_TRUE(sub->expect(status, {7, 0, 3, 0, 0xe, 1}));

    // Fetch groups 7..8. Data may arrive before FETCH_OK on a different stream.
    const auto fetch = sub->request({0x16, 0, 15, 8, 2, 1, 'a', 1, 'b', 1, 'v', 1, 0x21, 4, 7, 0, 1, 2});
    const auto source = pub->receiveRequest({0x16, 0, 15, 3, 2, 1, 'a', 1, 'b', 1, 'v', 1, 0x21, 4, 7, 0, 1, 2});
    ASSERT_NE(source, 0u);
    const auto data = pub->endpoint->openStream(pub->conn, MCUniStream);
    // Send an explicit subgroup zero and repeat the priority. The relay encodes
    // the same objects with the downstream request ID and compact headers.
    pub->send(data, {5, 3, 0x1f, 7});
    pub->send(data, {0, 0, 128, 1, 'x', 0x10, 128, 1, 'y'}, true);
    const Bytes expected{5, 8, 0x1c, 7, 0, 128, 1, 'x', 0, 1, 'y'};
    ASSERT_TRUE(sub->wait(
        [&] { return std::any_of(sub->finished.begin(), sub->finished.end(), [&](StreamId id) { return sub->received[id] == expected; }); }));
    pub->send(source, {0x18, 0, 4, 0, 8, 2, 0}, true);
    ASSERT_TRUE(sub->expect(fetch, {0x18, 0, 4, 0, 8, 2, 0}));
    pub->endpoint->closeStream(pub->conn, ns);
    ASSERT_TRUE(sub->expect(discovery, {7, 0, 1, 0, 8, 0, 3, 1, 1, 'b', 0xe, 0, 3, 1, 1, 'b'}));
}

TEST_F(NativeQuicTest, NativeFetchCancelAndErrorOverQuic)
{
    const auto p = pub->request({0x1d, 0, 8, 0, 1, 1, 'a', 1, 'v', 12, 0});
    ASSERT_TRUE(pub->expect(p, {7, 0, 1, 0, 2, 0, 4, 1, 1, 0x10, 0}));
    pub->send(p, {7, 0, 1, 0});
    const auto fetch = sub->request({0x16, 0, 7, 0, 1, 1, 'a', 1, 'v', 0});
    const auto source = pub->receiveRequest({0x16, 0, 7, 3, 1, 1, 'a', 1, 'v', 0});
    ASSERT_NE(source, 0u);
    pub->send(source, {0x18, 0, 4, 0, 7, 1, 0}, true);
    ASSERT_TRUE(sub->expect(fetch, {0x18, 0, 4, 0, 7, 1, 0}));
    sub->endpoint->closeStream(sub->conn, fetch);
    ASSERT_TRUE(pub->wait([&] { return pub->closed.count(source); }));

    const auto retry = sub->request({0x16, 0, 7, 2, 1, 1, 'a', 1, 'v', 0});
    const auto next = pub->receiveRequest({0x16, 0, 7, 5, 1, 1, 'a', 1, 'v', 0});
    ASSERT_NE(next, 0u);
    pub->send(next, {5, 0, 3, 0x11, 0, 0}, true);
    ASSERT_TRUE(sub->expect(retry, {5, 0, 3, 0x11, 0, 0}));
    ASSERT_TRUE(sub->wait([&] { return sub->finished.count(retry); }));
}

TEST_F(NativeQuicTest, NativeTrackOffersAndNamespaceChangesOverQuic)
{
    const auto discovery = sub->request({0x50, 0, 3, 0, 0, 0});
    ASSERT_TRUE(sub->expect(discovery, {7, 0, 1, 0}));
    const auto tracks = sub->request({0x51, 0, 3, 2, 0, 0});
    ASSERT_TRUE(sub->expect(tracks, {7, 0, 1, 0}));
    const auto ns = pub->request({6, 0, 5, 0, 1, 1, 'a', 0});
    ASSERT_TRUE(pub->expect(ns, {7, 0, 1, 0}));
    ASSERT_TRUE(sub->expect(discovery, {7, 0, 1, 0, 8, 0, 3, 1, 1, 'a'}));
    const auto stream = pub->request({0x1d, 0, 8, 2, 1, 1, 'a', 1, 'v', 12, 0});
    // REQUEST_OK and the initial Forward=0 update can arrive in the same read.
    ASSERT_TRUE(pub->expect(stream, {7, 0, 1, 0, 2, 0, 4, 1, 1, 0x10, 0}));
    pub->send(stream, {7, 0, 1, 0});
    const auto offer = sub->receiveRequest({0x1d, 0, 8, 1, 1, 1, 'a', 1, 'v', 0, 0});
    ASSERT_NE(offer, 0u);
    sub->send(offer, {7, 0, 1, 0, 2, 0, 4, 4, 1, 0x10, 1});
    ASSERT_TRUE(sub->expect(offer, {0x1d, 0, 8, 1, 1, 1, 'a', 1, 'v', 0, 0, 7, 0, 1, 0}));
    // Wait for Forward=1 before publishing media on a separate stream.
    ASSERT_TRUE(pub->expect(stream, {7, 0, 1, 0, 2, 0, 4, 1, 1, 0x10, 0, 2, 0, 4, 3, 1, 0x10, 1}));
    pub->send(stream, {7, 0, 1, 0});
    pub->send(pub->endpoint->openStream(pub->conn, MCUniStream), {0x14, 12, 5, 0, 128, 0, 1, 'x'}, true);
    ASSERT_TRUE(sub->wait([&] {
        return std::any_of(sub->finished.begin(), sub->finished.end(),
                           [&](StreamId id) { return sub->received[id] == Bytes{0x14, 0, 5, 0, 128, 0, 1, 'x'}; });
    }));
}

TEST(TransportQueueTest, ExpiredConnectionObserverSkipsQueuedDataButStillReportsDestroy)
{
    struct Server final : LoopbackObserver
    {
        struct Receiver final : ConnectionObserver
        {
            explicit Receiver(Server& server) : server(server) {}
            Server& server;
            void onStreamData(uint64_t id, StreamId, const uint8_t* data, size_t size, bool, bool) override
            {
                ASSERT_TRUE(server.service->isOnApplicationThread());
                ASSERT_FALSE(received) << "Data delivered after the application released its observer";
                received = true;
                ASSERT_EQ(size, 1u);
                EXPECT_EQ(*data, 42u);
                server.awaitingSecondRead = true;
                server.firstRead.set_value();

                // Keep the application thread here until the owner has finished queuing the second read.
                ASSERT_EQ(server.secondRead.get_future().wait_for(4s), std::future_status::ready);
                ASSERT_TRUE(server.service->canCreateNewOutgoingStream(id, MCBidiStream));
                server.receiver.reset();
                server.released.set_value();
            }
            bool received = false;
        };
        std::shared_ptr<Receiver> receiver = std::make_shared<Receiver>(*this);
        std::promise<void> firstRead, released, destroyed;
        mutable std::atomic<bool> awaitingSecondRead{false};
        mutable std::promise<void> secondRead;
        size_t moqStreamLimit() const override
        {
            // The existing stream's next read is the only ingress event while the application is blocked.
            if (awaitingSecondRead.exchange(false))
                secondRead.set_value();
            return 0;
        }
        std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t id, ConnectionType, moq::Version version) override
        {
            EXPECT_EQ(moq::Version::Draft22, version);
            connected.set_value(id);
            return receiver;
        }
        void onConnectionDestroy(uint64_t) override
        {
            destroyed.set_value();
        }
    } server;
    auto client = std::make_shared<LoopbackObserver>();
    std::weak_ptr<ConnectionObserver> binding = server.receiver;
    QuicLoopback loopback;
    ASSERT_NO_FATAL_FAILURE(loopback.start(server, *client));
    const auto stream = loopback.client->openStream(loopback.connection, MCUniStream);
    ASSERT_NE(stream, 0u);
    const uint8_t data = 42;
    ASSERT_EQ(loopback.client->sendStream(loopback.connection, stream, &data, 1, false), 1);
    ASSERT_EQ(server.firstRead.get_future().wait_for(4s), std::future_status::ready);
    ASSERT_EQ(loopback.client->sendStream(loopback.connection, stream, &data, 1, true), 1);
    ASSERT_EQ(server.released.get_future().wait_for(4s), std::future_status::ready);
    loopback.client->closeConnection(loopback.connection);
    ASSERT_EQ(server.destroyed.get_future().wait_for(4s), std::future_status::ready);
    EXPECT_TRUE(binding.expired());
}

TEST(TransportQueueTest, EchoesMultipleWritesAndFinOnOneBidirectionalQuicStream)
{
    struct ReceivedStream
    {
        StreamId id = 0;
        std::vector<uint8_t> bytes;
    };

    class EchoPeer final : public LoopbackObserver {
    public:
        explicit EchoPeer(bool echo) : echo_(echo) {}
        std::promise<ReceivedStream> finished;

        void onStreamData(uint64_t conn, StreamId stream, const uint8_t* data, size_t size, bool fin, bool) override
        {
            ASSERT_FALSE(receivedFin_);
            if (!received_.id)
                received_.id = stream;
            ASSERT_EQ(stream, received_.id);
            if (size)
                received_.bytes.insert(received_.bytes.end(), data, data + size);
            if (echo_) {
                EXPECT_GT(service->sendStream(conn, stream, data, size, fin), 0);
            }
            if (fin) {
                receivedFin_ = true;
                finished.set_value(std::move(received_));
            }
        }

    private:
        const bool echo_;
        ReceivedStream received_;
        bool receivedFin_ = false;
    };

    auto serverObserver = std::make_shared<EchoPeer>(true);
    auto clientObserver = std::make_shared<EchoPeer>(false);
    auto request = serverObserver->finished.get_future();
    auto reply = clientObserver->finished.get_future();
    QuicLoopback loopback;
    ASSERT_NO_FATAL_FAILURE(loopback.start(*serverObserver, *clientObserver));

    const StreamId stream = loopback.client->openStream(loopback.connection, MCBidiStream);
    ASSERT_NE(stream, 0u);
    const std::vector<std::vector<uint8_t>> writes{{0x00, 0x01, 0xff}, {0x24}, {0x03, 0x00}};
    for (size_t i = 0; i < writes.size(); ++i) {
        const auto& bytes = writes[i];
        ASSERT_EQ(loopback.client->sendStream(loopback.connection, stream, bytes.data(), bytes.size(), i + 1 == writes.size()),
                  static_cast<ssize_t>(bytes.size()));
    }

    // QUIC can split or coalesce writes. Each future completes only upon FIN.
    const std::vector<uint8_t> expected{0x00, 0x01, 0xff, 0x24, 0x03, 0x00};
    ASSERT_EQ(request.wait_for(4s), std::future_status::ready) << "server did not receive FIN";
    EXPECT_EQ(request.get().bytes, expected);
    ASSERT_EQ(reply.wait_for(4s), std::future_status::ready) << "client did not receive FIN";
    const auto echoed = reply.get();
    EXPECT_EQ(echoed.id, stream);
    EXPECT_EQ(echoed.bytes, expected);
}

TEST(TransportQueueTest, EchoesAndClosesRepeatedBatchesOfUnidirectionalQuicStreams)
{
    class UniPeer final : public LoopbackObserver {
    public:
        explicit UniPeer(bool echo) : echo_(echo) {}

        void onStreamCreate(uint64_t, StreamId id, MCStreamType type, CreateDir direction, bool) override
        {
            ASSERT_EQ(type, MCUniStream);
            std::lock_guard<std::mutex> lock(mutex_);
            EXPECT_TRUE(streams_.emplace(id, Stream{direction, {}}).second);
        }

        void onStreamData(uint64_t conn, StreamId id, const uint8_t* data, size_t size, bool fin, bool) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = streams_.find(id);
            ASSERT_NE(it, streams_.end());
            auto& stream = it->second;
            ASSERT_EQ(stream.direction, CreateDir::Passive);
            ASSERT_FALSE(stream.fin || stream.closed);
            if (size)
                stream.bytes.insert(stream.bytes.end(), data, data + size);
            stream.fin = fin;
            if (fin && echo_) {
                const auto reply = service->openStream(conn, MCUniStream);
                ASSERT_NE(reply, 0u);
                ASSERT_NE(reply, id);
                EXPECT_EQ(service->sendStream(conn, reply, stream.bytes.data(), stream.bytes.size(), true),
                          static_cast<ssize_t>(stream.bytes.size()));
            }
        }

        void onStreamClose(uint64_t, StreamId id, const StreamCloseStats&) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = streams_.find(id);
            ASSERT_NE(it, streams_.end());
            auto& stream = it->second;
            EXPECT_FALSE(stream.closed);
            EXPECT_TRUE(stream.direction == CreateDir::Positive || stream.fin);
            stream.closed = true;
            changed_.notify_all();
        }

        bool waitForClosedStreams(size_t count)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return changed_.wait_for(lock, 4s, [&] {
                return streams_.size() == count &&
                       std::all_of(streams_.begin(), streams_.end(), [](const auto& entry) { return entry.second.closed; });
            });
        }

        std::multiset<std::vector<uint8_t>> receivedPayloads()
        {
            std::lock_guard<std::mutex> lock(mutex_);
            std::multiset<std::vector<uint8_t>> received;
            for (const auto& [id, stream] : streams_) {
                if (stream.fin)
                    received.insert(stream.bytes);
            }
            return received;
        }

    private:
        struct Stream
        {
            CreateDir direction;
            std::vector<uint8_t> bytes;
            bool fin = false;
            bool closed = false;
        };
        const bool echo_;
        std::mutex mutex_;
        std::condition_variable changed_;
        std::map<StreamId, Stream> streams_;
    };

    auto serverObserver = std::make_shared<UniPeer>(true);
    auto clientObserver = std::make_shared<UniPeer>(false);
    QuicLoopback loopback;
    ASSERT_NO_FATAL_FAILURE(loopback.start(*serverObserver, *clientObserver));

    constexpr size_t streamsPerBatch = 16;
    std::multiset<std::vector<uint8_t>> expected;
    for (size_t batch = 0; batch < 3; ++batch) {
        SCOPED_TRACE(batch);
        for (size_t i = 0; i < streamsPerBatch; ++i) {
            const auto sequence = static_cast<uint8_t>(batch * streamsPerBatch + i);
            const std::vector<uint8_t> payload{sequence, 0xa5, static_cast<uint8_t>(sequence ^ 0xff)};
            const auto stream = loopback.client->openStream(loopback.connection, MCUniStream);
            ASSERT_NE(stream, 0u);
            ASSERT_EQ(loopback.client->sendStream(loopback.connection, stream, payload.data(), payload.size(), true),
                      static_cast<ssize_t>(payload.size()));
            expected.insert(payload);
        }

        const auto totalStreams = expected.size() * 2;  // One request and one reply stream per payload.
        ASSERT_TRUE(serverObserver->waitForClosedStreams(totalStreams)) << "server still has open streams";
        ASSERT_TRUE(clientObserver->waitForClosedStreams(totalStreams)) << "client still has open streams";
        EXPECT_EQ(serverObserver->receivedPayloads(), expected);
        EXPECT_EQ(clientObserver->receivedPayloads(), expected);
    }
}

TEST(TransportQueueTest, FailedConnectReportsItsReservedIdExactlyOnce)
{
    class Client final : public Peer {
    public:
        std::promise<void> entered, resume;
        std::vector<uint64_t> errors;
        void onError(const std::string&, uint64_t id) override
        {
            errors.push_back(id);
            if (errors.size() == 1) {
                entered.set_value();
                resume.get_future().wait_for(4s);
            }
        }
    } client;
    TransportConfig config;
    config.obs = &client;
    client.service.reset(Transport::create(config));
    ASSERT_TRUE(client.service->start());
    TransportConnConfig invalid;
    invalid.serverAddr = ":::";
    invalid.serverPort = 12345;
    auto first = client.service->connect(invalid);
    ASSERT_EQ(first, 0x10001u);
    ASSERT_EQ(client.entered.get_future().wait_for(4s), std::future_status::ready);
    auto second = client.service->connect(invalid);
    EXPECT_EQ(second, 0x10002u);
    client.resume.set_value();
    client.service->stop();
    EXPECT_EQ(client.errors, (std::vector<uint64_t>{first, second}));
}

TEST(ConnIdPoolTest, ShardsOwnIndependentSlotsAndReleaseOnlyTheirOwnIds)
{
    ConnIdPool first(1), second(2);
    const auto firstId = first.acquire();
    const auto secondId = second.acquire();
    EXPECT_EQ(firstId, 0x10001u);
    EXPECT_EQ(secondId, 0x20001u);
    for (size_t i = 2; i <= 1023; ++i)
        EXPECT_EQ(first.acquire(), 0x10000u + i);
    first.release(secondId);
    EXPECT_EQ(first.acquire(), 0u);
    first.release(firstId);
    EXPECT_EQ(first.acquire(), firstId);
}

TEST(QuicUdpBatchTest, MapsPartialSendToPacketPrefix)
{
    iovec packets[] = {{nullptr, 1200}, {nullptr, 1200}, {nullptr, 700}, {nullptr, 1180}, {nullptr, 1180}, {nullptr, 1250}};
    QuicUdpBatch batch(packets, 6, nullptr, 0);
    ASSERT_EQ(batch.length, 3u);
    EXPECT_EQ(batch.sentPackets(0), 0u);
    EXPECT_EQ(batch.sentPackets(1), 3u);
    EXPECT_EQ(batch.sentPackets(2), 5u);
    EXPECT_EQ(batch.sentPackets(3), 6u);
    EXPECT_EQ(batch.messages[2].msg_hdr.msg_control, nullptr);
}

TEST(QuicUdpBatchTest, RespectsPayloadLimitAndEmptyDatagrams)
{
    iovec packets[] = {{nullptr, 32754}, {nullptr, 32754}, {nullptr, 32753}, {nullptr, 0}, {nullptr, 1200}};
    QuicUdpBatch batch(packets, 5, nullptr, 0);
    ASSERT_EQ(batch.length, 4u);
    EXPECT_EQ(batch.sentPackets(1), 1u);
    EXPECT_EQ(batch.sentPackets(2), 3u);
    EXPECT_EQ(batch.messages[2].msg_hdr.msg_control, nullptr);
}

TEST(QuicUdpBatchTest, PreservesDatagramBoundariesOnLoopback)
{
    const int fd = socket(AF_INET, SOCK_DGRAM, 0);
    ASSERT_GE(fd, 0);
    struct CloseSocket
    {
        int fd;
        ~CloseSocket()
        {
            close(fd);
        }
    } guard{fd};
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    auto* peer = reinterpret_cast<sockaddr*>(&address);
    socklen_t length = sizeof(address);
    ASSERT_EQ(bind(fd, peer, length), 0);
    ASSERT_EQ(getsockname(fd, peer, &length), 0);
    std::string payloads[] = {"abcd", "efgh", "ij", "klmnop", "qrstu", "vwxyz!"};
    iovec packets[6];
    for (size_t i = 0; i < 6; ++i)
        packets[i] = {payloads[i].data(), payloads[i].size()};
    QuicUdpBatch batch(packets, 6, peer, length);
    ASSERT_EQ(batch.length, 3u);
    ASSERT_EQ(sendmmsg(fd, batch.messages, batch.length, 0), 3);
    for (const auto& payload : payloads) {
        char buffer[32];
        auto received = recv(fd, buffer, sizeof(buffer), MSG_DONTWAIT);
        ASSERT_EQ(received, static_cast<ssize_t>(payload.size()));
        EXPECT_EQ(std::string(buffer, received), payload);
    }
}

TEST(UdpServerTest, DispatchesFullDatagramByCidAcrossReceiveBatches)
{
    constexpr unsigned shard = 17;
    constexpr unsigned packets = 33;
    std::vector<uint8_t> datagram(4097, 0x3c);
    datagram.front() = 0x40;
    ASSERT_TRUE(ShardCid::EncodePrefix(datagram.data() + 1, ShardCid::kCidLen, shard));
    ASSERT_EQ(datagram[1], 0x91);
    ASSERT_EQ(datagram[2], 0xa5);
    std::promise<void> complete;
    auto received = complete.get_future();
    unsigned delivered = 0;
    auto udp = std::make_unique<UdpServer>();
    ASSERT_TRUE(udp->init("127.0.0.1", 0));
    sockaddr_in local{};
    socklen_t length = sizeof(local);
    ASSERT_EQ(getsockname(udp->fd(), reinterpret_cast<sockaddr*>(&local), &length), 0);

    const int fd = socket(AF_INET, SOCK_DGRAM, 0);
    ASSERT_GE(fd, 0);
    std::vector<std::vector<uint8_t>> expected[18];
    for (unsigned i = 0; i < packets; ++i) {
        const unsigned target = i == 1 ? 16 : shard;
        ASSERT_TRUE(ShardCid::EncodePrefix(datagram.data() + 1, ShardCid::kCidLen, target));
        datagram[63] = static_cast<uint8_t>(i);
        const size_t sizeToSend = i == 0 ? datagram.size() : 64;
        const auto size = sendto(fd, datagram.data(), sizeToSend, 0, reinterpret_cast<const sockaddr*>(&local), sizeof(local));
        if (size == static_cast<ssize_t>(sizeToSend))
            expected[target].emplace_back(datagram.begin(), datagram.begin() + sizeToSend);
    }
    close(fd);
    ASSERT_EQ(expected[shard].size() + expected[16].size(), packets);

    unsigned batches = 0;
    unsigned next[18]{};
    ASSERT_TRUE(udp->start(18, [&](unsigned target, std::vector<UdpPacket> batch) {
        ASSERT_LT(target, 18u);
        ++batches;
        for (const auto& packet : batch) {
            ASSERT_LT(next[target], expected[target].size());
            EXPECT_EQ(packet.bytes, expected[target][next[target]++]);
            EXPECT_GT(packet.received, 0u);
            ++delivered;
        }
        if (delivered == packets)
            complete.set_value();
    }));
    EXPECT_EQ(received.wait_for(4s), std::future_status::ready);
    udp->stopReceiving();
    EXPECT_EQ(batches, 3u);  // Two shards in the first 32 datagrams, one in the final batch.
}
}  // namespace
