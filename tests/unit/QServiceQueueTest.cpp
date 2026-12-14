// SPDX-License-Identifier: MIT
#include "MoqLogger.h"
#include "MoqMessage.h"
#include "TestCertificate.h"
#include "quic_server/ConnIdPool.h"
#include "quic_server/QService.h"
#include "quic_server/ShardCid.h"
#include "quic_server/io/UdpServer.h"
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

class Peer : public QServiceObserver {
public:
    std::unique_ptr<QService> service;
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

    struct Receiver final : QConnectionObserver
    {
        Receiver(Peer& peer, uint64_t id) : peer(peer), connection(id) {}
        Peer& peer;
        uint64_t connection;
        StreamId controlStream = 0;
        bool acceptSignal(StreamId stream, bool) override
        {
            EXPECT_TRUE(peer.service->isOnApplicationThread());
            controlStream = stream;
            return true;
        }
        void onClientSetup(const ClientSetup&) override
        {
            EXPECT_TRUE(peer.service->isOnApplicationThread());
            peer.service->bindInboundAlias(connection, 1, 1);
            const uint8_t byte = 42;
            peer.service->sendStream(connection, controlStream, &byte, 1, false);
        }
        std::optional<MediaStreamContext> subgroup;
        void onSubgroupBegin(MediaStreamContext stream, const SubgroupHeader&, const SubgroupOptions&, uint64_t) override
        {
            subgroup = stream;
        }
        void onObjectHeader(MediaStreamContext stream, const SubgroupHeader&, const SubgroupObjectHeader&) override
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
        }
        void onObjectPayload(MediaStreamContext stream,
                             const SubgroupHeader&,
                             const SubgroupObjectHeader&,
                             const uint8_t* data,
                             size_t size,
                             bool,
                             bool) override
        {
            auto* gate = peer.mediaGate.load();
            if (size && !gate->sawPayload.exchange(true)) {
                // The owner has already closed the saturated peer before the application resumes.
                EXPECT_EQ(connection, gate->connectionId);
                ASSERT_TRUE(subgroup);
                EXPECT_EQ(stream.id, subgroup->id);
                EXPECT_EQ(stream.beforeSetup, subgroup->beforeSetup);
                ASSERT_EQ(size, 1u);
                EXPECT_EQ(data[0], 42u);
            }
        }
        void onStreamData(uint64_t id, StreamId stream, const uint8_t* data, size_t size, bool end, bool) override
        {
            EXPECT_EQ(id, connection);
            if (size == 1 && *data == 42)
                peer.record(peer.received, id);
        }
    };
    std::map<uint64_t, std::shared_ptr<Receiver>> receivers;

    std::weak_ptr<QConnectionObserver> onConnectionCreate(uint64_t id, ConnectionType) override
    {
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
        auto& stream = controlStreams[id];
        if (!stream)
            stream = service->openStream(id, MCBidiStream);
        ClientSetup setup;
        setup.supportedVersions = {kRelayMoqVersion};
        MoqMsgWriter writer;
        writer.setVersion(kRelayMoqVersion);
        uint8_t bytes[128];
        ErrorCode code = ErrorCode::NO_ERROR;
        const int size = writer.writeClientSetup(bytes, sizeof(bytes), setup, code);
        return stream && size > 0 && service->sendStream(id, stream, bytes, size, false) == size;
    }
    std::map<uint64_t, StreamId> controlStreams;

    bool sendSubgroup(uint64_t id)
    {
        MoqMsgWriter writer;
        writer.setVersion(kRelayMoqVersion);
        SubgroupHeader subgroup{static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG), TrackAlias(1), 0, 0, 128};
        SubgroupObjectHeader object{};
        object.payloadLength = 1;
        uint8_t header[64];
        const int prefix = writer.writeSubgroupHeader(header, sizeof(header), subgroup);
        if (prefix <= 0)
            return false;
        std::vector<uint8_t> data(header, header + prefix);
        const int size = writer.writeSubgroupObjectHeader(header, sizeof(header), subgroup, object);
        if (size <= 0)
            return false;
        for (size_t i = 0; i < 65536; ++i) {
            data.insert(data.end(), header, header + size);
            data.push_back(42);
        }
        auto stream = service->openStream(id, MCUniStream);
        return stream && service->sendStream(id, stream, data.data(), data.size(), true) == static_cast<ssize_t>(data.size());
    }
};

TEST(QServiceQueueTest, FullApplicationQueueClosesPeerRecoversAndDrainsOnStop)
{
    MoqLogger::instance().init(spdlog::level::off, "_queue_test", "/tmp");
    Certificate certificate;
    ASSERT_TRUE(certificate.generate(1));
    const auto port = availableLoopbackUdpPort();
    ASSERT_NE(port, 0);

    QueueGate disconnect, shutdown;
    Peer server, client;
    QServiceConfig config;
    config.certFile = certificate.certPath;
    config.certKeyFile = certificate.keyPath;
    config.listenPort = port;
    config.quicThreads = 2;
    config.obs = &server;
    server.decodeMoq = true;
    server.service.reset(QService::create(config));
    ASSERT_TRUE(server.service->start());
    QServiceConnConfig destination;
    destination.serverAddr = "127.0.0.1";
    destination.serverPort = config.listenPort;
    config.listenPort = 0;
    config.obs = &client;
    client.service.reset(QService::create(config));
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

class LoopbackObserver : public QServiceObserver, public QConnectionObserver, public std::enable_shared_from_this<LoopbackObserver> {
public:
    QService* service = nullptr;
    std::promise<uint64_t> connected;

    std::weak_ptr<QConnectionObserver> onConnectionCreate(uint64_t id, ConnectionType type) override
    {
        EXPECT_EQ(type, ConnectionType::Quic);
        connected.set_value(id);
        return weak_from_this();
    }
    void onConnectionDestroy(uint64_t) override {}
};

struct QuicLoopback
{
    Certificate certificate;
    std::unique_ptr<QService> server, client;
    uint64_t connection = 0;

    void start(LoopbackObserver& serverObserver, LoopbackObserver& clientObserver)
    {
        ASSERT_TRUE(certificate.generate(1));
        const auto port = availableLoopbackUdpPort();
        ASSERT_NE(port, 0);
        auto serverConnected = serverObserver.connected.get_future();
        auto clientConnected = clientObserver.connected.get_future();

        QServiceConfig config;
        config.listenPort = port;
        config.quicThreads = 1;
        config.certFile = certificate.certPath;
        config.certKeyFile = certificate.keyPath;
        config.obs = &serverObserver;
        server.reset(QService::create(config));
        ASSERT_NE(server, nullptr);
        serverObserver.service = server.get();
        ASSERT_TRUE(server->start());

        QServiceConfig clientConfig;
        clientConfig.obs = &clientObserver;
        client.reset(QService::create(clientConfig));
        ASSERT_NE(client, nullptr);
        clientObserver.service = client.get();
        ASSERT_TRUE(client->start());
        QServiceConnConfig destination;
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

TEST(QServiceQueueTest, ExpiredConnectionObserverSkipsQueuedDataButStillReportsDestroy)
{
    struct Server final : LoopbackObserver
    {
        struct Receiver final : QConnectionObserver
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
        std::weak_ptr<QConnectionObserver> onConnectionCreate(uint64_t id, ConnectionType) override
        {
            connected.set_value(id);
            return receiver;
        }
        void onConnectionDestroy(uint64_t) override
        {
            destroyed.set_value();
        }
    } server;
    auto client = std::make_shared<LoopbackObserver>();
    std::weak_ptr<QConnectionObserver> binding = server.receiver;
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

TEST(QServiceQueueTest, EchoesMultipleWritesAndFinOnOneBidirectionalQuicStream)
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

TEST(QServiceQueueTest, EchoesAndClosesRepeatedBatchesOfUnidirectionalQuicStreams)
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

TEST(QServiceQueueTest, FailedConnectReportsItsReservedIdExactlyOnce)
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
    QServiceConfig config;
    config.obs = &client;
    client.service.reset(QService::create(config));
    ASSERT_TRUE(client.service->start());
    QServiceConnConfig invalid;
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

TEST(UdpServerTest, DispatchesFullDatagramByCidAcrossReceiveBatches)
{
    constexpr unsigned shard = 17;
    constexpr unsigned packets = 33;
    std::vector<uint8_t> datagram(4096, 0x3c);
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
    unsigned sent = 0;
    for (unsigned i = 0; i < packets; ++i) {
        const size_t sizeToSend = i == 0 ? datagram.size() : 64;
        const auto size = sendto(fd, datagram.data(), sizeToSend, 0, reinterpret_cast<const sockaddr*>(&local), sizeof(local));
        if (size == static_cast<ssize_t>(sizeToSend))
            ++sent;
    }
    close(fd);
    ASSERT_EQ(sent, packets);

    ASSERT_TRUE(udp->start(18, [&](unsigned target, std::vector<uint8_t> data, const sockaddr_in&, uint64_t) {
        EXPECT_EQ(target, shard);
        const size_t expectedSize = delivered == 0 ? datagram.size() : 64;
        EXPECT_EQ(data.size(), expectedSize);
        if (data.size() == expectedSize) {
            EXPECT_TRUE(std::equal(data.begin(), data.end(), datagram.begin()));
        }
        if (++delivered == packets)
            complete.set_value();
    }));
    EXPECT_EQ(received.wait_for(4s), std::future_status::ready);
}
}  // namespace
