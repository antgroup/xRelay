// SPDX-License-Identifier: MIT
#include "transport/Transport.h"
#include "protocol/MoqStream.h"
#include "transport/io/UdpServer.h"
#include "transport/quic/QuicClient.h"
#include "transport/quic/QuicServer.h"
#include "transport/reactor/QueueTask.h"
#include "transport/reactor/Reactor.h"
#include "transport/websocket/WebSocketServer.h"
#include "util/Util.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <future>
#include <memory>
#include <mutex>
#include <openssl/rand.h>
#include <optional>
#include <thread>
#include <unordered_map>
#ifdef __linux__
#include <sched.h>
#endif

int TransportConfig::resolvedQuicThreads() const
{
    if (quicThreads > 0)
        return quicThreads;
    unsigned available = std::max(1u, std::thread::hardware_concurrency());
#ifdef __linux__
    cpu_set_t cpus;
    CPU_ZERO(&cpus);
    if (sched_getaffinity(0, sizeof(cpus), &cpus) == 0)
        available = std::max(1, CPU_COUNT(&cpus));
#endif
    return std::min(available, 16u);
}

namespace {
constexpr size_t queueLimit = 16 * 1024 * 1024;
constexpr size_t taskCharge = 256;

size_t propertyBytes(const moq::Properties& properties)
{
    size_t bytes = properties.size() * sizeof(moq::KeyValue);
    for (const auto& property : properties) {
        if (const auto* value = std::get_if<std::string>(&property.value))
            bytes += value->size();
    }
    return bytes;
}

// Typed callbacks run synchronously inside one receive call on the transport owner.
// Keep its WS receipt charged until every application event from that read has drained.
struct ReceiveScope
{
    ReceiveScope(Connection& connection, WebSocketServer::Receipt receipt = {})
        : connection(connection), receipt(std::move(receipt)), previous(current)
    {
        current = this;
    }
    ~ReceiveScope()
    {
        current = previous;
    }
    ReceiveScope(const ReceiveScope&) = delete;
    ReceiveScope& operator=(const ReceiveScope&) = delete;
    Connection& connection;
    WebSocketServer::Receipt receipt;
    inline static thread_local ReceiveScope* current = nullptr;

private:
    ReceiveScope* previous;
};

struct TaskCharge
{
    TaskCharge(const std::shared_ptr<std::atomic<size_t>>& counter, size_t bytes) : counter(counter), bytes(bytes) {}
    TaskCharge(TaskCharge&&) = default;
    ~TaskCharge()
    {
        if (counter)
            counter->fetch_sub(bytes);
    }

    std::shared_ptr<std::atomic<size_t>> counter;
    size_t bytes;
};

// Every cross-thread payload and task slot stays charged until execution or discard.
class TaskQueue : public ReactorObserver {
public:
    std::unique_ptr<Reactor> reactor;
    std::shared_ptr<std::atomic<size_t>> pendingBytes = std::make_shared<std::atomic<size_t>>(0);
    bool create(Reactor::QueueType type = Reactor::QueueType::EventFd)
    {
        reactor.reset(Reactor::create());
        return reactor && reactor->enableQueue(this, this, type);
    }
    template <class Operation>
    bool post(Operation operation, size_t bytes = 0, std::vector<void*>* batch = nullptr, QueueTask::Drive drive = QueueTask::Drive::Immediate)
    {
        const size_t charge = bytes + taskCharge;
        if (bytes > queueLimit || charge > queueLimit)
            return false;
        size_t used = pendingBytes->load();
        do {
            if (used > queueLimit - charge)
                return false;
        } while (!pendingBytes->compare_exchange_weak(used, used + charge));
        std::unique_ptr<QueueTask> task(
            QueueTask::create([ticket = TaskCharge(pendingBytes, charge), operation = std::move(operation)]() mutable { operation(); }));
        task->drive = batch ? QueueTask::Drive::None : drive;
        if (batch) {
            batch->push_back(task.get());
        }
        else if (!reactor || reactor->pushQueue(task.get()) != 0)
            return false;
        task.release();
        return true;
    }
    void drain()
    {
        if (!reactor)
            return;
        for (;;) {
            auto tasks = reactor->takePendingQueueItems();
            if (tasks.empty())
                break;
            for (auto* task : tasks)
                onQueueData(task, nullptr);
            onQueueBatchEnd();
        }
    }
    bool onQueueData(void* data, void*) override
    {
        std::unique_ptr<QueueTask> task(static_cast<QueueTask*>(data));
        if (task)
            task->run();
        return true;
    }
    bool onReadable(int, void*) override
    {
        return true;
    }
    bool onWritable(int, void*) override
    {
        return true;
    }
    bool onTimeout(int) override
    {
        return true;
    }
    bool onTimerOnce(uint64_t, void*) override
    {
        return true;
    }
};
class TransportImpl;
struct Owner;
struct ConnectionEntry
{
    Connection* conn = nullptr;  // dereferenced only by owner
    std::shared_ptr<void> lifecycle;
    bool announced = false;
    bool sessionReady = false;  // receive-time setup state, owned by owner
    std::atomic<bool> closed{false};
    std::atomic<bool> closeQueued{false};
};
struct Owner final : TaskQueue, QuicServerObserver, QuicClientObserver, TransportConnectionObserver, QuicStreamObserver
{
    explicit Owner(uint32_t shard) : ids(shard) {}

    TransportImpl* service = nullptr;
    ConnIdPool ids;
    std::mutex registryMutex;
    std::unordered_map<uint64_t, std::shared_ptr<ConnectionEntry>> connections;

    std::unique_ptr<QuicServer> server;
    std::unique_ptr<QuicClient> client;

    // Protected by TransportImpl::submitMutex_. Each task already holds its own budget.
    std::vector<void*> fanoutTasks;

    void flushFanout()
    {
        if (fanoutTasks.empty())
            return;
        // H3 writes need an engine turn after each submitted group, even if the last task skips a closed connection.
        static_cast<QueueTask*>(fanoutTasks.back())->drive = QueueTask::Drive::Immediate;
        if (reactor->pushQueueBatch(fanoutTasks) != 0) {
            for (auto* task : fanoutTasks)
                delete static_cast<QueueTask*>(task);
        }
        fanoutTasks.clear();
    }
    std::shared_ptr<ConnectionEntry> find(uint64_t id)
    {
        std::lock_guard<std::mutex> lock(registryMutex);
        const auto it = connections.find(id);
        return it == connections.end() ? nullptr : it->second;
    }
    size_t connectionCount()
    {
        std::lock_guard<std::mutex> lock(registryMutex);
        return connections.size();
    }
    void stop()
    {
        if (reactor)
            reactor->stop();
        drain();
        if (client)
            client->stop();
        if (server)
            server->stop();
        drain();  // Transport destruction defers connection and stream deletion.
    }
    bool onQueueData(void* data, void* context) override
    {
        const auto drive = data ? static_cast<QueueTask*>(data)->drive : QueueTask::Drive::Immediate;
        if (server && drive != QueueTask::Drive::Receive)
            server->finishReceive();
        const bool keep = TaskQueue::onQueueData(data, context);
        if (server && drive == QueueTask::Drive::Immediate)
            server->loop();
        return keep;
    }
    void onQueueBatchEnd() override
    {
        if (server)
            server->finishReceive();
    }
    void onConnectionCreate(Connection*) override;
    void onConnectionDestroy(Connection*) override;
    void onError(const std::string&, uint64_t) override;
    void onStreamCreate(Connection*, StreamId) override;
    void onStreamClose(Connection*, StreamId, const StreamCloseStats&) override;
    void onData(Connection*, StreamId, const uint8_t*, size_t, bool) override;
    void onDatagramRead(Connection*, const uint8_t*, size_t, uint64_t) override;
    void onMaxStreamsUpdate(Connection*, MCStreamType, uint64_t) override;
};

class TransportImpl final : public Transport, public MoqIngressObserver, public TaskQueue {
public:
    explicit TransportImpl(const TransportConfig& config) : config_(config) {}
    ~TransportImpl() override
    {
        stop();
    }
    bool start() override
    {
        if (!stopping_)
            return true;
        // Raw byte observers may register their own ALPN. Only accept the MoQT
        // identifier when the transport is responsible for decoding frames.
        if (config_.listenPort > 0 && moqStreamLimit() && config_.quicProName != kMoqProtocol.alpn)
            return false;
        stopping_ = false;
        if (!TaskQueue::create(Reactor::QueueType::CondVar)) {
            stop();
            return false;
        }
        std::array<uint8_t, 48> ticketKey{};
        unsigned count = 0;
        if (config_.listenPort > 0) {
            count = config_.resolvedQuicThreads();
            if (count > 16) {
                stop();
                return false;
            }
            if (RAND_bytes(ticketKey.data(), ticketKey.size()) != 1) {
                stop();
                return false;
            }
            udp_ = std::make_unique<UdpServer>();
            if (!udp_->init(config_.listenAddr, config_.listenPort)) {
                stop();
                return false;
            }
        }
        for (unsigned i = 0; i < count; ++i) {
            owners_.push_back(std::make_unique<Owner>(i + 1));
            auto& owner = *owners_.back();
            owner.service = this;
            if (!owner.create()) {
                stop();
                return false;
            }
            QuicServer::QuicServerConfig cfg;
            cfg.type = config_.type;
            cfg.addr = config_.listenAddr;
            cfg.port = config_.listenPort;
            cfg.certFile = config_.certFile;
            cfg.certKeyFile = config_.certKeyFile;
            cfg.quicProName = config_.quicProName;
            cfg.logLevel = config_.logLevel;
            cfg.shardIndex = i;
            cfg.sessionTicketKey = ticketKey;
            cfg.hasSharedTicketKey = true;
            cfg.obs = &owner;
            cfg.acquireConnId = [&owner] { return owner.ids.acquire(); };
            cfg.sharedUdpFd = udp_->fd();
            owner.server.reset(QuicServer::create(cfg));
            if (!owner.server || !owner.server->start(owner.reactor.get()) || !owner.reactor->start("quic-server-" + std::to_string(i))) {
                stop();
                return false;
            }
        }
        clientOwner_ = std::make_unique<Owner>(count + 1);
        clientOwner_->service = this;
        if (!clientOwner_->create()) {
            stop();
            return false;
        }
        QuicClient::QuicClientConfig cfg;
        cfg.type = config_.type;
        cfg.logLevel = config_.logLevel;
        cfg.obs = clientOwner_.get();
        clientOwner_->client.reset(QuicClient::create(cfg));
        if (!clientOwner_->client || !clientOwner_->client->start(clientOwner_->reactor.get()) || !clientOwner_->reactor->start("quic-client")) {
            stop();
            return false;
        }
        if (!reactor->start("relay-application")) {
            stop();
            return false;
        }
        if (udp_ && !udp_->start(count, [this](unsigned shard, std::vector<UdpPacket> packets) {
                auto* owner = owners_[shard].get();
                size_t size = packets.capacity() * sizeof(UdpPacket);
                for (const auto& packet : packets)
                    size += packet.bytes.size();
                owner->post([owner, packets = std::move(packets)] { owner->server->processPackets(packets); }, size, nullptr,
                            QueueTask::Drive::Receive);
            })) {
            stop();
            return false;
        }
        return startWebSocket();
    }
    uint64_t connect(const TransportConnConfig& config) override
    {
        if (config.tokenLen > queueLimit - taskCharge || (config.tokenLen && !config.token))
            return 0;
        std::vector<unsigned char> token;
        if (config.token && config.tokenLen)
            token.assign(config.token, config.token + config.tokenLen);
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_ || !clientOwner_)
            return 0;
        Owner* owner = clientOwner_.get();
        const auto id = owner->ids.acquire();
        if (!id)
            return 0;
        owner->flushFanout();
        bool accepted = owner->post(
            [owner, id, config, token = std::move(token)] {
                QuicClientConnConfig cfg;
                cfg.serverAddr = config.serverAddr;
                cfg.serverPort = config.serverPort;
                cfg.serverHost = config.serverHost;
                cfg.alpn = config.alpn;
                cfg.userData = config.userData;
                cfg.token = token.empty() ? nullptr : token.data();
                cfg.tokenLen = token.size();
                cfg.connId = id;
                owner->client->connect(cfg);
            },
            config.tokenLen);
        if (!accepted)
            owner->ids.release(id);
        return accepted ? id : 0;
    }
    void closeConnection(uint64_t id, uint16_t code = 1000) override
    {
        if (auto ws = webSocket(id)) {
            ws->closeConnection(id, code);
            return;
        }
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_)
            return;
        auto* owner = ownerOf(id);
        auto entry = owner ? owner->find(id) : nullptr;
        if (!entry || entry->closed || entry->closeQueued.exchange(true))
            return;
        owner->flushFanout();
        // Coalesce close and use its lifetime reservation, so a full data queue cannot lose it.
        auto* task = QueueTask::create([entry, code] {
            if (entry->conn && !entry->closed) {
                if (code == 1000)
                    entry->conn->close();
                else
                    entry->conn->closeWithError(code);
            }
        });
        if (owner->reactor->pushQueue(task) != 0) {
            entry->closeQueued = false;
            delete task;
        }
    }
    bool isConnectionClosed(uint64_t id) override
    {
        if (auto ws = webSocket(id))
            return ws->query<bool>(id, [](auto& conn) { return conn.isClosed(); }, true);
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_)
            return true;
        auto* owner = ownerOf(id);
        auto entry = owner ? owner->find(id) : nullptr;
        return !entry || entry->closed || entry->closeQueued;
    }
    void setSessionReady(uint64_t id) override
    {
        if (auto ws = webSocket(id)) {
            ws->setSessionReady(id);
            return;
        }
        if (!submit(id, [this, id](Connection&) {
                if (auto entry = ownerOf(id)->find(id))
                    entry->sessionReady = true;
            }))
            closeConnection(id);
    }
    void bindInboundAlias(uint64_t id, uint64_t alias, uint64_t publicationId) override
    {
        updateInboundState(id, [alias, publicationId](Connection& conn) { conn.bindInboundAlias(alias, publicationId); });
    }
    void unbindInboundAlias(uint64_t id, uint64_t alias, uint64_t publicationId) override
    {
        updateInboundState(id, [alias, publicationId](Connection& conn) { conn.unbindInboundAlias(alias, publicationId); });
    }
    void scanIdleStreams(uint64_t id) override
    {
        const auto now = std::chrono::steady_clock::now();
        if (auto ws = webSocket(id)) {
            ws->scanIdleStreams(id, now);
        }
        else {
            submit(id, [now](Connection& connection) { connection.scanIdleStreams(now); });
        }
    }
    void updateInboundState(uint64_t id, const std::function<void(Connection&)>& update)
    {
        auto apply = [update](Connection& conn) {
            ReceiveScope receive(conn);
            update(conn);
        };
        if (auto ws = webSocket(id)) {
            if (!ws->submit(id, {}, [apply](auto& conn, const auto&) { apply(conn); }))
                closeConnection(id);
        }
        else if (!submit(id, std::move(apply)))
            closeConnection(id);
    }

    StreamId openStream(uint64_t id, MCStreamType type, std::optional<moq::Type> requestType) override
    {
        if (auto ws = webSocket(id))
            return ws->openStream(id, type, requestType);
        if (type != MCUniStream && type != MCBidiStream)
            return 0;
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_)
            return 0;
        auto* owner = ownerOf(id);
        if (!owner)
            return 0;
        owner->flushFanout();
        std::shared_ptr<ConnectionEntry> entry;
        StreamId streamId;
        {
            std::lock_guard<std::mutex> registry(owner->registryMutex);
            const auto it = owner->connections.find(id);
            if (it == owner->connections.end() || it->second->closeQueued)
                return 0;
            entry = it->second;
            // Only the ID allocator is accessed off-owner. The registry lock
            // keeps the connection live until the ID has been reserved.
            streamId = entry->conn->allocateStreamId();
        }
        return owner->post([this, entry, id, streamId, type, requestType] {
            if (auto* conn = entry->conn; conn && !entry->closed && !conn->openStreamWithId(streamId, type, requestType)) {
                if (!emit(id, [id, streamId, type](ConnectionObserver& obs) { obs.onStreamOpenFailed(id, streamId, type); }))
                    conn->close();
            }
        }) ?
                   streamId :
                   0;
    }
    void closeStream(uint64_t id, StreamId stream, uint64_t reason) override
    {
        if (auto ws = webSocket(id)) {
            ws->resetStream(id, stream, reason);
            return;
        }
        if (!submit(id, [stream, reason](Connection& conn) { conn.closeStream(stream, reason); }))
            closeConnection(id);
    }
    bool canCreateNewOutgoingStream(uint64_t id, MCStreamType type) override
    {
        if (auto ws = webSocket(id))
            return ws->query<bool>(id, [type](auto& conn) { return conn.canCreateNewOutgoingStream(type); }, false);
        return query<bool>(id, [type](Connection& conn) { return conn.canCreateNewOutgoingStream(type); }, false);
    }
    ssize_t sendStream(uint64_t id, StreamId stream, const uint8_t* data, size_t size, bool end) override
    {
        if (size > static_cast<size_t>(config_.websocket.maxPendingBytes) && webSocket(id))
            return -1;
        auto write = [stream, end](Connection& conn, const auto& payload) {
            if (conn.transType() == QuicConnTypeWebSocket) {
                static_cast<WebSocketConnection&>(conn).sendApplicationStream(stream, payload.data(), payload.size(), end);
            }
            else {
                conn.sendStream(stream, payload.data(), payload.size(), end);
            }
        };
        return postWrite(id, stream, data, size, write);
    }

    void expireSubgroup(uint64_t id, const SubgroupHeader& subgroup) override
    {
        updateInboundState(id, [subgroup](Connection& conn) { conn.expireSubgroup(subgroup); });
    }
    std::optional<uint64_t> subscriptionStreamCount(uint64_t id, uint64_t alias) override
    {
        auto count = [alias](Connection& conn) { return conn.subscriptionStreamCount(alias); };
        if (auto ws = webSocket(id))
            return ws->query<std::optional<uint64_t>>(id, count, {});
        return query<std::optional<uint64_t>>(id, count, {});
    }
    void releaseSubgroups(uint64_t id, uint64_t alias) override
    {
        auto release = [alias](Connection& conn) { conn.releaseSubgroups(alias); };
        if (auto ws = webSocket(id)) {
            if (!ws->submit(id, {}, [release](auto& conn, const auto&) { release(conn); }))
                closeConnection(id);
        }
        else if (!submit(id, release))
            closeConnection(id);
    }
    ssize_t relaySubgroupBegin(uint64_t id, const SubgroupHeader& subgroup) override
    {
        return writeSubgroup(id, [subgroup](Connection& conn) { return conn.relaySubgroupBegin(subgroup); });
    }
    ssize_t
    relayObjectBegin(uint64_t id, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, const SharedPayload& payload, bool fin) override
    {
        if (!payload || (payload->size() > static_cast<size_t>(config_.websocket.maxPendingBytes) && webSocket(id)))
            return -1;
        return writeSubgroup(
            id, [subgroup, object, payload, fin](Connection& conn) { return conn.relayObjectBegin(subgroup, object, payload, fin); },
            propertyBytes(object.properties) + payload->size());
    }
    ssize_t relayObjectStatus(uint64_t id, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override
    {
        return writeSubgroup(
            id, [subgroup, object](Connection& conn) { return conn.relayObjectStatus(subgroup, object); }, propertyBytes(object.properties));
    }
    ssize_t relayObjectPayload(uint64_t id, const SubgroupHeader& subgroup, const SharedPayload& payload, bool fin) override
    {
        if (!payload)
            return -1;
        const auto size = payload->size();
        if (!size && !fin)
            return 0;
        if (size > static_cast<size_t>(config_.websocket.maxPendingBytes) && webSocket(id))
            return -1;
        // Charge every subscriber for the full fragment even though the task only captures a reference.
        const auto admitted =
            writeSubgroup(id, [subgroup, payload = payload, fin](Connection& conn) { return conn.relayObjectPayload(subgroup, payload, fin); }, size);
        return admitted > 0 && size ? static_cast<ssize_t>(size) : admitted;
    }
    ssize_t relayEndOfStream(uint64_t id, const SubgroupHeader& subgroup) override
    {
        return writeSubgroup(id, [subgroup](Connection& conn) { return conn.relayEndOfStream(subgroup); });
    }

    void setFetchDescending(uint64_t id, uint64_t request, bool enabled) override
    {
        updateInboundState(id, [request, enabled](Connection& conn) { conn.setFetchDescending(request, enabled); });
    }
    ssize_t relayFetchStreamBegin(uint64_t id, uint64_t requestId, GroupOrder order, std::optional<uint64_t> fillAlias) override
    {
        return writeFetch(id, requestId, nullptr, 0, [requestId, order, fillAlias](Connection& conn, const auto&) {
            return conn.relayFetchStreamBegin(requestId, order, fillAlias);
        });
    }
    ssize_t relayFetchObjectHeader(uint64_t id, uint64_t requestId, const FetchObjectHeader& object) override
    {
        return writeFetch(
            id, requestId, nullptr, 0, [requestId, object](Connection& conn, const auto&) { return conn.relayFetchObjectHeader(requestId, object); },
            propertyBytes(object.properties));
    }
    ssize_t relayFetchObjectPayload(uint64_t id, uint64_t requestId, const uint8_t* data, size_t size, bool fin) override
    {
        return writeFetch(id, requestId, data, size, [requestId, fin](Connection& conn, const auto& bytes) {
            return conn.relayFetchObjectPayload(requestId, bytes.data(), bytes.size(), fin);
        });
    }
    ssize_t relayFetchStreamEnd(uint64_t id, uint64_t requestId) override
    {
        return writeFetch(
            id, requestId, nullptr, 0, [requestId](Connection& conn, const auto&) { return conn.relayFetchStreamEnd(requestId); }, 0, true);
    }
    void relayFetchAbort(uint64_t id, uint64_t requestId, uint64_t reason) override
    {
        const auto ret =
            postWrite(id, 0, nullptr, 0, [requestId, reason](Connection& conn, const auto&) { conn.relayFetchAbort(requestId, reason); });
        if (ret < 0)
            closeConnection(id);
    }

    DatagramId sendDatagram(uint64_t id, const uint8_t* data, size_t size) override
    {
        if ((!size || size >= static_cast<size_t>(config_.websocket.maxMessageBytes)) && webSocket(id))
            return static_cast<DatagramId>(-1);
        const auto accepted = postWrite(id, 0, data, size, [](Connection& conn, const auto& payload) {
            if (conn.sendDatagram(payload.data(), payload.size()) == static_cast<DatagramId>(-1) && conn.transType() == QuicConnTypeWebSocket)
                conn.close();
        });
        return accepted < 0 ? static_cast<DatagramId>(-1) : size;
    }
    ssize_t relayDatagram(uint64_t id, const DatagramObjectHeader& header, const uint8_t* payload, size_t size) override
    {
        if (size >= static_cast<size_t>(config_.websocket.maxMessageBytes) && webSocket(id))
            return -1;
        return postWrite(
            id, 0, payload, size,
            [header](Connection& conn, const auto& bytes) {
                if (conn.relayDatagram(header, bytes.data(), bytes.size()) < 0 && conn.transType() == QuicConnTypeWebSocket)
                    conn.close();
            },
            sizeof(header) + propertyBytes(header.properties));
    }

    template <class Write>
    ssize_t writeSubgroup(uint64_t id, Write write, size_t extra = 0)
    {
        const auto ret = postWrite(
            id, 0, nullptr, 0,
            [write = std::move(write)](Connection& conn, const auto&) {
                if (write(conn) == -ENOSPC) {
                    if (conn.transType() == QuicConnTypeWebSocket)
                        static_cast<WebSocketConnection&>(conn).close(4003);
                    else
                        conn.close();
                }
            },
            extra);
        if (ret < 0)
            closeConnection(id);
        return ret;
    }
    template <class Write>
    ssize_t writeFetch(uint64_t id, uint64_t requestId, const uint8_t* data, size_t size, Write write, size_t extra = 0, bool terminal = false)
    {
        return postWrite(
            id, 0, data, size,
            [this, requestId, write = std::move(write), terminal](Connection& conn, const auto& bytes) {
                const bool success = write(conn, bytes) > 0;
                if (!success)
                    conn.relayFetchAbort(requestId);
                if ((!success || terminal) &&
                    !emit(conn.getConnId(), [requestId, success](ConnectionObserver& obs) { obs.onFetchSendResult(requestId, success); }))
                    conn.close();
            },
            extra);
    }
    template <class Write>
    ssize_t postWrite(uint64_t id, StreamId stream, const uint8_t* data, size_t size, Write write, size_t extra = 0)
    {
        if ((!data && size) || extra > queueLimit - taskCharge || size > queueLimit - taskCharge - extra)
            return -1;
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        if (auto ws = webSocket(id)) {
            return ws->submit(id, std::move(bytes), std::move(write), stream, extra) ? static_cast<ssize_t>(size ? size : 1) : -1;
        }
        return submit(
                   id, [bytes = std::move(bytes), write = std::move(write)](Connection& conn) { write(conn, bytes); }, size + extra) ?
                   static_cast<ssize_t>(size ? size : 1) :
                   -1;
    }

    size_t getConnectionCount() override
    {
        std::lock_guard<std::mutex> admission(submitMutex_);
        if (stopping_)
            return 0;
        std::lock_guard<std::mutex> lock(registryMutex_);
        size_t count = websocketIds_.size();
        for (const auto& owner : owners_)
            count += owner->connectionCount();
        return count + (clientOwner_ ? clientOwner_->connectionCount() : 0);
    }
    bool getConnStats(uint64_t id, std::function<void(ConnStats)> callback) override
    {
        if (!callback)
            return false;
        auto deliver = [this, callback = std::move(callback)](Connection& conn) {
            auto stats = conn.getConnStats();
            post([callback, stats = std::move(stats)] { callback(stats); });
        };
        if (auto ws = webSocket(id))
            return ws->submit(id, {}, [deliver = std::move(deliver)](auto& conn, const auto&) { deliver(conn); });
        return submit(id, std::move(deliver));
    }
    bool runInReactor(std::function<void()> task) override
    {
        return dispatchApplication(std::move(task));
    }
    bool isOnApplicationThread() const override
    {
        std::lock_guard<std::mutex> lock(submitMutex_);
        return !stopping_ && reactor && reactor->isOnReactorThread();
    }
    bool updateCert(const std::string& cert, const std::string& key) override
    {
        if (config_.listenPort <= 0 && config_.websocket.listenPort <= 0)
            return false;
        if (isOnApplicationThread())
            return updateCertificates(cert, key);
        if (cert.size() > queueLimit || key.size() > queueLimit - cert.size())
            return false;
        return dispatchApplication([this, cert, key] { updateCertificates(cert, key); }, cert.size() + key.size());
    }
    void setLogLevel(int level) override
    {
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_)
            return;
        config_.setLogLevel(level);
        flushFanout();
        for (auto& owner : owners_) {
            owner->post([server = owner->server.get(), mapped = config_.logLevel] { server->setLogLevel(mapped); });
        }
        if (clientOwner_)
            clientOwner_->post([client = clientOwner_->client.get(), mapped = config_.logLevel] { client->setLogLevel(mapped); });
    }
    void stop() override
    {
        {
            std::lock_guard<std::mutex> lock(submitMutex_);
            if (stopping_.exchange(true))
                return;
            flushFanout();
        }
        if (udp_)
            udp_->stopReceiving();
        if (websocket_) {
            websocket_->stop();
            std::unordered_map<uint64_t, std::shared_ptr<void>> closed;
            {
                std::lock_guard<std::mutex> lock(registryMutex_);
                closed.swap(websocketIds_);
            }
            for (auto& entry : closed)
                notifyConnectionDestroy(entry.first, std::move(entry.second));
        }
        for (auto& owner : owners_)
            owner->stop();
        if (clientOwner_)
            clientOwner_->stop();
        if (reactor)
            reactor->stop();
        drain();  // destroy notifications still see the application's observer
        connectionObservers_.clear();
        {
            std::lock_guard<std::mutex> lock(registryMutex_);
            websocketIds_.clear();
        }
        websocket_.reset();
        owners_.clear();
        clientOwner_.reset();
        udp_.reset();
        reactor.reset();
    }

    void registerConnection(Owner* owner, Connection* conn)
    {
        auto entry = std::make_shared<ConnectionEntry>();
        entry->conn = conn;
        entry->lifecycle = reserveLifecycle();
        uint64_t id = conn->getConnId();
        {
            std::lock_guard<std::mutex> lock(owner->registryMutex);
            owner->connections[id] = entry;
        }
        conn->setObserver(owner);
        ConnectionType type = conn->transType() == QuicConnTypeWt ? ConnectionType::WebTransport : ConnectionType::Quic;
        conn->setIngressObserver(this);
        onConnectionCreate(id, type, conn->version());
    }
    void onConnectionCreate(uint64_t id, ConnectionType type, moq::Version version)
    {
        auto announce = [this, id, type, version] {
            if (config_.obs)
                connectionObservers_.emplace(id, config_.obs->onConnectionCreate(id, type, version));
        };
        if (type == ConnectionType::WebSocket) {
            auto ticket = reserveLifecycle();
            {
                std::lock_guard<std::mutex> lock(registryMutex_);
                websocketIds_[id] = ticket;
            }
            if (!ticket || !post(announce)) {
                {
                    std::lock_guard<std::mutex> lock(registryMutex_);
                    websocketIds_[id].reset();
                }
                websocket_->closeConnection(id, 1013);
            }
            return;
        }
        auto entry = ownerOf(id)->find(id);
        entry->announced = entry->lifecycle && post(announce);
        if (!entry->announced)
            entry->conn->close();
    }
    void onConnectionDestroy(uint64_t id)
    {
        if (ConnShardId(id) == owners_.size() + 2) {
            std::shared_ptr<void> ticket;
            {
                std::lock_guard<std::mutex> lock(registryMutex_);
                auto it = websocketIds_.find(id);
                if (it != websocketIds_.end()) {
                    ticket = std::move(it->second);
                    websocketIds_.erase(it);
                }
            }
            notifyConnectionDestroy(id, std::move(ticket), websocket_);
            return;
        }
        Owner* owner = ownerOf(id);
        std::shared_ptr<void> lifecycle;
        bool known = false;
        {
            std::lock_guard<std::mutex> lock(owner->registryMutex);
            auto it = owner->connections.find(id);
            if (it != owner->connections.end()) {
                known = true;
                if (it->second->announced)
                    lifecycle = it->second->lifecycle;
                it->second->closed = true;
                it->second->conn = nullptr;
                owner->connections.erase(it);
            }
        }
        if (!known && owner->client) {
            owner->onError("connection closed before handshake", id);
        }
        else if (lifecycle) {
            notifyConnectionDestroy(id, std::move(lifecycle), nullptr, owner);
        }
        else {
            owner->ids.release(id);
        }
    }
    void onConnectFailed(Owner* owner, uint64_t id, const std::string& error)
    {
        // The reserved client ID bounds this terminal notification even if the data queue is full.
        auto* task = QueueTask::create([this, owner, id, error] {
            if (config_.obs)
                config_.obs->onError(error, id);
            owner->ids.release(id);
        });
        if (!reactor || reactor->pushQueue(task) != 0) {
            delete task;
            owner->ids.release(id);
        }
    }
    template <class Event>
    bool emit(uint64_t id, Event event, size_t bytes = 0, WebSocketServer::Receipt receipt = {})
    {
        // Resolve at execution time. Data can arrive before the create callback runs.
        return post(
            [this, id, event = std::move(event), receipt = std::move(receipt)]() mutable {
                auto it = connectionObservers_.find(id);
                if (it == connectionObservers_.end())
                    return;
                if (auto observer = it->second.lock())
                    event(*observer);
            },
            bytes);
    }
    size_t moqStreamLimit() const
    {
        return config_.obs ? config_.obs->moqStreamLimit() : 0;
    }
    template <class Event>
    void postIngress(Event event, size_t bytes = 0)
    {
        auto& receive = *ReceiveScope::current;
        if (!emit(receive.connection.getConnId(), std::move(event), bytes, receive.receipt))
            receive.connection.rejectIngress();
    }

    void onMoqMessage(StreamId stream, moq::Message&& message, size_t wireSize) override
    {
        postIngress([stream, message = std::move(message)](ConnectionObserver& observer) { observer.onMoqMessage(stream, message); },
                    sizeof(moq::Message) + wireSize);
    }
    void onStreamData(uint64_t conn, StreamId stream, const uint8_t* data, size_t size, bool fin, bool before) override
    {
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        postIngress([=, bytes = std::move(bytes)](
                        ConnectionObserver& observer) { observer.onStreamData(conn, stream, bytes.data(), bytes.size(), fin, before); },
                    size);
    }
    void onProtocolViolation(uint64_t conn, StreamId stream, bool before, const char* reason, uint16_t code) override
    {
        postIngress([=, reason = std::string(reason)](ConnectionObserver& observer) {
            observer.onProtocolViolation(conn, stream, before, reason.c_str(), code);
        });
    }

    void onSubgroupBegin(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupOptions& options, uint64_t publicationId) override
    {
        postIngress([=](ConnectionObserver& observer) { observer.onSubgroupBegin(stream, subgroup, options, publicationId); });
    }
    void onObjectBegin(MediaStreamContext stream,
                       const SubgroupHeader& subgroup,
                       const SubgroupObjectHeader& object,
                       const SharedPayload& payload,
                       bool complete,
                       bool fin) override
    {
        postFanout([=](ConnectionObserver& observer) { observer.onObjectBegin(stream, subgroup, object, payload, complete, fin); },
                   sizeof(object) + propertyBytes(object.properties) + payload->size());
    }
    void onObjectStatus(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override
    {
        postIngress([=](ConnectionObserver& observer) { observer.onObjectStatus(stream, subgroup, object); },
                    sizeof(object) + propertyBytes(object.properties));
    }
    void onObjectPayload(MediaStreamContext stream,
                         const SubgroupHeader& subgroup,
                         const SubgroupObjectHeader& object,
                         const SharedPayload& payload,
                         bool complete,
                         bool fin) override
    {
        postFanout([=](ConnectionObserver& observer) { observer.onObjectPayload(stream, subgroup, object, payload, complete, fin); },
                   sizeof(object) + propertyBytes(object.properties) + payload->size());
    }
    void onEndOfStream(MediaStreamContext stream, const SubgroupHeader& subgroup) override
    {
        postIngress([=](ConnectionObserver& observer) { observer.onEndOfStream(stream, subgroup); });
    }
    void onObjectDatagram(const DatagramObjectHeader& object,
                          const uint8_t* data,
                          size_t size,
                          std::optional<uint64_t> publicationId,
                          bool before) override
    {
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        postIngress([=, bytes = std::move(bytes)](
                        ConnectionObserver& observer) { observer.onObjectDatagram(object, bytes.data(), bytes.size(), publicationId, before); },
                    sizeof(object) + propertyBytes(object.properties) + size);
    }

    void onFetchStreamBegin(MediaStreamContext stream, uint64_t request) override
    {
        postIngress([=](ConnectionObserver& observer) { observer.onFetchStreamBegin(stream, request); });
    }
    void onFetchObjectHeader(MediaStreamContext stream, uint64_t request, const FetchObjectHeader& object) override
    {
        postIngress([=](ConnectionObserver& observer) { observer.onFetchObjectHeader(stream, request, object); },
                    sizeof(object) + propertyBytes(object.properties));
    }
    void onFetchObjectPayload(MediaStreamContext stream,
                              uint64_t request,
                              const FetchObjectHeader& object,
                              const uint8_t* data,
                              size_t size,
                              bool complete,
                              bool fin) override
    {
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        postIngress(
            [=, bytes = std::move(bytes)](ConnectionObserver& observer) {
                observer.onFetchObjectPayload(stream, request, object, bytes.data(), bytes.size(), complete, fin);
            },
            sizeof(object) + propertyBytes(object.properties) + size);
    }
    void onFetchStreamEnd(MediaStreamContext stream, uint64_t request) override
    {
        postIngress([=](ConnectionObserver& observer) { observer.onFetchStreamEnd(stream, request); });
    }
    void onFetchStreamInterrupted(StreamId stream, uint64_t request) override
    {
        postIngress([=](ConnectionObserver& observer) { observer.onFetchStreamInterrupted(stream, request); });
    }

private:
    bool updateCertificates(const std::string& cert, const std::string& key)
    {
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_)
            return false;
        for (auto& owner : owners_) {
            if (!owner->server->updateCert(cert, key))
                return false;
        }
        return !websocket_ || websocket_->updateCert(cert, key);
    }

    bool dispatchApplication(std::function<void()> task, size_t bytes = 0)
    {
        {
            std::lock_guard<std::mutex> lock(submitMutex_);
            if (stopping_ || !reactor || !task)
                return false;
            if (!reactor->isOnReactorThread())
                return post(std::move(task), bytes);
        }
        task();
        return true;
    }

    std::shared_ptr<void> reserveLifecycle()
    {
        size_t used = lifecycleBytes_->load();
        do {
            if (used >= 1024 * 1024)
                return nullptr;
        } while (!lifecycleBytes_->compare_exchange_weak(used, used + 2 * taskCharge));
        return std::shared_ptr<void>(new char, [counter = lifecycleBytes_](void* p) {
            delete static_cast<char*>(p);
            counter->fetch_sub(2 * taskCharge);
        });
    }
    void notifyConnectionDestroy(uint64_t id, std::shared_ptr<void> ticket, std::shared_ptr<WebSocketServer> socket = nullptr, Owner* owner = nullptr)
    {
        if (!ticket) {
            if (socket)
                socket->releaseConnId(id);
            return;  // creation was never admitted to the application
        }
        // This slot was reserved at connection creation; data saturation cannot lose teardown.
        auto* task = QueueTask::create([this, id, ticket, socket, owner] {
            connectionObservers_.erase(id);
            if (config_.obs)
                config_.obs->onConnectionDestroy(id);
            if (owner)
                owner->ids.release(id);
            if (socket)
                socket->releaseConnId(id);
        });
        if (!reactor || reactor->pushQueue(task) != 0)
            delete task;
    }
    Owner* ownerOf(uint64_t id) const
    {
        const auto shard = ConnShardId(id);
        if (shard && shard <= owners_.size())
            return owners_[shard - 1].get();
        return shard == owners_.size() + 1 ? clientOwner_.get() : nullptr;
    }
    std::shared_ptr<WebSocketServer> webSocket(uint64_t id)
    {
        std::lock_guard<std::mutex> admission(submitMutex_);
        return !stopping_ && websocket_ && ConnShardId(id) == websocket_->getShardId() ? websocket_ : nullptr;
    }
    template <class Event>
    void postFanout(Event event, size_t bytes)
    {
        postIngress(
            [this, event = std::move(event)](ConnectionObserver& observer) {
                inFanout_ = true;
                event(observer);
                inFanout_ = false;
            },
            bytes);
    }
    void onQueueBatchEnd() override
    {
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (!stopping_)
            flushFanout();
    }
    void flushFanout()
    {
        for (auto& owner : owners_)
            owner->flushFanout();
        if (clientOwner_)
            clientOwner_->flushFanout();
    }
    template <class Operation>
    bool submit(uint64_t id, Operation operation, size_t bytes = 0)
    {
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_)
            return false;
        auto* owner = ownerOf(id);
        auto entry = owner ? owner->find(id) : nullptr;
        if (!entry || entry->closed || entry->closeQueued)
            return false;
        const bool batch = reactor->isOnReactorThread() && inFanout_;
        if (!batch)
            owner->flushFanout();
        return owner->post(
            [entry, operation = std::move(operation)]() mutable {
                if (entry->conn && !entry->closed)
                    operation(*entry->conn);
            },
            bytes, batch ? &owner->fanoutTasks : nullptr);
    }
    template <class Result, class Operation>
    Result query(uint64_t id, Operation operation, Result fallback)
    {
        auto done = std::make_shared<std::promise<Result>>();
        auto result = done->get_future();
        {
            std::lock_guard<std::mutex> lock(submitMutex_);
            if (stopping_)
                return fallback;
            auto* owner = ownerOf(id);
            auto entry = owner ? owner->find(id) : nullptr;
            if (!entry || entry->closed || entry->closeQueued)
                return fallback;
            owner->flushFanout();
            if (owner->reactor->isOnReactorThread())
                return entry->conn ? operation(*entry->conn) : fallback;
            if (!owner->post(
                    [entry, done, operation, fallback] { done->set_value(entry->conn && !entry->closed ? operation(*entry->conn) : fallback); }))
                return fallback;
        }
        done.reset();
        try {
            return result.get();
        }
        catch (const std::future_error&) {
            return fallback;
        }
    }
    bool startWebSocket();

    TransportConfig config_;
    std::atomic<bool> stopping_{true};
    mutable std::mutex submitMutex_;

    // Only the application queue accesses these bindings. The owner cannot
    // reuse an ID until its terminal callback has erased the binding.
    std::unordered_map<uint64_t, std::weak_ptr<ConnectionObserver>> connectionObservers_;
    bool inFanout_ = false;  // Application thread only.
    std::shared_ptr<std::atomic<size_t>> lifecycleBytes_ = std::make_shared<std::atomic<size_t>>(0);

    std::mutex registryMutex_;
    std::unordered_map<uint64_t, std::shared_ptr<void>> websocketIds_;

    std::vector<std::unique_ptr<Owner>> owners_;
    std::unique_ptr<Owner> clientOwner_;
    std::shared_ptr<WebSocketServer> websocket_;
    std::unique_ptr<UdpServer> udp_;
};
bool TransportImpl::startWebSocket()
{
    if (config_.websocket.listenPort <= 0)
        return true;
    WebSocketServer::Observer observer;
    observer.onCreate = [this](Connection& conn) {
        conn.setIngressObserver(this);
        onConnectionCreate(conn.getConnId(), ConnectionType::WebSocket, conn.version());
    };
    observer.onDestroy = [this](uint64_t id) { onConnectionDestroy(id); };
    observer.onStreamCreate = [this](Connection& conn, StreamId stream, MCStreamType type, CreateDir direction, WebSocketServer::Receipt receipt) {
        const auto id = conn.getConnId();
        if (const auto limit = moqStreamLimit(); limit && !conn.ingressStreamCreate(stream, type, direction, limit))
            return false;
        return emit(id, [id, stream, type, direction, receipt](ConnectionObserver& obs) {
            obs.onStreamCreate(id, stream, type, direction, receipt && receipt->receivedBeforeSetup);
        });
    };
    observer.onStreamData = [this](Connection& conn, StreamId stream, const uint8_t* data, size_t size, bool end, WebSocketServer::Receipt receipt) {
        ReceiveScope receive(conn, receipt);
        const auto id = conn.getConnId();
        if (moqStreamLimit())
            return conn.ingressData(stream, data, size, end, receipt && receipt->receivedBeforeSetup);
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        return emit(
            id,
            [id, stream, bytes = std::move(bytes), end, receipt](ConnectionObserver& obs) {
                obs.onStreamData(id, stream, bytes.data(), bytes.size(), end, receipt && receipt->receivedBeforeSetup);
            },
            size);
    };
    observer.onStreamClose = [this](Connection& conn, StreamId stream, uint64_t lifetime, uint64_t duration, WebSocketServer::Receipt receipt) {
        ReceiveScope receive(conn, receipt);
        const auto id = conn.getConnId();
        return conn.ingressStreamClose(stream, [this, id, stream, lifetime, duration, receipt] {
            return emit(id, [id, stream, lifetime, duration, receipt](ConnectionObserver& obs) {
                obs.onStreamClose(id, stream, StreamCloseStats{stream, lifetime, duration});
            });
        });
    };
    observer.onDatagram = [this](Connection& conn, const uint8_t* data, size_t size, WebSocketServer::Receipt receipt) {
        ReceiveScope receive(conn, receipt);
        const auto id = conn.getConnId();
        if (moqStreamLimit())
            return conn.ingressDatagram(data, size, receipt && receipt->receivedBeforeSetup);
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        return emit(
            id,
            [id, bytes = std::move(bytes), receipt, timestamp = Util::timeMicro()](ConnectionObserver& obs) {
                obs.onDatagramRead(id, bytes.data(), bytes.size(), timestamp, receipt && receipt->receivedBeforeSetup);
            },
            size);
    };
    websocket_.reset(new WebSocketServer(config_.websocket, config_.certFile, config_.certKeyFile, owners_.size() + 2, std::move(observer)));
    if (!websocket_->start()) {
        stop();
        return false;
    }
    return true;
}
void Owner::onConnectionCreate(Connection* conn)
{
    service->registerConnection(this, conn);
}
void Owner::onConnectionDestroy(Connection* conn)
{
    service->onConnectionDestroy(conn->getConnId());
}
void Owner::onError(const std::string& error, uint64_t id)
{
    service->onConnectFailed(this, id, error);
}
void Owner::onStreamCreate(Connection* conn, StreamId stream)
{
    conn->setStreamObserver(stream, this);
    auto entry = find(conn->getConnId());
    bool before = entry && !entry->sessionReady;
    auto type = conn->getStreamType(stream);
    auto direction = conn->getStreamCreateDir(stream);
    if (const auto limit = service->moqStreamLimit(); limit && !conn->ingressStreamCreate(stream, type, direction, limit)) {
        conn->close();
        return;
    }
    if (!service->emit(conn->getConnId(), [id = conn->getConnId(), stream, type, direction, before](ConnectionObserver& obs) {
            obs.onStreamCreate(id, stream, type, direction, before);
        }))
        conn->close();
}
void Owner::onStreamClose(Connection* conn, StreamId stream, const StreamCloseStats& stats)
{
    ReceiveScope receive(*conn);
    if (!conn->ingressStreamClose(stream, [service = service, id = conn->getConnId(), stream, stats] {
            return service->emit(id, [id, stream, stats](ConnectionObserver& obs) { obs.onStreamClose(id, stream, stats); });
        })) {
        conn->close();
    }
}
void Owner::onData(Connection* conn, StreamId stream, const uint8_t* data, size_t size, bool end)
{
    ReceiveScope receive(*conn);
    auto entry = find(conn->getConnId());
    bool before = entry && !entry->sessionReady;
    if (service->moqStreamLimit()) {
        if (!conn->ingressData(stream, data, size, end, before))
            conn->close();
        return;
    }
    std::vector<uint8_t> bytes;
    if (size)
        bytes.assign(data, data + size);
    if (!service->emit(
            conn->getConnId(),
            [id = conn->getConnId(), stream, bytes = std::move(bytes), end, before](ConnectionObserver& obs) {
                obs.onStreamData(id, stream, bytes.data(), bytes.size(), end, before);
            },
            size))
        conn->close();
}
void Owner::onDatagramRead(Connection* conn, const uint8_t* data, size_t size, uint64_t timestamp)
{
    ReceiveScope receive(*conn);
    auto entry = find(conn->getConnId());
    bool before = entry && !entry->sessionReady;
    if (service->moqStreamLimit()) {
        if (!conn->ingressDatagram(data, size, before))
            conn->close();
        return;
    }
    std::vector<uint8_t> bytes;
    if (size)
        bytes.assign(data, data + size);
    if (!service->emit(
            conn->getConnId(),
            [id = conn->getConnId(), bytes = std::move(bytes), timestamp, before](ConnectionObserver& obs) {
                obs.onDatagramRead(id, bytes.data(), bytes.size(), timestamp, before);
            },
            size))
        conn->close();
}
void Owner::onMaxStreamsUpdate(Connection* conn, MCStreamType type, uint64_t maxStreams)
{
    service->emit(conn->getConnId(),
                  [id = conn->getConnId(), type, maxStreams](ConnectionObserver& obs) { obs.onMaxStreamsUpdate(id, type, maxStreams); });
}
}  // namespace
Transport* Transport::create(const TransportConfig& config)
{
    return config.type == StreamEngineTypeXquic ? new TransportImpl(config) : nullptr;
}
