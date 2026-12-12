// SPDX-License-Identifier: MIT
#include "QService.h"
#include "MoqStream.h"
#include "QClient.h"
#include "QServer.h"
#include "io/UdpServer.h"
#include "reactor/Reactor.h"
#include "util/Util.h"
#include "websocket/WebSocketServer.h"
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

namespace {
constexpr size_t queueLimit = 16 * 1024 * 1024;
constexpr size_t taskCharge = 256;

size_t extensionBytes(const Extensions& extensions)
{
    size_t bytes = 0;
    for (const auto* list : {&extensions.mutableExtensions_, &extensions.immutableExtensions_}) {
        bytes += list->size() * sizeof(Extension);
        for (const auto& entry : *list)
            bytes += entry.arrayValue.size();
    }
    return bytes;
}

// Typed callbacks run synchronously inside one receive call on the transport owner.
// Keep its WS receipt charged until every application event from that read has drained.
struct ReceiveScope
{
    ReceiveScope(MConnection& connection, WebSocketServer::Receipt receipt = {})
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
    MConnection& connection;
    WebSocketServer::Receipt receipt;
    inline static thread_local ReceiveScope* current = nullptr;

private:
    ReceiveScope* previous;
};

// Every cross-thread payload and task slot stays charged until execution or discard.
class TaskQueue : public ReactorObserver {
public:
    std::unique_ptr<Reactor> reactor;
    std::shared_ptr<std::atomic<size_t>> pending = std::make_shared<std::atomic<size_t>>(0);
    bool create(Reactor::QueueType type = Reactor::QueueType::EventFd)
    {
        reactor.reset(Reactor::create());
        return reactor && reactor->enableQsynQueue(this, this, type);
    }
    bool post(std::function<void()> operation, size_t bytes = 0) {
        const size_t charge = bytes + taskCharge;
        if (bytes > queueLimit || charge > queueLimit) return false;
        size_t used = pending->load();
        do {
            if (used > queueLimit - charge) return false;
        } while (!pending->compare_exchange_weak(used, used + charge));
        auto ticket = std::shared_ptr<void>(nullptr, [counter = pending, charge](void*) { counter->fetch_sub(charge); });
        auto* task = new std::function<void()>([ticket, operation = std::move(operation)] { operation(); });
        if (!reactor || reactor->pushQueue(task) != 0) { delete task; return false; }
        return true;
    }
    void drain() {
        if (!reactor) return;
        for (;;) {
            auto tasks = reactor->takePendingQueueItems();
            if (tasks.empty()) break;
            for (auto* task : tasks) onQueueData(task, nullptr);
        }
    }
    bool onQueueData(void* data, void*) override {
        std::unique_ptr<std::function<void()>> task(static_cast<std::function<void()>*>(data));
        if (task && *task) (*task)();
        return true;
    }
    bool onReadable(int, void*) override { return true; }
    bool onWriteable(int, void*) override { return true; }
    bool onTimeout(int) override { return true; }
    bool onTimerOnce(uint64_t, void*) override { return true; }
};
class QServiceImpl;
struct Owner;
struct Connection
{
    MConnection* conn = nullptr; // dereferenced only by owner
    std::shared_ptr<void> lifecycle;
    bool announced = false;
    bool ready = false;         // receive-time setup state, owned by owner
    std::atomic<bool> closed{false};
    std::atomic<bool> closeQueued{false};
};
struct Owner final : TaskQueue, QServerObserver, QClientObserver, MConnectionObserver, QuicStreamObserver
{
    explicit Owner(uint32_t shard) : ids(shard) {}
    ConnIdPool ids;
    std::mutex registryMutex;
    std::unordered_map<uint64_t, std::shared_ptr<Connection>> connections;
    std::shared_ptr<Connection> find(uint64_t id)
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
    QServiceImpl* service = nullptr;
    std::unique_ptr<QServer> server;
    std::unique_ptr<QClient> client;
    bool onQueueData(void* data, void* context) override {
        const bool keep = TaskQueue::onQueueData(data, context);
        // WT writes use raw H3 transport streams: xqc_stream_send intentionally
        // leaves engine dispatch to its caller. Commands run outside packet receive.
        if (server) server->loop();
        return keep;
    }
    void onConnectionCreate(MConnection*) override;
    void onConnectionDestroy(MConnection*) override;
    void onError(const std::string&, uint64_t) override;
    void onStreamCreate(MConnection*, StreamId) override;
    void onStreamClose(MConnection*, StreamId, const StreamCloseStats&) override;
    void onDatagramRead(MConnection*, const uint8_t*, size_t, uint64_t) override;
    void onMaxStreamsUpdate(MConnection*, MCStreamType, uint64_t) override;
    void onData(MConnection*, StreamId, const uint8_t*, size_t, bool) override;
};

class QServiceImpl final : public QService, public QServiceObserver, public TaskQueue {
public:
    explicit QServiceImpl(const QServiceConfig& config) : config_(config) {}
    ~QServiceImpl() override { stop(); }
    bool start() override {
        if (!stopping_) return true;
        stopping_ = false;
        if (!TaskQueue::create(Reactor::QueueType::CondVar)) {
            stop();
            return false;
        }
        std::array<uint8_t, 48> ticketKey{};
        unsigned count = 0;
        if (config_.listenPort > 0) {
            unsigned available = std::max(1u, std::thread::hardware_concurrency());
#ifdef __linux__
            cpu_set_t cpus;
            CPU_ZERO(&cpus);
            if (sched_getaffinity(0, sizeof(cpus), &cpus) == 0) available = std::max(1, CPU_COUNT(&cpus));
#endif
            count = config_.quicThreads > 0 ? config_.quicThreads : std::min(available, 16u);
            if (count > 16) { stop(); return false; }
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
            QServer::QServerConfig cfg;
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
            owner.server.reset(QServer::create(cfg));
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
        QClient::QClientConfig cfg;
        cfg.type = config_.type;
        cfg.logLevel = config_.logLevel;
        cfg.obs = clientOwner_.get();
        clientOwner_->client.reset(QClient::create(cfg));
        if (!clientOwner_->client || !clientOwner_->client->start(clientOwner_->reactor.get()) || !clientOwner_->reactor->start("quic-client")) {
            stop();
            return false;
        }
        if (!reactor->start("relay-application")) { stop(); return false; }
        if (udp_ && !udp_->start(count, [this](unsigned shard, std::vector<uint8_t> bytes, const sockaddr_in& peer, uint64_t received) {
                auto* owner = owners_[shard].get();
                const auto size = bytes.size();
                owner->post(
                    [owner, peer, received, bytes = std::move(bytes)] {
                        owner->server->processPacket(bytes.data(), bytes.size(), reinterpret_cast<const sockaddr*>(&peer), sizeof(peer), received);
                    },
                    size);
            })) {
            stop();
            return false;
        }
        return startWebSocket();
    }
    uint64_t connect(const QServiceConnConfig& config) override {
        if (config.tokenLen > queueLimit - taskCharge || (config.tokenLen && !config.token))
            return 0;
        std::vector<unsigned char> token;
        if (config.token && config.tokenLen) token.assign(config.token, config.token + config.tokenLen);
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_ || !clientOwner_)
            return 0;
        Owner* owner = clientOwner_.get();
        const auto id = owner->ids.acquire();
        if (!id)
            return 0;
        bool accepted = owner->post(
            [owner, id, config, token = std::move(token)] {
                QClientConnConfig cfg;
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
    void closeConnection(uint64_t id, uint16_t code = 1000) override {
        if (auto ws = webSocket(id)) { ws->closeConnection(id, code); return; }
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_) return;
        auto* owner = ownerOf(id);
        auto entry = owner ? owner->find(id) : nullptr;
        if (!entry || entry->closed || entry->closeQueued.exchange(true)) return;
        // Coalesce close and use its lifetime reservation, so a full data queue cannot lose it.
        auto* task = new std::function<void()>([entry] {
            if (entry->conn && !entry->closed) entry->conn->close();
        });
        if (owner->reactor->pushQueue(task) != 0) {
            entry->closeQueued = false;
            delete task;
        }
    }
    bool isConnectionClosed(uint64_t id) override {
        if (auto ws = webSocket(id)) return ws->query<bool>(id, [](auto& conn) { return conn.isClosed(); }, true);
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_)
            return true;
        auto* owner = ownerOf(id);
        auto entry = owner ? owner->find(id) : nullptr;
        return !entry || entry->closed || entry->closeQueued;
    }
    void setSessionReady(uint64_t id) override {
        if (auto ws = webSocket(id)) { ws->setSessionReady(id); return; }
        if (!submit(id, [this, id](MConnection&) {
                if (auto entry = ownerOf(id)->find(id))
                    entry->ready = true;
            }))
            closeConnection(id);
    }
    void bindInboundAlias(uint64_t id, uint64_t alias, uint64_t publication) override
    {
        updateInboundAlias(id, [alias, publication](MConnection& conn) { conn.bindInboundAlias(alias, publication); });
    }
    void unbindInboundAlias(uint64_t id, uint64_t alias, uint64_t publication) override
    {
        updateInboundAlias(id, [alias, publication](MConnection& conn) { conn.unbindInboundAlias(alias, publication); });
    }
    void scanIdleStreams(uint64_t id) override
    {
        const auto now = std::chrono::steady_clock::now();
        if (auto ws = webSocket(id)) {
            ws->scanIdleStreams(id, now);
        }
        else {
            submit(id, [now](MConnection& connection) { connection.scanIdleStreams(now); });
        }
    }
    void updateInboundAlias(uint64_t id, const std::function<void(MConnection&)>& update)
    {
        auto apply = [update](MConnection& conn) {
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
    ssize_t sendStream(uint64_t id, StreamId stream, const uint8_t* data, size_t size, bool end) override {
        if (size > static_cast<size_t>(config_.websocket.maxPendingBytes) && webSocket(id))
            return -1;
        auto write = [stream, end](MConnection& conn, const auto& payload) {
            if (conn.transType() == QuicConnTypeWebSocket) {
                static_cast<WebSocketConnection&>(conn).sendApplicationStream(stream, payload.data(), payload.size(), end);
            }
            else {
                conn.sendStream(stream, payload.data(), payload.size(), end);
            }
        };
        return dispatchWrite(id, stream, data, size, write);
    }
    ssize_t relaySubgroupBegin(uint64_t id, const SubgroupHeader& subgroup) override
    {
        return dispatchSubgroup(id, nullptr, 0, [subgroup](MConnection& conn, const auto&) { return conn.relaySubgroupBegin(subgroup); });
    }
    ssize_t relayObjectHeader(uint64_t id, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override
    {
        return dispatchSubgroup(
            id, nullptr, 0, [subgroup, object](MConnection& conn, const auto&) { return conn.relayObjectHeader(subgroup, object); },
            extensionBytes(object.extensions));
    }
    ssize_t relayObjectStatus(uint64_t id, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override
    {
        return dispatchSubgroup(
            id, nullptr, 0, [subgroup, object](MConnection& conn, const auto&) { return conn.relayObjectStatus(subgroup, object); },
            extensionBytes(object.extensions));
    }
    ssize_t relayObjectPayload(uint64_t id, const SubgroupHeader& subgroup, const uint8_t* data, size_t size, bool fin) override
    {
        if (!size && !fin)
            return 0;
        if (size > static_cast<size_t>(config_.websocket.maxPendingBytes) && webSocket(id))
            return -1;
        return dispatchSubgroup(id, data, size, [subgroup, fin](MConnection& conn, const auto& bytes) {
            return conn.relayObjectPayload(subgroup, bytes.data(), bytes.size(), fin);
        });
    }
    ssize_t relayEndOfStream(uint64_t id, const SubgroupHeader& subgroup) override
    {
        return dispatchSubgroup(id, nullptr, 0, [subgroup](MConnection& conn, const auto&) { return conn.relayEndOfStream(subgroup); });
    }
    ssize_t relayDatagram(uint64_t id, const DatagramObjectHeader& header, const uint8_t* payload, size_t size) override
    {
        if (size >= static_cast<size_t>(config_.websocket.maxMessageBytes) && webSocket(id))
            return -1;
        return dispatchWrite(
            id, 0, payload, size,
            [header](MConnection& conn, const auto& bytes) {
                if (conn.relayDatagram(header, bytes.data(), bytes.size()) < 0 && conn.transType() == QuicConnTypeWebSocket)
                    conn.close();
            },
            sizeof(header) + extensionBytes(header.extensions));
    }
    ssize_t relayFetchStreamBegin(uint64_t id, uint64_t requestId) override
    {
        return dispatchFetch(id, requestId, nullptr, 0,
                             [requestId](MConnection& conn, const auto&) { return conn.relayFetchStreamBegin(requestId); });
    }
    ssize_t relayFetchObjectHeader(uint64_t id, uint64_t requestId, const FetchObjectHeader& object) override
    {
        return dispatchFetch(
            id, requestId, nullptr, 0, [requestId, object](MConnection& conn, const auto&) { return conn.relayFetchObjectHeader(requestId, object); },
            extensionBytes(object.extensions));
    }
    ssize_t relayFetchObjectPayload(uint64_t id, uint64_t requestId, const uint8_t* data, size_t size, bool fin) override
    {
        return dispatchFetch(id, requestId, data, size, [requestId, fin](MConnection& conn, const auto& bytes) {
            return conn.relayFetchObjectPayload(requestId, bytes.data(), bytes.size(), fin);
        });
    }
    ssize_t relayFetchStreamEnd(uint64_t id, uint64_t requestId) override
    {
        return dispatchFetch(
            id, requestId, nullptr, 0, [requestId](MConnection& conn, const auto&) { return conn.relayFetchStreamEnd(requestId); }, 0, true);
    }
    void relayFetchAbort(uint64_t id, uint64_t requestId) override
    {
        const auto ret = dispatchWrite(id, 0, nullptr, 0, [requestId](MConnection& conn, const auto&) { conn.relayFetchAbort(requestId); });
        if (ret < 0)
            closeConnection(id);
    }
    std::optional<uint64_t> subgroupCount(uint64_t id, uint64_t alias) override
    {
        auto count = [alias](MConnection& conn) { return conn.subgroupCount(alias); };
        if (auto ws = webSocket(id))
            return ws->query<std::optional<uint64_t>>(id, count, {});
        return query<std::optional<uint64_t>>(id, count, {});
    }
    void releaseSubgroups(uint64_t id, uint64_t alias) override
    {
        auto release = [alias](MConnection& conn) { conn.releaseSubgroups(alias); };
        if (auto ws = webSocket(id)) {
            if (!ws->submit(id, {}, [release](auto& conn, const auto&) { release(conn); }))
                closeConnection(id);
        }
        else if (!submit(id, release))
            closeConnection(id);
    }
    template <class Write>
    ssize_t dispatchSubgroup(uint64_t id, const uint8_t* data, size_t size, Write write, size_t extra = 0)
    {
        const auto ret = dispatchWrite(
            id, 0, data, size,
            [write = std::move(write)](MConnection& conn, const auto& bytes) {
                if (write(conn, bytes) == -ENOSPC) {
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
    ssize_t dispatchFetch(uint64_t id, uint64_t requestId, const uint8_t* data, size_t size, Write write, size_t extra = 0, bool terminal = false)
    {
        return dispatchWrite(
            id, 0, data, size,
            [this, requestId, write = std::move(write), terminal](MConnection& conn, const auto& bytes) {
                const bool success = write(conn, bytes) > 0;
                if (!success)
                    conn.relayFetchAbort(requestId);
                if ((!success || terminal) &&
                    !emit([id = conn.getConnId(), requestId, success](QServiceObserver& obs) { obs.onFetchSendResult(id, requestId, success); }))
                    conn.close();
            },
            extra);
    }
    template <class Write>
    ssize_t dispatchWrite(uint64_t id, StreamId stream, const uint8_t* data, size_t size, Write write, size_t extra = 0)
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
                   id, [bytes = std::move(bytes), write = std::move(write)](MConnection& conn) { write(conn, bytes); }, size + extra) ?
                   static_cast<ssize_t>(size ? size : 1) :
                   -1;
    }
    StreamId openStream(uint64_t id, MCStreamType type) override {
        if (auto ws = webSocket(id)) return ws->openStream(id, type);
        if (type != MCUniStream && type != MCBidiStream)
            return 0;
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_)
            return 0;
        auto* owner = ownerOf(id);
        if (!owner)
            return 0;
        std::shared_ptr<Connection> entry;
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
        return owner->post([this, entry, id, streamId, type] {
            if (auto* conn = entry->conn; conn && !entry->closed && !conn->openStreamWithId(streamId, type)) {
                if (!emit([id, streamId, type](QServiceObserver& obs) { obs.onStreamOpenFailed(id, streamId, type); }))
                    conn->close();
            }
        }) ?
                   streamId :
                   0;
    }
    void closeStream(uint64_t id, StreamId stream) override {
        if (auto ws = webSocket(id)) { ws->resetStream(id, stream, 0); return; }
        if (!submit(id, [stream](MConnection& conn) { conn.closeStream(stream); })) closeConnection(id);
    }
    DatagramId sendDataGram(uint64_t id, const uint8_t* data, size_t size) override {
        if ((!size || size >= static_cast<size_t>(config_.websocket.maxMessageBytes)) && webSocket(id))
            return static_cast<DatagramId>(-1);
        const auto accepted = dispatchWrite(id, 0, data, size, [](MConnection& conn, const auto& payload) {
            if (conn.sendDataGram(payload.data(), payload.size()) == static_cast<DatagramId>(-1) && conn.transType() == QuicConnTypeWebSocket)
                conn.close();
        });
        return accepted < 0 ? static_cast<DatagramId>(-1) : size;
    }
    bool canCreateNewOutgoingStream(uint64_t id, MCStreamType type) override {
        if (auto ws = webSocket(id)) return ws->query<bool>(id, [type](auto& conn) { return conn.canCreateNewOutgoingStream(type); }, false);
        return query<bool>(id, [type](MConnection& conn) { return conn.canCreateNewOutgoingStream(type); }, false);
    }
    size_t getConnectionCount() override {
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
        auto deliver = [this, callback = std::move(callback)](MConnection& conn) {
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
    void setLogLevel(int level) override {
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_) return;
        config_.setLogLevel(level);
        for (auto& owner : owners_) {
            owner->post([server = owner->server.get(), mapped = config_.logLevel] { server->setLogLevel(mapped); });
        }
        if (clientOwner_)
            clientOwner_->post([client = clientOwner_->client.get(), mapped = config_.logLevel] { client->setLogLevel(mapped); });
    }
    void stop() override {
        {
            std::lock_guard<std::mutex> lock(submitMutex_);
            if (stopping_.exchange(true)) return;
        }
        if (udp_)
            udp_->stopReceiving();
        if (websocket_) {
            websocket_->stop();
            std::unordered_map<uint64_t, std::shared_ptr<void>> closed;
            { std::lock_guard<std::mutex> lock(registryMutex_); closed.swap(websocketIds_); }
            for (auto& entry : closed) emitDestroy(entry.first, std::move(entry.second));
        }
        for (auto& owner : owners_)
            owner->stop();
        if (clientOwner_)
            clientOwner_->stop();
        if (reactor) reactor->stop();
        drain(); // destroy notifications still see the application's observer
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
    void created(Owner* owner, MConnection* conn) {
        auto entry = std::make_shared<Connection>();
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
        onConnectionCreate(id, type);
    }
    void onConnectionCreate(uint64_t id, ConnectionType type) override
    {
        auto announce = [id, type](QServiceObserver& obs) { obs.onConnectionCreate(id, type); };
        if (type == ConnectionType::WebSocket) {
            auto ticket = reserveLifecycle();
            {
                std::lock_guard<std::mutex> lock(registryMutex_);
                websocketIds_[id] = ticket;
            }
            if (!ticket || !emit(announce)) {
                {
                    std::lock_guard<std::mutex> lock(registryMutex_);
                    websocketIds_[id].reset();
                }
                websocket_->closeConnection(id, 1013);
            }
            return;
        }
        auto entry = ownerOf(id)->find(id);
        entry->announced = entry->lifecycle && emit(announce);
        if (!entry->announced)
            entry->conn->close();
    }
    void onConnectionDestroy(uint64_t id) override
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
            emitDestroy(id, std::move(ticket), websocket_);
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
                if (it->second->announced) lifecycle = it->second->lifecycle;
                it->second->closed = true;
                it->second->conn = nullptr;
                owner->connections.erase(it);
            }
        }
        if (!known && owner->client) {
            owner->onError("connection closed before handshake", id);
        }
        else if (lifecycle) {
            emitDestroy(id, std::move(lifecycle), nullptr, owner);
        }
        else {
            owner->ids.release(id);
        }
    }
    void connectFailed(Owner* owner, uint64_t id, const std::string& error)
    {
        // The reserved client ID bounds this terminal notification even if the data queue is full.
        auto* task = new std::function<void()>([this, owner, id, error] {
            if (config_.obs)
                config_.obs->onError(error, id);
            owner->ids.release(id);
        });
        if (!reactor || reactor->pushQueue(task) != 0) {
            delete task;
            owner->ids.release(id);
        }
    }
    bool emit(std::function<void(QServiceObserver&)> operation, size_t bytes = 0) {
        return post([this, operation = std::move(operation)] { if (config_.obs) operation(*config_.obs); }, bytes);
    }
    size_t moqStreamLimit() const override
    {
        return config_.obs ? config_.obs->moqStreamLimit() : 0;
    }
    template <class Event>
    void postIngress(Event event, size_t bytes = 0)
    {
        auto& receive = *ReceiveScope::current;
        if (!post([observer = config_.obs, receipt = receive.receipt, event = std::move(event)] { event(*observer); }, bytes))
            receive.connection.rejectIngress();
    }

    template <class Message, class Handler, class... Args>
    void postSignal(Handler handler, uint64_t conn, StreamId stream, const Message& message, bool before, Args... args)
    {
        postIngress([=](QServiceObserver& observer) { (observer.*handler)(conn, stream, message, before, args...); },
                    sizeof(MoqSignalInfo) + ReceiveScope::current->connection.signalWireBytes());
    }
    void onMoqMessage(uint64_t conn, StreamId stream, const moq::Message& message, size_t wireSize) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onMoqMessage(conn, stream, message, wireSize); }, sizeof(moq::Message) + wireSize);
    }
    void onClientSetup(uint64_t conn, StreamId stream, const ClientSetup& message, bool before) override
    {
        postSignal(&QServiceObserver::onClientSetup, conn, stream, message, before);
    }
    void onServerSetup(uint64_t conn, StreamId stream, const ServerSetup& message, bool before) override
    {
        postSignal(&QServiceObserver::onServerSetup, conn, stream, message, before);
    }
    void onPublishNamespace(uint64_t conn, StreamId stream, const PublishNamespace& message, bool before) override
    {
        postSignal(&QServiceObserver::onPublishNamespace, conn, stream, message, before);
    }
    void onPublishNamespaceDone(uint64_t conn, StreamId stream, const PublishNamespaceDone& message, bool before) override
    {
        postSignal(&QServiceObserver::onPublishNamespaceDone, conn, stream, message, before);
    }
    void onPublish(uint64_t conn, StreamId stream, const Publish& message, bool before) override
    {
        postSignal(&QServiceObserver::onPublish, conn, stream, message, before);
    }
    void onPublishOk(uint64_t conn, StreamId stream, const PublishOk& message, bool before) override
    {
        postSignal(&QServiceObserver::onPublishOk, conn, stream, message, before);
    }
    void onPublishDone(uint64_t conn, StreamId stream, const PublishDone& message, bool before) override
    {
        postSignal(&QServiceObserver::onPublishDone, conn, stream, message, before);
    }
    void onSubscribe(uint64_t conn, StreamId stream, const Subscribe& message, bool before) override
    {
        postSignal(&QServiceObserver::onSubscribe, conn, stream, message, before);
    }
    void onSubscribeUpdate(uint64_t conn, StreamId stream, const SubscribeUpdate& message, bool before) override
    {
        postSignal(&QServiceObserver::onSubscribeUpdate, conn, stream, message, before);
    }
    void onSubscribeNamespace(uint64_t conn, StreamId stream, const SubscribeNamespace& message, bool before) override
    {
        postSignal(&QServiceObserver::onSubscribeNamespace, conn, stream, message, before);
    }
    void onSubscribeOk(uint64_t conn, StreamId stream, const SubscribeOk& message, bool before) override
    {
        postSignal(&QServiceObserver::onSubscribeOk, conn, stream, message, before);
    }
    void onFetch(uint64_t conn, StreamId stream, const Fetch& message, bool before) override
    {
        postSignal(&QServiceObserver::onFetch, conn, stream, message, before);
    }
    void onFetchOk(uint64_t conn, StreamId stream, const FetchOk& message, bool before) override
    {
        postSignal(&QServiceObserver::onFetchOk, conn, stream, message, before);
    }
    void onFetchCancel(uint64_t conn, StreamId stream, const FetchCancel& message, bool before) override
    {
        postSignal(&QServiceObserver::onFetchCancel, conn, stream, message, before);
    }
    void onSubscribeNamespaceOk(uint64_t conn, StreamId stream, const SubscribeNamespaceOk& message, bool before) override
    {
        postSignal(&QServiceObserver::onSubscribeNamespaceOk, conn, stream, message, before);
    }
    void onUnSubscribe(uint64_t conn, StreamId stream, const UnSubscribe& message, bool before) override
    {
        postSignal(&QServiceObserver::onUnSubscribe, conn, stream, message, before);
    }
    void onUnSubscribeNamespace(uint64_t conn, StreamId stream, const UnSubscribeNamespace& message, bool before) override
    {
        postSignal(&QServiceObserver::onUnSubscribeNamespace, conn, stream, message, before);
    }
    void onGoAway(uint64_t conn, StreamId stream, const GoAway& message, bool before) override
    {
        postSignal(&QServiceObserver::onGoAway, conn, stream, message, before);
    }
    void onMaxRequestId(uint64_t conn, StreamId stream, const MaxRequestId& message, bool before) override
    {
        postSignal(&QServiceObserver::onMaxRequestId, conn, stream, message, before);
    }
    void onRequestsBlocked(uint64_t conn, StreamId stream, const RequestsBlocked& message, bool before) override
    {
        postSignal(&QServiceObserver::onRequestsBlocked, conn, stream, message, before);
    }
    void onRequestError(uint64_t conn, StreamId stream, const RequestError& message, bool before, MoqMsgType type) override
    {
        postSignal(&QServiceObserver::onRequestError, conn, stream, message, before, type);
    }
    void onSubgroupBegin(uint64_t conn,
                         StreamId stream,
                         const SubgroupHeader& subgroup,
                         const SubgroupOptions& options,
                         uint64_t publication,
                         bool before) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onSubgroupBegin(conn, stream, subgroup, options, publication, before); });
    }
    void onObjectHeader(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool before) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onObjectHeader(conn, stream, subgroup, object, before); },
                    sizeof(object) + extensionBytes(object.extensions));
    }
    void onObjectStatus(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool before) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onObjectStatus(conn, stream, subgroup, object, before); },
                    sizeof(object) + extensionBytes(object.extensions));
    }
    void onObjectPayload(uint64_t conn,
                         StreamId stream,
                         const SubgroupHeader& subgroup,
                         const SubgroupObjectHeader& object,
                         const uint8_t* data,
                         size_t size,
                         bool complete,
                         bool fin,
                         bool before) override
    {
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        postIngress(
            [=, bytes = std::move(bytes)](QServiceObserver& observer) {
                observer.onObjectPayload(conn, stream, subgroup, object, bytes.data(), bytes.size(), complete, fin, before);
            },
            sizeof(object) + extensionBytes(object.extensions) + size);
    }
    void onEndOfStream(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, bool before) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onEndOfStream(conn, stream, subgroup, before); });
    }
    void onFetchStreamBegin(uint64_t conn, StreamId stream, uint64_t request, bool before) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onFetchStreamBegin(conn, stream, request, before); });
    }
    void onFetchObjectHeader(uint64_t conn, StreamId stream, uint64_t request, const FetchObjectHeader& object, bool before) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onFetchObjectHeader(conn, stream, request, object, before); },
                    sizeof(object) + extensionBytes(object.extensions));
    }
    void onFetchObjectStatus(uint64_t conn, StreamId stream, uint64_t request, const FetchObjectHeader& object, bool before) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onFetchObjectStatus(conn, stream, request, object, before); },
                    sizeof(object) + extensionBytes(object.extensions));
    }
    void onFetchObjectPayload(uint64_t conn,
                              StreamId stream,
                              uint64_t request,
                              const FetchObjectHeader& object,
                              const uint8_t* data,
                              size_t size,
                              bool complete,
                              bool fin,
                              bool before) override
    {
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        postIngress(
            [=, bytes = std::move(bytes)](QServiceObserver& observer) {
                observer.onFetchObjectPayload(conn, stream, request, object, bytes.data(), bytes.size(), complete, fin, before);
            },
            sizeof(object) + extensionBytes(object.extensions) + size);
    }
    void onFetchStreamEnd(uint64_t conn, StreamId stream, uint64_t request, bool before) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onFetchStreamEnd(conn, stream, request, before); });
    }
    void onFetchStreamInterrupted(uint64_t conn, StreamId stream, uint64_t request) override
    {
        postIngress([=](QServiceObserver& observer) { observer.onFetchStreamInterrupted(conn, stream, request); });
    }
    void onProtocolViolation(uint64_t conn, StreamId stream, bool before, const char* reason, uint16_t code) override
    {
        postIngress([=, reason = std::string(reason)](QServiceObserver& observer) {
            observer.onProtocolViolation(conn, stream, before, reason.c_str(), code);
        });
    }
    void onStreamData(uint64_t conn, StreamId stream, const uint8_t* data, size_t size, bool fin, bool before) override
    {
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        postIngress([=, bytes = std::move(bytes)](
                        QServiceObserver& observer) { observer.onStreamData(conn, stream, bytes.data(), bytes.size(), fin, before); },
                    size);
    }
    void onObjectDatagram(uint64_t conn,
                          const DatagramObjectHeader& object,
                          const uint8_t* data,
                          size_t size,
                          std::optional<uint64_t> publication,
                          bool before) override
    {
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        postIngress([=, bytes = std::move(bytes)](
                        QServiceObserver& observer) { observer.onObjectDatagram(conn, object, bytes.data(), bytes.size(), publication, before); },
                    sizeof(object) + extensionBytes(object.extensions) + size);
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

    std::shared_ptr<void> reserveLifecycle() {
        size_t used = lifecycleBytes_->load();
        do {
            if (used >= 1024 * 1024) return nullptr;
        } while (!lifecycleBytes_->compare_exchange_weak(used, used + 2 * taskCharge));
        return std::shared_ptr<void>(new char, [counter = lifecycleBytes_](void* p) {
            delete static_cast<char*>(p); counter->fetch_sub(2 * taskCharge);
        });
    }
    void emitDestroy(uint64_t id, std::shared_ptr<void> ticket, std::shared_ptr<WebSocketServer> socket = nullptr, Owner* owner = nullptr)
    {
        if (!ticket) {
            if (socket) socket->releaseConnId(id);
            return; // creation was never admitted to the application
        }
        // This slot was reserved at connection creation; data saturation cannot lose teardown.
        auto* task = new std::function<void()>([this, id, ticket, socket, owner] {
            if (config_.obs)
                config_.obs->onConnectionDestroy(id);
            if (owner)
                owner->ids.release(id);
            if (socket)
                socket->releaseConnId(id);
        });
        if (!reactor || reactor->pushQueue(task) != 0) delete task;
    }
    Owner* ownerOf(uint64_t id) const
    {
        const auto shard = ConnShardId(id);
        if (shard && shard <= owners_.size())
            return owners_[shard - 1].get();
        return shard == owners_.size() + 1 ? clientOwner_.get() : nullptr;
    }
    std::shared_ptr<WebSocketServer> webSocket(uint64_t id) {
        std::lock_guard<std::mutex> admission(submitMutex_);
        return !stopping_ && websocket_ && ConnShardId(id) == websocket_->getShardId() ? websocket_ : nullptr;
    }
    bool submit(uint64_t id, std::function<void(MConnection&)> operation, size_t bytes = 0) {
        std::lock_guard<std::mutex> lock(submitMutex_);
        if (stopping_) return false;
        auto* owner = ownerOf(id);
        auto entry = owner ? owner->find(id) : nullptr;
        if (!entry || entry->closed || entry->closeQueued) return false;
        return owner->post(
            [entry, operation = std::move(operation)] {
                if (entry->conn && !entry->closed)
                    operation(*entry->conn);
            },
            bytes);
    }
    template<class Result, class Operation>
    Result query(uint64_t id, Operation operation, Result fallback) {
        auto done = std::make_shared<std::promise<Result>>();
        auto result = done->get_future();
        {
            std::lock_guard<std::mutex> lock(submitMutex_);
            if (stopping_) return fallback;
            auto* owner = ownerOf(id);
            auto entry = owner ? owner->find(id) : nullptr;
            if (!entry || entry->closed || entry->closeQueued) return fallback;
            if (owner->reactor->isOnReactorThread())
                return entry->conn ? operation(*entry->conn) : fallback;
            if (!owner->post(
                    [entry, done, operation, fallback] { done->set_value(entry->conn && !entry->closed ? operation(*entry->conn) : fallback); }))
                return fallback;
        }
        done.reset();
        try { return result.get(); } catch (const std::future_error&) { return fallback; }
    }
    bool startWebSocket();
    QServiceConfig config_;
    std::atomic<bool> stopping_{true};
    std::unique_ptr<Owner> clientOwner_;
    mutable std::mutex submitMutex_;
    std::mutex registryMutex_;
    std::unordered_map<uint64_t, std::shared_ptr<void>> websocketIds_;
    std::shared_ptr<std::atomic<size_t>> lifecycleBytes_ = std::make_shared<std::atomic<size_t>>(0);
    std::vector<std::unique_ptr<Owner>> owners_;
    std::shared_ptr<WebSocketServer> websocket_;
    std::unique_ptr<UdpServer> udp_;
};
bool QServiceImpl::startWebSocket()
{
    if (config_.websocket.listenPort <= 0) return true;
    WebSocketServer::Observer observer;
    observer.onCreate = [this](MConnection& conn) {
        conn.setIngressObserver(this);
        onConnectionCreate(conn.getConnId(), ConnectionType::WebSocket);
    };
    observer.onDestroy = [this](uint64_t id) { onConnectionDestroy(id); };
    observer.onStreamCreate = [this](MConnection& conn, StreamId stream, MCStreamType type, CreateDir direction, WebSocketServer::Receipt receipt) {
        const auto id = conn.getConnId();
        if (const auto limit = moqStreamLimit(); limit && !conn.ingressStreamCreate(stream, type, direction, limit))
            return false;
        return emit([id, stream, type, direction, receipt](QServiceObserver& obs) {
            obs.onStreamCreate(id, stream, type, direction, receipt && receipt->receivedBeforeSetup);
        });
    };
    observer.onStreamData = [this](MConnection& conn, StreamId stream, const uint8_t* data, size_t size, bool end, WebSocketServer::Receipt receipt) {
        ReceiveScope receive(conn, receipt);
        const auto id = conn.getConnId();
        if (moqStreamLimit())
            return conn.ingressData(stream, data, size, end, receipt && receipt->receivedBeforeSetup);
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        return emit([id, stream, bytes = std::move(bytes), end, receipt](QServiceObserver& obs) {
            obs.onStreamData(id, stream, bytes.data(), bytes.size(), end, receipt && receipt->receivedBeforeSetup);
        }, size);
    };
    observer.onStreamClose = [this](MConnection& conn, StreamId stream, uint64_t lifetime, uint64_t duration, WebSocketServer::Receipt receipt) {
        ReceiveScope receive(conn, receipt);
        const auto id = conn.getConnId();
        return conn.ingressStreamClose(stream, [this, id, stream, lifetime, duration, receipt] {
            return emit([id, stream, lifetime, duration, receipt](QServiceObserver& obs) {
                obs.onStreamClose(id, stream, StreamCloseStats{stream, lifetime, duration});
            });
        });
    };
    observer.onDatagram = [this](MConnection& conn, const uint8_t* data, size_t size, WebSocketServer::Receipt receipt) {
        ReceiveScope receive(conn, receipt);
        const auto id = conn.getConnId();
        if (moqStreamLimit())
            return conn.ingressDatagram(data, size, receipt && receipt->receivedBeforeSetup);
        std::vector<uint8_t> bytes;
        if (size)
            bytes.assign(data, data + size);
        return emit([id, bytes = std::move(bytes), receipt, timestamp = Util::timeMicro()](QServiceObserver& obs) {
            obs.onDatagramRead(id, bytes.data(), bytes.size(), timestamp, receipt && receipt->receivedBeforeSetup);
        }, size);
    };
    websocket_.reset(new WebSocketServer(config_.websocket, config_.certFile, config_.certKeyFile, owners_.size() + 2, std::move(observer)));
    if (!websocket_->start()) { stop(); return false; }
    return true;
}
void Owner::onConnectionCreate(MConnection* conn) { service->created(this, conn); }
void Owner::onConnectionDestroy(MConnection* conn)
{
    service->onConnectionDestroy(conn->getConnId());
}
void Owner::onError(const std::string& error, uint64_t id) {
    service->connectFailed(this, id, error);
}
void Owner::onStreamCreate(MConnection* conn, StreamId stream) {
    conn->setStreamObserver(stream, this);
    auto entry = find(conn->getConnId());
    bool before = entry && !entry->ready;
    auto type = conn->getStreamType(stream); auto direction = conn->getStreamCreateDir(stream);
    if (const auto limit = service->moqStreamLimit(); limit && !conn->ingressStreamCreate(stream, type, direction, limit)) {
        conn->close();
        return;
    }
    if (!service->emit([id = conn->getConnId(), stream, type, direction, before](QServiceObserver& obs) {
        obs.onStreamCreate(id, stream, type, direction, before);
    })) conn->close();
}
void Owner::onStreamClose(MConnection* conn, StreamId stream, const StreamCloseStats& stats) {
    ReceiveScope receive(*conn);
    if (!conn->ingressStreamClose(stream, [service = service, id = conn->getConnId(), stream, stats] {
            return service->emit([id, stream, stats](QServiceObserver& obs) { obs.onStreamClose(id, stream, stats); });
        })) {
        conn->close();
    }
}
void Owner::onData(MConnection* conn, StreamId stream, const uint8_t* data, size_t size, bool end) {
    ReceiveScope receive(*conn);
    auto entry = find(conn->getConnId());
    bool before = entry && !entry->ready;
    if (service->moqStreamLimit()) {
        if (!conn->ingressData(stream, data, size, end, before))
            conn->close();
        return;
    }
    std::vector<uint8_t> bytes;
    if (size) bytes.assign(data, data + size);
    if (!service->emit([id = conn->getConnId(), stream, bytes = std::move(bytes), end, before](QServiceObserver& obs) {
        obs.onStreamData(id, stream, bytes.data(), bytes.size(), end, before);
    }, size)) conn->close();
}
void Owner::onDatagramRead(MConnection* conn, const uint8_t* data, size_t size, uint64_t timestamp) {
    ReceiveScope receive(*conn);
    auto entry = find(conn->getConnId());
    bool before = entry && !entry->ready;
    if (service->moqStreamLimit()) {
        if (!conn->ingressDatagram(data, size, before))
            conn->close();
        return;
    }
    std::vector<uint8_t> bytes;
    if (size) bytes.assign(data, data + size);
    if (!service->emit([id = conn->getConnId(), bytes = std::move(bytes), timestamp, before](QServiceObserver& obs) {
        obs.onDatagramRead(id, bytes.data(), bytes.size(), timestamp, before);
    }, size)) conn->close();
}
void Owner::onMaxStreamsUpdate(MConnection* conn, MCStreamType type, uint64_t maxStreams) {
    service->emit([id = conn->getConnId(), type, maxStreams](QServiceObserver& obs) { obs.onMaxStreamsUpdate(id, type, maxStreams); });
}
} // namespace
QService* QService::create(const QServiceConfig& config) {
    return config.type == MStreamEngineTypeXquic ? new QServiceImpl(config) : nullptr;
}
