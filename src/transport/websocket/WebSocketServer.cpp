// SPDX-License-Identifier: MIT
#include "transport/websocket/WebSocketServer.h"
#include "transport/TransportLog.h"
#include <algorithm>
#include <climits>
#include <cstring>
#include <future>
#include <openssl/pem.h>
#include <sched.h>
#include <string_view>
#include <thread>

WebSocketServer::WebSocketServer(WebSocketConfig config, std::string certFile, std::string keyFile, uint32_t shardId, Observer observer)
    : config_(std::move(config)), certFile_(std::move(certFile)), keyFile_(std::move(keyFile)), shardId_(shardId), observer_(std::move(observer)),
      ids_(shardId)
{
}
WebSocketServer::~WebSocketServer()
{
    stop();
}

int WebSocketConfig::resolvedThreads() const
{
    int count = serviceThreads;
    if (!count) {
        cpu_set_t cpus;
        CPU_ZERO(&cpus);
        count = sched_getaffinity(0, sizeof(cpus), &cpus) == 0 ? CPU_COUNT(&cpus) : static_cast<int>(std::thread::hardware_concurrency());
        count = std::max(1, std::min(count, LWS_MAX_SMP));
    }
    return count;
}

bool WebSocketServer::start()
{
    std::unique_lock<std::mutex> lifecycle(lifecycleMutex_);
    if (!owners_.empty() || config_.serviceThreads < 0 || config_.serviceThreads > LWS_MAX_SMP || config_.listenPort <= 0 ||
        config_.listenPort > 65535 || config_.maxConnections < 1 || config_.maxConnections > 1023 || config_.maxMessageBytes < 10 ||
        config_.maxStreams < 1 || config_.maxStreamPendingBytes < 1 || config_.maxPendingBytes < config_.maxMessageBytes ||
        config_.maxPendingMessages < 2 || config_.timeoutSecs < 1 || config_.timeoutSecs > 3600 || config_.path.empty() ||
        config_.path.front() != '/' || (config_.tls && (certFile_.empty() || keyFile_.empty())))
        return false;
    const int count = config_.resolvedThreads();
    auto fail = [&] {
        lifecycle.unlock();
        stop();
        return false;
    };
    for (int tsi = 0; tsi < count; ++tsi) {
        auto owner = std::make_unique<Owner>();
        owner->tsi = tsi;
        owner->reactor.reset(Reactor::create());
        if (!owner->reactor)
            return fail();
        owner->adapter = std::make_unique<LwsReactorAdapter>(*owner->reactor, tsi);
        if (!owner->reactor->enableQueue(this, owner.get()))
            return fail();
        owners_.push_back(std::move(owner));
    }
    // Populate every foreign loop before any owner can service the context.
    if (!createContext())
        return fail();
    for (auto& owner : owners_)
        owner->adapter->attach(context_);
    stopping_ = false;
    for (auto& owner : owners_)
        if (!owner->reactor->start("websocket-" + std::to_string(owner->tsi)))
            return fail();
    return true;
}

bool WebSocketServer::createContext()
{
    static const lws_protocols protocols[] = {{"http", callback, sizeof(WebSocketTransport*), 4096, 0, nullptr, 0},
                                              {kMoqProtocol.webSocket, callback, sizeof(WebSocketTransport*), 4096, 0, nullptr, 4096},
                                              LWS_PROTOCOL_LIST_TERM};
    lws_context_creation_info info;
    lws_context_info_defaults(&info, nullptr);
    info.port = config_.listenPort;
    info.iface = config_.listenAddr.c_str();
    info.protocols = protocols;
    info.user = this;
    info.vhost_name = "relay-websocket";
    info.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;
    info.fd_limit_per_thread = config_.maxConnections + 16;
    info.timeout_secs = config_.timeoutSecs;
    info.timeout_secs_ah_idle = config_.timeoutSecs;
    // Application keepalive is client PING / Relay PONG, without a PONG deadline.
    info.retry_and_idle_policy = &idlePolicy_;
    if (config_.tls) {
        info.ssl_cert_filepath = certFile_.c_str();
        info.ssl_private_key_filepath = keyFile_.c_str();
    }
    info.event_lib_custom = LwsReactorAdapter::eventLibrary();
    std::vector<void*> loops;
    for (auto& owner : owners_)
        loops.push_back(owner->adapter.get());
    info.count_threads = static_cast<unsigned int>(owners_.size());
    info.foreign_loops = loops.data();
    context_ = lws_create_context(&info);
    if (!context_) {
        TRANSPORT_LOG_ERROR("[WebSocket] context creation failed");
        return false;
    }
    if (lws_get_count_threads(context_) != static_cast<int>(owners_.size())) {
        TRANSPORT_LOG_ERROR("[WebSocket] SMP thread count differs from requested count");
        return false;
    }
    TRANSPORT_LOG_INFO("[WebSocket] listening %s://%s:%d%s, subprotocol=%s serviceThreads=%zu", config_.tls ? "wss" : "ws",
                       config_.listenAddr.c_str(), config_.listenPort, config_.path.c_str(), kMoqProtocol.webSocket, owners_.size());
    return true;
}

bool WebSocketServer::post(Owner& owner, std::function<void()> task)
{
    std::lock_guard<std::mutex> lock(postMutex_);
    if (stopping_)
        return false;
    auto* queued = new std::function<void()>(std::move(task));
    if (owner.reactor->pushQueue(queued) == 0)
        return true;
    delete queued;
    return false;
}

std::shared_ptr<WebSocketServer::Peer> WebSocketServer::find(uint64_t id)
{
    std::lock_guard<std::mutex> lock(connectionsMutex_);
    auto it = connections_.find(id);
    return it == connections_.end() ? nullptr : it->second;
}

bool WebSocketServer::submit(uint64_t id,
                             std::vector<uint8_t> payload,
                             std::function<void(WebSocketConnection&, const std::vector<uint8_t>&)> operation,
                             StreamId streamId,
                             size_t extraBytes)
{
    auto peer = find(id);
    if (!peer || stopping_ || peer->connection->isClosed())
        return false;
    auto pending = streamId ? peer->connection->reservePending(streamId, payload.size()) : std::shared_ptr<void>{};
    if (streamId && !pending) {
        resetStream(id, streamId, 1);
        return false;
    }
    auto message = peer->transport->prepareTask(std::move(payload), extraBytes);
    if (!message) {
        // A rejected media command must not leave a live stream with missing bytes.
        closeConnection(id, 4003);
        return false;
    }
    auto execute = [peer, message = std::move(message), pending = std::move(pending), operation = std::move(operation)]() mutable {
        auto data = std::move(message->data);
        message.reset();
        pending.reset();
        if (!peer->connection->isClosed())
            operation(*peer->connection, data);
    };
    if (peer->owner->reactor->isOnReactorThread()) {
        execute();
        return true;
    }
    return post(*peer->owner, std::move(execute));
}

StreamId WebSocketServer::openStream(uint64_t id, MCStreamType type, std::optional<moq::Type> requestType)
{
    auto peer = find(id);
    if (!peer || (type != MCUniStream && type != MCBidiStream))
        return 0;
    const auto streamId = peer->connection->allocateStreamId();
    return submit(id, {},
                  [this, id, streamId, type, requestType](WebSocketConnection& connection, const auto&) {
                      if (!connection.openStreamWithId(streamId, type, requestType) && observer_.onStreamClose &&
                          !observer_.onStreamClose(connection, streamId, 0, 0, {}))
                          closeConnection(id, 4003);
                  }) ?
               streamId :
               0;
}

void WebSocketServer::closeConnection(uint64_t id, uint16_t code)
{
    auto peer = find(id);
    if (!peer || peer->closeQueued.exchange(true))
        return;
    post(*peer->owner, [peer, code] {
        peer->connection->shutdown();
        peer->transport->close(static_cast<lws_close_status>(code));
    });
}

void WebSocketServer::resetStream(uint64_t id, StreamId streamId, uint64_t reason)
{
    auto peer = find(id);
    if (!peer || stopping_ || peer->connection->isClosed())
        return;
    auto reservation = peer->transport->prepareControl({});
    if (!reservation) {
        closeConnection(id, 4003);
        return;
    }
    auto reset = [peer, streamId, reason, reservation = std::move(reservation)]() mutable {
        reservation.reset();
        if (!peer->connection->isClosed())
            peer->connection->resetStream(streamId, reason);
    };
    if (peer->owner->reactor->isOnReactorThread())
        reset();
    else
        post(*peer->owner, std::move(reset));
}

void WebSocketServer::setSessionReady(uint64_t id)
{
    if (auto peer = find(id))
        post(*peer->owner, [peer] {
            // The server SETUP is already queued. Make receive admission ready
            // before any setup bytes can become visible to the client.
            peer->sessionReady = true;
            peer->transport->setApplicationWritesEnabled(true);
        });
}

void WebSocketServer::scanIdleStreams(uint64_t id, std::chrono::steady_clock::time_point now)
{
    if (auto peer = find(id)) {
        // A busy peer can skip maintenance until the next scan.
        if (auto ticket = peer->transport->prepareTask({}, 0)) {
            post(*peer->owner, [peer, ticket = std::move(ticket), now] { peer->connection->scanIdleStreams(now); });
        }
    }
}

void WebSocketServer::releaseConnId(uint64_t id)
{
    if (auto peer = find(id)) {
        post(*peer->owner, [this, id, peer] {
            if (!peer->transport->isClosed())
                return;
            std::lock_guard<std::mutex> lock(connectionsMutex_);
            auto it = connections_.find(id);
            if (it != connections_.end() && it->second == peer) {
                connections_.erase(it);
                ids_.release(id);
            }
        });
    }
}

int WebSocketServer::onEstablished(lws* wsi, void* user)
{
    if (stopping_)
        return -1;
    uint64_t id = 0;
    {
        std::lock_guard<std::mutex> lock(connectionsMutex_);
        if (connections_.size() + establishing_ < static_cast<size_t>(config_.maxConnections)) {
            id = ids_.acquire();
            if (id)
                ++establishing_;
        }
    }
    if (!id) {
        lws_close_reason(wsi, static_cast<lws_close_status>(4003), nullptr, 0);
        return -1;
    }
    auto peer = std::make_shared<Peer>();
    peer->owner = owners_.at(lws_get_tsi(wsi)).get();
    std::weak_ptr<Peer> weak = peer;
    peer->transport = std::make_shared<WebSocketTransport>(id, wsi, config_, [this, weak](uint64_t, Receipt message) {
        auto peer = weak.lock();
        if (!peer || stopping_ || peer->connection->isClosed())
            return;
        // Preserve admission phase across the asynchronous business callback.
        // MoQ owns which messages are permitted during this phase.
        message->receivedBeforeSetup = !peer->sessionReady;
        if (!peer->sessionReady) {
            WebSocketCodec::Envelope envelope;
            const auto error = WebSocketCodec::decode(message->data.data(), message->data.size(), envelope, config_.maxMessageBytes);
            if (error != WebSocketCodec::Error::None || (envelope.type != WebSocketCodec::Type::Ping && envelope.type != WebSocketCodec::Type::Pong &&
                                                         !(WebSocketCodec::isStream(envelope.type) && envelope.streamId == 2))) {
                peer->transport->close(static_cast<lws_close_status>(4001));
                peer->connection->shutdown();
                return;
            }
            if (message->data.size() > 65536 - peer->preSetupReceived) {
                peer->transport->close(static_cast<lws_close_status>(4003));
                peer->connection->shutdown();
                return;
            }
            peer->preSetupReceived += message->data.size();
        }
        peer->receiving = std::move(message);
        peer->connection->receive(peer->receiving->data.data(), peer->receiving->data.size());
        peer->receiving.reset();
    });
    peer->transport->setApplicationWritesEnabled(false);
    WebSocketConnection::Callbacks callbacks;
    callbacks.send = [weak, this](std::vector<uint8_t> bytes, std::function<void()> onConsumed, bool firstStream) {
        auto peer = weak.lock();
        if (!peer)
            return false;
        if (!peer->sessionReady) {
            if (bytes.size() > 65536 - peer->preSetupSent)
                return false;
            peer->preSetupSent += bytes.size();
        }
        WebSocketCodec::Envelope envelope;
        if (WebSocketCodec::decode(bytes.data(), bytes.size(), envelope, config_.maxMessageBytes) != WebSocketCodec::Error::None)
            return false;
        const bool keepalive = envelope.type == WebSocketCodec::Type::Ping || envelope.type == WebSocketCodec::Type::Pong;
        auto message = envelope.type == WebSocketCodec::Type::Reset || keepalive ? peer->transport->prepareControl(std::move(bytes)) :
                                                                                   peer->transport->prepareSend(std::move(bytes));
        if (!message)
            return false;
        message->onConsumed = std::move(onConsumed);
        message->cancelKey = envelope.streamId;
        message->cancelable = WebSocketCodec::isStream(envelope.type) && !firstStream;
        message->connectionControl = keepalive;
        peer->transport->send(std::move(message));
        return true;
    };
    callbacks.discardPending = [weak](uint64_t wireId) {
        if (auto peer = weak.lock())
            peer->transport->discardPending(wireId);
    };
    callbacks.close = [weak](uint16_t code, const char*) {
        if (auto peer = weak.lock())
            peer->transport->close(static_cast<lws_close_status>(code));
    };
    callbacks.streamCreate = [this, weak, id](StreamId streamId, MCStreamType type, CreateDir direction) {
        if (auto peer = weak.lock(); peer && !stopping_ && observer_.onStreamCreate) {
            if (!observer_.onStreamCreate(*peer->connection, streamId, type, direction, peer->receiving))
                peer->transport->close(static_cast<lws_close_status>(4003));
        }
    };
    callbacks.streamData = [this, weak, id](StreamId streamId, const uint8_t* data, size_t size, bool fin) {
        if (auto peer = weak.lock(); peer && !stopping_ && observer_.onStreamData) {
            if (size) {
                auto& counter = peer->pendingReceived[streamId];
                if (!counter)
                    counter = std::make_shared<std::atomic<size_t>>(0);
                const size_t limit = static_cast<size_t>(config_.maxStreamPendingBytes);
                size_t used = counter->load();
                for (;;) {
                    if (size > limit || used > limit - size) {
                        peer->connection->resetStream(streamId, 1);
                        return;
                    }
                    if (counter->compare_exchange_weak(used, used + size))
                        break;
                }
                // A WS envelope has one stream and one data callback. All upper
                // callbacks retain this same receipt, so the bytes are counted once.
                peer->receiving->streamReservation = std::shared_ptr<void>(counter.get(), [counter, size](void*) { counter->fetch_sub(size); });
            }
            if (!observer_.onStreamData(*peer->connection, streamId, data, size, fin, peer->receiving)) {
                peer->transport->close(static_cast<lws_close_status>(4003));
                peer->connection->shutdown();
            }
        }
    };
    callbacks.streamClose = [this, weak, id](StreamId streamId, uint64_t lifetime, uint64_t duration) {
        if (auto peer = weak.lock()) {
            peer->pendingReceived.erase(streamId);
            if (!stopping_ && observer_.onStreamClose && !observer_.onStreamClose(*peer->connection, streamId, lifetime, duration, peer->receiving))
                peer->transport->close(static_cast<lws_close_status>(4003));
        }
    };
    callbacks.datagram = [this, weak, id](const uint8_t* data, size_t size) {
        if (auto peer = weak.lock(); peer && !stopping_ && observer_.onDatagram) {
            if (!observer_.onDatagram(*peer->connection, data, size, peer->receiving))
                peer->transport->close(static_cast<lws_close_status>(4003));
        }
    };
    peer->connection = std::make_shared<WebSocketConnection>(id, kMoqProtocol.version, peer->owner->reactor.get(), std::move(callbacks),
                                                             config_.maxStreams, config_.maxStreamPendingBytes, true, config_.maxMessageBytes);
    {
        std::lock_guard<std::mutex> lock(connectionsMutex_);
        connections_.emplace(id, peer);
        --establishing_;
    }
    *static_cast<WebSocketTransport**>(user) = peer->transport.get();
    TRANSPORT_LOG_INFO("[WebSocket] established conn=%lu tsi=%d", id, peer->owner->tsi);
    if (observer_.onCreate)
        observer_.onCreate(*peer->connection);
    return 0;
}

void WebSocketServer::onClosed(WebSocketTransport* transport)
{
    if (!transport)
        return;
    const uint64_t id = transport->getConnId();
    if (auto peer = find(id)) {
        peer->connection->shutdown();
        peer->transport->onClosed();
    }
    if (!stopping_ && observer_.onDestroy)
        observer_.onDestroy(id);
}

int WebSocketServer::callback(lws* wsi, lws_callback_reasons reason, void* user, void* in, size_t len)
{
    auto* self = static_cast<WebSocketServer*>(lws_context_user(lws_get_context(wsi)));
    WebSocketTransport* connection = nullptr;
    if (user &&
        (reason == LWS_CALLBACK_RECEIVE || reason == LWS_CALLBACK_SERVER_WRITEABLE || reason == LWS_CALLBACK_TIMER || reason == LWS_CALLBACK_CLOSED))
        connection = *static_cast<WebSocketTransport**>(user);
    switch (reason) {
        case LWS_CALLBACK_FILTER_PROTOCOL_CONNECTION: {
            char path[1024]{};
            int n = lws_hdr_copy(wsi, path, sizeof(path), WSI_TOKEN_GET_URI);
            if (n < 0 || self->config_.path != path || std::string_view(lws_get_protocol(wsi)->name) != kMoqProtocol.webSocket)
                return 1;
            if (!self->config_.allowedOrigins.empty()) {
                char origin[2048]{};
                if (lws_hdr_copy(wsi, origin, sizeof(origin), WSI_TOKEN_ORIGIN) <= 0 ||
                    std::find(self->config_.allowedOrigins.begin(), self->config_.allowedOrigins.end(), origin) == self->config_.allowedOrigins.end())
                    return 1;
            }
            return 0;
        }
        case LWS_CALLBACK_ESTABLISHED:
            return self->onEstablished(wsi, user);
        case LWS_CALLBACK_RECEIVE:
            return connection ? connection->onReceive(in, len) : -1;
        case LWS_CALLBACK_SERVER_WRITEABLE:
            return connection ? connection->onWritable() : -1;
        case LWS_CALLBACK_TIMER:
            return connection ? connection->onTimer() : 0;
        case LWS_CALLBACK_CLOSED:
            self->onClosed(connection);
            if (user)
                *static_cast<WebSocketTransport**>(user) = nullptr;
            return 0;
        case LWS_CALLBACK_HTTP:
            lws_return_http_status(wsi, HTTP_STATUS_NOT_FOUND, nullptr);
            return -1;
        default:
            return 0;
    }
}
bool WebSocketServer::onQueueData(void* data, void* owner)
{
    std::unique_ptr<std::function<void()>> task(static_cast<std::function<void()>*>(data));
    (*task)();
    static_cast<Owner*>(owner)->adapter->service();
    return true;
}
bool WebSocketServer::updateCert(const std::string& cert, const std::string& key)
{
    if (!config_.tls)
        return true;
    std::lock_guard<std::mutex> lifecycle(lifecycleMutex_);
    if (stopping_ || !context_)
        return false;
    // This management API is called outside service threads. Pause every owner
    // at a queue boundary, so TLS handshakes cannot race SSL_CTX
    // replacement. No LWS or post lock is held while an owner waits here.
    for (const auto& owner : owners_)
        if (owner->reactor->isOnReactorThread())
            return false;
    std::promise<void> resume;
    const auto gate = resume.get_future().share();
    std::vector<std::future<void>> paused;
    for (auto& owner : owners_) {
        auto arrived = std::make_shared<std::promise<void>>();
        paused.push_back(arrived->get_future());
        if (!post(*owner, [arrived, gate] {
                arrived->set_value();
                gate.wait();
            })) {
            resume.set_value();
            return false;
        }
    }
    for (auto& arrived : paused)
        arrived.get();
    bool ok = false;
    if (context_ && cert.size() <= INT_MAX && key.size() <= INT_MAX) {
        bssl::UniquePtr<BIO> certBio(BIO_new_mem_buf(cert.data(), static_cast<int>(cert.size())));
        bssl::UniquePtr<BIO> keyBio(BIO_new_mem_buf(key.data(), static_cast<int>(key.size())));
        bssl::UniquePtr<X509> parsedCert(PEM_read_bio_X509(certBio.get(), nullptr, nullptr, nullptr));
        bssl::UniquePtr<EVP_PKEY> parsedKey(PEM_read_bio_PrivateKey(keyBio.get(), nullptr, nullptr, nullptr));
        if (parsedCert && parsedKey && X509_check_private_key(parsedCert.get(), parsedKey.get()) == 1) {
            int len = i2d_X509(parsedCert.get(), nullptr);
            if (len > 0) {
                std::vector<unsigned char> expected(len);
                auto* out = expected.data();
                i2d_X509(parsedCert.get(), &out);
                lws_tls_cert_updated(context_, certFile_.c_str(), keyFile_.c_str(), cert.data(), cert.size(), key.data(), key.size());
                // The update can return 0 when no vhost matches the paths.
                // Read back the active leaf certificate to confirm the update.
                std::vector<unsigned char> storage(sizeof(lws_tls_cert_info_results) + len);
                auto* info = reinterpret_cast<lws_tls_cert_info_results*>(storage.data());
                auto* vhost = lws_get_vhost_by_name(context_, "relay-websocket");
                ok = vhost && lws_tls_vhost_cert_info(vhost, LWS_TLS_CERT_INFO_DER_RAW, info, len) == 0 && info->ns.len == len &&
                     std::memcmp(info->ns.name, expected.data(), len) == 0;
            }
        }
    }
    if (!ok)
        TRANSPORT_LOG_ERROR("[WebSocket] certificate update failed");
    else
        TRANSPORT_LOG_INFO("[WebSocket] certificate updated");
    resume.set_value();
    return ok;
}
void WebSocketServer::stop()
{
    std::lock_guard<std::mutex> lifecycle(lifecycleMutex_);
    {
        std::lock_guard<std::mutex> lock(postMutex_);
        stopping_ = true;
    }
    // Join ALL loops before destroying the shared context. close callbacks may
    // now clean up any peer without racing its owner.
    for (auto& owner : owners_)
        owner->reactor->stop();
    if (context_) {
        lws_context_destroy(context_);
        context_ = nullptr;
    }
    for (auto& owner : owners_) {
        owner->adapter->detach();
        for (void* item : owner->reactor->takePendingQueueItems())
            delete static_cast<std::function<void()>*>(item);
    }
    {
        std::lock_guard<std::mutex> lock(connectionsMutex_);
        for (const auto& peer : connections_)
            ids_.release(peer.first);
        connections_.clear();
        establishing_ = 0;
    }
    // Keep stopped owners alive until Transport has stopped all its callers.
}
