// SPDX-License-Identifier: MIT
#pragma once
#include "transport/websocket/ConnIdPool.h"
#include "transport/websocket/LwsReactorAdapter.h"
#include "transport/websocket/WebSocketConnection.h"
#include "transport/websocket/WebSocketTransport.h"
#include <atomic>
#include <bitset>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <unordered_map>

class WebSocketServer final : public ReactorObserver {
public:
    using Receipt = std::shared_ptr<WebSocketMessage>;
    struct Observer
    {
        std::function<void(Connection&)> onCreate;
        std::function<void(uint64_t)> onDestroy;
        std::function<bool(Connection&, StreamId, MCStreamType, CreateDir, Receipt)> onStreamCreate;
        std::function<bool(Connection&, StreamId, const uint8_t*, size_t, bool, Receipt)> onStreamData;
        std::function<bool(Connection&, StreamId, uint64_t, uint64_t, Receipt)> onStreamClose;
        std::function<bool(Connection&, const uint8_t*, size_t, Receipt)> onDatagram;
    };
    WebSocketServer(WebSocketConfig config, std::string certFile, std::string keyFile, uint32_t shardId, Observer observer);
    ~WebSocketServer() override;
    bool start();

    // Admission owns the bytes and a bounded task slot until execution/discard.
    bool submit(uint64_t id,
                std::vector<uint8_t> payload,
                std::function<void(WebSocketConnection&, const std::vector<uint8_t>&)> operation,
                StreamId streamId = 0,
                size_t extraBytes = 0);

    StreamId openStream(uint64_t id, MCStreamType type, std::optional<moq::Type> requestType);
    void closeConnection(uint64_t id, uint16_t code = 1000);
    void resetStream(uint64_t id, StreamId streamId, uint64_t reason);
    void setSessionReady(uint64_t id);
    void scanIdleStreams(uint64_t id, std::chrono::steady_clock::time_point now);
    void releaseConnId(uint64_t id);

    bool updateCert(const std::string& cert, const std::string& key);
    void stop();

    uint32_t getShardId() const
    {
        return shardId_;
    }

    // Queries run on the same owner as stream state. No callback waits for
    // the business reactor, so this does not introduce a cross-reactor cycle.
    template <class Result, class Operation>
    Result query(uint64_t id, Operation operation, Result fallback)
    {
        auto peer = find(id);
        if (!peer || stopping_ || peer->connection->isClosed())
            return fallback;
        if (peer->owner->reactor->isOnReactorThread())
            return operation(*peer->connection);
        auto done = std::make_shared<std::promise<Result>>();
        auto result = done->get_future();
        if (!post(*peer->owner, [peer, operation = std::move(operation), done, fallback] {
                done->set_value(peer->connection->isClosed() ? fallback : operation(*peer->connection));
            }))
            return fallback;
        done.reset();  // discarded tasks must release the last promise on stop
        try {
            return result.get();
        }
        catch (const std::future_error&) {
            return fallback;
        }
    }

private:
    struct Owner
    {
        std::unique_ptr<Reactor> reactor;
        std::unique_ptr<LwsReactorAdapter> adapter;
        int tsi = 0;
    };
    struct Peer
    {
        Owner* owner = nullptr;  // immutable after publication in connections_
        std::shared_ptr<WebSocketTransport> transport;
        std::shared_ptr<WebSocketConnection> connection;
        Receipt receiving;  // only the owner assigns this; callbacks retain their own receipt
        size_t preSetupReceived = 0, preSetupSent = 0;
        bool sessionReady = false;
        std::atomic<bool> closeQueued{false};
        std::unordered_map<StreamId, std::shared_ptr<std::atomic<size_t>>> pendingReceived;
    };
    bool createContext();
    bool post(Owner& owner, std::function<void()> task);
    std::shared_ptr<Peer> find(uint64_t id);
    int onEstablished(lws* wsi, void* user);
    void onClosed(WebSocketTransport* transport);
    static int callback(lws* wsi, lws_callback_reasons reason, void* user, void* in, size_t len);
    bool onQueueData(void* data, void*) override;

    bool onFdEvent(int, uint32_t, void*) override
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

    const WebSocketConfig config_;
    const std::string certFile_, keyFile_;
    const uint32_t shardId_;
    Observer observer_;
    // stop joins the threads but retains these objects until destruction, after
    // Transport has stopped callers that may have passed their stopping check.
    std::vector<std::unique_ptr<Owner>> owners_;
    lws_context* context_ = nullptr;
    lws_retry_bo_t idlePolicy_{};
    std::mutex postMutex_;
    // start / stop / certificate replacement are coordinated outside the owners.
    std::mutex lifecycleMutex_;
    std::atomic<bool> stopping_{true};
    std::mutex connectionsMutex_;
    std::unordered_map<uint64_t, std::shared_ptr<Peer>> connections_;
    ConnIdPool ids_;
    size_t establishing_ = 0;
};
