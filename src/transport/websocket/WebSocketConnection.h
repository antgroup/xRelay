// SPDX-License-Identifier: MIT
#pragma once

#include "transport/Connection.h"
#include "transport/websocket/WebSocketCodec.h"
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>

class WebSocketStream;

// Stream state belongs to the WS owner reactor. Only allocateStreamId and
// isClosed and reservePending may be called directly by other threads; commands go through its queue.
class WebSocketConnection : public Connection, public std::enable_shared_from_this<WebSocketConnection> {
public:
    struct Callbacks
    {
        // onConsumed releases pending-byte accounting when a queued message is
        // consumed or discarded. A rejected send must also release it.
        // First STREAM must stay ahead of RESET even when pending data is discarded.
        std::function<bool(std::vector<uint8_t>, std::function<void()>, bool)> send;
        std::function<void(StreamId, MCStreamType, CreateDir)> streamCreate;
        std::function<void(StreamId, const uint8_t*, size_t, bool)> streamData;
        std::function<void(StreamId, uint64_t, uint64_t)> streamClose;
        std::function<void(const uint8_t*, size_t)> datagram;
        std::function<void(uint16_t, const char*)> close;
        std::function<void(uint64_t)> discardPending;
    };

    WebSocketConnection(uint64_t id,
                        moq::Version version,
                        Reactor* owner,
                        Callbacks callbacks,
                        size_t maxStreams = 256,
                        size_t maxStreamPendingBytes = 256 * 1024,
                        bool server = true,
                        size_t maxMessageBytes = WebSocketCodec::kDefaultMaxMessageBytes);
    ~WebSocketConnection() override;

    void setObserver(TransportConnectionObserver* observer) override
    {
        observer_ = observer;
    }
    TransportConnectionObserver* getObserver() override
    {
        return observer_;
    }
    bool canCreateNewOutgoingStream(MCStreamType type) override;
    // May be called before the owner processes a queued stream creation. The returned guard
    // accounts for this payload until consumed, rejected, or transferred to wire.
    std::shared_ptr<void> reservePending(StreamId id, size_t bytes);
    void sendApplicationStream(StreamId stream, const uint8_t* data, size_t size, bool fin);
    DatagramId sendDatagram(const uint8_t* data, size_t size) override;
    size_t getDatagramMss() override
    {
        return maxMessageBytes_ - 1;
    }

    bool receive(const uint8_t* data, size_t size);
    void resetStream(StreamId id, uint64_t reason);
    void close() override;
    void close(uint16_t code);
    void shutdown();

    bool isClosed() override
    {
        return closed_.load();
    }
    QuicEngineType engineType() override
    {
        return StreamEngineTypeWebSocket;
    }
    QuicConnType transType() override
    {
        return QuicConnTypeWebSocket;
    }
    std::string transTypeName() override
    {
        return "websocket";
    }
    std::string getCidString() override
    {
        return std::to_string(getConnId());
    }

protected:
    Stream* doCreateStreamShell(MCStreamType type) override;
    bool doActivateStream(Stream* shell) override;
    void doCloseStream(Stream* stream) override;

private:
    friend class WebSocketStream;
    std::shared_ptr<WebSocketStream> findOwnedStream(StreamId id);
    bool openWireStream(const std::shared_ptr<WebSocketStream>& stream,
                        const uint8_t* data,
                        size_t size,
                        bool fin,
                        const std::shared_ptr<void>& reservation = {});
    std::shared_ptr<std::atomic<size_t>> pendingCounter(StreamId id);
    bool sendEnvelope(const WebSocketCodec::Envelope& envelope,
                      const std::shared_ptr<void>& reservation = {},
                      const std::shared_ptr<WebSocketStream>& stream = {},
                      bool firstStream = false);
    ssize_t sendBytes(StreamId id, const uint8_t* data, size_t size, bool fin);

    void finishStreamIfReady(const std::shared_ptr<WebSocketStream>& stream);
    void finishStream(std::shared_ptr<WebSocketStream> stream);
    bool fail(uint16_t code, const char* reason);

    TransportConnectionObserver* observer_ = nullptr;
    Callbacks callbacks_;
    const size_t maxStreams_, maxStreamPendingBytes_, maxMessageBytes_;
    const bool server_;
    std::atomic<bool> closed_{false};
    bool shutdown_ = false;
    uint64_t nextLocalId_[2], nextPeerId_[2];  // BIDI and UNI advance independently by four.
    DatagramId nextDatagramId_ = 1;
    std::unordered_map<StreamId, std::shared_ptr<WebSocketStream>> ownedStreams_;
    std::unordered_map<uint64_t, StreamId> streamIdByWireId_;
    std::mutex pendingMutex_;
    std::unordered_map<StreamId, std::weak_ptr<std::atomic<size_t>>> pendingCounters_;
};
