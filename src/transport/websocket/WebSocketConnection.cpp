// SPDX-License-Identifier: MIT
#include "transport/websocket/WebSocketConnection.h"
#include "transport/TransportLog.h"
#include "transport/reactor/QueueTask.h"
#include "transport/reactor/Reactor.h"
#include <algorithm>
#include <chrono>
#include <utility>

using WebSocketCodec::Envelope;
using WebSocketCodec::Error;
using WebSocketCodec::Type;

class WebSocketStream final : public Stream {
public:
    WebSocketStream(WebSocketConnection& connection, MCStreamType type, CreateDir direction)
        : connection_(connection), type_(type), direction_(direction), created_(std::chrono::steady_clock::now())
    {
    }

    MCStreamType getStreamType() override
    {
        return type_;
    }
    CreateDir getCreateDirection() override
    {
        return direction_;
    }
    bool isPending() const override
    {
        return pending_;
    }
    bool markActive() override
    {
        pending_ = false;
        if (direction_ == CreateDir::Positive && connection_.callbacks_.streamCreate) {
            auto keepAlive = connection_.findOwnedStream(streamId_);
            connection_.callbacks_.streamCreate(streamId_, type_, direction_);
        }
        return true;
    }
    ssize_t send(const StreamData& data, bool fin) override
    {
        return connection_.sendBytes(streamId_, data.data, data.size, fin);
    }
    size_t bufferedBytes() const override
    {
        return pendingBytes_->load();
    }

    WebSocketConnection& connection_;
    const MCStreamType type_;
    const CreateDir direction_;
    bool pending_ = true, localFin_ = false, peerFin_ = false, terminal_ = false;
    uint64_t wireId_ = 0;
    bool wireOpened_ = false;
    size_t queuedMessages_ = 0;
    std::shared_ptr<std::atomic<size_t>> pendingBytes_ = std::make_shared<std::atomic<size_t>>(0);
    const std::chrono::steady_clock::time_point created_;
};

WebSocketConnection::WebSocketConnection(uint64_t id,
                                         moq::Version version,
                                         Reactor* owner,
                                         Callbacks callbacks,
                                         size_t maxStreams,
                                         size_t maxStreamPendingBytes,
                                         bool server,
                                         size_t maxMessageBytes)
    : Connection(id, version), callbacks_(std::move(callbacks)), maxStreams_(maxStreams), maxStreamPendingBytes_(maxStreamPendingBytes),
      maxMessageBytes_(maxMessageBytes), server_(server), nextLocalId_{server ? 1u : 0u, server ? 3u : 2u},
      nextPeerId_{server ? 0u : 1u, server ? 2u : 3u}
{
    setReactor(owner);
}

WebSocketConnection::~WebSocketConnection()
{
    shutdown();
}

std::shared_ptr<WebSocketStream> WebSocketConnection::findOwnedStream(StreamId id)
{
    auto it = ownedStreams_.find(id);
    return it == ownedStreams_.end() ? nullptr : it->second;
}

bool WebSocketConnection::canCreateNewOutgoingStream(MCStreamType type)
{
    return !isClosed() && (type == MCUniStream || type == MCBidiStream) && ownedStreams_.size() < maxStreams_ &&
           nextLocalId_[type == MCUniStream] <= WebSocketCodec::kMaxVarint;
}

Stream* WebSocketConnection::doCreateStreamShell(MCStreamType type)
{
    if (!canCreateNewOutgoingStream(type))
        return nullptr;
    return new WebSocketStream(*this, type, CreateDir::Positive);
}

bool WebSocketConnection::doActivateStream(Stream* shell)
{
    auto* stream = static_cast<WebSocketStream*>(shell);
    if (isClosed() || !getReactor() || ownedStreams_.size() >= maxStreams_)
        return false;
    stream->pendingBytes_ = pendingCounter(stream->getStreamId());
    ownedStreams_.emplace(stream->getStreamId(), std::shared_ptr<WebSocketStream>(stream));
    // Defer the first STREAM so a same-turn send can include data and FIN.
    // Cancellation before this task runs consumes no wire ID.
    auto weak = weak_from_this();
    auto* task = QueueTask::create([weak, id = stream->getStreamId()] {
        if (auto connection = weak.lock()) {
            auto pending = connection->findOwnedStream(id);
            if (pending && !pending->wireOpened_ && !connection->isClosed())
                connection->openWireStream(pending, nullptr, 0, false);
        }
    });
    if (getReactor()->pushQueue(task) != 0) {
        delete task;
        fail(4003, "open queue full");
        // Ownership stays in ownedStreams_; the base failure path invokes doCloseStream.
        return false;
    }
    return true;
}

bool WebSocketConnection::openWireStream(const std::shared_ptr<WebSocketStream>& stream,
                                         const uint8_t* data,
                                         size_t size,
                                         bool fin,
                                         const std::shared_ptr<void>& reservation)
{
    if (isClosed() || stream->terminal_ || stream->wireOpened_)
        return false;
    auto& next = nextLocalId_[stream->type_ == MCUniStream];
    if (next > WebSocketCodec::kMaxVarint)
        return fail(4003, "stream IDs exhausted");
    // The send callback may synchronously close us: publish all identity first.
    stream->wireId_ = next;
    stream->wireOpened_ = true;
    stream->localFin_ = fin;
    streamIdByWireId_.emplace(next, stream->getStreamId());
    Envelope envelope{fin ? Type::StreamFin : Type::Stream, next, 0, data, size};
    next += 4;
    return sendEnvelope(envelope, reservation, stream, true);
}

std::shared_ptr<std::atomic<size_t>> WebSocketConnection::pendingCounter(StreamId id)
{
    std::lock_guard<std::mutex> lock(pendingMutex_);
    for (auto it = pendingCounters_.begin(); it != pendingCounters_.end();) {
        if (it->second.expired())
            it = pendingCounters_.erase(it);
        else
            ++it;
    }
    auto& weak = pendingCounters_[id];
    auto counter = weak.lock();
    if (!counter) {
        counter = std::make_shared<std::atomic<size_t>>(0);
        weak = counter;
    }
    return counter;
}

std::shared_ptr<void> WebSocketConnection::reservePending(StreamId id, size_t bytes)
{
    if (!id || isClosed() || bytes > maxStreamPendingBytes_)
        return {};
    auto counter = pendingCounter(id);
    size_t used = counter->load();
    do {
        if (used > maxStreamPendingBytes_ - bytes)
            return {};
    } while (!counter->compare_exchange_weak(used, used + bytes));
    return std::shared_ptr<void>(counter.get(), [counter, bytes](void*) { counter->fetch_sub(bytes); });
}

bool WebSocketConnection::sendEnvelope(const Envelope& envelope,
                                       const std::shared_ptr<void>& reservation,
                                       const std::shared_ptr<WebSocketStream>& stream,
                                       bool firstStream)
{
    if (isClosed())
        return false;
    std::vector<uint8_t> bytes;
    if (WebSocketCodec::encode(envelope, bytes, maxMessageBytes_) != Error::None)
        return fail(4006, "invalid local envelope");
    std::function<void()> consumed;
    if (stream) {
        ++stream->queuedMessages_;
        auto completion =
            std::shared_ptr<void>(stream.get(), [weak = weak_from_this(), id = stream->getStreamId(), guard = reservation](void*) mutable {
                guard.reset();
                if (auto connection = weak.lock()) {
                    auto active = connection->findOwnedStream(id);
                    if (active) {
                        --active->queuedMessages_;
                        if (!connection->isClosed())
                            connection->finishStreamIfReady(active);
                    }
                }
            });
        consumed = [completion] {};
    }
    else if (reservation) {
        consumed = [reservation] {};
    }
    if (!callbacks_.send || !callbacks_.send(std::move(bytes), std::move(consumed), firstStream))
        return fail(4003, "send queue full");
    return !isClosed();
}

void WebSocketConnection::sendApplicationStream(StreamId id, const uint8_t* data, size_t size, bool fin)
{
    if (sendBytes(id, data, size, fin) <= 0)
        resetStream(id, 1);
}

ssize_t WebSocketConnection::sendBytes(StreamId id, const uint8_t* data, size_t size, bool fin)
{
    auto stream = findOwnedStream(id);
    if (!stream || isClosed() || stream->terminal_ || (size && !data) || (stream->type_ == MCUniStream && stream->direction_ != CreateDir::Positive))
        return -1;
    // Payload+FIN may be followed by the parser's separate EOS notification.
    // While queued writes retain this stream, acknowledge only a repeated empty
    // FIN without enqueuing it again; data after FIN remains an error.
    if (stream->localFin_)
        return !size && fin ? 1 : -1;
    if (!size && !fin)
        return 0;
    auto reservation = reservePending(id, size);
    if (!reservation)
        return 0;  // No bytes accepted; caller retains ownership and may retry.
    size_t offset = 0;
    if (!stream->wireOpened_) {
        const uint64_t next = nextLocalId_[stream->type_ == MCUniStream];
        const size_t capacity = std::min(maxMessageBytes_, WebSocketCodec::kStreamChunkBytes) - 1 - WebSocketCodec::varintSize(next);
        const size_t first = std::min(size, capacity);
        if (!openWireStream(stream, data, first, fin && first == size, reservation))
            return -1;
        offset = first;
        if (first == size) {
            finishStreamIfReady(stream);
            return size ? static_cast<ssize_t>(size) : 1;
        }
    }
    const size_t capacity = std::min(maxMessageBytes_, WebSocketCodec::kStreamChunkBytes) - 1 - WebSocketCodec::varintSize(stream->wireId_);
    while (offset < size || fin) {
        if (stream->terminal_ || isClosed())
            return -1;
        const size_t count = std::min(capacity, size - offset);
        const bool last = offset + count == size;
        const bool sendFin = fin && last;
        if (sendFin)
            stream->localFin_ = true;
        Envelope envelope{sendFin ? Type::StreamFin : Type::Stream, stream->wireId_, 0, count ? data + offset : nullptr, count};
        if (!sendEnvelope(envelope, reservation, stream))
            return -1;
        offset += count;
        if (last)
            break;
    }
    finishStreamIfReady(stream);
    return size ? static_cast<ssize_t>(size) : 1;
}

DatagramId WebSocketConnection::sendDatagram(const uint8_t* data, size_t size)
{
    if (!data || !size || size > getDatagramMss() || isClosed())
        return static_cast<DatagramId>(-1);
    if (!sendEnvelope({Type::Datagram, 0, 0, data, size}))
        return static_cast<DatagramId>(-1);
    return nextDatagramId_++;
}

bool WebSocketConnection::receive(const uint8_t* data, size_t size)
{
    if (isClosed())
        return false;
    Envelope envelope;
    const auto error = WebSocketCodec::decode(data, size, envelope, maxMessageBytes_);
    if (error != Error::None)
        return fail(error == Error::TooLarge ? 4002 : 4001, "invalid envelope");
    if (envelope.type == Type::Ping) {
        envelope.type = Type::Pong;
        return sendEnvelope(envelope);
    }
    if (envelope.type == Type::Pong)
        return true;
    if (envelope.type == Type::Datagram) {
        if (callbacks_.datagram)
            callbacks_.datagram(envelope.payload, envelope.payloadSize);
        return !isClosed();
    }
    auto mapping = streamIdByWireId_.find(envelope.streamId);
    if (mapping == streamIdByWireId_.end() && WebSocketCodec::isStream(envelope.type)) {
        const bool uni = (envelope.streamId & 2) != 0;
        auto& next = nextPeerId_[uni];
        if ((envelope.streamId & 1) == (server_ ? 1u : 0u) || envelope.streamId < next)
            return fail(4001, "invalid new stream ID");
        next = envelope.streamId + 4;
        if (ownedStreams_.size() >= maxStreams_)
            return sendEnvelope({Type::Reset, envelope.streamId, 1, nullptr, 0});
        const MCStreamType type = uni ? MCUniStream : MCBidiStream;
        auto stream = std::make_shared<WebSocketStream>(*this, type, CreateDir::Passive);
        stream->setStreamId(allocateStreamId());
        stream->pendingBytes_ = pendingCounter(stream->getStreamId());
        stream->wireId_ = envelope.streamId;
        stream->wireOpened_ = true;
        stream->markActive();
        ownedStreams_.emplace(stream->getStreamId(), stream);
        streamIdByWireId_.emplace(envelope.streamId, stream->getStreamId());
        registerStream(stream.get());
        if (callbacks_.streamCreate)
            callbacks_.streamCreate(stream->getStreamId(), type, CreateDir::Passive);
        if (isClosed() || stream->terminal_)
            return !isClosed();
        mapping = streamIdByWireId_.find(envelope.streamId);
    }
    if (mapping == streamIdByWireId_.end()) {
        return fail(4001, "stream is not active");
    }
    auto stream = findOwnedStream(mapping->second);
    if (!stream)
        return fail(4006, "missing stream mapping");
    if (envelope.type == Type::Reset) {
        TRANSPORT_LOG_DEBUG("[WebSocket][RESET] conn:%lu stream:%lu reason:%lu", getConnId(), static_cast<unsigned long>(envelope.streamId),
                            static_cast<unsigned long>(envelope.reason));
        if (callbacks_.discardPending)
            callbacks_.discardPending(stream->wireId_);
        finishStream(stream);
        return !isClosed();
    }
    if ((stream->type_ == MCUniStream && stream->direction_ == CreateDir::Positive) || stream->peerFin_)
        return fail(4001, "invalid stream direction");
    const bool fin = envelope.type == Type::StreamFin;
    if (fin)
        stream->peerFin_ = true;
    if ((envelope.payloadSize || fin) && callbacks_.streamData)
        callbacks_.streamData(stream->getStreamId(), envelope.payload, envelope.payloadSize, fin);
    if (fin)
        finishStreamIfReady(stream);
    return !isClosed();
}

void WebSocketConnection::finishStreamIfReady(const std::shared_ptr<WebSocketStream>& stream)
{
    const bool finished = stream->type_ == MCUniStream ? (stream->direction_ == CreateDir::Positive ? stream->localFin_ : stream->peerFin_) :
                                                         (stream->localFin_ && stream->peerFin_);
    if (finished && !stream->terminal_ && stream->queuedMessages_ == 0)
        finishStream(stream);
}

void WebSocketConnection::finishStream(std::shared_ptr<WebSocketStream> stream)
{
    if (stream->terminal_)
        return;
    stream->terminal_ = true;
    const StreamId id = stream->getStreamId();
    const auto lifetime = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - stream->created_).count();
    if (stream->wireOpened_)
        streamIdByWireId_.erase(stream->wireId_);
    unregisterStream(stream.get());
    ownedStreams_.erase(id);
    {
        std::lock_guard<std::mutex> lock(pendingMutex_);
        pendingCounters_.erase(id);
    }
    if (callbacks_.streamClose)
        callbacks_.streamClose(id, static_cast<uint64_t>(lifetime), 0);
}

void WebSocketConnection::doCloseStream(Stream* value)
{
    auto* raw = static_cast<WebSocketStream*>(value);
    auto stream = findOwnedStream(raw->getStreamId());
    if (!stream) {
        // A shell rejected before activation has not entered our owning map.
        delete raw;
        return;
    }
    resetStream(stream->getStreamId(), stream->resetCode_);
}

void WebSocketConnection::resetStream(StreamId id, uint64_t reason)
{
    auto stream = findOwnedStream(id);
    if (!stream || stream->terminal_)
        return;
    if (reason > WebSocketCodec::kMaxVarint) {
        fail(4006, "invalid reset reason");
        return;
    }
    if (stream->wireOpened_ && callbacks_.discardPending)
        callbacks_.discardPending(stream->wireId_);
    if (!isClosed() && stream->wireOpened_)
        sendEnvelope({Type::Reset, stream->wireId_, reason, nullptr, 0});
    finishStream(stream);
}

bool WebSocketConnection::fail(uint16_t code, const char* reason)
{
    if (!closed_.exchange(true) && callbacks_.close)
        callbacks_.close(code, reason);
    return false;
}

void WebSocketConnection::close()
{
    fail(1000, "normal closure");
}

void WebSocketConnection::close(uint16_t code)
{
    fail(code, "stream capacity exhausted");
    shutdown();
}

void WebSocketConnection::shutdown()
{
    if (shutdown_)
        return;
    shutdown_ = true;
    closed_.store(true);
    while (!ownedStreams_.empty())
        finishStream(ownedStreams_.begin()->second);
}
