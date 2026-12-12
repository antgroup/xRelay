// SPDX-License-Identifier: MIT
#include "MConnection.h"
#include "MoqMessage.h"
#include "MoqStream.h"
#include "MoqUtil.h"
#include "QService.h"
#include "QuicUtil.h"
#include "reactor/Reactor.h"
#include "util/Logger.h"
#include "xquic/xquic.h"
#include <algorithm>
#include <array>
#include <cerrno>

struct MConnection::NativeIngress
{
    struct Prefix
    {
        std::array<uint8_t, 9> bytes{};
        size_t size = 0;
        std::optional<uint64_t> type;

        bool consume(const uint8_t*& data, size_t& length)
        {
            while (!type && length && size < bytes.size()) {
                bytes[size++] = *data++;
                --length;
                uint64_t value;
                if (moq::readVi64(bytes.data(), size, value))
                    type = value;
            }
            return type.has_value();
        }
    };
    std::unordered_map<StreamId, Prefix> unidirectional;
    std::unordered_map<StreamId, MoqRequestStream> requests;
    std::optional<StreamId> controlId;
    moq::ControlStream control;
};

MConnection::MConnection(uint64_t connId) : id_(connId) {}

MConnection::~MConnection()
{
    // Connection destruction is deferred until all engine close callbacks have returned.
    // Any remaining entry is an unactivated shell or a stream omitted by shutdown callbacks.
    for (auto& entry : streams_) delete entry.second;
}

void MConnection::markAllStreamsClosedFromCallback()
{
    std::lock_guard<std::mutex> lock(streamMtx_);
    for (auto& entry : streams_) entry.second->markClosedFromCallback();
}

StreamId MConnection::openStream(const MCStreamType stype)
{
    const auto streamId = allocateStreamId();
    return openStreamWithId(streamId, stype) ? streamId : 0;
}

bool MConnection::openStreamWithId(StreamId streamId, MCStreamType type)
{
    auto* stream = doCreateStreamShell(type);
    if (!stream) {
        return false;
    }
    stream->setStreamId(streamId);
    {
        std::lock_guard<std::mutex> lk(streamMtx_);
        size_t outgoing = 0;
        for (const auto& entry : streams_) {
            if (entry.second->getCreateDirection() == CreateDir::Positive) {
                ++outgoing;
            }
        }
        // Includes pending shells: peer flow control must not create unlimited tasks.
        if (outgoing >= 256) {
            delete stream;
            return false;
        }
        streams_[streamId] = stream;
    }

    // Post stream activation to the Reactor thread.
    auto activate = [this, streamId]() {
        auto* s = getStreamInternal(streamId);
        if (!s || !s->isPending()) {
            return false;
        }

        if (isClosed() || !doActivateStream(s)) {
            unregisterStream(s);
            doCloseStream(s);
            return false;
        }

        // Activate: flush buffered data and apply the pending observer.
        if (!s->markActive()) {
            doCloseStreamInternal(streamId);
            return false;
        }

        MConnectionObserver* obs = getObserver();
        if (obs) {
            obs->onStreamCreate(this, streamId);
        }
        return true;
    };
    if (!reactor_ || reactor_->isOnReactorThread())
        return activate();
    if (runInReactor(std::move(activate)))
        return true;
    unregisterStream(stream);
    doCloseStream(stream);
    return false;
}

void MConnection::closeStream(StreamId streamId)
{
    // Post to the Reactor thread when called from another thread.
    if (reactor_ && !reactor_->isOnReactorThread()) {
        runInReactor([this, streamId]() { doCloseStreamInternal(streamId); });
        return;
    }
    doCloseStreamInternal(streamId);
}

uint64_t MConnection::subgroupCount(uint64_t alias) const
{
    auto it = subgroupCounts_.find(alias);
    return it == subgroupCounts_.end() ? 0 : it->second;
}

void MConnection::releaseSubgroups(uint64_t alias)
{
    auto it = subgroups_.lower_bound({alias, 0, 0});
    while (it != subgroups_.end() && std::get<0>(it->first) == alias) {
        const auto id = it->second;
        it = subgroups_.erase(it);
        doCloseStreamInternal(id);
    }
    subgroupCounts_.erase(alias);
}

namespace {
constexpr size_t kRelayHeaderBufferSize = 4 * 1024;

SubgroupKey subgroupKey(const SubgroupHeader& header)
{
    return {header.trackAlias.value, header.groupId, header.subGroupId};
}

MoqMsgWriter relayWriter()
{
    MoqMsgWriter writer;
    writer.setVersion(kRelayMoqVersion);
    return writer;
}
}  // namespace

ssize_t MConnection::relaySubgroupBegin(SubgroupHeader header)
{
    const auto key = subgroupKey(header);
    if (subgroups_.count(key))
        return 1;

    // A late subscriber's first forwarded object can be in the middle of the subgroup.
    const auto options = MoqUtil::getSubgroupOptions(kRelayMoqVersion, static_cast<StreamType>(header.type));
    if (options.subgroupIdFormat == SubgroupIDFormat::FirstObject) {
        header.type = static_cast<uint64_t>(
            MoqUtil::getSubgroupStreamType(kRelayMoqVersion, SubgroupIDFormat::Present, options.hasExtensions, options.hasEndOfGroup));
    }
    uint8_t bytes[32];
    const int encoded = relayWriter().writeSubgroupHeader(bytes, sizeof(bytes), header);
    if (encoded <= 0)
        return -1;
    const auto id = openStream(MCUniStream);
    auto* stream = getStreamInternal(id);
    if (!stream)
        return -ENOSPC;
    stream->subgroupKey_ = key;
    subgroups_.emplace(key, id);
    const auto sent = doSendStreamInternal(id, bytes, encoded, false);
    if (sent <= 0) {
        doCloseStreamInternal(id);
        return -1;
    }
    ++subgroupCounts_[header.trackAlias.value];
    return sent;
}

ssize_t MConnection::relaySubgroupObject(const SubgroupHeader& subgroup, SubgroupObjectHeader& object, bool fin)
{
    const auto key = subgroupKey(subgroup);
    const auto it = subgroups_.find(key);
    if (it == subgroups_.end())
        return 0;
    const auto id = it->second;
    auto* stream = getStreamInternal(id);
    if (!stream || (stream->lastObjectId_ && object.objectId <= *stream->lastObjectId_)) {
        doCloseStreamInternal(id);
        return -1;
    }
    object.objectIdDelta = stream->lastObjectId_ ? object.objectId - *stream->lastObjectId_ - 1 : object.objectId;
    uint8_t bytes[kRelayHeaderBufferSize];
    const int encoded = relayWriter().writeSubgroupObjectHeader(bytes, sizeof(bytes), subgroup, object);
    const auto sent = encoded > 0 ? doSendStreamInternal(id, bytes, encoded, fin) : -1;
    if (sent <= 0) {
        doCloseStreamInternal(id);
        return -1;
    }
    if (fin)
        subgroups_.erase(key);
    else if (auto* live = getStreamInternal(id))
        live->lastObjectId_ = object.objectId;
    return sent;
}

ssize_t MConnection::relayObjectHeader(const SubgroupHeader& subgroup, SubgroupObjectHeader object)
{
    const auto opened = relaySubgroupBegin(subgroup);
    if (opened <= 0)
        return opened;
    return relaySubgroupObject(subgroup, object, false);
}

ssize_t MConnection::relayObjectStatus(const SubgroupHeader& subgroup, SubgroupObjectHeader object)
{
    if (!object.objectStatus || *object.objectStatus == ObjectStatus::NORMAL)
        return 0;
    const auto opened = relaySubgroupBegin(subgroup);
    if (opened <= 0)
        return opened;
    const bool fin = *object.objectStatus != ObjectStatus::OBJECT_NOT_EXIST;
    return relaySubgroupObject(subgroup, object, fin);
}

ssize_t MConnection::relayObjectPayload(const SubgroupHeader& subgroup, const uint8_t* data, size_t size, bool fin)
{
    const auto key = subgroupKey(subgroup);
    const auto it = subgroups_.find(key);
    if (it == subgroups_.end() || (!size && !fin))
        return 0;
    const auto id = it->second;
    const auto sent = doSendStreamInternal(id, data, size, fin);
    if (sent <= 0) {
        doCloseStreamInternal(id);
        return -1;
    }
    if (fin)
        subgroups_.erase(key);
    return sent;
}

ssize_t MConnection::relayEndOfStream(const SubgroupHeader& subgroup)
{
    return relayObjectPayload(subgroup, nullptr, 0, true);
}

ssize_t MConnection::relayDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    uint8_t bytes[kRelayHeaderBufferSize];
    const int encoded = relayWriter().writeDatagramObject(bytes, sizeof(bytes), header, payload, size);
    if (encoded <= 0 || sendDataGram(bytes, static_cast<size_t>(encoded)) == static_cast<DatagramId>(-1))
        return -1;
    return encoded;
}

ssize_t MConnection::relayFetchStreamBegin(uint64_t requestId)
{
    if (fetchSendStreams_.count(requestId))
        return 1;
    uint8_t bytes[16];
    const int encoded = relayWriter().writeFetchHeader(bytes, sizeof(bytes), requestId);
    if (encoded <= 0)
        return -1;
    const auto id = openStream(MCUniStream);
    auto* stream = getStreamInternal(id);
    if (!stream)
        return -1;
    stream->fetchSendRequestId_ = requestId;
    fetchSendStreams_.emplace(requestId, id);
    return relayFetchObjectPayload(requestId, bytes, encoded, false);
}

ssize_t MConnection::relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& object)
{
    uint8_t bytes[kRelayHeaderBufferSize];
    const int encoded = relayWriter().writeFetchObjectHeader(bytes, sizeof(bytes), object);
    if (encoded <= 0) {
        relayFetchAbort(requestId);
        return -1;
    }
    return relayFetchObjectPayload(requestId, bytes, encoded, false);
}

ssize_t MConnection::relayFetchObjectPayload(uint64_t requestId, const uint8_t* data, size_t size, bool fin)
{
    const auto it = fetchSendStreams_.find(requestId);
    if (it == fetchSendStreams_.end() || !it->second)
        return -1;
    if (!size && !fin)
        return 1;
    const auto id = it->second;
    const auto sent = doSendStreamInternal(id, data, size, fin);
    if (sent <= 0) {
        doCloseStreamInternal(id);
        return -1;
    }
    // The parser also emits a stream-end event. Preserve the accepted FIN
    // across a normal transport close until that event consumes it.
    if (fin)
        fetchSendStreams_.insert_or_assign(requestId, 0);
    return sent;
}

ssize_t MConnection::relayFetchStreamEnd(uint64_t requestId)
{
    const auto it = fetchSendStreams_.find(requestId);
    if (it == fetchSendStreams_.end())
        return -1;
    const auto sent = it->second ? relayFetchObjectPayload(requestId, nullptr, 0, true) : 1;
    fetchSendStreams_.erase(requestId);
    return sent;
}

void MConnection::relayFetchAbort(uint64_t requestId)
{
    const auto it = fetchSendStreams_.find(requestId);
    if (it == fetchSendStreams_.end())
        return;
    const auto id = it->second;
    fetchSendStreams_.erase(it);
    if (id)
        doCloseStreamInternal(id);
}

ssize_t MConnection::sendStream(StreamId streamId, const uint8_t* data, size_t len, bool end)
{
    if (len > 0 && data == nullptr) {
        return -XQC_EPARAM;
    }
    QS_LOG_DEBUG("[MConnection][SendStream] conn:%lu streamId:%lu len:%zu fin:%d", id_, streamId, len, end);
    // Execute directly on the Reactor thread.
    if (!reactor_ || reactor_->isOnReactorThread()) {
        return doSendStreamInternal(streamId, data, len, end);
    }

    constexpr size_t kMaxQueuedSendBytes = 16 * 1024 * 1024;
    constexpr size_t kSendTaskCharge = 256;
    if (len > kMaxQueuedSendBytes - kSendTaskCharge) {
        return -XQC_ENOBUF;
    }
    const size_t charge = len + kSendTaskCharge;
    auto budget = queuedSendBytes_;
    size_t used = budget->load(std::memory_order_relaxed);
    do {
        if (used > kMaxQueuedSendBytes - charge) {
            return -XQC_ENOBUF;
        }
    } while (!budget->compare_exchange_weak(used, used + charge, std::memory_order_relaxed));

    // The reservation follows the task through execution, rejection or discard.
    // Its deleter owns only the budget; it does not reference this connection.
    std::shared_ptr<void> reservation(nullptr, [budget, charge](void*) { budget->fetch_sub(charge, std::memory_order_relaxed); });
    std::vector<uint8_t> dataCopy;
    if (len > 0) {
        dataCopy.assign(data, data + len);
    }
    bool ok = runInReactor([this, streamId, dataCopy = std::move(dataCopy), end, reservation]() {
        doSendStreamInternal(streamId, dataCopy.data(), dataCopy.size(), end);
    });
    return ok ? static_cast<ssize_t>(len) : -1;
}

void MConnection::setStreamObserver(StreamId streamId, QuicStreamObserver* observer)
{
    // Post to the Reactor thread when called from another thread.
    if (reactor_ && !reactor_->isOnReactorThread()) {
        runInReactor([this, streamId, observer]() { doSetStreamObserverInternal(streamId, observer); });
        return;
    }
    doSetStreamObserverInternal(streamId, observer);
}

MCStreamType MConnection::getStreamType(StreamId streamId)
{
    std::lock_guard<std::mutex> lk(streamMtx_);
    auto it = streams_.find(streamId);
    if (it == streams_.end()) {
        return MCInvlidValue;
    }
    return it->second->getStreamType();
}

CreateDir MConnection::getStreamCreateDir(StreamId streamId)
{
    std::lock_guard<std::mutex> lk(streamMtx_);
    auto it = streams_.find(streamId);
    if (it == streams_.end()) {
        return CreateDir::Invalid;
    }
    return it->second->getCreateDirection();
}

MStream* MConnection::getStreamInternal(StreamId streamId)
{
    std::lock_guard<std::mutex> lk(streamMtx_);
    auto it = streams_.find(streamId);
    if (it != streams_.end()) {
        return it->second;
    }
    return nullptr;
}

void MConnection::registerStream(MStream* stream)
{
    if (stream) {
        std::lock_guard<std::mutex> lk(streamMtx_);
        streams_[stream->getStreamId()] = stream;
    }
}

void MConnection::unregisterStream(MStream* stream)
{
    if (stream) {
        std::lock_guard<std::mutex> lk(streamMtx_);
        if (stream->subgroupKey_) {
            auto it = subgroups_.find(*stream->subgroupKey_);
            if (it != subgroups_.end() && it->second == stream->getStreamId())
                subgroups_.erase(it);
        }
        if (stream->fetchSendRequestId_) {
            auto it = fetchSendStreams_.find(*stream->fetchSendRequestId_);
            if (it != fetchSendStreams_.end() && it->second == stream->getStreamId())
                fetchSendStreams_.erase(it);
        }
        streams_.erase(stream->getStreamId());
    }
}

bool MConnection::runInReactor(std::function<void()> task)
{
    if (!reactor_) {
        return false;
    }

    auto* heapTask = new std::function<void()>(std::move(task));
    if (reactor_->pushQueue(heapTask) != 0) {
        delete heapTask;
        return false;
    }
    return true;
}

// ---- Private methods executed on the Reactor thread ----

void MConnection::doCloseStreamInternal(StreamId streamId)
{
    auto* stream = getStreamInternal(streamId);
    if (stream) {
        unregisterStream(stream);
        doCloseStream(stream);
    }
}

ssize_t MConnection::doSendStreamInternal(StreamId streamId, const uint8_t* data, size_t len, bool end)
{
    auto* stream = getStreamInternal(streamId);
    if (!stream)
        return -1;
    ssize_t ret = stream->send(data, len, end);
    if (ret < 0) {
        // An earlier partial write cannot be rolled back. Never continue after a gap.
        doCloseStreamInternal(streamId);
    }
    return ret;
}

void MConnection::doSetStreamObserverInternal(StreamId streamId, QuicStreamObserver* observer)
{
    auto* stream = getStreamInternal(streamId);
    if (stream) {
        stream->setObserver(observer);
    }
}

bool MConnection::canBufferStreamBytes(size_t bytes)
{
    constexpr size_t kMaxConnectionBufferBytes = 16 * 1024 * 1024;
    if (bytes > kMaxConnectionBufferBytes) {
        return false;
    }
    size_t remaining = kMaxConnectionBufferBytes - bytes;
    std::lock_guard<std::mutex> lk(streamMtx_);
    for (const auto& entry : streams_) {
        size_t buffered = entry.second->bufferedBytes();
        if (buffered > remaining) {
            return false;
        }
        remaining -= buffered;
    }
    return true;
}

bool MConnection::ingressStreamCreate(StreamId id, MCStreamType type, CreateDir direction, size_t streamLimit)
{
    if (ingressDead_)
        return true;
    if (transType() == QuicConnTypeQuicRaw) {
        if (direction == CreateDir::Positive)
            return true;
        if (!native_)
            native_ = std::make_unique<NativeIngress>();
        if (native_->unidirectional.size() + native_->requests.size() + incomingMedia_.size() >= streamLimit)
            return false;
        if (type == MCBidiStream)
            native_->requests.try_emplace(id);
        else
            native_->unidirectional.try_emplace(id);
        return true;
    }
    if (type == MCBidiStream && !signalStreamId_ && (direction == CreateDir::Passive || transType() != QuicConnTypeWebSocket))
        setSignalStream(id);
    if (type == MCUniStream && direction == CreateDir::Passive) {
        if (incomingMedia_.size() >= streamLimit)
            return false;
        auto stream = std::make_unique<MoqMediaStream>(id, static_cast<MediaCallback*>(this),
                                                       "[conn " + std::to_string(id_) + " stream " + std::to_string(id) + "]");
        stream->setSelectVersion(kRelayMoqVersion);
        incomingMedia_.emplace(id, InboundStream{std::move(stream), std::nullopt});
    }
    return true;
}

void MConnection::scanIdleStreams(std::chrono::steady_clock::time_point now)
{
    if (ingressDead_ || isClosed())
        return;
    expireWaitingSubgroups(now);
    if (!admitted_) {
        close();
        return;
    }
    if (incomingMedia_.size() <= kRecvStreamIdleMaxCount)
        return;
    std::vector<StreamId> idle;
    for (const auto& [stream, media] : incomingMedia_) {
        if (now - media.lastActive >= kRecvStreamIdleTimeout)
            idle.push_back(stream);
    }
    for (StreamId stream : idle) {
        QS_LOG_WARN("[MConnection][IdleStream] conn:%lu closing stream:%lu", id_, stream);
        closeStream(stream);
    }
}

void MConnection::setSignalStream(StreamId id)
{
    signalStreamId_ = id;
    controlStream_ = std::make_unique<MoqControlStream>(kRelayMoqVersion);
}

bool MConnection::ingressStreamClose(StreamId id, std::function<bool()> notifyClose)
{
    if (native_) {
        native_->unidirectional.erase(id);
        native_->requests.erase(id);
        if (native_->controlId == id && !ingressDead_ && !isClosed())
            ingressViolation(id, !native_->control.setupReceived, "control_stream_closed", 1000);
    }
    std::optional<uint64_t> interruptedFetch;
    if (auto it = incomingMedia_.find(id); it != incomingMedia_.end()) {
        auto& media = it->second;
        const auto* parser = media.parser.get();
        if (parser && parser->parseState_ == MoqMediaStream::ParseState::WAIT_ALIAS && parser->finReceived_ &&
            std::chrono::steady_clock::now() < media.aliasDeadline && !ingressDead_ && admitted_) {
            // QUIC may release the stream immediately after FIN. Keep the unread MoQ bytes until the alias resolves.
            media.deferredClose = std::move(notifyClose);
            return true;
        }
        if (parser && parser->streamType_ == StreamType::FETCH_HEADER && parser->parseState_ != MoqMediaStream::ParseState::FETCH_HEADER &&
            parser->parseState_ != MoqMediaStream::ParseState::STREAM_FIN_DELIVERED)
            interruptedFetch = parser->fetchRequestId_;
        incomingMedia_.erase(it);
    }
    waitingSubgroups_.erase(id);
    if (signalStreamId_ == id) {
        ingressDead_ = true;
        signalStreamId_.reset();
        controlStream_.reset();
    }
    if (interruptedFetch && !ingressDead_ && admitted_ && ingressObserver_)
        ingressObserver_->onFetchStreamInterrupted(id_, id, *interruptedFetch);
    if (admitted_ && notifyClose && !notifyClose())
        rejectIngress();
    return admitted_;
}

bool MConnection::ingressViolation(StreamId id, bool before, const char* reason, uint16_t code)
{
    ingressDead_ = true;
    ingressObserver_->onProtocolViolation(id_, id, before, reason, code);
    return admitted_;
}

void MConnection::bindInboundAlias(uint64_t alias, uint64_t publication)
{
    inboundAliases_.insert_or_assign(alias, publication);
    const std::vector<StreamId> waiting(waitingSubgroups_.begin(), waitingSubgroups_.end());
    for (const StreamId stream : waiting) {
        if (!waitingSubgroups_.count(stream))
            continue;
        auto& media = incomingMedia_.at(stream);
        if (media.parser->subgroupHeader_.trackAlias.value != alias)
            continue;
        if (std::chrono::steady_clock::now() >= media.aliasDeadline) {
            discardWaitingSubgroup(stream);
        }
        else {
            waitingSubgroups_.erase(stream);
            media.aliasDeadline = {};
            if (!ingressData(stream, nullptr, 0, false, media.beforeSetup))
                rejectIngress();
            if (media.deferredClose)
                ingressStreamClose(stream, std::move(*media.deferredClose));
        }
        if (!admitted_) {
            close();
            return;
        }
    }
}

void MConnection::unbindInboundAlias(uint64_t alias, uint64_t publication)
{
    if (auto it = inboundAliases_.find(alias); it != inboundAliases_.end() && it->second == publication)
        inboundAliases_.erase(it);
}

bool MConnection::canStartSubgroup(const SubgroupHeader& subgroup) const
{
    return inboundAliases_.count(subgroup.trackAlias.value) != 0;
}

bool MConnection::ownsInboundSubgroup(const SubgroupHeader& header) const
{
    const auto& stream = incomingMedia_.at(activeMediaStream_);
    const auto binding = inboundAliases_.find(header.trackAlias.value);
    return binding != inboundAliases_.end() && stream.publication == binding->second;
}

void MConnection::expireWaitingSubgroups(std::chrono::steady_clock::time_point now)
{
    const std::vector<StreamId> waiting(waitingSubgroups_.begin(), waitingSubgroups_.end());
    for (const StreamId stream : waiting) {
        if (waitingSubgroups_.count(stream) && now >= incomingMedia_.at(stream).aliasDeadline)
            discardWaitingSubgroup(stream);
    }
}

void MConnection::discardWaitingSubgroup(StreamId id)
{
    waitingSubgroups_.erase(id);
    auto& media = incomingMedia_.at(id);
    media.parser.reset();
    if (media.deferredClose) {
        ingressStreamClose(id, std::move(*media.deferredClose));
    }
    else {
        closeStream(id);
    }
}

bool MConnection::dispatchSignal(StreamId stream, MoqSignalInfo&& info, bool before)
{
    signalWireBytes_ = info.length;
    switch (info.type) {
        case MoqMsgType::CLIENT_SETUP:
            ingressObserver_->onClientSetup(id_, stream, std::get<ClientSetup>(info.content), before);
            break;
        case MoqMsgType::SERVER_SETUP:
            ingressObserver_->onServerSetup(id_, stream, std::get<ServerSetup>(info.content), before);
            break;
        case MoqMsgType::PUBLISH_NAMESPACE:
            ingressObserver_->onPublishNamespace(id_, stream, std::get<PublishNamespace>(info.content), before);
            break;
        case MoqMsgType::PUBLISH_NAMESPACE_DONE:
            ingressObserver_->onPublishNamespaceDone(id_, stream, std::get<PublishNamespaceDone>(info.content), before);
            break;
        case MoqMsgType::PUBLISH: {
            auto message = std::get<Publish>(std::move(info.content));
            message.tiid = MoqUtil::hash6(message.fullTrackName.describe()) + MoqUtil::random6();
            ingressObserver_->onPublish(id_, stream, message, before);
            break;
        }
        case MoqMsgType::PUBLISH_OK:
            ingressObserver_->onPublishOk(id_, stream, std::get<PublishOk>(info.content), before);
            break;
        case MoqMsgType::PUBLISH_DONE:
            ingressObserver_->onPublishDone(id_, stream, std::get<PublishDone>(info.content), before);
            break;
        case MoqMsgType::SUBSCRIBE: {
            auto message = std::get<Subscribe>(std::move(info.content));
            message.tiid = MoqUtil::hash6(message.fullTrackName.describe());
            message.subiid = MoqUtil::random6();
            ingressObserver_->onSubscribe(id_, stream, message, before);
            break;
        }
        case MoqMsgType::SUBSCRIBE_UPDATE:
            ingressObserver_->onSubscribeUpdate(id_, stream, std::get<SubscribeUpdate>(info.content), before);
            break;
        case MoqMsgType::SUBSCRIBE_NAMESPACE:
            ingressObserver_->onSubscribeNamespace(id_, stream, std::get<SubscribeNamespace>(info.content), before);
            break;
        case MoqMsgType::SUBSCRIBE_OK:
            ingressObserver_->onSubscribeOk(id_, stream, std::get<SubscribeOk>(info.content), before);
            break;
        case MoqMsgType::FETCH:
            ingressObserver_->onFetch(id_, stream, std::get<Fetch>(info.content), before);
            break;
        case MoqMsgType::FETCH_OK:
            ingressObserver_->onFetchOk(id_, stream, std::get<FetchOk>(info.content), before);
            break;
        case MoqMsgType::FETCH_CANCEL:
            ingressObserver_->onFetchCancel(id_, stream, std::get<FetchCancel>(info.content), before);
            break;
        case MoqMsgType::SUBSCRIBE_NAMESPACE_OK:
            ingressObserver_->onSubscribeNamespaceOk(id_, stream, std::get<SubscribeNamespaceOk>(info.content), before);
            break;
        case MoqMsgType::UNSUBSCRIBE:
            ingressObserver_->onUnSubscribe(id_, stream, std::get<UnSubscribe>(info.content), before);
            break;
        case MoqMsgType::UNSUBSCRIBE_NAMESPACE:
            ingressObserver_->onUnSubscribeNamespace(id_, stream, std::get<UnSubscribeNamespace>(info.content), before);
            break;
        case MoqMsgType::GOAWAY:
            ingressObserver_->onGoAway(id_, stream, std::get<GoAway>(info.content), before);
            break;
        case MoqMsgType::MAX_REQUEST_ID:
            ingressObserver_->onMaxRequestId(id_, stream, std::get<MaxRequestId>(info.content), before);
            break;
        case MoqMsgType::REQUESTS_BLOCKED:
            ingressObserver_->onRequestsBlocked(id_, stream, std::get<RequestsBlocked>(info.content), before);
            break;
        case MoqMsgType::SUBSCRIBE_ERROR:
        case MoqMsgType::PUBLISH_ERROR:
        case MoqMsgType::SUBSCRIBE_NAMESPACE_ERROR:
        case MoqMsgType::FETCH_ERROR:
            ingressObserver_->onRequestError(id_, stream, std::get<RequestError>(info.content), before, info.type);
            break;
        default:
            break;
    }
    return admitted_;
}

bool MConnection::ingressNative(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before)
{
    if (incomingMedia_.count(id))
        return ingressMedia(id, bytes, size, fin, false);
    if (!native_)
        return ingressViolation(id, before, "unexpected_stream", 1000);
    auto& state = *native_;
    auto& control = state.control;
    using Result = moq::MessageDecoder::Result;
    auto deliver = [&](moq::Message&& message, size_t wireSize) {
        ingressObserver_->onMoqMessage(id_, id, message, wireSize);
        return admitted_ && !ingressDead_;
    };
    if (auto it = state.requests.find(id); it != state.requests.end()) {
        // QUIC can deliver a request ahead of SETUP. Reset only that stream.
        if (!control.setupReceived) {
            closeStream(id);
            return admitted_;
        }
        auto& request = it->second;
        auto result = request.decoder.process(bytes, size, fin, [&](moq::Message&& message, size_t wireSize) {
            if (!request.accept(message)) {
                ingressViolation(id, false, "invalid_request_message", 1000);
                return false;
            }
            return deliver(std::move(message), wireSize);
        });
        if (result == Result::ProtocolViolation)
            return ingressViolation(id, false, "invalid_request_frame", 1000);
        // FIN ends only the peer's direction. Keep the send side available for the response.
        if (fin && !request.request && result != Result::Stopped)
            closeStream(id);
        return admitted_;
    }

    auto onControl = [&](moq::Message&& message, size_t wireSize) {
        if (!control.accept(message)) {
            ingressViolation(id, before, "invalid_control_message", 1000);
            return false;
        }
        return deliver(std::move(message), wireSize);
    };
    if (state.controlId != id) {
        auto it = state.unidirectional.find(id);
        if (it == state.unidirectional.end())
            return ingressViolation(id, before, "unexpected_stream", 1000);
        auto& prefix = it->second;
        if (!prefix.consume(bytes, size))
            return !fin || ingressViolation(id, before, "missing_stream_type", 1000);
        const auto type = *prefix.type;
        constexpr uint64_t paddingType = 0x132b3e28;
        if (type == paddingType)
            return !size || std::all_of(bytes, bytes + size, [](uint8_t byte) { return byte == 0; }) ||
                   ingressViolation(id, before, "invalid_padding", 1000);
        if (type != static_cast<uint64_t>(moq::Type::SETUP)) {
            state.unidirectional.erase(it);
            const bool fetch = type == static_cast<uint64_t>(StreamType::FETCH_HEADER);
            if (!fetch && !MoqUtil::isValidSubgroupType(kNativeMoqVersion, type))
                return ingressViolation(id, before, "unknown_stream_type", 1000);
            // FETCH, properties and FIRST_OBJECT require the corresponding request handlers.
            constexpr uint64_t firstObject = 0x40;
            if (!control.setupReceived || fetch || (type & (firstObject | SG_HAS_EXTENSIONS))) {
                closeStream(id);
                return admitted_;
            }
            auto parser = std::make_unique<MoqMediaStream>(id, static_cast<MediaCallback*>(this),
                                                           "[conn " + std::to_string(id_) + " stream " + std::to_string(id) + "]");
            parser->startSubgroup(type);
            incomingMedia_.emplace(id, InboundStream{std::move(parser), std::nullopt});
            return ingressMedia(id, bytes, size, fin, false);
        }
        if (state.controlId)
            return ingressViolation(id, before, "duplicate_control_stream", 1000);
        state.controlId = id;
        // SETUP has no separate stream header. Replay the exact vi64 prefix once.
        control.decoder.process(prefix.bytes.data(), prefix.size, false, onControl);
        state.unidirectional.erase(it);
    }
    if (fin)
        return ingressViolation(id, before, "control_stream_closed", 1000);
    auto result = control.decoder.process(bytes, size, false, onControl);
    return result == Result::ProtocolViolation ? ingressViolation(id, before, "invalid_control_frame", 1000) : admitted_;
}

bool MConnection::ingressData(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before)
{
    if (!admitted_ || !ingressObserver_)
        return false;
    if (ingressDead_ || isClosed())
        return true;
    if (transType() == QuicConnTypeQuicRaw)
        return ingressNative(id, bytes, size, fin, before);
    const bool webSocket = transType() == QuicConnTypeWebSocket;
    if (!signalStreamId_ && !webSocket && getStreamType(id) == MCBidiStream && getStreamCreateDir(id) == CreateDir::Positive)
        setSignalStream(id);
    if (webSocket && before && (signalStreamId_ != id || webSocketSetupReceived_))
        return ingressViolation(id, before, "websocket_before_setup", 4001);
    if (signalStreamId_ == id) {
        const auto result = controlStream_->process(bytes, size, [&](MoqSignalInfo&& info, bool pending) {
            if (webSocket && ((before && (info.type != MoqMsgType::CLIENT_SETUP || pending)) || (!before && info.type == MoqMsgType::CLIENT_SETUP) ||
                              info.type == MoqMsgType::SERVER_SETUP)) {
                ingressViolation(id, before, "websocket_before_setup", 4001);
                return false;
            }
            if (!dispatchSignal(id, std::move(info), before)) {
                return false;
            }
            if (webSocket && before) {
                webSocketSetupReceived_ = true;
            }
            return true;
        });
        if (result == MoqControlStream::ProcessResult::Stopped)
            return admitted_;
        if (result == MoqControlStream::ProcessResult::ProtocolViolation)
            return ingressViolation(id, before, "protocol_violation", 1000);
        if (webSocket && fin)
            return ingressViolation(id, before, "signal_stream_closed", 1000);
        return true;
    }
    if (!incomingMedia_.count(id)) {
        ingressObserver_->onStreamData(id_, id, bytes, size, fin, before);
        return admitted_;
    }
    return ingressMedia(id, bytes, size, fin, before);
}

bool MConnection::ingressMedia(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before)
{
    auto& media = incomingMedia_.at(id);
    if (!media.parser)
        return admitted_;
    const auto now = std::chrono::steady_clock::now();
    if (waitingSubgroups_.count(id) && (now >= media.aliasDeadline || size > MEDIA_BUFFER_NAX_LEN - (media.parser->wpos_ - media.parser->rpos_))) {
        discardWaitingSubgroup(id);
        return admitted_;
    }
    media.lastActive = now;
    activeMediaStream_ = id;
    beforeSetup_ = before;
    const auto code = media.parser->process(bytes, size, fin);
    if (media.parser->parseState_ == MoqMediaStream::ParseState::WAIT_ALIAS && !waitingSubgroups_.count(id)) {
        if (waitingSubgroups_.size() == kMaxWaitingSubgroups)
            expireWaitingSubgroups(now);
        if (!admitted_ || isClosed())
            return admitted_;
        if (waitingSubgroups_.size() == kMaxWaitingSubgroups) {
            discardWaitingSubgroup(id);
            return admitted_;
        }
        media.aliasDeadline = now + kAliasWait;
        media.beforeSetup = before;
        waitingSubgroups_.insert(id);
    }
    return admitted_ && ((code != ErrorCode::PROTOCOL_VIOLATION && code != ErrorCode::INTERNAL_ERROR) ||
                         ingressViolation(id, before, code == ErrorCode::INTERNAL_ERROR ? "internal_error" : "protocol_violation", 1000));
}

bool MConnection::ingressDatagram(const uint8_t* bytes, size_t size, bool before)
{
    if (!admitted_ || !ingressObserver_)
        return false;
    if (ingressDead_ || isClosed())
        return true;
    if (transType() == QuicConnTypeQuicRaw)
        return true;  // No draft-22 datagram subscriptions yet.
    if (before && transType() == QuicConnTypeWebSocket)
        return ingressViolation(0, before, "websocket_before_setup", 4001);
    if (!size)
        return true;
    uint64_t type = 0;
    const int prefix = QuicUtil::readVint(bytes, bytes + size, &type);
    if (!prefix)
        return true;
    MoqMsgParser parser;
    parser.setVersion(kRelayMoqVersion);
    DatagramObjectHeader header{};
    ErrorCode code = ErrorCode::NO_ERROR;
    const int n = parser.parseDatagramObjectHeader(bytes + prefix, size - prefix, static_cast<DatagramType>(type), header, code);
    if (n <= 0)
        return true;
    const auto binding = inboundAliases_.find(header.trackAlias.value);
    // A queued PUBLISH can bind the alias before this event reaches the application.
    const auto publication = binding == inboundAliases_.end() ? std::nullopt : std::optional{binding->second};
    const auto offset = prefix + n;
    ingressObserver_->onObjectDatagram(id_, header, bytes + offset, size - offset, publication, before);
    return admitted_;
}

void MConnection::onSubgroupBegin(const SubgroupHeader& subgroup, const SubgroupOptions& options)
{
    auto binding = inboundAliases_.find(subgroup.trackAlias.value);
    if (binding == inboundAliases_.end())
        return;
    const auto publication = binding->second;
    incomingMedia_.at(activeMediaStream_).publication = publication;
    if (admitted_)
        ingressObserver_->onSubgroupBegin(id_, activeMediaStream_, subgroup, options, publication, beforeSetup_);
}

void MConnection::onObjectHeader(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    if (!ownsInboundSubgroup(subgroup))
        return;
    if (admitted_)
        ingressObserver_->onObjectHeader(id_, activeMediaStream_, subgroup, object, beforeSetup_);
}

void MConnection::onObjectStatus(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    if (!ownsInboundSubgroup(subgroup))
        return;
    if (admitted_)
        ingressObserver_->onObjectStatus(id_, activeMediaStream_, subgroup, object, beforeSetup_);
}

void MConnection::onObjectPayload(const SubgroupHeader& subgroup,
                                  const SubgroupObjectHeader& object,
                                  const uint8_t* data,
                                  size_t size,
                                  bool complete,
                                  bool fin)
{
    if (!ownsInboundSubgroup(subgroup))
        return;
    if (admitted_)
        ingressObserver_->onObjectPayload(id_, activeMediaStream_, subgroup, object, data, size, complete, fin, beforeSetup_);
}

void MConnection::onEndOfStream(const SubgroupHeader& subgroup)
{
    if (!ownsInboundSubgroup(subgroup))
        return;
    if (admitted_)
        ingressObserver_->onEndOfStream(id_, activeMediaStream_, subgroup, beforeSetup_);
}

void MConnection::onFetchStreamBegin(uint64_t request, uint64_t streamId)
{
    if (admitted_)
        ingressObserver_->onFetchStreamBegin(id_, streamId, request, beforeSetup_);
}

void MConnection::onFetchObjectHeader(uint64_t request, uint64_t streamId, const FetchObjectHeader& object)
{
    if (admitted_)
        ingressObserver_->onFetchObjectHeader(id_, streamId, request, object, beforeSetup_);
}

void MConnection::onFetchObjectStatus(uint64_t request, uint64_t streamId, const FetchObjectHeader& object)
{
    if (admitted_)
        ingressObserver_->onFetchObjectStatus(id_, streamId, request, object, beforeSetup_);
}

void MConnection::onFetchObjectPayload(uint64_t request,
                                       uint64_t streamId,
                                       const FetchObjectHeader& object,
                                       const uint8_t* data,
                                       size_t size,
                                       bool complete,
                                       bool fin)
{
    if (admitted_)
        ingressObserver_->onFetchObjectPayload(id_, streamId, request, object, data, size, complete, fin, beforeSetup_);
}

void MConnection::onFetchStreamEnd(uint64_t request, uint64_t streamId)
{
    if (admitted_)
        ingressObserver_->onFetchStreamEnd(id_, streamId, request, beforeSetup_);
}
