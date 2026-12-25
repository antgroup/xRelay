// SPDX-License-Identifier: MIT
#include "transport/Connection.h"
#include "protocol/MoqCodec.h"
#include "protocol/MoqStream.h"
#include "transport/TransportLog.h"
#include "transport/reactor/QueueTask.h"
#include "transport/reactor/Reactor.h"
#include "xquic/xquic.h"
#include <algorithm>
#include <array>
#include <cerrno>
#include <utility>

struct Connection::NativeIngress
{
    explicit NativeIngress(moq::Codec codec) : control(codec) {}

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
    // Draft-22 section 6.3: request streams can arrive ahead of the control stream.
    // Keep first-arrival order and share one message's byte budget across the connection.
    struct EarlyRequest
    {
        StreamId id;
        std::vector<uint8_t> bytes;
        bool fin = false;
    };
    std::vector<EarlyRequest> earlyRequests;
    size_t earlyBytes = 0;
    std::chrono::steady_clock::time_point earlyDeadline{};

    void discardEarlyRequest(StreamId id)
    {
        auto it = std::find_if(earlyRequests.begin(), earlyRequests.end(), [id](const auto& request) { return request.id == id; });
        if (it != earlyRequests.end()) {
            earlyBytes -= it->bytes.size();
            earlyRequests.erase(it);
        }
    }

    bool bufferRequest(StreamId id, const uint8_t* data, size_t size, bool fin, size_t limit)
    {
        if (size > limit - earlyBytes) {
            discardEarlyRequest(id);
            return false;
        }
        if (earlyRequests.empty())
            earlyDeadline = std::chrono::steady_clock::now() + kRecvStreamIdleTimeout;
        auto it = std::find_if(earlyRequests.begin(), earlyRequests.end(), [id](const auto& request) { return request.id == id; });
        if (it == earlyRequests.end())
            it = earlyRequests.insert(it, EarlyRequest{id, {}});
        if (size)
            it->bytes.insert(it->bytes.end(), data, data + size);
        it->fin = fin;
        earlyBytes += size;
        return true;
    }

    std::unordered_map<StreamId, Prefix> unidirectional;
    std::unordered_map<StreamId, MoqRequestStream> requests;
    std::optional<StreamId> controlId;
    MoqControlStream control;
};

namespace {
constexpr size_t kRelayHeaderBufferSize = 4 * 1024;

SubgroupKey subgroupKey(const SubgroupHeader& header)
{
    return {header.trackAlias.value, header.groupId, header.subgroupId};
}

}  // namespace

Connection::Connection(uint64_t connId, moq::Version version) : id_(connId), codec_(version) {}

Connection::~Connection()
{
    // Connection destruction is deferred until all engine close callbacks have returned.
    // Any remaining entry is an unactivated shell or a stream omitted by shutdown callbacks.
    for (auto& entry : streams_)
        delete entry.second;
}

StreamId Connection::openStream(const MCStreamType stype)
{
    const auto streamId = allocateStreamId();
    return openStreamWithId(streamId, stype) ? streamId : 0;
}

bool Connection::openStreamWithId(StreamId streamId, MCStreamType type, std::optional<moq::Type> requestType)
{
    auto* stream = doCreateStreamShell(type);
    if (!stream) {
        return false;
    }
    stream->setStreamId(streamId);
    stream->requestType_ = requestType;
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
        auto* s = findStream(streamId);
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
            closeStreamOnReactor(streamId);
            return false;
        }

        TransportConnectionObserver* obs = getObserver();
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

void Connection::closeStream(StreamId streamId, uint64_t reason)
{
    // Post to the Reactor thread when called from another thread.
    if (reactor_ && !reactor_->isOnReactorThread()) {
        runInReactor([this, streamId, reason]() { closeStreamOnReactor(streamId, reason); });
        return;
    }
    closeStreamOnReactor(streamId, reason);
}

void Connection::registerStream(Stream* stream)
{
    if (stream) {
        std::lock_guard<std::mutex> lk(streamMtx_);
        streams_[stream->getStreamId()] = stream;
    }
}

void Connection::unregisterStream(Stream* stream)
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
            if (it != fetchSendStreams_.end() && it->second.id == stream->getStreamId())
                fetchSendStreams_.erase(it);
        }
        streams_.erase(stream->getStreamId());
    }
}

void Connection::markAllStreamsClosedFromCallback()
{
    std::lock_guard<std::mutex> lock(streamMtx_);
    for (auto& entry : streams_)
        entry.second->markClosedFromCallback();
}

void Connection::setStreamObserver(StreamId streamId, QuicStreamObserver* observer)
{
    // Post to the Reactor thread when called from another thread.
    if (reactor_ && !reactor_->isOnReactorThread()) {
        runInReactor([this, streamId, observer]() { setObserverOnReactor(streamId, observer); });
        return;
    }
    setObserverOnReactor(streamId, observer);
}

MCStreamType Connection::getStreamType(StreamId streamId)
{
    std::lock_guard<std::mutex> lk(streamMtx_);
    auto it = streams_.find(streamId);
    if (it == streams_.end()) {
        return MCInvlidValue;
    }
    return it->second->getStreamType();
}

CreateDir Connection::getStreamCreateDir(StreamId streamId)
{
    std::lock_guard<std::mutex> lk(streamMtx_);
    auto it = streams_.find(streamId);
    if (it == streams_.end()) {
        return CreateDir::Invalid;
    }
    return it->second->getCreateDirection();
}

Stream* Connection::findStream(StreamId streamId)
{
    std::lock_guard<std::mutex> lk(streamMtx_);
    auto it = streams_.find(streamId);
    if (it != streams_.end()) {
        return it->second;
    }
    return nullptr;
}

bool Connection::ingressStreamCreate(StreamId id, MCStreamType type, CreateDir direction, size_t streamLimit)
{
    if (ingressDead_)
        return true;
    if (direction == CreateDir::Positive && type == MCUniStream)
        return true;
    if (!ingress_)
        ingress_ = std::make_unique<NativeIngress>(codec_);
    if (ingress_->unidirectional.size() + ingress_->requests.size() + incomingMedia_.size() >= streamLimit)
        return false;
    if (type == MCBidiStream) {
        std::optional<moq::Type> requestType;
        if (direction == CreateDir::Positive) {
            const auto* stream = findStream(id);
            if (!stream || !stream->requestType_)
                return false;
            requestType = stream->requestType_;
        }
        ingress_->requests.try_emplace(id, codec_, requestType);
    }
    else
        ingress_->unidirectional.try_emplace(id);
    return true;
}

bool Connection::ingressStreamClose(StreamId id, std::function<bool()> notifyClose)
{
    if (ingress_) {
        ingress_->unidirectional.erase(id);
        ingress_->requests.erase(id);
        if (!ingress_->earlyRequests.empty())
            ingress_->discardEarlyRequest(id);
        if (ingress_->controlId == id && !ingressDead_ && !isClosed())
            ingressViolation(id, !ingress_->control.setupReceived, "control_stream_closed", 1000);
    }
    std::optional<uint64_t> interruptedFetch;
    if (auto it = incomingMedia_.find(id); it != incomingMedia_.end()) {
        auto& media = it->second;
        const auto* parser = media.parser.get();
        if (parser && parser->parseState_ == MoqMediaStream::ParseState::WAIT_ALIAS && parser->finReceived_ &&
            std::chrono::steady_clock::now() < media.aliasDeadline && !ingressDead_ && ingressAccepted_) {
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
    if (interruptedFetch && !ingressDead_ && ingressAccepted_ && ingressObserver_)
        ingressObserver_->onFetchStreamInterrupted(id, *interruptedFetch);
    if (ingressAccepted_ && notifyClose && !notifyClose())
        rejectIngress();
    return ingressAccepted_;
}

void Connection::scanIdleStreams(std::chrono::steady_clock::time_point now)
{
    if (ingressDead_ || isClosed())
        return;
    if (ingress_ && !ingress_->earlyRequests.empty() && now >= ingress_->earlyDeadline) {
        ingress_->earlyBytes = 0;
        for (const auto& request : std::exchange(ingress_->earlyRequests, {}))
            closeStream(request.id);
    }
    expireWaitingSubgroups(now);
    if (!ingressAccepted_) {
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
        TRANSPORT_LOG_WARN("[Connection][IdleStream] conn:%lu closing stream:%lu", id_, stream);
        closeStream(stream);
    }
}

void Connection::bindInboundAlias(uint64_t alias, uint64_t publicationId)
{
    inboundAliases_.insert_or_assign(alias, publicationId);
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
        if (!ingressAccepted_) {
            close();
            return;
        }
    }
}

void Connection::unbindInboundAlias(uint64_t alias, uint64_t publicationId)
{
    if (auto it = inboundAliases_.find(alias); it != inboundAliases_.end() && it->second == publicationId)
        inboundAliases_.erase(it);
}

bool Connection::ingressViolation(StreamId id, bool before, const char* reason, uint16_t code)
{
    ingressDead_ = true;
    ingressObserver_->onProtocolViolation(id_, id, before, reason, code);
    return ingressAccepted_;
}

bool Connection::ingressData(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before)
{
    if (!ingressAccepted_ || !ingressObserver_)
        return false;
    if (ingressDead_ || isClosed())
        return true;
    if (transType() == QuicConnTypeWebSocket && before && ingress_ && (ingress_->control.setupReceived || ingress_->requests.count(id)))
        return ingressViolation(id, true, "websocket_before_setup", 4001);
    return routeStreamData(id, bytes, size, fin, before);
}

bool Connection::routeStreamData(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before)
{
    if (incomingMedia_.count(id))
        return ingressMedia(id, bytes, size, fin, false);
    if (!ingress_)
        return ingressViolation(id, before, "unexpected_stream", 1000);
    auto& state = *ingress_;
    auto& control = state.control;
    const MoqMessageCallback deliver = [this, id](moq::Message&& message, size_t wireSize) {
        ingressObserver_->onMoqMessage(id, std::move(message), wireSize);
        return ingressAccepted_ && !ingressDead_;
    };
    if (auto it = state.requests.find(id); it != state.requests.end()) {
        if (!control.setupReceived) {
            if (transType() != QuicConnTypeQuicRaw || !state.bufferRequest(id, bytes, size, fin, codec_.maxMessageSize()))
                closeStream(id);
            return ingressAccepted_;
        }
        auto& request = it->second;
        // Biz v3 keeps QUIC varints. Its OPEN prefix is 0x40 0x60, which cannot
        // start a draft-22 request. Do not consume the prefix in the Biz parser.
        if (control.businessEnabled && request.canStartBiz()) {
            if (request.pendingBizPrefix) {
                if (!size && !fin)
                    return true;
                if (!size || bytes[0] != static_cast<uint8_t>(BizMsgType::OPEN))
                    return ingressViolation(id, false, "invalid_biz_open", 1000);
                const uint8_t prefix = 0x40;
                ingressObserver_->onStreamData(id_, id, &prefix, 1, false, false);
                request.business = true;
            }
            else if (size && bytes[0] == 0x40) {
                if (size == 1 && !fin) {
                    request.pendingBizPrefix = true;
                    return true;
                }
                request.business = size > 1 && bytes[1] == static_cast<uint8_t>(BizMsgType::OPEN);
            }
        }
        if (request.business) {
            ingressObserver_->onStreamData(id_, id, bytes, size, fin, false);
            return ingressAccepted_;
        }
        using Result = MoqRequestStream::Result;
        const auto result = request.process(bytes, size, fin, deliver);
        if (result == Result::InvalidFrame)
            return ingressViolation(id, false, "invalid_request_frame", 1000);
        if (result == Result::InvalidMessage || result == Result::InvalidGoAway)
            return ingressViolation(id, false, "invalid_request_message",
                                    result == Result::InvalidGoAway && transType() != QuicConnTypeWebSocket ?
                                        static_cast<uint16_t>(ErrorCode::PROTOCOL_VIOLATION) :
                                        1000);
        if (result == Result::ResetStream)
            closeStream(id);
        return ingressAccepted_;
    }

    const bool setupOnly = transType() == QuicConnTypeWebSocket && before;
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
            if (!fetch && !moq::isValidSubgroupType(type))
                return ingressViolation(id, before, "unknown_stream_type", 1000);
            if (!control.setupReceived) {
                closeStream(id);
                return ingressAccepted_;
            }
            auto parser = std::make_unique<MoqMediaStream>(codec_, id, type, static_cast<MediaCallback*>(this),
                                                           "[conn " + std::to_string(id_) + " stream " + std::to_string(id) + "]");
            incomingMedia_.emplace(id, InboundStream{std::move(parser), std::nullopt});
            return ingressMedia(id, bytes, size, fin, false);
        }
        if (state.controlId)
            return ingressViolation(id, before, "duplicate_control_stream", 1000);
        state.controlId = id;
        // SETUP has no separate stream header. Replay the exact vi64 prefix once.
        control.process(prefix.bytes.data(), prefix.size, false, setupOnly, deliver);
        state.unidirectional.erase(it);
    }
    using Result = MoqControlStream::Result;
    const auto result = control.process(bytes, size, fin, setupOnly, deliver);
    if (result == Result::Closed)
        return ingressViolation(id, before, "control_stream_closed", 1000);
    if (result == Result::DataAfterSetup)
        return ingressViolation(id, true, "websocket_before_setup", 4001);
    if (result == Result::InvalidMessage)
        return ingressViolation(id, before, "invalid_control_message", 1000);
    if (result == Result::InvalidFrame)
        return ingressViolation(id, before, "invalid_control_frame", 1000);
    if (control.setupReceived && !state.earlyRequests.empty() && ingressAccepted_ && !ingressDead_) {
        // SETUP has already been queued to the same observer. Replay through the normal request decoder.
        state.earlyBytes = 0;
        for (const auto& request : std::exchange(state.earlyRequests, {})) {
            if (ingressDead_ || !ingressAccepted_ || isClosed())
                break;
            if (state.requests.count(request.id))
                routeStreamData(request.id, request.bytes.data(), request.bytes.size(), request.fin, before);
        }
    }
    return ingressAccepted_;
}

bool Connection::ingressMedia(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before)
{
    auto& media = incomingMedia_.at(id);
    if (!media.parser)
        return ingressAccepted_;
    const auto now = std::chrono::steady_clock::now();
    if (waitingSubgroups_.count(id) && now >= media.aliasDeadline) {
        discardWaitingSubgroup(id);
        return ingressAccepted_;
    }
    media.lastActive = now;
    activeMedia_ = {id, before};
    const auto code = media.parser->process(bytes, size, fin);
    if (media.parser->parseState_ == MoqMediaStream::ParseState::WAIT_ALIAS && code == ErrorCode::INTERNAL_ERROR) {
        discardWaitingSubgroup(id);
        return ingressAccepted_;
    }
    if (media.parser->parseState_ == MoqMediaStream::ParseState::WAIT_ALIAS && !waitingSubgroups_.count(id)) {
        if (waitingSubgroups_.size() == kMaxWaitingSubgroups)
            expireWaitingSubgroups(now);
        if (!ingressAccepted_ || isClosed())
            return ingressAccepted_;
        if (waitingSubgroups_.size() == kMaxWaitingSubgroups) {
            discardWaitingSubgroup(id);
            return ingressAccepted_;
        }
        media.aliasDeadline = now + kAliasWait;
        media.beforeSetup = before;
        waitingSubgroups_.insert(id);
    }
    return ingressAccepted_ && ((code != ErrorCode::PROTOCOL_VIOLATION && code != ErrorCode::INTERNAL_ERROR) ||
                                ingressViolation(id, before, code == ErrorCode::INTERNAL_ERROR ? "internal_error" : "protocol_violation", 1000));
}

bool Connection::ingressDatagram(const uint8_t* bytes, size_t size, bool before)
{
    if (!ingressAccepted_ || !ingressObserver_)
        return false;
    if (ingressDead_ || isClosed())
        return true;
    if (before && transType() == QuicConnTypeWebSocket)
        return ingressViolation(0, before, "websocket_before_setup", 4001);
    DatagramObjectHeader header{};
    if (!ingress_ || !ingress_->control.setupReceived)
        return true;
    uint64_t type;
    if (moq::readVi64(bytes, size, type) && type == 0x132b3e29)
        return true;  // Padding datagrams never carry an alias or object.
    const auto offset = codec_.decodeDatagram(bytes, size, header);
    if (!offset)
        return ingressViolation(0, before, "invalid_object_datagram", 1000);
    const auto binding = inboundAliases_.find(header.trackAlias.value);
    // A queued PUBLISH can bind the alias before this event reaches the application.
    const auto publicationId = binding == inboundAliases_.end() ? std::nullopt : std::optional{binding->second};
    header.receivedAt = moq::Clock::now();
    ingressObserver_->onObjectDatagram(header, bytes + offset, size - offset, publicationId, before);
    return ingressAccepted_;
}

bool Connection::canStartSubgroup(const SubgroupHeader& subgroup) const
{
    return inboundAliases_.count(subgroup.trackAlias.value) != 0;
}

bool Connection::ownsInboundSubgroup(const SubgroupHeader& header) const
{
    const auto& stream = incomingMedia_.at(activeMedia_.id);
    const auto binding = inboundAliases_.find(header.trackAlias.value);
    return binding != inboundAliases_.end() && stream.publicationId == binding->second;
}

void Connection::expireWaitingSubgroups(std::chrono::steady_clock::time_point now)
{
    const std::vector<StreamId> waiting(waitingSubgroups_.begin(), waitingSubgroups_.end());
    for (const StreamId stream : waiting) {
        if (waitingSubgroups_.count(stream) && now >= incomingMedia_.at(stream).aliasDeadline)
            discardWaitingSubgroup(stream);
    }
}

void Connection::discardWaitingSubgroup(StreamId id)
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

void Connection::onSubgroupBegin(const SubgroupHeader& subgroup, const SubgroupOptions& options)
{
    auto binding = inboundAliases_.find(subgroup.trackAlias.value);
    if (binding == inboundAliases_.end())
        return;
    const auto publicationId = binding->second;
    incomingMedia_.at(activeMedia_.id).publicationId = publicationId;
    if (ingressAccepted_)
        ingressObserver_->onSubgroupBegin(activeMedia_, subgroup, options, publicationId);
}

void Connection::onObjectBegin(const SubgroupHeader& subgroup,
                               const SubgroupObjectHeader& object,
                               const uint8_t* data,
                               size_t size,
                               bool complete,
                               bool fin)
{
    if (!ownsInboundSubgroup(subgroup))
        return;
    if (ingressAccepted_)
        ingressObserver_->onObjectBegin(activeMedia_, subgroup, object, copyObjectPayload(data, size), complete, fin);
}

void Connection::onObjectStatus(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    if (!ownsInboundSubgroup(subgroup))
        return;
    if (ingressAccepted_)
        ingressObserver_->onObjectStatus(activeMedia_, subgroup, object);
}

void Connection::onObjectPayload(const SubgroupHeader& subgroup,
                                 const SubgroupObjectHeader& object,
                                 const uint8_t* data,
                                 size_t size,
                                 bool complete,
                                 bool fin)
{
    if (!ownsInboundSubgroup(subgroup))
        return;
    if (ingressAccepted_)
        ingressObserver_->onObjectPayload(activeMedia_, subgroup, object, copyObjectPayload(data, size), complete, fin);
}

void Connection::onEndOfStream(const SubgroupHeader& subgroup)
{
    if (!ownsInboundSubgroup(subgroup))
        return;
    if (ingressAccepted_)
        ingressObserver_->onEndOfStream(activeMedia_, subgroup);
}

void Connection::onFetchStreamBegin(uint64_t request, uint64_t streamId)
{
    // Install the direction before processing the first object, even if FETCH_OK is still in flight.
    if (auto it = incomingMedia_.find(streamId); it != incomingMedia_.end())
        it->second.parser->fetchDecoder_.descending = descendingFetches_.erase(request) != 0;
    if (ingressAccepted_)
        ingressObserver_->onFetchStreamBegin({streamId, activeMedia_.beforeSetup}, request);
}

void Connection::onFetchObjectHeader(uint64_t request, uint64_t streamId, const FetchObjectHeader& object)
{
    if (ingressAccepted_)
        ingressObserver_->onFetchObjectHeader({streamId, activeMedia_.beforeSetup}, request, object);
}

void Connection::onFetchObjectPayload(uint64_t request,
                                      uint64_t streamId,
                                      const FetchObjectHeader& object,
                                      const uint8_t* data,
                                      size_t size,
                                      bool complete,
                                      bool fin)
{
    if (ingressAccepted_)
        ingressObserver_->onFetchObjectPayload({streamId, activeMedia_.beforeSetup}, request, object, data, size, complete, fin);
}

void Connection::onFetchStreamEnd(uint64_t request, uint64_t streamId)
{
    if (ingressAccepted_)
        ingressObserver_->onFetchStreamEnd({streamId, activeMedia_.beforeSetup}, request);
}

ssize_t Connection::sendStream(StreamId streamId, const uint8_t* data, size_t len, bool end)
{
    if (len > 0 && data == nullptr) {
        return -XQC_EPARAM;
    }
    TRANSPORT_LOG_DEBUG("[Connection][SendStream] conn:%lu streamId:%lu len:%zu fin:%d", id_, streamId, len, end);
    // Execute directly on the Reactor thread.
    if (!reactor_ || reactor_->isOnReactorThread()) {
        return sendStreamOnReactor(findStream(streamId), {data, len}, end);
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
        sendStreamOnReactor(findStream(streamId), {dataCopy.data(), dataCopy.size()}, end);
    });
    return ok ? static_cast<ssize_t>(len) : -1;
}

void Connection::expireSubgroup(const SubgroupHeader& subgroup)
{
    const auto key = subgroupKey(subgroup);
    StreamId id = 0;
    {
        std::lock_guard<std::mutex> lock(streamMtx_);
        // FIN removes the send route. The owner retains the stream until transport completion.
        for (auto& [streamId, stream] : streams_) {
            if (stream->subgroupKey_ == key) {
                id = streamId;
                break;
            }
        }
    }
    if (id)
        closeStreamOnReactor(id, static_cast<uint64_t>(ResetStreamErrorCode::DELIVERY_TIMEOUT));
}

uint64_t Connection::subscriptionStreamCount(uint64_t alias) const
{
    auto it = subscriptionStreamCounts_.find(alias);
    return it == subscriptionStreamCounts_.end() ? 0 : it->second;
}

void Connection::releaseSubgroups(uint64_t alias)
{
    auto it = subgroups_.lower_bound({alias, 0, 0});
    while (it != subgroups_.end() && std::get<0>(it->first) == alias) {
        const auto id = it->second;
        it = subgroups_.erase(it);
        if (id)
            closeStreamOnReactor(id);
    }
    subscriptionStreamCounts_.erase(alias);
}

ssize_t Connection::relaySubgroupBegin(SubgroupHeader header)
{
    const auto key = subgroupKey(header);
    if (auto existing = subgroups_.find(key); existing != subgroups_.end())
        return existing->second ? 1 : 0;

    // A late subscriber's first forwarded object can be in the middle of the subgroup.
    const auto options = moq::getSubgroupOptions(static_cast<StreamType>(header.type));
    if (options.subgroupIdFormat == SubgroupIDFormat::FirstObject) {
        header.type = static_cast<uint64_t>(
            moq::getSubgroupStreamType(SubgroupIDFormat::Present, options.hasProperties, options.hasEndOfGroup, options.priorityPresent));
    }
    uint8_t bytes[32];
    const int encoded = codec_.encodeSubgroupHeader(bytes, sizeof(bytes), header);
    if (encoded <= 0)
        return -1;
    const auto id = openStream(MCUniStream);
    auto* stream = findStream(id);
    if (!stream)
        return -ENOSPC;
    stream->subgroupKey_ = key;
    subgroups_.emplace(key, id);
    const auto sent = sendStreamOnReactor(stream, {bytes, static_cast<size_t>(encoded)}, false);
    if (sent <= 0) {
        closeStreamOnReactor(id);
        return -1;
    }
    ++subscriptionStreamCounts_[header.trackAlias.value];
    return sent;
}

ssize_t Connection::relaySubgroupObject(const SubgroupHeader& subgroup, SubgroupObjectHeader& object, bool fin, const SharedPayload& initial)
{
    const auto key = subgroupKey(subgroup);
    const auto it = subgroups_.find(key);
    if (it == subgroups_.end())
        return 0;
    const auto id = it->second;
    auto* stream = findStream(id);
    if (!stream || (stream->lastObjectId_ && object.objectId <= *stream->lastObjectId_)) {
        closeStreamOnReactor(id);
        return -1;
    }
    stream->objectDeadline_ = subgroup.deadline;
    if (stream->objectDeadline_ != moq::Clock::time_point::max() && moq::Clock::now() >= stream->objectDeadline_) {
        closeStreamOnReactor(id, static_cast<uint64_t>(ResetStreamErrorCode::DELIVERY_TIMEOUT));
        subgroups_[key] = 0;
        return 0;
    }
    object.objectIdDelta = stream->lastObjectId_ ? object.objectId - *stream->lastObjectId_ - 1 : object.objectId;
    uint8_t bytes[kRelayHeaderBufferSize];
    std::vector<uint8_t> expanded;
    int encoded = codec_.encodeObjectHeader(bytes, sizeof(bytes), subgroup, object);
    if (!encoded && !object.properties.empty()) {
        expanded.resize(MoqMediaStream::kMaxHeaderBytes + 16);
        encoded = codec_.encodeObjectHeader(expanded.data(), expanded.size(), subgroup, object);
    }
    // Keep the first fragment intact so a separate write can share it without an offset.
    const bool hasPayload = initial && !initial->empty();
    const bool combine = hasPayload && transType() == QuicConnTypeQuicRaw && expanded.empty() && encoded > 0 &&
                         initial->size() <= sizeof(bytes) - static_cast<size_t>(encoded);
    if (combine) {
        std::copy_n(initial->data(), initial->size(), bytes + encoded);
        encoded += initial->size();
    }
    const bool separate = hasPayload && !combine;
    const auto sent =
        encoded > 0 ? sendStreamOnReactor(stream, {expanded.empty() ? bytes : expanded.data(), static_cast<size_t>(encoded)}, fin && !separate) : -1;
    if (sent <= 0) {
        closeStreamOnReactor(id);
        return -1;
    }
    if (fin && !separate)
        subgroups_.erase(key);
    else if (auto* live = findStream(id))
        live->lastObjectId_ = object.objectId;
    return separate ? relayObjectPayload(subgroup, initial, fin) : sent;
}

ssize_t Connection::relayObjectBegin(const SubgroupHeader& subgroup, SubgroupObjectHeader object, const SharedPayload& payload, bool fin)
{
    const auto opened = relaySubgroupBegin(subgroup);
    if (opened <= 0)
        return opened;
    return relaySubgroupObject(subgroup, object, fin, payload);
}

ssize_t Connection::relayObjectStatus(const SubgroupHeader& subgroup, SubgroupObjectHeader object)
{
    if (!object.objectStatus || *object.objectStatus == ObjectStatus::NORMAL)
        return 0;
    const auto opened = relaySubgroupBegin(subgroup);
    if (opened <= 0)
        return opened;
    const bool fin = *object.objectStatus != ObjectStatus::OBJECT_NOT_EXIST;
    return relaySubgroupObject(subgroup, object, fin);
}

ssize_t Connection::relayObjectPayload(const SubgroupHeader& subgroup, const SharedPayload& payload, bool fin)
{
    const auto size = payload ? payload->size() : 0;
    const auto key = subgroupKey(subgroup);
    const auto it = subgroups_.find(key);
    if (it == subgroups_.end() || (!size && !fin))
        return 0;
    const auto id = it->second;
    if (!id) {
        if (fin)
            subgroups_.erase(it);
        return 0;
    }
    auto* stream = findStream(id);
    if (size && stream && stream->objectDeadline_ != moq::Clock::time_point::max() && moq::Clock::now() >= stream->objectDeadline_) {
        closeStreamOnReactor(id, static_cast<uint64_t>(ResetStreamErrorCode::DELIVERY_TIMEOUT));
        if (!fin)
            subgroups_[key] = 0;
        return 0;
    }
    const auto sent = sendStreamOnReactor(stream, StreamData(payload), fin);
    if (sent <= 0) {
        closeStreamOnReactor(id);
        return -1;
    }
    if (fin)
        subgroups_.erase(key);
    return sent;
}

ssize_t Connection::relayEndOfStream(const SubgroupHeader& subgroup)
{
    return relayObjectPayload(subgroup, {}, true);
}

ssize_t Connection::relayFetchStreamBegin(uint64_t requestId, GroupOrder order, std::optional<uint64_t> fillAlias)
{
    if (fetchSendStreams_.count(requestId))
        return 1;
    uint8_t bytes[16];
    const auto encoded = codec_.encodeFetchHeader(bytes, sizeof(bytes), requestId);
    if (!encoded)
        return -1;
    const auto id = openStream(MCUniStream);
    auto* stream = findStream(id);
    if (!stream)
        return -1;
    stream->fetchSendRequestId_ = requestId;
    fetchSendStreams_.emplace(requestId, FetchSendStream{id, order, {}});
    const auto sent = sendStreamOnReactor(stream, {bytes, static_cast<size_t>(encoded)}, false);
    if (sent <= 0) {
        closeStreamOnReactor(id);
        return -1;
    }
    if (fillAlias)
        ++subscriptionStreamCounts_[*fillAlias];
    return sent;
}

ssize_t Connection::relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& object)
{
    const auto it = fetchSendStreams_.find(requestId);
    if (it == fetchSendStreams_.end() || !it->second.id)
        return -1;
    const auto& stream = it->second;
    uint8_t bytes[kRelayHeaderBufferSize];
    std::vector<uint8_t> expanded;
    auto encoded = codec_.encodeFetchObjectHeader(bytes, sizeof(bytes), object, stream.previous, stream.order);
    if (!encoded && !object.properties.empty()) {
        expanded.resize(MoqMediaStream::kMaxHeaderBytes + 48);
        encoded = codec_.encodeFetchObjectHeader(expanded.data(), expanded.size(), object, stream.previous, stream.order);
    }
    if (!encoded)
        return -1;
    const auto sent = relayFetchObjectPayload(requestId, expanded.empty() ? bytes : expanded.data(), encoded, false);
    if (sent > 0) {
        if (auto live = fetchSendStreams_.find(requestId); live != fetchSendStreams_.end())
            live->second.previous.record(object);
    }
    return sent;
}

ssize_t Connection::relayFetchObjectPayload(uint64_t requestId, const uint8_t* data, size_t size, bool fin)
{
    const auto it = fetchSendStreams_.find(requestId);
    if (it == fetchSendStreams_.end() || !it->second.id)
        return -1;
    if (!size && !fin)
        return 1;
    const auto id = it->second.id;
    const auto sent = sendStreamOnReactor(findStream(id), {data, size}, fin);
    if (sent <= 0) {
        closeStreamOnReactor(id);
        return -1;
    }
    // The parser also emits a stream-end event. Preserve the accepted FIN
    // across a normal transport close until that event consumes it.
    if (fin)
        fetchSendStreams_.insert_or_assign(requestId, FetchSendStream{0, GroupOrder::Default, {}});
    return sent;
}

ssize_t Connection::relayFetchStreamEnd(uint64_t requestId)
{
    const auto it = fetchSendStreams_.find(requestId);
    if (it == fetchSendStreams_.end())
        return -1;
    const auto sent = it->second.id ? relayFetchObjectPayload(requestId, nullptr, 0, true) : 1;
    fetchSendStreams_.erase(requestId);
    return sent;
}

void Connection::relayFetchAbort(uint64_t requestId, uint64_t reason)
{
    const auto it = fetchSendStreams_.find(requestId);
    if (it == fetchSendStreams_.end())
        return;
    const auto id = it->second.id;
    fetchSendStreams_.erase(it);
    if (id)
        closeStreamOnReactor(id, reason);
}

ssize_t Connection::relayDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    if (header.deadline != moq::Clock::time_point::max() && moq::Clock::now() >= header.deadline)
        return 0;
    uint8_t bytes[kRelayHeaderBufferSize];
    const int encoded = codec_.encodeDatagram(bytes, sizeof(bytes), header, payload, size);
    if (encoded <= 0 || sendDatagram(bytes, static_cast<size_t>(encoded)) == static_cast<DatagramId>(-1))
        return -1;
    return encoded;
}

bool Connection::runInReactor(std::function<void()> task)
{
    if (!reactor_) {
        return false;
    }

    auto* heapTask = QueueTask::create([task = std::move(task)] {
        if (task)
            task();
    });
    if (reactor_->pushQueue(heapTask) != 0) {
        delete heapTask;
        return false;
    }
    return true;
}

// ---- Private methods executed on the Reactor thread ----

void Connection::closeStreamOnReactor(StreamId streamId, uint64_t reason)
{
    auto* stream = findStream(streamId);
    if (stream) {
        stream->resetCode_ = reason;
        unregisterStream(stream);
        doCloseStream(stream);
    }
}

ssize_t Connection::sendStreamOnReactor(Stream* stream, const StreamData& data, bool end)
{
    if (!stream)
        return -1;
    // send() can synchronously unregister the stream.
    const auto streamId = stream->getStreamId();
    const auto ret = stream->send(data, end);
    if (ret < 0) {
        // An earlier partial write cannot be rolled back. Never continue after a gap.
        closeStreamOnReactor(streamId);
    }
    return ret;
}

void Connection::setObserverOnReactor(StreamId streamId, QuicStreamObserver* observer)
{
    auto* stream = findStream(streamId);
    if (stream) {
        stream->setObserver(observer);
    }
}

bool Connection::canBufferStreamBytes(size_t bytes)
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
