// SPDX-License-Identifier: MIT
#include "MoqSession.h"
#include "CJsonObject.hpp"
#include "MoqCallback.h"
#include "MoqLogger.h"
#include "MoqMessage.h"
#include "MoqRelay.h"
#include "MoqStream.h"
#include "MoqTrack.h"
#include "MoqUtil.h"
#include "spdlog/spdlog.h"
#include "util/Util.h"
#include <algorithm>
#include <chrono>
#include <limits>
#include <type_traits>
#include <vector>

namespace {

constexpr auto kPublishResponseTimeout = std::chrono::seconds(60);
constexpr auto kSubscribeResponseTimeout = std::chrono::seconds(10);

std::optional<uint64_t> parseBidiChannelVersion(const Parameters& parameters)
{
    std::optional<uint64_t> version;
    for (const auto& parameter : parameters) {
        if (parameter.key != PARAM_KEY_BIDI_CHANNEL) {
            continue;
        }
        if (version.has_value()) {
            return std::nullopt;
        }
        version = parameter.asUint64;
    }
    return version;
}

}  // namespace

MoqSession::MoqSession(uint64_t sessionId,
                       const RelayConfig& c,
                       SessionRole localRole,
                       RequestScheduler requestScheduler,
                       RequestExecutor requestExecutor)
    : config_(c), requestId_(localRole == SessionRole::Server ? 1 : 0), requestScheduler_(std::move(requestScheduler)),
      requestExecutor_(std::move(requestExecutor)), localRole_(localRole), bizSession_(*this)
{
    sessionId_ = sessionId;
    msgWriter_ = std::make_unique<MoqMsgWriter>();

    updateLogPrefix();
    sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
}

MoqSession::~MoqSession()
{
    MOQ_LOG_INFO("{}[~MoqSession] deconstructor begin", logPreffix_);
    sObs_ = nullptr;
    channelMap_.clear();
    recvStreams_.clear();
    trackFetchMap_.clear();

    // Connections are closed by the xquic onConnectionDestroy callback or an explicit session closeConnection call.
    connectionAlive_ = false;
    MOQ_LOG_INFO("{}[~MoqSession] deconstructor end", logPreffix_);
}

void MoqSession::clearTrack()
{
    MOQ_LOG_INFO("{}[clearTrack] start", logPreffix_);
    if (sObs_) {
        sObs_->clearTrack(this);
        for (const auto& pending : requests_.takePendingIf([](const auto& context) { return std::holds_alternative<SubscribeContext>(context); })) {
            sObs_->onSubscribeError(this, std::get<SubscribeContext>(pending.context).subscribe.fullTrackName, RequestErrorCode::TRACK_NOT_EXIST);
        }
    }
    pubNodeMap_.clear();
    subNodeMap_.clear();
    fetchNodeMap_.clear();
    trackFetchMap_.clear();
    pubNamespaceMap_.clear();
    subNamespaceMap_.clear();
    MOQ_LOG_INFO("{}[clearTrack] end", logPreffix_);
}

void MoqSession::closeConnection(const std::string& reason, uint16_t closeCode)
{
    closeReasonCode_ = reason;
    status_ = SessionStatusClosed;
    bizSession_.onSessionClosing();
    MOQ_LOG_INFO("{}[closeConnection] reason={}", logPreffix_, reason);
    if (connectionAlive_) {
        qService_->closeConnection(connId_, closeCode);
        connectionAlive_ = false;
        MOQ_LOG_INFO("{}[closeConnection] close", logPreffix_);
    }
}

void MoqSession::attachConnection(QService* service, uint64_t connId, ConnectionType type)
{
    qService_ = service;
    connId_ = connId;
    connectionType_ = type;
    connectionAlive_ = true;
}

void MoqSession::detachConnection()
{
    connectionAlive_ = false;
    status_ = SessionStatusClosed;
    sendControlId_ = receiveControlId_ = 0;
    peerGoingAway_ = false;
    signalStreamId_ = 0;
    signalStreamEstablished_ = false;
    bizSession_.onDetached();
    bidiChannelVersion_ = 0;
}

void MoqSession::setSignalObserver(MoqSessionSignalObserver* obs)
{
    sObs_ = obs;
}

void MoqSession::sendSetup()
{
    sendControlId_ = qService_->openStream(connId_, MCUniStream);
    uint8_t bytes[64];
    const auto size = moq::encodeMessage(bytes, sizeof(bytes), {moq::Type::SETUP, moq::Setup{{{7, std::string("xRelay")}}}});
    if (!sendControlId_ || !size || qService_->sendStream(connId_, sendControlId_, bytes, size, false) != static_cast<ssize_t>(size))
        closeConnection("setup_send_failed");
}

void MoqSession::handleMoqMessage(StreamId stream, const moq::Message& message)
{
    if (!connectionAlive_)
        return;
    if (message.type == moq::Type::SETUP) {
        receiveControlId_ = stream;
        selectedVersion_ = kNativeMoqVersion;
        status_ = SessionStatusSetupOk;
        qService_->setSessionReady(connId_);
        if (sObs_)
            sObs_->onClientSetup(this);
        return;
    }
    if (message.type == moq::Type::GOAWAY) {
        if (stream == receiveControlId_)
            peerGoingAway_ = true;
        return;
    }
    // The initial request gets one terminal response on its own stream.
    if (message.type == moq::Type::REQUEST_UPDATE || message.type == moq::Type::PUBLISH_DONE)
        return;
    moq::RequestError error;
    error.code = peerGoingAway_ ? moq::RequestErrorCode::GOING_AWAY : moq::RequestErrorCode::NOT_SUPPORTED;
    uint8_t bytes[32];
    const auto size = moq::encodeMessage(bytes, sizeof(bytes), {moq::Type::REQUEST_ERROR, error});
    if (!size || qService_->sendStream(connId_, stream, bytes, size, true) != static_cast<ssize_t>(size))
        qService_->closeStream(connId_, stream);
}

void MoqSession::handleStreamCreate(StreamId streamId, MCStreamType streamType, CreateDir createDir, bool beforeSetup)
{
    if (!connectionAlive_ || connectionType_ == ConnectionType::Quic)
        return;
    if (connectionType_ == ConnectionType::WebSocket && (beforeSetup || !isSetupOk()) &&
        (streamType != MCBidiStream || signalStreamEstablished_ || createDir != CreateDir::Passive)) {
        closeConnection("websocket_before_setup", 4001);
        return;
    }
    MOQ_LOG_DEBUG("{}[onStreamCreate] create Stream begin:{}", logPreffix_, streamId);
    if (streamType == MCBidiStream) {
        if (streamId == signalStreamId_) {
            signalStreamEstablished_ = true;
            MOQ_LOG_DEBUG("{}[onStreamCreate] activate signal Stream:{}", logPreffix_, streamId);
            return;
        }
        if (!signalStreamEstablished_) {
            signalStreamId_ = streamId;
            signalStreamEstablished_ = true;
            MOQ_LOG_DEBUG("{}[onStreamCreate] create signal Stream:{}", logPreffix_, streamId);
            return;
        }
        if (createDir != CreateDir::Passive) {
            qService_->closeStream(connId_, streamId);
            return;
        }
        if (recvStreams_.size() + bizSession_.streamCount() >= static_cast<size_t>(config_.maxSessionResources_)) {
            closeConnection("stream_limit");
            return;
        }
        bizSession_.handleStreamCreate(streamId);
    }
    else if (streamType == MCUniStream) {
        if (createDir == CreateDir::Passive) {
            if (recvStreams_.size() + bizSession_.streamCount() >= static_cast<size_t>(config_.maxSessionResources_)) {
                closeConnection("stream_limit");
                return;
            }
            recvStreams_[streamId].id = streamId;
            MOQ_LOG_DEBUG("{}[onStreamCreate] create media Stream:{} recvStreams size:{}", logPreffix_, streamId, recvStreams_.size());
        }
        else {
            MOQ_LOG_DEBUG("{}[onStreamCreate] skip Positive UniStream:{} not adding to recvStreams", logPreffix_, streamId);
        }
    }
}

void MoqSession::handleStreamOpenFailed(StreamId streamId, MCStreamType streamType)
{
    MOQ_LOG_WARN("{}[handleStreamOpenFailed] streamId:{} type:{}", logPreffix_, streamId, static_cast<int>(streamType));
    if (connectionType_ == ConnectionType::Quic) {
        if (connectionAlive_ && streamId == sendControlId_)
            closeConnection("control_stream_open_failed");
        return;
    }
    if (!connectionAlive_ || !qService_ || streamType != MCBidiStream)
        return;
    if (streamId == signalStreamId_) {
        signalStreamId_ = 0;
        signalStreamEstablished_ = false;
        closeConnection("signal_stream_open_failed");
        return;
    }
    bizSession_.handleStreamClose(streamId);
}

void MoqSession::handleStreamClose(StreamId streamId, const StreamCloseStats& stats)
{
    if (connectionType_ == ConnectionType::Quic) {
        if (connectionAlive_ && (streamId == sendControlId_ || streamId == receiveControlId_))
            closeConnection("control_stream_closed");
        return;
    }
    // Do not rely on GetStreamType: the stream may already be absent from streams_, yielding MCInvlidValue.
    // Determine the stream type from the containers and signalStreamId_ instead.
    auto it = recvStreams_.find(streamId);
    if (it != recvStreams_.end()) {
        retireMediaStream(it->second);
        recvStreams_.erase(it);
    }
    bizSession_.handleStreamClose(streamId);
    if (signalStreamId_ == streamId) {
        signalStreamId_ = 0;
        signalStreamEstablished_ = false;
        MOQ_LOG_WARN("{}[onStreamClose] control Stream closed, terminate Session stream:{}", logPreffix_, streamId);
        closeConnection("signal_stream_closed");
    }
}

void MoqSession::handleFetchStreamInterruption(uint64_t requestId)
{
    auto fetch = fetchNodeMap_.find(requestId);
    if (!connectionAlive_ || !sObs_ || fetch == fetchNodeMap_.end())
        return;
    RequestError error;
    error.requestId = requestId;
    error.errorCode = RequestErrorCode::INTERNAL_ERROR;
    error.reasonPhrase = "Fetch response stream closed before FIN";
    if (requests_.find(requestId).has_value())
        onRequestError(error, MoqMsgType::FETCH_ERROR);
    else
        sObs_->onFetchError(this, fetch->second, error);
}

bool MoqSession::acceptInput(StreamId id, bool beforeSetup)
{
    if (!connectionAlive_)
        return false;
    if (connectionType_ == ConnectionType::WebSocket && ((beforeSetup && isSetupOk()) || ((beforeSetup || !isSetupOk()) && id != signalStreamId_))) {
        closeConnection("websocket_before_setup", 4001);
        return false;
    }
    return true;
}

bool MoqSession::acceptSignal(StreamId id, bool beforeSetup)
{
    if (!acceptInput(id, beforeSetup))
        return false;
    if (!signalStreamEstablished_ && connectionType_ != ConnectionType::WebSocket) {
        signalStreamId_ = id;
        signalStreamEstablished_ = true;
    }
    return signalStreamId_ == id;
}

void MoqSession::handleBizData(StreamId streamId, const uint8_t* data, size_t len, bool end)
{
    bizSession_.handleStreamData(streamId, data, len, end);
}

void MoqSession::handleMediaEvent(StreamId id, const std::function<void(MoqSession&)>& event)
{
    auto it = recvStreams_.find(id);
    if (it == recvStreams_.end())
        return;
    auto& stream = it->second;
    if (stream.ignored || stream.finished)
        return;
    if (stream.publication && !ownsInboundAlias(stream.alias, *stream.publication))
        return;
    processingMedia_ = &stream;
    event(*this);
    processingMedia_ = nullptr;
    if (stream.publication) {
        if (stream.finished)
            retireMediaStream(stream);
        else
            advancePublication(stream.alias);
    }
}

/* ==================== singal ==================== */

void MoqSession::onClientSetup(const ClientSetup& clientSetup)
{
    MOQ_LOG_INFO("{}[onClientSetup] supportedVersions size:{}", logPreffix_, clientSetup.supportedVersions.size());

    if (isSetupOk() || status_ == SessionStatusClosed) {
        closeConnection("setup_repeated");
        return;
    }
    if (clientSetup.supportedVersions.empty()) {
        MOQ_LOG_ERROR("{}[onClientSetup] supportedVersions is empty", logPreffix_);
        closeConnection("setup_versions_empty");
        return;
    }

    // 1. Negotiate the version.
    const auto& supportedVersions = clientSetup.supportedVersions;
    auto versionIt = std::find(supportedVersions.begin(), supportedVersions.end(), kRelayMoqVersion);

    if (versionIt == supportedVersions.end()) {
        ServerSetup serverSetup;
        serverSetup.selectedVersion = kRelayMoqVersion;
        sendServerSetup(serverSetup);
        closeConnection("setup_version_mismatch");
        return;
    }

    // 4. Complete setup.
    ServerSetup serverSetup;
    selectedVersion_ = kRelayMoqVersion;
    serverSetup.selectedVersion = selectedVersion_;
    const auto bidiVersion = parseBidiChannelVersion(clientSetup.params);
    bidiChannelVersion_ = bidiVersion == BIDI_CHANNEL_VERSION ? BIDI_CHANNEL_VERSION : 0;
    if (isBidiChannelEnabled()) {
        serverSetup.params.insertParam(Parameter(PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION));
    }

    msgWriter_->setVersion(selectedVersion_);
    sendServerSetup(serverSetup);
    if (!isSetupOk()) {
        return;
    }

    if (sObs_) {
        sObs_->onClientSetup(this);
    }

    MOQ_LOG_INFO("{}[onClientSetup] success, selectedVersion={} bidiChannelVersion={}", logPreffix_, selectedVersion_, bidiChannelVersion_);
}

void MoqSession::onServerSetup(const ServerSetup&)
{
    closeConnection("unexpected_server_setup");
}

void MoqSession::onMaxRequestId(const MaxRequestId& maxRequestId)
{
    if (peerMaxRequestId_.has_value() && maxRequestId.requestId <= *peerMaxRequestId_) {
        MOQ_LOG_ERROR("{}[onMaxRequestId] non-increasing request ID, previous:{} received:{}", logPreffix_, *peerMaxRequestId_,
                      maxRequestId.requestId);
        closeConnection("max_request_id_not_increasing");
        return;
    }

    peerMaxRequestId_ = maxRequestId.requestId;
    MOQ_LOG_INFO("{}[onMaxRequestId] peer maximum request ID updated to {}", logPreffix_, maxRequestId.requestId);
}

void MoqSession::onRequestsBlocked(const RequestsBlocked& requestsBlocked)
{
    MOQ_LOG_INFO("{}[onRequestsBlocked] peer blocked at maximum request ID {}", logPreffix_, requestsBlocked.maxRequestId);
}

MoqSession::RequestKey MoqSession::makeTrackRequestKey(const FullTrackName& fullTrackName)
{
    return "track:" + fullTrackName.describe();
}

MoqSession::RequestKey MoqSession::makeNamespaceRequestKey(const TrackNamespace& trackNamespace)
{
    return "namespace:" + trackNamespace.describe();
}

MoqSession::RequestKey MoqSession::makeUserTrackRequestKey(const FullTrackName& fullTrackName)
{
    return "user:" + logPreffix_ + "|ftn:" + fullTrackName.describe();
}

MoqSession::RequestKey MoqSession::makeFetchRequestKey(uint64_t requestId) const
{
    return "fetch:" + std::to_string(requestId);
}

MoqSession::RequestKey MoqSession::makeRemoteRequestKey(const RequestContext& request)
{
    if (const auto* context = std::get_if<SubscribeContext>(&request)) {
        return makeTrackRequestKey(context->subscribe.fullTrackName);
    }
    if (const auto* context = std::get_if<SubscribeNamespaceContext>(&request)) {
        return makeNamespaceRequestKey(context->subscribeNamespace.trackNamespacePrefix);
    }
    return {};
}

void MoqSession::sendServerSetup(const ServerSetup& serverSetup)
{
    ServerSetup setup = serverSetup;

    ErrorCode code = ErrorCode::NO_ERROR;
    int bufLen = 128 + setup.params.byteSize();
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    int ret = msgWriter_->writeServerSetup(buf.get(), bufLen, setup, code);
    if (ret <= 0 || !hasConnection() || signalStreamId_ == 0) {
        closeConnection("setup_send_failed");
        return;
    }
    const ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
    MOQ_LOG_INFO("{}[sendServerSetup] version:{} size:{}", logPreffix_, MoqUtil::getDraftMajorVersion(setup.selectedVersion), sendRet);
    if (sendRet <= 0) {
        closeConnection("setup_send_failed");
        return;
    }
    status_ = SessionStatusSetupOk;
    qService_->setSessionReady(connId_);
}

bool MoqSession::admitResource(std::optional<uint64_t> requestId)
{
    const size_t resources = pubNodeMap_.size() + subNodeMap_.size() + subNamespaceMap_.size() + fetchNodeMap_.size() + requests_.size();
    if (!isSetupOk())
        return false;
    if (requestId &&
        (pubNodeMap_.count(*requestId) || subNodeMap_.count(*requestId) || subNamespaceMap_.count(*requestId) || fetchNodeMap_.count(*requestId))) {
        closeConnection("duplicate_request_id");
        return false;
    }
    if (resources >= static_cast<size_t>(config_.maxSessionResources_)) {
        closeConnection("resource_limit");
        return false;
    }
    return true;
}

void MoqSession::onPublishNamespace(const PublishNamespace& publishNamespace)
{
    MOQ_LOG_INFO("{}[onPublishNamespace] ns:{}", logPreffix_, publishNamespace.trackNamespace.describe());
    if (!isSetupOk() || !sObs_) {
        return;
    }
    onPublishNamespaceRestore(publishNamespace, sObs_->onPublishNamespace(this, publishNamespace));
}

void MoqSession::onPublishNamespaceRestore(const PublishNamespace& publishNamespace, RequestErrorCode result)
{
    if (result != RequestErrorCode::NO_ERROR) {
        RequestError error;
        error.requestId = publishNamespace.requestId;
        error.errorCode = result;
        error.reasonPhrase = "publish namespace register rejected";
        sendRequestError(error, MoqMsgType::PUBLISH_NAMESPACE_ERROR);
        return;
    }
    if (!isSetupOk() || !hasConnection()) {
        return;
    }
    pubNamespaceMap_.insert_or_assign(publishNamespace.requestId, PubSubInfo{{publishNamespace.trackNamespace, ""}, false});
    PublishNamespaceOk ok;
    ok.requestId = publishNamespace.requestId;
    sendPublishNamespaceOk(ok);
}

void MoqSession::onPublishNamespaceDone(const PublishNamespaceDone& publishNamespaceDone)
{
    MOQ_LOG_INFO("{}[onPublishNamespaceDone] ns:{}", logPreffix_, publishNamespaceDone.trackNamespace.describe());
    if (!isSetupOk() || !sObs_) {
        return;
    }

    bool found = false;
    for (auto it = pubNamespaceMap_.begin(); it != pubNamespaceMap_.end();) {
        if (!(it->second.fullTrackName.trackNamespace == publishNamespaceDone.trackNamespace)) {
            ++it;
            continue;
        }

        found = true;
        const uint64_t requestId = it->first;
        sObs_->onPublishNamespaceDone(this, publishNamespaceDone.trackNamespace, requestId);
        it = pubNamespaceMap_.erase(it);
    }
    if (!found) {
        MOQ_LOG_WARN("{}[onPublishNamespaceDone] namespace was not published, ns:{}", logPreffix_,
                     publishNamespaceDone.trackNamespace.describe());
    }
}

void MoqSession::onPublish(const Publish& publish)
{
    if (!admitResource(publish.requestId))
        return;
    MOQ_LOG_INFO("{}[onPublish] ftn:{} alias:{} tiid:{}", logPreffix_, publish.fullTrackName.describe(), publish.trackAlias.value, publish.tiid);
    MOQ_LOG_DEBUG("[TRACE][ON_PUBLISH] session={} ftn:{} trackName:{} alias:{} — PUBLISH on session", logPreffix_, publish.fullTrackName.describe(),
                  publish.fullTrackName.trackName, publish.trackAlias.value);
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onPublish] status invalid", logPreffix_);
        return;
    }
    if (!sObs_) {
        return;
    }
    Publish normalizedPublish = publish;
    if (!MoqUtil::extractSeqTimestamp(normalizedPublish.params).has_value()) {
        MoqUtil::upsertSeqTimestamp(normalizedPublish.params, MoqUtil::currentTimeMillis());
    }
    MOQ_LOG_INFO("{}[onPublish] calling sObs->onPublish", logPreffix_);
    sObs_->onPublish(this, normalizedPublish);
}

void MoqSession::onPublishRestore(const Publish& publish, RequestErrorCode result, std::shared_ptr<MediaCallback> obs)
{
    MOQ_LOG_INFO("{}[onPublishRestore] ftn:{} alias:{}", logPreffix_, publish.fullTrackName.describe(), publish.trackAlias.value);
    if (result != RequestErrorCode::NO_ERROR || !obs) {
        const RequestErrorCode errorCode = result == RequestErrorCode::NO_ERROR ? RequestErrorCode::INTERNAL_ERROR : result;
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = publish.requestId;
        error.errorCode = errorCode;
        error.reasonPhrase = "publish register rejected";
        sendRequestError(error, MoqMsgType::PUBLISH_ERROR);
        return;
    }
    if (!isSetupOk() || !hasConnection())
        return;

    const auto publication = ++nextInboundPublication_;
    trackMap_[publish.trackAlias.value] = {obs, publish.tiid, publish.requestId, publication};
    qService_->bindInboundAlias(connId_, publish.trackAlias.value, publication);
    pubNodeMap_.insert_or_assign(publish.requestId, PubSubInfo{publish.fullTrackName, true});

    PublishOk publishOK;
    publishOK.requestId = publish.requestId;
    publishOK.forward = publish.forward;
    publishOK.subscriberPriority = 128;
    publishOK.groupOrder = publish.groupOrder;
    publishOK.locType = LocationType::AbsoluteRange;
    publishOK.start = kLocationMin;
    publishOK.endGroup = kLocationMax.group;

    ErrorCode code = ErrorCode::NO_ERROR;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(1024);
    int ret = msgWriter_->writePublishOk(buf.get(), 1024, publishOK, code);
    if (ret > 0 && signalStreamId_ != 0) {
        qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[onPublishRestore] send publishOK", logPreffix_);
    }
}

TrackAlias MoqSession::downstreamAlias(const FullTrackName& name, uint64_t generation)
{
    auto channel = channelMap_.find(name.describe());
    if (channel != channelMap_.end() && channel->second.generation == generation)
        return channel->second.mockAlias;
    auto pending = requests_.findByKey(makeUserTrackRequestKey(name));
    if (pending) {
        auto* publish = std::get_if<PublishContext>(&pending->context);
        if (publish && publish->generation == generation)
            return publish->publish.trackAlias;
    }
    return TrackAlias(nextTrackAlias_++);
}

bool MoqSession::bindAliasChannel(const FullTrackName& fullTrackName,
                                  const TrackAlias& sourceAlias,
                                  const TrackAlias& mockAlias,
                                  uint64_t requestId,
                                  uint64_t generation)
{
    std::string channelKey = fullTrackName.describe();
    auto channelIt = channelMap_.find(channelKey);
    if (channelIt != channelMap_.end() && channelIt->second.mockAlias != mockAlias) {
        MOQ_LOG_WARN("{}[bindAliasChannel] keep stable alias ftn:{} sourceAlias:{} oldMockAlias:{} newMockAlias:{} requestId:{}", logPreffix_,
                     channelKey, sourceAlias.value, channelIt->second.mockAlias.value, mockAlias.value, requestId);
        return false;
    }

    if (channelIt == channelMap_.end()) {
        channelIt = channelMap_.emplace(channelKey, TrackChannel{}).first;
    }
    else if (channelIt->second.requestId != requestId) {
        subNodeMap_.erase(channelIt->second.requestId);
    }
    channelIt->second.generation = generation;
    channelIt->second.requestId = requestId;
    channelIt->second.mockAlias = mockAlias;
    channelIt->second.trackName = fullTrackName.trackName;
    channelIt->second.tiid = MoqUtil::hash6(channelKey);
    MOQ_LOG_INFO("{}[bindAliasChannel] ftn:{} sourceAlias:{} mockAlias:{} trackId:{} requestId:{} channelMap size:{}", logPreffix_, channelKey,
                 sourceAlias.value, mockAlias.value, fullTrackName.trackName, requestId, channelMap_.size());
    return true;
}

bool MoqSession::scheduleRequestTimeout(uint64_t requestId, std::chrono::milliseconds timeout)
{
    if (!requestScheduler_ || !requestExecutor_) {
        return false;
    }
    std::weak_ptr<MoqSession> weakSelf = weak_from_this();
    return requestScheduler_(timeout, [weakSelf, requestId]() {
        auto self = weakSelf.lock();
        if (!self) {
            return;
        }
        self->requestExecutor_([weakSelf, requestId]() {
            if (auto reactorSelf = weakSelf.lock()) {
                reactorSelf->onRequestTimeout(requestId);
            }
        });
    });
}

void MoqSession::onRequestTimeout(uint64_t requestId)
{
    auto timedOut = requests_.take(requestId);
    if (!timedOut) {
        return;
    }
    MOQ_LOG_WARN("{}[onRequestTimeout] requestId:{} key:{}", logPreffix_, requestId, timedOut->dedupKey.value_or(""));
    if (const auto* subscribe = std::get_if<SubscribeContext>(&timedOut->context)) {
        if (sObs_)
            sObs_->onSubscribeError(this, subscribe->subscribe.fullTrackName, RequestErrorCode::TIMEOUT);
        return;
    }
    if (const auto* fetch = std::get_if<FetchRequestContext>(&timedOut->context)) {
        RequestError error;
        error.requestId = requestId;
        error.errorCode = RequestErrorCode::TIMEOUT;
        error.reasonPhrase = "upstream FETCH response timeout";
        if (sObs_ && fetch->fetch.standalone.has_value()) {
            sObs_->onFetchError(this, fetch->fetch.standalone->fullTrackName, error);
        }
        return;
    }
}

uint64_t MoqSession::sendPublish(Publish publish)
{
    if (!admitResource())
        return 0;
    RequestKey requestKey = makeUserTrackRequestKey(publish.fullTrackName);
    if (requests_.contains(requestKey)) {
        MOQ_LOG_INFO("{}[sendPublish] duplicate pending publish, skip, ftn:{}", logPreffix_, publish.fullTrackName.describe());
        return 0;
    }
    auto sourceSeqTimestampOpt = MoqUtil::extractSeqTimestamp(publish.params);
    uint64_t sourceSeqTimestamp = sourceSeqTimestampOpt.value_or(MoqUtil::currentTimeMillis());
    TrackAlias sourceAlias = publish.trackAlias;
    TrackAlias mockAlias = downstreamAlias(publish.fullTrackName, sourceSeqTimestamp);

    publish.requestId = requestId_;
    requestId_ += 2;
    publish.trackAlias = mockAlias;
    publish.groupOrder = GroupOrder::OldestFirst;
    const uint64_t requestId = publish.requestId;

    if (requests_.addPending(requestId, requestKey, PublishContext{publish, sourceAlias, sourceSeqTimestamp}) != Requests::AddResult::Added) {
        MOQ_LOG_INFO("{}[sendPublish] duplicate request, requestId:{} ftn:{}", logPreffix_, requestId, publish.fullTrackName.describe());
        return 0;
    }
    if (!scheduleRequestTimeout(requestId, kPublishResponseTimeout)) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendPublish] schedule timeout failed, requestId:{} ftn:{}", logPreffix_, requestId, publish.fullTrackName.describe());
        return 0;
    }

    ErrorCode code = ErrorCode::NO_ERROR;
    const int bufLen = 512 + publish.params.byteSize();
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    const int ret = msgWriter_->writePublish(buf.get(), bufLen, publish, code);
    if (ret <= 0 || !hasConnection() || signalStreamId_ == 0) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendPublish] local write failed, requestId:{} ftn:{}", logPreffix_, requestId, publish.fullTrackName.describe());
        return 0;
    }
    const ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
    if (sendRet <= 0) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendPublish] SendStream failed, requestId:{} ftn:{} ret:{}", logPreffix_, requestId, publish.fullTrackName.describe(),
                     sendRet);
        return 0;
    }
    MOQ_LOG_INFO("{}[sendPublish] requestId:{} ftn:{} size:{}", logPreffix_, requestId, publish.fullTrackName.describe(), sendRet);
    return requestId;
}

void MoqSession::onPublishOk(const PublishOk& publishOk)
{
    MOQ_LOG_INFO("{}[onPublishOk] requestId:{}", logPreffix_, publishOk.requestId);
    auto completed = requests_.take(publishOk.requestId);
    if (!isSetupOk()) {
        return;
    }
    auto* context = completed ? std::get_if<PublishContext>(&completed->context) : nullptr;
    if (!context) {
        MOQ_LOG_WARN("{}[onPublishOk] requestId:{} not found", logPreffix_, publishOk.requestId);
        return;
    }

    const Publish& publish = context->publish;
    // A namespace offer may be acknowledged after an explicit SUBSCRIBE for the same track.
    const bool explicitlySubscribed = std::any_of(subNodeMap_.begin(), subNodeMap_.end(), [&](const auto& entry) {
        return entry.second.passive && entry.second.fullTrackName == publish.fullTrackName;
    });
    if (explicitlySubscribed ||
        !bindAliasChannel(publish.fullTrackName, context->sourceAlias, publish.trackAlias, publishOk.requestId, context->generation)) {
        PublishDone done{};
        done.requestId = publishOk.requestId;
        done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        done.reasonPhrase = explicitlySubscribed ? "track already subscribed" : "publisher changed before subscriber bind";
        sendPublishDone(publish.fullTrackName, publish.trackAlias, done);
        return;
    }
    auto existingIt = subNodeMap_.find(publishOk.requestId);
    if (existingIt != subNodeMap_.end()) {
        MOQ_LOG_WARN("{}[onPublishOk] overwrite publish context, requestId:{} old ftn:{} new ftn:{}", logPreffix_, publishOk.requestId,
                     existingIt->second.fullTrackName.describe(), publish.fullTrackName.describe());
    }
    subNodeMap_.insert_or_assign(publishOk.requestId, PubSubInfo{publish.fullTrackName, false, LocationType::NextGroupStart, std::nullopt});
    if (sObs_) {
        sObs_->onPublishOk(this, publish, publishOk);
    }
}

void MoqSession::onPublishDone(PublishDone publishDone)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onPublishDone] status invalid", logPreffix_);
        return;
    }
    auto it = pubNodeMap_.find(publishDone.requestId);
    if (it == pubNodeMap_.end()) {
        return;
    }
    publishDone.fullTrackName = it->second.fullTrackName;
    MOQ_LOG_INFO("{}[onPublishDone] ftn:{} status:{} reason:{}", logPreffix_, it->second.fullTrackName.describe(),
                 static_cast<int>(publishDone.statusCode), publishDone.reasonPhrase);

    if (!sObs_) {
        return;
    }
    for (auto& [alias, binding] : trackMap_) {
        if (binding.requestId != publishDone.requestId)
            continue;
        if (binding.done)
            return;
        binding.done = publishDone;
        bool timerArmed = false;
        if (binding.startedStreams < publishDone.streamCount && requestScheduler_ && requestExecutor_) {
            auto weak = weak_from_this();
            timerArmed = requestScheduler_(std::chrono::seconds(2), [weak, alias, publication = binding.publication] {
                if (auto session = weak.lock())
                    session->requestExecutor_([weak, alias, publication] {
                        if (auto session = weak.lock(); session && session->ownsInboundAlias(alias, publication))
                            session->advancePublication(alias, true);
                    });
            });
        }
        advancePublication(alias, !timerArmed);
        return;
    }
    RequestErrorCode code = sObs_->onPublishDone(this, it->second.fullTrackName, publishDone);
    if (code == RequestErrorCode::NO_ERROR) {
        pubNodeMap_.erase(publishDone.requestId);
    }
}

void MoqSession::retireMediaStream(const ReceivedMedia& stream)
{
    if (!stream.publication)
        return;
    const auto alias = stream.alias;
    auto it = trackMap_.find(alias);
    if (it == trackMap_.end() || it->second.publication != *stream.publication)
        return;
    it->second.openStreams.erase(stream.id);
    advancePublication(alias);
}

void MoqSession::advancePublication(uint64_t alias, bool expire)
{
    auto it = trackMap_.find(alias);
    if (!sObs_ || it == trackMap_.end() || !it->second.done)
        return;
    auto& binding = it->second;
    auto pub = pubNodeMap_.find(binding.requestId);
    if (pub == pubNodeMap_.end())
        return;
    if (!binding.notified && !expire && binding.startedStreams < binding.done->streamCount)
        return;
    const auto done = *binding.done;
    const auto name = pub->second.fullTrackName;
    if (!binding.notified) {
        binding.notified = true;
        sObs_->onPublishDraining(this, name, done);
    }
    if (binding.openStreams.empty() && sObs_->onPublishDone(this, name, done) == RequestErrorCode::NO_ERROR)
        pubNodeMap_.erase(done.requestId);
}

void MoqSession::sendPublishDone(const FullTrackName& fullTrackName, const TrackAlias& alias, PublishDone publishDone)
{
    MOQ_LOG_INFO("{}[sendPublishDone] begin send publishDone, code:{}, ftn:{}", logPreffix_, static_cast<int>(publishDone.statusCode),
                 fullTrackName.describe());
    if (!hasConnection()) {
        MOQ_LOG_INFO("{}[sendPublishDone] conn is nullptr, skip", logPreffix_);
        return;
    }

    auto ait = channelMap_.find(fullTrackName.describe());
    publishDone.streamCount = 0;
    if (ait != channelMap_.end() && ait->second.requestId == publishDone.requestId) {
        auto count = qService_->subgroupCount(connId_, ait->second.mockAlias.value);
        if (!count) {
            closeConnection("subgroup_count_unavailable");
            return;
        }
        publishDone.streamCount = *count;
    }

    ErrorCode code = ErrorCode::NO_ERROR;
    const size_t bufLen = 40 + publishDone.reasonPhrase.size();
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    int ret = msgWriter_->writePublishDone(buf.get(), bufLen, publishDone, code);
    if (ret <= 0) {
        MOQ_LOG_ERROR("{}[sendPublishDone] WritePublishDone fail", logPreffix_);
        return;
    }
    if (signalStreamId_ != 0) {
        ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[sendPublishDone] send publishDone size:{}", logPreffix_, sendRet);
        if (sendRet > 0) {
            publishDone.fullTrackName = fullTrackName;
        }
    }
    else {
        MOQ_LOG_ERROR("{}[sendPublishDone] send publishDone fail", logPreffix_);
    }
}

void MoqSession::onSubscribe(const Subscribe& subscribe)
{
    if (!admitResource(subscribe.requestId))
        return;
    MOQ_LOG_INFO("{}[onSubscribe] ftn:{}, tiid:{}, subiid:{}", logPreffix_, subscribe.fullTrackName.describe(), subscribe.tiid, subscribe.subiid);
    MOQ_LOG_DEBUG("[TRACE][ON_SUBSCRIBE] session={} ftn:{} trackName:{} — SUBSCRIBE on session", logPreffix_, subscribe.fullTrackName.describe(),
                  subscribe.fullTrackName.trackName);
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribe] status invalid", logPreffix_);
        return;
    }
    if (sObs_) {
        Subscribe normalizedSubscribe = subscribe;
        if (!MoqUtil::extractSeqTimestamp(normalizedSubscribe.params).has_value()) {
            MoqUtil::upsertSeqTimestamp(normalizedSubscribe.params, MoqUtil::currentTimeMillis());
        }
        subNodeMap_.insert_or_assign(normalizedSubscribe.requestId,
                                     PubSubInfo{normalizedSubscribe.fullTrackName, true, normalizedSubscribe.locType, std::nullopt});
        sObs_->onSubscribe(this, normalizedSubscribe);
    }
}

void MoqSession::onSubscribeUpdate(const SubscribeUpdate& subscribeUpdate)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{}[onSubscribeUpdate] status invalid", logPreffix_);
        return;
    }
    auto subscription = subNodeMap_.find(subscribeUpdate.subscriptionRequestId);
    if (subscription == subNodeMap_.end()) {
        MOQ_LOG_WARN("{}[onSubscribeUpdate] subscriptionRequestId:{} not found", logPreffix_, subscribeUpdate.subscriptionRequestId);
        closeConnection("protocol_violation");
        return;
    }
    MOQ_LOG_INFO("{}[onSubscribeUpdate] ftn:{} requestId:{} subscriptionRequestId:{} forward:{}", logPreffix_,
                 subscription->second.fullTrackName.describe(), subscribeUpdate.requestId, subscribeUpdate.subscriptionRequestId,
                 subscribeUpdate.forward.value_or(false));
    if (sObs_) {
        sObs_->onSubscribeUpdate(this, subscription->second.fullTrackName, subscribeUpdate);
    }
}

void MoqSession::onFetch(const Fetch& fetch)
{
    if (!admitResource(fetch.requestId))
        return;
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{}[onFetch] status invalid", logPreffix_);
        return;
    }

    const auto sendFetchError = [this, requestId = fetch.requestId](FetchErrorCode code, const std::string& reason) {
        RequestError error;
        error.requestId = requestId;
        error.errorCode = static_cast<RequestErrorCode>(static_cast<uint32_t>(code));
        error.reasonPhrase = reason;
        sendRequestError(error, MoqMsgType::FETCH_ERROR);
    };

    if (!sObs_) {
        sendFetchError(FetchErrorCode::INTERNAL_ERROR, "Fetch observer is unavailable");
        return;
    }

    Fetch resolvedFetch = fetch;
    if (fetch.fetchType == FetchType::RelativeJoining || fetch.fetchType == FetchType::AbsoluteJoining) {
        if (!fetch.joining.has_value()) {
            sendFetchError(FetchErrorCode::INVALID_JOINING_REQUEST_ID, "joining Fetch parameters are missing");
            return;
        }

        const auto subscription = subNodeMap_.find(fetch.joining->joiningRequestId);
        if (subscription == subNodeMap_.end() || !subscription->second.passive) {
            sendFetchError(FetchErrorCode::INVALID_JOINING_REQUEST_ID, "joining subscription does not exist");
            return;
        }
        if (subscription->second.locType != LocationType::LargestObject) {
            closeConnection("joining Fetch requires LargestObject subscription");
            return;
        }
        if (!subscription->second.largestLocation.has_value() ||
            subscription->second.largestLocation->object == std::numeric_limits<uint64_t>::max()) {
            sendFetchError(FetchErrorCode::INVALID_RANGE, "joining subscription has no valid largest object");
            return;
        }

        const AbsoluteLocation largest = *subscription->second.largestLocation;
        FetchStandalone standalone;
        standalone.fullTrackName = subscription->second.fullTrackName;
        standalone.endLocation = AbsoluteLocation{largest.group, largest.object + 1};
        if (fetch.fetchType == FetchType::RelativeJoining) {
            if (fetch.joining->joiningStart > largest.group) {
                sendFetchError(FetchErrorCode::INVALID_RANGE, "relative joining start precedes group zero");
                return;
            }
            standalone.startLocation = AbsoluteLocation{largest.group - fetch.joining->joiningStart, 0};
        }
        else {
            standalone.startLocation = AbsoluteLocation{fetch.joining->joiningStart, 0};
        }
        if (!(standalone.startLocation < standalone.endLocation)) {
            sendFetchError(FetchErrorCode::INVALID_RANGE, "joining Fetch range is empty or reversed");
            return;
        }

        resolvedFetch.fetchType = FetchType::Standalone;
        resolvedFetch.standalone = std::move(standalone);
        resolvedFetch.joining.reset();
        MOQ_LOG_INFO("{}[onFetch] resolved joining requestId:{} joiningRequestId:{} range:{}/{}-{}/{}", logPreffix_, fetch.requestId,
                     fetch.joining->joiningRequestId, resolvedFetch.standalone->startLocation.group, resolvedFetch.standalone->startLocation.object,
                     resolvedFetch.standalone->endLocation.group, resolvedFetch.standalone->endLocation.object);
    }
    else if (fetch.fetchType != FetchType::Standalone) {
        closeConnection("unsupported Fetch type");
        return;
    }

    sObs_->onFetch(this, resolvedFetch);
}

void MoqSession::onSubscribeRestore(const Subscribe& subscribe, RequestErrorCode result)
{
    MOQ_LOG_INFO("{}[onSubscribe] ftn:{}", logPreffix_, subscribe.fullTrackName.describe());
    if (result != RequestErrorCode::NO_ERROR) {
        subNodeMap_.erase(subscribe.requestId);
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = subscribe.requestId;
        error.errorCode = result;
        error.reasonPhrase = "subscribe register rejected";
        sendRequestError(error, MoqMsgType::SUBSCRIBE_ERROR);
        return;
    }
    if (!isSetupOk() || !hasConnection())
        return;
    auto context = subNodeMap_.find(subscribe.requestId);
    if (context == subNodeMap_.end()) {
        subNodeMap_.emplace(subscribe.requestId, PubSubInfo{subscribe.fullTrackName, true, subscribe.locType, std::nullopt});
    }
    else {
        context->second.fullTrackName = subscribe.fullTrackName;
        context->second.passive = true;
        context->second.locType = subscribe.locType;
    }
}

void MoqSession::onSubscribeNamespace(const SubscribeNamespace& subscribeNamespace)
{
    if (!admitResource(subscribeNamespace.requestId))
        return;
    MOQ_LOG_INFO("{}[onSubscribeNamespace] ns:{}", logPreffix_, subscribeNamespace.trackNamespacePrefix.describe());
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeNamespace] status invalid", logPreffix_);
        return;
    }
    if (!sObs_) {
        return;
    }

    sObs_->onSubscribeNamespace(this, subscribeNamespace);
}

void MoqSession::onSubscribeNamespaceRestore(const SubscribeNamespace& subscribeNamespace, RequestErrorCode result)
{
    MOQ_LOG_INFO("{}[onSubscribeNamespace] ns:{}", logPreffix_, subscribeNamespace.trackNamespacePrefix.describe());
    if (result != RequestErrorCode::NO_ERROR) {
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = subscribeNamespace.requestId;
        error.errorCode = result;
        error.reasonPhrase = "subscribe namespace register rejected";
        sendRequestError(error, MoqMsgType::SUBSCRIBE_NAMESPACE_ERROR);
        return;
    }
    if (!isSetupOk() || !hasConnection())
        return;
    subNamespaceMap_.insert_or_assign(subscribeNamespace.requestId, PubSubInfo{{subscribeNamespace.trackNamespacePrefix, ""}, true});
    SubscribeNamespaceOk ok;
    ok.requestId = subscribeNamespace.requestId;
    sendSubscribeNamespaceOk(ok);
}

bool MoqSession::sendSubscribe(Subscribe subscribe)
{
    if (!isSetupOk() || !hasConnection() || signalStreamId_ == 0) {
        MOQ_LOG_WARN("{}[sendSubscribe] session is not writable, ftn:{}", logPreffix_, subscribe.fullTrackName.describe());
        return false;
    }
    if (!admitResource())
        return false;
    RequestKey requestKey = makeTrackRequestKey(subscribe.fullTrackName);
    if (requests_.contains(requestKey)) {
        MOQ_LOG_INFO("{}[sendSubscribe] duplicate pending subscribe, skip, ftn:{}", logPreffix_, subscribe.fullTrackName.describe());
        return true;
    }

    subscribe.requestId = requestId_;
    requestId_ += 2;
    subscribe.priority = 128;
    subscribe.groupOrder = GroupOrder::OldestFirst;
    subscribe.locType = LocationType::NextGroupStart;
    const uint64_t requestId = subscribe.requestId;

    if (requests_.addPending(requestId, requestKey, SubscribeContext{subscribe}) != Requests::AddResult::Added) {
        MOQ_LOG_INFO("{}[sendSubscribe] duplicate request, requestId:{} ftn:{}", logPreffix_, requestId, subscribe.fullTrackName.describe());
        return false;
    }
    if (!scheduleRequestTimeout(requestId, kSubscribeResponseTimeout)) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendSubscribe] schedule timeout failed, requestId:{} ftn:{}", logPreffix_, requestId, subscribe.fullTrackName.describe());
        return false;
    }

    ErrorCode code = ErrorCode::NO_ERROR;
    const int bufLen = 256;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    const int ret = msgWriter_->writeSubscribe(buf.get(), bufLen, subscribe, code);
    if (ret <= 0 || !hasConnection() || signalStreamId_ == 0) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendSubscribe] local write failed, requestId:{} ftn:{}", logPreffix_, requestId, subscribe.fullTrackName.describe());
        return false;
    }
    const ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
    if (sendRet <= 0) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendSubscribe] SendStream failed, requestId:{} ftn:{} ret:{}", logPreffix_, requestId, subscribe.fullTrackName.describe(),
                     sendRet);
        return false;
    }
    MOQ_LOG_INFO("{}[sendSubscribe] requestId:{} ftn:{} size:{}", logPreffix_, requestId, subscribe.fullTrackName.describe(), sendRet);
    return true;
}

bool MoqSession::sendSubscribeUpdate(SubscribeUpdate subscribeUpdate)
{
    if (!isSetupOk() || !hasConnection() || signalStreamId_ == 0) {
        MOQ_LOG_WARN("{}[sendSubscribeUpdate] signal stream unavailable, subscriptionRequestId:{}", logPreffix_,
                     subscribeUpdate.subscriptionRequestId);
        return false;
    }

    subscribeUpdate.requestId = requestId_;
    requestId_ += 2;
    ErrorCode code = ErrorCode::NO_ERROR;
    const size_t bufLen = 64 + subscribeUpdate.params.byteSize();
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    const int ret = msgWriter_->writeSubscribeUpdate(buf.get(), bufLen, subscribeUpdate, code);
    if (ret <= 0) {
        MOQ_LOG_WARN("{}[sendSubscribeUpdate] encode failed, requestId:{} subscriptionRequestId:{} code:{}", logPreffix_, subscribeUpdate.requestId,
                     subscribeUpdate.subscriptionRequestId, static_cast<int>(code));
        return false;
    }
    const ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
    if (sendRet <= 0) {
        MOQ_LOG_WARN("{}[sendSubscribeUpdate] SendStream failed, requestId:{} subscriptionRequestId:{} ret:{}", logPreffix_,
                     subscribeUpdate.requestId, subscribeUpdate.subscriptionRequestId, sendRet);
        closeConnection("subscribe_update_send_failed");
        return false;
    }
    MOQ_LOG_INFO("{}[sendSubscribeUpdate] requestId:{} subscriptionRequestId:{} forward:{} size:{}", logPreffix_, subscribeUpdate.requestId,
                 subscribeUpdate.subscriptionRequestId, subscribeUpdate.forward.value_or(false), sendRet);
    return true;
}

std::optional<uint64_t> MoqSession::sendFetch(Fetch fetch)
{
    if (!admitResource())
        return std::nullopt;
    if (!isSetupOk() || !hasConnection() || signalStreamId_ == 0 || fetch.fetchType != FetchType::Standalone || !fetch.standalone.has_value()) {
        return std::nullopt;
    }

    fetch.requestId = requestId_;
    requestId_ += 2;
    const uint64_t requestId = fetch.requestId;
    const FullTrackName fullTrackName = fetch.standalone->fullTrackName;
    const RequestKey requestKey = makeFetchRequestKey(requestId);
    if (requests_.addPending(requestId, requestKey, FetchRequestContext{fetch}) != Requests::AddResult::Added) {
        MOQ_LOG_WARN("{}[sendFetch] duplicate request, requestId:{} ftn:{}", logPreffix_, requestId, fullTrackName.describe());
        return std::nullopt;
    }
    if (!scheduleRequestTimeout(requestId, kSubscribeResponseTimeout)) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendFetch] schedule timeout failed, requestId:{} ftn:{}", logPreffix_, requestId, fullTrackName.describe());
        return std::nullopt;
    }

    ErrorCode code = ErrorCode::NO_ERROR;
    const int bufLen = 512 + fetch.params.byteSize();
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    const int ret = msgWriter_->writeFetch(buf.get(), bufLen, fetch, code);
    if (ret <= 0) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendFetch] encode failed, requestId:{} ftn:{}", logPreffix_, requestId, fullTrackName.describe());
        return std::nullopt;
    }
    const ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
    if (sendRet <= 0) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendFetch] SendStream failed, requestId:{} ftn:{} ret:{}", logPreffix_, requestId, fullTrackName.describe(), sendRet);
        return std::nullopt;
    }
    MOQ_LOG_INFO("{}[sendFetch] requestId:{} ftn:{} size:{}", logPreffix_, requestId, fullTrackName.describe(), sendRet);
    setFetchContext(requestId, fullTrackName);
    return requestId;
}

void MoqSession::onFetchOk(const FetchOk& fetchOk)
{
    if (!isSetupOk()) {
        return;
    }
    auto completed = requests_.take(fetchOk.requestId);
    auto* context = completed ? std::get_if<FetchRequestContext>(&completed->context) : nullptr;
    if (!context) {
        MOQ_LOG_WARN("{}[onFetchOk] requestId:{} not found", logPreffix_, fetchOk.requestId);
        return;
    }
    if (sObs_ && context->fetch.standalone.has_value()) {
        sObs_->onFetchOk(this, context->fetch.standalone->fullTrackName, fetchOk);
    }
}

void MoqSession::onFetchCancel(const FetchCancel& fetchCancel)
{
    if (!isSetupOk()) {
        return;
    }
    auto it = fetchNodeMap_.find(fetchCancel.requestId);
    if (it == fetchNodeMap_.end()) {
        MOQ_LOG_WARN("{}[onFetchCancel] requestId:{} not found", logPreffix_, fetchCancel.requestId);
        return;
    }
    const FullTrackName fullTrackName = it->second;
    if (sObs_) {
        sObs_->onFetchCancel(this, fullTrackName, fetchCancel);
    }
    clearFetchContext(fetchCancel.requestId);
}

void MoqSession::sendRemoteRequest(const RequestContext& request)
{
    if (const auto* subscribeContext = std::get_if<SubscribeContext>(&request)) {
        sendSubscribe(subscribeContext->subscribe);
    }
    else if (const auto* subscribeNamespaceContext = std::get_if<SubscribeNamespaceContext>(&request)) {
        sendSubscribeNamespace(subscribeNamespaceContext->subscribeNamespace);
    }
}

void MoqSession::deferRemoteRequest(const RequestContext& request)
{
    if (requests_.size() >= static_cast<size_t>(config_.maxSessionResources_)) {
        closeConnection("resource_limit");
        return;
    }
    RequestKey requestKey = makeRemoteRequestKey(request);
    if (requestKey.empty()) {
        MOQ_LOG_WARN("{}[deferRemoteRequest] unsupported request context", logPreffix_);
        return;
    }
    if (requests_.addDeferred(requestKey, request) != Requests::AddResult::Added) {
        MOQ_LOG_INFO("{}[deferRemoteRequest] duplicate deferred request, key:{}", logPreffix_, requestKey);
    }
}

void MoqSession::sendSubscribeNamespace(SubscribeNamespace subscribeNamespace)
{
    if (!admitResource())
        return;
    RequestKey requestKey = makeNamespaceRequestKey(subscribeNamespace.trackNamespacePrefix);
    if (requests_.contains(requestKey)) {
        MOQ_LOG_INFO("{}[sendSubscribeNamespace] duplicate pending namespace subscribe, skip, ns:{}", logPreffix_,
                     subscribeNamespace.trackNamespacePrefix.describe());
        return;
    }

    subscribeNamespace.requestId = requestId_;
    requestId_ += 2;
    const uint64_t requestId = subscribeNamespace.requestId;

    if (requests_.addPending(requestId, requestKey, SubscribeNamespaceContext{subscribeNamespace}) != Requests::AddResult::Added) {
        MOQ_LOG_INFO("{}[sendSubscribeNamespace] duplicate request, requestId:{} ns:{}", logPreffix_, requestId,
                     subscribeNamespace.trackNamespacePrefix.describe());
        return;
    }
    if (!scheduleRequestTimeout(requestId, kSubscribeResponseTimeout)) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendSubscribeNamespace] schedule timeout failed, requestId:{} ns:{}", logPreffix_, requestId,
                     subscribeNamespace.trackNamespacePrefix.describe());
        return;
    }

    ErrorCode code = ErrorCode::NO_ERROR;
    const int bufLen = 256 + subscribeNamespace.params.byteSize();
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    const int ret = msgWriter_->writeSubscribeNamespace(buf.get(), bufLen, subscribeNamespace, code);
    if (ret <= 0 || !hasConnection() || signalStreamId_ == 0) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendSubscribeNamespace] local write failed, requestId:{} ns:{}", logPreffix_, requestId,
                     subscribeNamespace.trackNamespacePrefix.describe());
        return;
    }
    const ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
    if (sendRet <= 0) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendSubscribeNamespace] SendStream failed, requestId:{} ns:{} ret:{}", logPreffix_, requestId,
                     subscribeNamespace.trackNamespacePrefix.describe(), sendRet);
        return;
    }
    MOQ_LOG_INFO("{}[sendSubscribeNamespace] requestId:{} ns:{} size:{}", logPreffix_, requestId, subscribeNamespace.trackNamespacePrefix.describe(),
                 sendRet);
}

void MoqSession::onSubscribeOk(const SubscribeOk& subscribeOk)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeOk] status invalid", logPreffix_);
        return;
    }
    auto completed = requests_.take(subscribeOk.requestId);
    auto* context = completed ? std::get_if<SubscribeContext>(&completed->context) : nullptr;
    if (!context) {
        MOQ_LOG_WARN("{}[onSubscribeOk] requestId:{} not found", logPreffix_, subscribeOk.requestId);
        return;
    }

    const FullTrackName& ftn = context->subscribe.fullTrackName;
    std::shared_ptr<MediaCallback> obs = sObs_ ? sObs_->onSubscribeOk(this, subscribeOk, context->subscribe) : nullptr;
    if (!obs) {
        MOQ_LOG_WARN("{}[onSubscribeOk] subscribe observer is null", logPreffix_);
        return;
    }
    const auto publication = ++nextInboundPublication_;
    trackMap_[subscribeOk.trackAlias.value] = {obs, context->subscribe.tiid, subscribeOk.requestId, publication};
    qService_->bindInboundAlias(connId_, subscribeOk.trackAlias.value, publication);
    pubNodeMap_.insert({subscribeOk.requestId, {ftn, false}});
    MOQ_LOG_INFO("{}[onSubscribeOk] requestId:{} ftn:{} tiid:{}", logPreffix_, subscribeOk.requestId, ftn.describe(), context->subscribe.tiid);
}

void MoqSession::onSubscribeNamespaceOk(const SubscribeNamespaceOk& subscribeNamespaceOk)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeNamespaceOk] status invalid", logPreffix_);
        return;
    }
    auto completed = requests_.take(subscribeNamespaceOk.requestId);
    auto* context = completed ? std::get_if<SubscribeNamespaceContext>(&completed->context) : nullptr;
    if (!context) {
        MOQ_LOG_WARN("{}[onSubscribeNamespaceOk] requestId:{} not found", logPreffix_, subscribeNamespaceOk.requestId);
        return;
    }

    const SubscribeNamespace& subscribeNamespace = context->subscribeNamespace;
    if (!sObs_) {
        MOQ_LOG_WARN("{}[onSubscribeNamespaceOk] observer is null", logPreffix_);
        return;
    }
    sObs_->onSubscribeNamespaceOk(this, subscribeNamespace);
    pubNamespaceMap_.insert({subscribeNamespaceOk.requestId, {{subscribeNamespace.trackNamespacePrefix, ""}, false}});
    MOQ_LOG_INFO("{}[onSubscribeNamespaceOk] requestId:{} ns:{}", logPreffix_, subscribeNamespaceOk.requestId,
                 subscribeNamespace.trackNamespacePrefix.describe());
}

void MoqSession::onUnSubscribe(const UnSubscribe& unSubscribe)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onUnSubscribe] status invalid", logPreffix_);
        return;
    }
    auto it = subNodeMap_.find(unSubscribe.requestId);
    if (it == subNodeMap_.end()) {
        MOQ_LOG_INFO("{} [onUnSubscribe] requestId:{} not found", logPreffix_, unSubscribe.requestId);
        return;
    }
    const FullTrackName fullTrackName = it->second.fullTrackName;
    MOQ_LOG_INFO("{}[onUnSubscribe] unsubscribe ftn:{}", logPreffix_, fullTrackName.describe());
    RequestErrorCode code = sObs_->onUnSubscribe(this, fullTrackName, unSubscribe.requestId);
    if (code == RequestErrorCode::NO_ERROR) {
        clearSubContext(fullTrackName.describe(), unSubscribe.requestId);
    }
}

void MoqSession::onUnSubscribeNamespace(const UnSubscribeNamespace& unSubscribeNamespace)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onUnSubscribeNamespace] status invalid", logPreffix_);
        return;
    }
    if (!unSubscribeNamespace.trackNamespacePrefix.has_value()) {
        MOQ_LOG_WARN("{}[onUnSubscribeNamespace] namespace missing", logPreffix_);
        return;
    }
    MOQ_LOG_INFO("{}[onUnSubscribeNamespace] ns:{}", logPreffix_, unSubscribeNamespace.trackNamespacePrefix->describe());
    RequestErrorCode code = RequestErrorCode::NO_ERROR;
    if (sObs_) {
        code = sObs_->onUnSubscribeNamespace(this, *unSubscribeNamespace.trackNamespacePrefix);
    }
    if (code == RequestErrorCode::NO_ERROR) {
        for (auto it = subNamespaceMap_.begin(); it != subNamespaceMap_.end();) {
            if (it->second.fullTrackName.trackNamespace == *unSubscribeNamespace.trackNamespacePrefix) {
                it = subNamespaceMap_.erase(it);
            }
            else {
                ++it;
            }
        }
    }
}

void MoqSession::onRequestError(const RequestError& error, const MoqMsgType& type)
{
    MOQ_LOG_INFO("{}[onRequestError] type:{}, requestId:{}", logPreffix_, static_cast<int>(type), error.requestId);
    auto failed = requests_.take(error.requestId);
    if (!failed) {
        MOQ_LOG_WARN("{}[onRequestError] requestId:{} not found", logPreffix_, error.requestId);
        return;
    }

    if (const auto* context = std::get_if<PublishContext>(&failed->context)) {
        MOQ_LOG_INFO("{}[onRequestError] publish failed, requestId:{} ftn:{}", logPreffix_, error.requestId,
                     context->publish.fullTrackName.describe());
        return;
    }
    if (const auto* context = std::get_if<SubscribeContext>(&failed->context)) {
        MOQ_LOG_INFO("{}[onRequestError] subscribe failed, requestId:{} ftn:{}", logPreffix_, error.requestId,
                     context->subscribe.fullTrackName.describe());
        if (sObs_)
            sObs_->onSubscribeError(this, context->subscribe.fullTrackName, error.errorCode);
        return;
    }
    if (const auto* context = std::get_if<FetchRequestContext>(&failed->context)) {
        if (sObs_ && context->fetch.standalone.has_value()) {
            sObs_->onFetchError(this, context->fetch.standalone->fullTrackName, error);
        }
        return;
    }
    const auto* context = std::get_if<SubscribeNamespaceContext>(&failed->context);
    if (!context) {
        return;
    }
    MOQ_LOG_INFO("{}[onRequestError] namespace subscribe failed, requestId:{} ns:{}", logPreffix_, error.requestId,
                 context->subscribeNamespace.trackNamespacePrefix.describe());
    if (sObs_) {
        sObs_->onSubscribeNamespaceError(this, error, context->subscribeNamespace.trackNamespacePrefix);
    }
}

void MoqSession::sendGoAway(const GoAway& goAway)
{
    ErrorCode code = ErrorCode::NO_ERROR;
    int bufLen = 256;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    int ret = msgWriter_->writeGoAway(buf.get(), bufLen, goAway, code);
    if (ret <= 0) {
        MOQ_LOG_ERROR("{}[sendGoAway] WriteGoAway failed", logPreffix_);
        return;
    }
    if (signalStreamId_ != 0) {
        ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[sendGoAway] sent, size:{}", logPreffix_, sendRet);
    }
    goingAway_ = true;
}

void MoqSession::onGoAway(const GoAway& goAway)
{
    MOQ_LOG_INFO("{}[onGoAway] newSessionUri:{}", logPreffix_, goAway.newSessionUri);
    // The protocol requires terminating the session with PROTOCOL_VIOLATION on multiple GOAWAY messages.
    if (goingAway_) {
        MOQ_LOG_ERROR("{}[onGoAway] received multiple GOAWAY, PROTOCOL_VIOLATION", logPreffix_);
        return;
    }
    goingAway_ = true;

    sendUnSubOnGoAway();
    sendPubDoneOnGoAway();

    clearTrack();
    closeConnection("goaway_received");
}

void MoqSession::sendUnSubOnGoAway()
{
    // Send UNSUBSCRIBE directly to the upstream peer.
    auto& pubTracks = getPubTrack();
    MOQ_LOG_INFO("{}[sendUnSubOnGoAway] pubTracks count:{}", logPreffix_, pubTracks.size());
    for (auto& [requestId, info] : pubTracks) {
        if (!info.passive) {
            // Check whether this track was subscribed to locally.
            UnSubscribe unsub;
            unsub.requestId = requestId;
            MOQ_LOG_INFO("{}[sendUnSubOnGoAway] sent UNSUBSCRIBE for track:{}, requestId:{}", logPreffix_, info.fullTrackName.describe(), requestId);
            sendUnSubscribe(info.fullTrackName, unsub);
        }
    }

    auto& pubNamespaces = getPubNamespace();
    MOQ_LOG_INFO("{}[sendUnSubOnGoAway] pubNamespaces count:{}", logPreffix_, pubNamespaces.size());
    for (auto& [requestId, info] : pubNamespaces) {
        if (!info.passive) {
            UnSubscribeNamespace unsub;
            unsub.trackNamespacePrefix = info.fullTrackName.trackNamespace;
            MOQ_LOG_INFO("{}[sendUnSubOnGoAway] sent UNSUBSCRIBE_NAMESPACE for ns:{}, requestId:{}", logPreffix_,
                         info.fullTrackName.trackNamespace.describe(), requestId);
            sendUnSubscribeNamespace(info.fullTrackName.trackNamespace, unsub);
        }
    }
}

void MoqSession::sendPubDoneOnGoAway()
{
    // Use the Relay's publication/subscription relationships to send PublishDone to downstream sessions.
    auto& pubTracks = getPubTrack();
    MOQ_LOG_INFO("{}[sendPubDoneOnGoAway] pubTracks count:{}", logPreffix_, pubTracks.size());
    for (auto& [requestId, info] : pubTracks) {
        if (!info.passive) {
            // This track was actively requested on this Session.
            PublishDone publishDone;
            publishDone.requestId = requestId;
            publishDone.statusCode = PublishDoneStatusCode::GOING_AWAY;  // 0x4
            publishDone.streamCount = 0;
            publishDone.reasonPhrase = "relay going away";
            MOQ_LOG_INFO("{}[sendPubDoneOnGoAway] sent PublishDone for track:{}, requestId:{}", logPreffix_, info.fullTrackName.describe(),
                         requestId);
            if (sObs_) {
                sObs_->onPublishDone(this, info.fullTrackName, publishDone);
            }
        }
    }
}

void MoqSession::sendUnSubscribe(const FullTrackName& fullTrackName, const UnSubscribe& unSubscribe)
{
    ErrorCode code = ErrorCode::NO_ERROR;
    int bufLen = 256;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    int ret = msgWriter_->writeUnSubscribe(buf.get(), bufLen, unSubscribe, code);
    if (ret <= 0) {
        MOQ_LOG_ERROR("{}[sendUnSubscribe] WriteUnSubscribe failed", logPreffix_);
        return;
    }

    if (signalStreamId_ != 0) {
        qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[sendUnSubscribe] sent, requestId:{}, ftn:{}", logPreffix_, unSubscribe.requestId, fullTrackName.describe());
    }
}

void MoqSession::sendUnSubscribeNamespace(const TrackNamespace& trackNamespace, const UnSubscribeNamespace& unSubscribeNamespace)
{
    ErrorCode code = ErrorCode::NO_ERROR;
    int bufLen = 256;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    int ret = msgWriter_->writeUnSubscribeNamespace(buf.get(), bufLen, unSubscribeNamespace, code);
    if (ret <= 0) {
        MOQ_LOG_ERROR("{}[sendUnSubscribeNamespace] WriteUnSubscribeNamespace failed, ns:{}", logPreffix_, trackNamespace.describe());
        return;
    }

    if (signalStreamId_ != 0) {
        qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[sendUnSubscribeNamespace] sent, ns:{}", logPreffix_, trackNamespace.describe());
    }
}

void MoqSession::sendRequestError(const RequestError& error, const MoqMsgType& type)
{
    ErrorCode code = ErrorCode::NO_ERROR;
    int bufLen = 256;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    int ret = msgWriter_->writeRequestError(buf.get(), bufLen, error, type, code);
    if (ret <= 0) {
        return;
    }

    std::string fullTrackNameStr;
    auto it = subNodeMap_.find(error.requestId);
    if (it != subNodeMap_.end()) {
        fullTrackNameStr = it->second.fullTrackName.describe();
    }

    if (signalStreamId_ != 0) {
        qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[sendRequestError] type:{} ftn:{}", logPreffix_, static_cast<int>(type), fullTrackNameStr);
    }
}

bool MoqSession::sendFetchOk(const FetchOk& fetchOk)
{
    ErrorCode code = ErrorCode::NO_ERROR;
    const int bufLen = 256 + fetchOk.params.byteSize();
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    const int ret = msgWriter_->writeFetchOk(buf.get(), bufLen, fetchOk, code);
    if (ret <= 0 || !hasConnection() || signalStreamId_ == 0) {
        MOQ_LOG_WARN("{}[sendFetchOk] local write failed, requestId:{}", logPreffix_, fetchOk.requestId);
        return false;
    }
    const ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
    if (sendRet <= 0) {
        MOQ_LOG_WARN("{}[sendFetchOk] SendStream failed, requestId:{} ret:{}", logPreffix_, fetchOk.requestId, sendRet);
        return false;
    }
    return true;
}

void MoqSession::sendFetchCancel(const FetchCancel& fetchCancel)
{
    clearFetchContext(fetchCancel.requestId);
    requests_.take(fetchCancel.requestId);
    ErrorCode code = ErrorCode::NO_ERROR;
    const int bufLen = 64;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    const int ret = msgWriter_->writeFetchCancel(buf.get(), bufLen, fetchCancel, code);
    if (ret <= 0 || !isSetupOk() || !hasConnection() || signalStreamId_ == 0) {
        return;
    }
    qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
}

void MoqSession::sendSubscribeOk(SubscribeOk subscribeOk)
{
    ErrorCode code = ErrorCode::NO_ERROR;
    int bufLen = 256 + subscribeOk.params.byteSize();
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    int ret = msgWriter_->writeSubscribeOk(buf.get(), bufLen, subscribeOk, code);

    std::string fullTrackNameStr;
    auto it = subNodeMap_.find(subscribeOk.requestId);
    if (it != subNodeMap_.end()) {
        fullTrackNameStr = it->second.fullTrackName.describe();
    }

    if (ret > 0 && signalStreamId_ != 0) {
        ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[sendSubscribeOk] sent, size:{} alias:{} ftn:{}", logPreffix_, sendRet, subscribeOk.trackAlias.value, fullTrackNameStr);
        if (sendRet > 0) {
            if (it != subNodeMap_.end()) {
                it->second.largestLocation = subscribeOk.largest;
            }
        }
    }
}

void MoqSession::sendSubscribeNamespaceOk(SubscribeNamespaceOk subscribeNamespaceOk)
{
    ErrorCode code = ErrorCode::NO_ERROR;
    int bufLen = 256;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    int ret = msgWriter_->writeSubscribeNamespaceOk(buf.get(), bufLen, subscribeNamespaceOk, code);

    if (ret > 0 && signalStreamId_ != 0) {
        ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[sendSubscribeNamespaceOk] sent, size:{} requestId:{}", logPreffix_, sendRet, subscribeNamespaceOk.requestId);
    }
}

void MoqSession::sendPublishNamespaceOk(PublishNamespaceOk publishNamespaceOk)
{
    ErrorCode code = ErrorCode::NO_ERROR;
    constexpr int bufLen = 256;
    std::unique_ptr<uint8_t[]> buf = std::make_unique<uint8_t[]>(bufLen);
    const int ret = msgWriter_->writePublishNamespaceOk(buf.get(), bufLen, publishNamespaceOk, code);

    if (ret > 0 && connectionAlive_ && signalStreamId_ != 0) {
        const ssize_t sendRet = qService_->sendStream(connId_, signalStreamId_, buf.get(), ret, false);
        MOQ_LOG_INFO("{}[sendPublishNamespaceOk] sent, size:{} requestId:{}", logPreffix_, sendRet, publishNamespaceOk.requestId);
    }
}

/* ==================== media ==================== */

void MoqSession::handleSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options, uint64_t publication)
{
    if (!ownsInboundAlias(header.trackAlias.value, publication)) {
        processingMedia_->ignored = true;
        return;
    }
    onSubgroupBegin(header, options);
}

void MoqSession::onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options)
{
    MOQ_LOG_DEBUG("{}[onSubgroupBegin] {}", logPreffix_, header.logString());
    auto it = trackMap_.find(header.trackAlias.value);
    if (it == trackMap_.end()) {
        if (processingMedia_)
            processingMedia_->ignored = true;
        MOQ_LOG_DEBUG("{}[onSubgroupBegin] no sink stream for trackAlias: {}", logPreffix_, header.trackAlias.value);
        return;
    }
    MOQ_LOG_DEBUG("{}[onSubgroupBegin] {},tiid: {}", logPreffix_, header.logString(), it->second.tiid);
    if (it->second.notified) {
        if (processingMedia_)
            processingMedia_->ignored = true;
        return;
    }
    ++it->second.startedStreams;
    if (processingMedia_) {
        processingMedia_->alias = header.trackAlias.value;
        processingMedia_->publication = it->second.publication;
        it->second.openStreams.insert(processingMedia_->id);
    }
    it->second.mediaCallback->onSubgroupBegin(header, options);
}

void MoqSession::onObjectHeader(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& header)
{
    MOQ_LOG_DEBUG("{}[onObjectHeader] {}", logPreffix_, subGroupHeader.logString());
    auto it = trackMap_.find(subGroupHeader.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onObjectHeader] {},tiid: {}", logPreffix_, subGroupHeader.logString(), it->second.tiid);
    it->second.mediaCallback->onObjectHeader(subGroupHeader, header);
}

void MoqSession::onObjectStatus(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& header)
{
    MOQ_LOG_DEBUG("{}[onObjectStatus] {}", logPreffix_, subGroupHeader.logString());
    auto it = trackMap_.find(subGroupHeader.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onObjectStatus] {},tiid: {}", logPreffix_, subGroupHeader.logString(), it->second.tiid);
    it->second.mediaCallback->onObjectStatus(subGroupHeader, header);
}

void MoqSession::onObjectPayload(const SubgroupHeader& subGroupHeader,
                                 const SubgroupObjectHeader& objectHeader,
                                 const uint8_t* payload,
                                 size_t size,
                                 bool objectComplete,
                                 bool streamEof)
{
    MOQ_LOG_DEBUG("{}[onObjectPayload] {} oid:{} sz:{}", logPreffix_, subGroupHeader.logString(), objectHeader.objectId, size);
    auto it = trackMap_.find(subGroupHeader.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onObjectPayload] {} oid:{} sz:{} tiid:{}", logPreffix_, subGroupHeader.logString(), objectHeader.objectId, size,
                  it->second.tiid);
    it->second.mediaCallback->onObjectPayload(subGroupHeader, objectHeader, payload, size, objectComplete, streamEof);
}

void MoqSession::onEndOfStream(const SubgroupHeader& subGroupHeader)
{
    if (processingMedia_)
        processingMedia_->finished = true;
    MOQ_LOG_DEBUG("{}[onEndOfStream] {}", logPreffix_, subGroupHeader.logString());
    auto it = trackMap_.find(subGroupHeader.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onEndOfStream] {} tiid:{}", logPreffix_, subGroupHeader.logString(), it->second.tiid);
    it->second.mediaCallback->onEndOfStream(subGroupHeader);
}

void MoqSession::onDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    MOQ_LOG_DEBUG("{}[onDatagram] {} sz:{}", logPreffix_, header.logString(), size);
    auto it = trackMap_.find(header.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onDatagram] {} sz:{} tiid:{}", logPreffix_, header.logString(), size, it->second.tiid);
    it->second.mediaCallback->onDatagram(header, payload, size);
}

void MoqSession::onFetchStreamBegin(uint64_t requestId, uint64_t streamId)
{
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        MOQ_LOG_WARN("{}[onFetchStreamBegin] requestId:{} has no Track route", logPreffix_, requestId);
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->onFetchStreamBegin(requestId, streamId);
}

void MoqSession::onFetchObjectHeader(uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->onFetchObjectHeader(requestId, streamId, header);
}

void MoqSession::onFetchObjectStatus(uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->onFetchObjectStatus(requestId, streamId, header);
}

void MoqSession::onFetchObjectPayload(uint64_t requestId,
                                      uint64_t streamId,
                                      const FetchObjectHeader& objectHeader,
                                      const uint8_t* payload,
                                      size_t size,
                                      bool objectComplete,
                                      bool streamEof)
{
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->onFetchObjectPayload(requestId, streamId, objectHeader, payload, size, objectComplete, streamEof);
}

void MoqSession::onFetchStreamEnd(uint64_t requestId, uint64_t streamId)
{
    if (processingMedia_)
        processingMedia_->finished = true;
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->onFetchStreamEnd(requestId, streamId);
}

bool MoqSession::relayFetchStreamBegin(uint64_t requestId)
{
    return hasConnection() && fetchNodeMap_.count(requestId) && qService_->relayFetchStreamBegin(connId_, requestId) > 0;
}

int MoqSession::relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& objectHeader)
{
    return hasConnection() ? qService_->relayFetchObjectHeader(connId_, requestId, objectHeader) : -1;
}

int MoqSession::relayFetchObjectStatus(uint64_t requestId, const FetchObjectHeader& objectHeader)
{
    return relayFetchObjectHeader(requestId, objectHeader);
}

int MoqSession::relayFetchObjectPayload(uint64_t requestId, const FetchObjectHeader&, const uint8_t* payload, size_t size, bool, bool streamEof)
{
    return hasConnection() ? qService_->relayFetchObjectPayload(connId_, requestId, payload, size, streamEof) : -1;
}

bool MoqSession::relayFetchStreamEnd(uint64_t requestId)
{
    return hasConnection() && qService_->relayFetchStreamEnd(connId_, requestId) > 0;
}

void MoqSession::abortFetchStream(uint64_t requestId)
{
    if (connectionAlive_)
        qService_->relayFetchAbort(connId_, requestId);
}

std::optional<SubgroupHeader> MoqSession::downstreamSubgroup(const std::string& name, SubgroupHeader subgroup)
{
    const auto channel = channelMap_.find(name);
    if (!hasConnection() || channel == channelMap_.end())
        return std::nullopt;
    subgroup.trackAlias = channel->second.mockAlias;
    return subgroup;
}

int MoqSession::relaySubgroupBegin(const std::string& name, const SubgroupHeader& subgroup, const SubgroupOptions&)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relaySubgroupBegin(connId_, *sink)) : 0;
}

int MoqSession::relayObjectHeader(const std::string& name, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relayObjectHeader(connId_, *sink, object)) : 0;
}

int MoqSession::relayObjectStatus(const std::string& name, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relayObjectStatus(connId_, *sink, object)) : 0;
}

int MoqSession::relayObjectPayload(const std::string& name,
                                   const SubgroupHeader& subgroup,
                                   const SubgroupObjectHeader&,
                                   const uint8_t* bytes,
                                   size_t size,
                                   bool,
                                   bool fin)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relayObjectPayload(connId_, *sink, bytes, size, fin)) : 0;
}

int MoqSession::relayEndOfStream(const std::string& name, const SubgroupHeader& subgroup)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relayEndOfStream(connId_, *sink)) : 0;
}

int MoqSession::relayDatagram(const std::string& fullTrackName, const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    if (!hasConnection()) {
        return 0;
    }
    auto channel = channelMap_.find(fullTrackName);
    if (channel == channelMap_.end()) {
        MOQ_LOG_WARN("{}[relayDatagram] fullTrackName:{} not found in channelMap", logPreffix_, fullTrackName);
        return 0;
    }
    DatagramObjectHeader sinkHeader = header;
    sinkHeader.trackAlias = channel->second.mockAlias;
    return qService_->relayDatagram(connId_, sinkHeader, payload, size) > 0 ? size : 0;
}

void MoqSession::handleMaxStreamsUpdate(MCStreamType, uint64_t)
{
    // New streams are admitted by their transport owner.
}

bool MoqSession::ownsInboundAlias(uint64_t alias, uint64_t publication) const
{
    auto it = trackMap_.find(alias);
    return it != trackMap_.end() && it->second.publication == publication;
}

void MoqSession::clearMediaObs(TrackAlias alias, uint64_t requestId)
{
    auto it = trackMap_.find(alias.value);
    if (it == trackMap_.end() || it->second.requestId != requestId)
        return;
    if (connectionAlive_)
        qService_->unbindInboundAlias(connId_, alias.value, it->second.publication);
    trackMap_.erase(it);
}

void MoqSession::clearSubContext(const std::string& fullTrackName, uint64_t requestId)
{
    MOQ_LOG_INFO("{}[clearSubContext] fullTrackName:{} requestId:{}", logPreffix_, fullTrackName, requestId);

    // Clear subNodeMap.
    auto subIt = subNodeMap_.find(requestId);
    if (subIt != subNodeMap_.end()) {
        subNodeMap_.erase(subIt);
        MOQ_LOG_INFO("{}[clearSubContext] subNodeMap after erase size:{}", logPreffix_, subNodeMap_.size());
    }

    for (auto ait = channelMap_.begin(); ait != channelMap_.end();) {
        if (ait->first == fullTrackName && ait->second.requestId == requestId) {
            if (connectionAlive_)
                qService_->releaseSubgroups(connId_, ait->second.mockAlias.value);
            ait = channelMap_.erase(ait);
            MOQ_LOG_INFO("{}[clearSubContext] channelMap after erase size:{}", logPreffix_, channelMap_.size());
        }
        else {
            ++ait;
        }
    }
}

void MoqSession::setFetchContext(uint64_t requestId, const FullTrackName& fullTrackName)
{
    fetchNodeMap_.insert_or_assign(requestId, fullTrackName);
    MOQ_LOG_INFO("{}[setFetchContext] requestId:{} ftn:{}", logPreffix_, requestId, fullTrackName.describe());
}

bool MoqSession::bindFetchTrack(uint64_t requestId, std::weak_ptr<MediaCallback> track)
{
    if (fetchNodeMap_.find(requestId) == fetchNodeMap_.end() || track.expired()) {
        return false;
    }
    trackFetchMap_.insert_or_assign(requestId, std::move(track));
    MOQ_LOG_INFO("{}[bindFetchTrack] requestId:{}", logPreffix_, requestId);
    return true;
}

void MoqSession::clearFetchContext(uint64_t requestId)
{
    trackFetchMap_.erase(requestId);
    auto it = fetchNodeMap_.find(requestId);
    if (it == fetchNodeMap_.end()) {
        return;
    }
    MOQ_LOG_INFO("{}[clearFetchContext] requestId:{} ftn:{}", logPreffix_, requestId, it->second.describe());
    fetchNodeMap_.erase(it);
}
