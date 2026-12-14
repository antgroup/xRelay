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
#include <arpa/inet.h>
#include <cctype>
#include <chrono>
#include <limits>
#include <string_view>
#include <type_traits>
#include <vector>

namespace {

constexpr auto kPublishResponseTimeout = std::chrono::seconds(60);
constexpr auto kSubscribeResponseTimeout = std::chrono::seconds(10);

bool validUriPart(std::string_view part, bool path)
{
    const std::string_view allowed = path ? "-._~!$&'()*+,;=:@/?" : "-._~!$&'()*+,;=";
    for (size_t i = 0; i < part.size(); ++i) {
        const unsigned char ch = part[i];
        if (std::isalnum(ch) || allowed.find(ch) != std::string_view::npos)
            continue;
        if (ch != '%' || i + 2 >= part.size() || !std::isxdigit(static_cast<unsigned char>(part[i + 1])) ||
            !std::isxdigit(static_cast<unsigned char>(part[i + 2])))
            return false;
        i += 2;
    }
    return true;
}

bool validAuthority(std::string_view authority)
{
    if (authority.empty())
        return false;
    if (authority.front() == '[') {
        const auto end = authority.find(']');
        in6_addr address{};
        if (end == std::string_view::npos || authority.find(char(0)) != std::string_view::npos ||
            inet_pton(AF_INET6, std::string(authority.substr(1, end - 1)).c_str(), &address) != 1)
            return false;
        authority.remove_prefix(end + 1);
    }
    else {
        auto host = authority.substr(0, authority.find(':'));
        if (host.empty() || !validUriPart(host, false))
            return false;
        authority.remove_prefix(host.size());
    }
    return authority.empty() || (authority.front() == ':' && authority.find_first_not_of("0123456789", 1) == std::string_view::npos);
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
    msgWriter_ = std::make_unique<MoqMsgWriter>();
    sessionId_ = sessionId;

    updateLogPrefix();
    sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
}

MoqSession::~MoqSession()
{
    MOQ_LOG_INFO("{}[~MoqSession] deconstructor begin", logPreffix_);
    sObs_ = nullptr;
    channelMap_.clear();
    recvStreams_.clear();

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
    requestStreams_.clear();
    authTokens_ = {};
    pubNodeMap_.clear();
    subNodeMap_.clear();
    fetches_.clear();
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
    if (!sendControlId_ || !sendNative(sendControlId_,
                                       {moq::Type::SETUP, moq::Setup{{{4, moq::AuthTokenCache::capacity},
                                                                      {6, moq::kMaxFilterRanges},
                                                                      {7, std::string("xRelay")},
                                                                      {PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION}}}},
                                       false))
        closeConnection("setup_send_failed");
}

bool MoqSession::sendNative(StreamId stream, const moq::Message& message, bool fin)
{
    if (!hasConnection())
        return false;
    auto n = moq::encodeMessage(sendBuffer_.get(), sendBufferSize_, message);
    if (!n && sendBufferSize_ < UINT16_MAX + 11u) {
        sendBufferSize_ = UINT16_MAX + 11u;
        sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
        n = moq::encodeMessage(sendBuffer_.get(), sendBufferSize_, message);
    }
    if (n && qService_->sendStream(connId_, stream, sendBuffer_.get(), n, fin) == static_cast<ssize_t>(n))
        return true;
    qService_->closeStream(connId_, stream);
    return false;
}

void MoqSession::handleSetup(StreamId stream, const moq::Setup& setup)
{
    if (isSetupOk()) {
        closeConnection("duplicate_setup");
        return;
    }
    std::vector<std::string_view> tokens;
    for (const auto& option : setup.options) {
        if (option.type == 1 || option.type == 5) {
            const bool path = option.type == 1;
            if (connectionType_ == ConnectionType::WebTransport) {
                closeConnection(path ? "invalid_path" : "invalid_authority",
                                static_cast<uint16_t>(path ? ErrorCode::INVALID_PATH : ErrorCode::INVALID_AUTHORITY));
                return;
            }
            const auto& text = std::get<std::string>(option.value);
            if (path ? ((!text.empty() && text.front() != '/' && text.front() != '?') || !validUriPart(text, true)) : !validAuthority(text)) {
                closeConnection(path ? "malformed_path" : "malformed_authority",
                                connectionType_ == ConnectionType::WebSocket ?
                                    4001 :
                                    static_cast<uint16_t>(path ? ErrorCode::MALFORMED_PATH : ErrorCode::MALFORMED_AUTHORITY));
                return;
            }
        }
        if (option.type == PARAM_KEY_AUTH_TOKEN)
            tokens.emplace_back(std::get<std::string>(option.value));
        if (option.type == PARAM_KEY_BIDI_CHANNEL && std::get<uint64_t>(option.value) == BIDI_CHANNEL_VERSION)
            bidiChannelVersion_ = BIDI_CHANNEL_VERSION;
    }
    if (auto error = authTokens_.process(tokens, true); error != ErrorCode::NO_ERROR) {
        closeConnection("invalid_setup_token", static_cast<uint16_t>(error));
        return;
    }
    receiveControlId_ = stream;
    status_ = SessionStatusSetupOk;
    qService_->setSessionReady(connId_);
    if (sObs_)
        sObs_->onClientSetup(this);
}

void MoqSession::handleGoAway(StreamId stream, const moq::GoAway& goAway)
{
    if (stream == receiveControlId_) {
        peerGoingAway_ = true;
        return;
    }
    auto* request = requestStreams_.forStream(stream);
    if (!request || goingAway_ || peerGoingAway_)
        return;
    const auto id = request->requestId;
    // Wait for transport close before replacing a subscription or offer.
    if ((id & 1) && !findFetchContext(id, FetchDirection::Receive)) {
        request->reissueOnClose = true;
        qService_->closeStream(connId_, stream, static_cast<uint64_t>(ResetStreamErrorCode::CANCELLED));
        return;
    }
    handleRequestGoAway(id, goAway);
}

void MoqSession::onMoqMessage(StreamId stream, const moq::Message& message)
{
    if (!connectionAlive_)
        return;
    using Type = moq::Type;
    switch (message.type) {
        case Type::SETUP:
            return handleSetup(stream, std::get<moq::Setup>(message.body));
        case Type::GOAWAY:
            return handleGoAway(stream, std::get<moq::GoAway>(message.body));
        case Type::SUBSCRIBE_OK:
        case Type::FETCH_OK:
        case Type::REQUEST_UPDATE:
        case Type::PUBLISH_DONE:
        case Type::REQUEST_OK:
        case Type::REQUEST_ERROR:
        case Type::PUBLISH_STATE_NOTIFY:
            return handleNativeFollowup(stream, message);
        default:
            return handleNativeRequest(stream, message);
    }
}

void MoqSession::onStreamOpenFailed(uint64_t, StreamId streamId, MCStreamType)
{
    if (!connectionAlive_)
        return;
    if (streamId == sendControlId_)
        closeConnection("control_stream_open_failed");
    else {
        if (auto* request = requestStreams_.forStream(streamId)) {
            auto pending = requests_.find(request->requestId);
            if (pending && std::holds_alternative<PublishContext>(pending->context))
                sendPublishSkipped(std::get<PublishContext>(pending->context).publish.fullTrackName);
        }
        closeNativeRequest(streamId);
    }
}

void MoqSession::onStreamClose(uint64_t, StreamId streamId, const StreamCloseStats&)
{
    if (streamId == sendControlId_ || streamId == receiveControlId_) {
        if (connectionAlive_)
            closeConnection("control_stream_closed");
        return;
    }
    auto it = recvStreams_.find(streamId);
    if (it != recvStreams_.end()) {
        retireMediaStream(it->second);
        recvStreams_.erase(it);
    }
    else {
        closeNativeRequest(streamId);
        bizSession_.handleStreamClose(streamId);
    }
}

void MoqSession::onProtocolViolation(uint64_t, StreamId, bool, const char* reason, uint16_t code)
{
    if (connectionAlive_)
        closeConnection(reason, code);
}

bool MoqSession::acceptInput(StreamId id, bool beforeSetup)
{
    if (!connectionAlive_)
        return false;
    if (connectionType_ == ConnectionType::WebSocket && beforeSetup) {
        closeConnection("websocket_before_setup", 4001);
        return false;
    }
    return true;
}

void MoqSession::onStreamData(uint64_t, StreamId streamId, const uint8_t* data, size_t len, bool end, bool before)
{
    if (!acceptInput(streamId, before))
        return;
    if (!isSetupOk() || !isBidiChannelEnabled()) {
        qService_->closeStream(connId_, streamId);
        return;
    }
    bizSession_.handleStreamCreate(streamId);
    bizSession_.handleStreamData(streamId, data, len, end);
}

MoqSession::RequestKey MoqSession::makeTrackRequestKey(const FullTrackName& fullTrackName)
{
    return "track:" + fullTrackName.describe();
}

MoqSession::RequestKey MoqSession::makeUserTrackRequestKey(const FullTrackName& fullTrackName)
{
    return "user:" + logPreffix_ + "|ftn:" + fullTrackName.describe();
}

MoqSession::RequestKey MoqSession::makeFetchRequestKey(uint64_t requestId) const
{
    return "fetch:" + std::to_string(requestId);
}

bool MoqSession::admitResource(std::optional<uint64_t> requestId)
{
    const size_t resources =
        pubNodeMap_.size() + subNodeMap_.size() + pubNamespaceMap_.size() + subNamespaceMap_.size() + fetches_.size() + requests_.size();
    if (!isSetupOk())
        return false;
    if (requestId &&
        (pubNodeMap_.count(*requestId) || subNodeMap_.count(*requestId) || subNamespaceMap_.count(*requestId) || fetches_.count(*requestId))) {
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
    if (!admitResource(publishNamespace.requestId))
        return;
    const auto result = sObs_->onPublishNamespace(this, publishNamespace);
    if (result != RequestErrorCode::NO_ERROR) {
        RequestError error;
        error.requestId = publishNamespace.requestId;
        error.errorCode = result;
        error.reasonPhrase = "publish namespace register rejected";
        sendRequestError(error);
        return;
    }
    pubNamespaceMap_.insert_or_assign(publishNamespace.requestId, PubSubInfo{{publishNamespace.trackNamespace, ""}, false});
    if (!isSetupOk() || !hasConnection()) {
        return;
    }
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
    auto track = sObs_->onPublish(this, normalizedPublish);
    if (!track) {
        const auto errorCode = RequestErrorCode::UNINTERESTED;
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = publish.requestId;
        error.errorCode = errorCode;
        error.reasonPhrase = "publish register rejected";
        sendRequestError(error);
        return;
    }
    pubNodeMap_.insert_or_assign(publish.requestId, PubSubInfo{publish.fullTrackName, true});
    if (!isSetupOk() || !hasConnection())
        return;
    bindTrackAlias(publish.trackAlias, publish.requestId, publish.tiid, track);
    replyNative(publish.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
    track->notifyPublisherForward();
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

bool MoqSession::scheduleOnReactor(std::chrono::milliseconds delay, std::function<void(MoqSession&)> callback)
{
    if (!requestScheduler_ || !requestExecutor_)
        return false;
    auto weak = weak_from_this();
    return requestScheduler_(delay, [weak, callback = std::move(callback)] {
        if (auto self = weak.lock())
            self->requestExecutor_([weak, callback] {
                if (auto session = weak.lock())
                    callback(*session);
            });
    });
}

bool MoqSession::scheduleRequestTimeout(uint64_t requestId, std::chrono::milliseconds timeout)
{
    return scheduleOnReactor(timeout, [requestId](MoqSession& session) { session.onRequestTimeout(requestId); });
}

void MoqSession::onRequestTimeout(uint64_t requestId)
{
    if (auto sub = subNodeMap_.find(requestId); sub != subNodeMap_.end() && sub->second.waitingForPublisher) {
        sendRequestError({requestId, RequestErrorCode::TIMEOUT, "publisher wait expired"});
        onUnSubscribe(UnSubscribe{requestId});
        return;
    }
    auto timedOut = requests_.take(requestId);
    if (!timedOut) {
        return;
    }
    abortNativeRequest(requestId);
    MOQ_LOG_WARN("{}[onRequestTimeout] requestId:{} key:{}", logPreffix_, requestId, timedOut->dedupKey.value_or(""));
    if (const auto* subscribe = std::get_if<SubscribeContext>(&timedOut->context)) {
        if (subscribe->replaces)
            onPublishDone({*subscribe->replaces, PublishDoneStatusCode::GOING_AWAY});
        else if (sObs_)
            sObs_->onSubscribeError(this, subscribe->subscribe.fullTrackName, RequestErrorCode::TIMEOUT);
        return;
    }
    if (const auto* fetch = std::get_if<FetchRequestContext>(&timedOut->context)) {
        RequestError error;
        error.requestId = requestId;
        error.errorCode = RequestErrorCode::TIMEOUT;
        error.reasonPhrase = "upstream FETCH response timeout";
        if (sObs_) {
            sObs_->onFetchError(this, fetch->fetch.range.fullTrackName, error);
        }
        return;
    }
}

void MoqSession::sendPublishSkipped(const FullTrackName& name)
{
    for (const auto& [id, sub] : subNamespaceMap_) {
        const auto& prefix = sub.fullTrackName.trackNamespace;
        if (sub.discoveryOnly || !name.trackNamespace.startsWith(prefix))
            continue;
        const auto& path = name.trackNamespace.trackNamespace;
        FullTrackName suffix;
        suffix.trackNamespace.trackNamespace.assign(path.begin() + prefix.size(), path.end());
        suffix.trackName = name.trackName;
        replyNative(id, {moq::Type::PUBLISH_SKIPPED, std::move(suffix)});
        return;
    }
}

uint64_t MoqSession::sendPublish(Publish publish)
{
    bool withProperties = true;
    for (const auto& [id, sub] : subNamespaceMap_) {
        if (sub.discoveryOnly || !publish.fullTrackName.trackNamespace.startsWith(sub.fullTrackName.trackNamespace))
            continue;
        if (sub.filters && !sub.filters->matches(publish.properties))
            return 0;
        withProperties = requestStreams_.includeProperties(id);
        publish.filters = sub.filters;
        publish.forward = sub.forward;
        break;
    }
    for (const auto& [id, sub] : subNodeMap_)
        if (sub.passive && sub.fullTrackName == publish.fullTrackName)
            return 0;
    auto skip = [&]() -> uint64_t {
        sendPublishSkipped(publish.fullTrackName);
        return 0;
    };
    if (!admitResource())
        return skip();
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
        return skip();
    }

    moq::Publish wire;
    wire.requestId = requestId;
    wire.name = publish.fullTrackName;
    wire.alias = publish.trackAlias;
    if (withProperties)
        wire.properties = publish.properties;
    if (publish.largest)
        wire.parameters.push_back({moq::ParameterType::LARGEST_OBJECT, *publish.largest});
    if (!publish.forward)
        wire.parameters.push_back({moq::ParameterType::FORWARD, uint64_t{0}});
    return openNativeRequest(requestId, {moq::Type::PUBLISH, std::move(wire)}) ? requestId : skip();
}

void MoqSession::onPublishOk(const PublishOk& publishOk)
{
    MOQ_LOG_INFO("{}[onPublishOk] requestId:{}", logPreffix_, publishOk.requestId);
    if (!isSetupOk()) {
        return;
    }
    auto context = requests_.takeAs<PublishContext>(publishOk.requestId);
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
    subNodeMap_.insert_or_assign(publishOk.requestId, PubSubInfo{publish.fullTrackName, false, false, publish.filters});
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

    moq::PublishDone done{static_cast<uint64_t>(publishDone.statusCode), publishDone.streamCount, publishDone.reasonPhrase};
    replyNative(publishDone.requestId, {moq::Type::PUBLISH_DONE, std::move(done)}, true);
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
        const auto id = subscribe.requestId;
        PubSubInfo info{normalizedSubscribe.fullTrackName, true};
        info.filters = subscribe.filters;
        info.waitingForPublisher = subscribe.rendezvousTimeoutMs > 0;
        subNodeMap_.insert_or_assign(id, std::move(info));
        const auto result = sObs_->onSubscribe(this, normalizedSubscribe);
        if (result != RequestErrorCode::NO_ERROR)
            return rejectSubscribe(id, result);
        auto sub = subNodeMap_.find(id);
        if (sub != subNodeMap_.end() && sub->second.waitingForPublisher) {
            const auto limit = std::chrono::duration_cast<std::chrono::milliseconds>(kSubscribeResponseTimeout);
            const auto delay = std::chrono::milliseconds(std::min<uint64_t>(subscribe.rendezvousTimeoutMs, limit.count()));
            if (!scheduleRequestTimeout(id, delay))
                onRequestTimeout(id);
        }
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

    if (!sObs_) {
        sendRequestError({fetch.requestId, RequestErrorCode::INTERNAL_ERROR, "Fetch observer is unavailable"});
        return;
    }
    sObs_->onFetch(this, fetch);
}

void MoqSession::rejectSubscribe(uint64_t requestId, RequestErrorCode errorCode)
{
    subNodeMap_.erase(requestId);
    if (!isSetupOk() || !hasConnection())
        return;
    RequestError error;
    error.requestId = requestId;
    error.errorCode = errorCode;
    error.reasonPhrase = "subscribe register rejected";
    sendRequestError(error);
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

    registerNamespaceSubscription(subscribeNamespace);
}

void MoqSession::registerNamespaceSubscription(const SubscribeNamespace& subscribeNamespace)
{
    const auto result = sObs_->onSubscribeNamespace(this, subscribeNamespace);
    if (result != RequestErrorCode::NO_ERROR) {
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = subscribeNamespace.requestId;
        error.errorCode = result;
        error.reasonPhrase = "subscribe namespace register rejected";
        sendRequestError(error);
        return;
    }
    subNamespaceMap_.insert_or_assign(subscribeNamespace.requestId, PubSubInfo{{subscribeNamespace.trackNamespacePrefix, ""},
                                                                               true,
                                                                               subscribeNamespace.discoveryOnly,
                                                                               subscribeNamespace.filters,
                                                                               subscribeNamespace.forward});
    if (!isSetupOk() || !hasConnection())
        return;
    SubscribeNamespaceOk ok;
    ok.requestId = subscribeNamespace.requestId;
    sendSubscribeNamespaceOk(ok);
    sObs_->sendExistingTracks(this, subscribeNamespace);
}

bool MoqSession::sendSubscribe(Subscribe subscribe, std::optional<uint64_t> replaces)
{
    if (!isSetupOk() || !hasConnection()) {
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
    const uint64_t requestId = subscribe.requestId;

    if (requests_.addPending(requestId, requestKey, SubscribeContext{subscribe, replaces}) != Requests::AddResult::Added) {
        MOQ_LOG_INFO("{}[sendSubscribe] duplicate request, requestId:{} ftn:{}", logPreffix_, requestId, subscribe.fullTrackName.describe());
        return false;
    }
    if (!scheduleRequestTimeout(requestId, kSubscribeResponseTimeout)) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendSubscribe] schedule timeout failed, requestId:{} ftn:{}", logPreffix_, requestId, subscribe.fullTrackName.describe());
        return false;
    }

    moq::TrackRequest wire{requestId, subscribe.fullTrackName, {}};
    if (!subscribe.forward)
        wire.parameters.push_back({moq::ParameterType::FORWARD, uint64_t{0}});
    if (subscribe.priority != 128)
        wire.parameters.push_back({moq::ParameterType::SUBSCRIBER_PRIORITY, uint64_t{subscribe.priority}});
    if (subscribe.groupOrder != GroupOrder::Default)
        wire.parameters.push_back({moq::ParameterType::GROUP_ORDER, static_cast<uint64_t>(subscribe.groupOrder)});
    if (subscribe.newGroup)
        wire.parameters.push_back({moq::ParameterType::NEW_GROUP_REQUEST, *subscribe.newGroup});
    return openNativeRequest(requestId, {moq::Type::SUBSCRIBE, std::move(wire)});
}

void MoqSession::cancelPendingSubscribe(const FullTrackName& name)
{
    const auto pending = requests_.findByKey(makeTrackRequestKey(name));
    if (pending && requests_.take(pending->requestId))
        abortNativeRequest(pending->requestId);
}

std::optional<uint64_t> MoqSession::sendFetch(Fetch fetch, std::weak_ptr<Track> track)
{
    if (!admitResource())
        return std::nullopt;
    if (!isSetupOk() || !hasConnection()) {
        return std::nullopt;
    }

    fetch.requestId = requestId_;
    requestId_ += 2;
    const uint64_t requestId = fetch.requestId;
    const FullTrackName fullTrackName = fetch.range.fullTrackName;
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

    moq::TrackRequest wire{requestId, fullTrackName, {}};
    if (fetch.range.timeout)
        wire.parameters.push_back({moq::ParameterType::FILL_TIMEOUT, *fetch.range.timeout});
    if (fetch.subscriberPriority != 128)
        wire.parameters.push_back({moq::ParameterType::SUBSCRIBER_PRIORITY, uint64_t{fetch.subscriberPriority}});
    if (fetch.range.filter)
        wire.parameters.push_back({moq::ParameterType::LOCATION_FILTER, *fetch.range.filter});
    if (fetch.groupOrder != GroupOrder::Default)
        wire.parameters.push_back({moq::ParameterType::GROUP_ORDER, static_cast<uint64_t>(fetch.groupOrder)});
    const bool descending = fetch.groupOrder == GroupOrder::NewestFirst;
    if (descending)
        qService_->setFetchDescending(connId_, requestId, true);
    if (!openNativeRequest(requestId, {moq::Type::FETCH, std::move(wire)})) {
        if (descending)
            qService_->setFetchDescending(connId_, requestId, false);
        return std::nullopt;
    }
    if (!bindFetchTrack(requestId, fullTrackName, std::move(track), FetchDirection::Receive)) {
        requests_.takeAs<FetchRequestContext>(requestId);
        abortNativeRequest(requestId);
        if (descending)
            qService_->setFetchDescending(connId_, requestId, false);
        return std::nullopt;
    }
    return requestId;
}

void MoqSession::onFetchOk(const FetchOk& fetchOk)
{
    if (!isSetupOk() || !findFetchContext(fetchOk.requestId, FetchDirection::Receive)) {
        return;
    }
    auto context = requests_.takeAs<FetchRequestContext>(fetchOk.requestId);
    if (!context) {
        MOQ_LOG_WARN("{}[onFetchOk] requestId:{} not found", logPreffix_, fetchOk.requestId);
        return;
    }
    if (sObs_) {
        sObs_->onFetchOk(this, context->fetch.range.fullTrackName, fetchOk);
    }
}

void MoqSession::onFetchCancel(const FetchCancel& fetchCancel)
{
    if (!isSetupOk()) {
        return;
    }
    const auto* fetch = findFetchContext(fetchCancel.requestId, FetchDirection::Send);
    if (!fetch)
        return;
    const auto name = fetch->fullTrackName;
    clearFetchContext(fetchCancel.requestId, FetchDirection::Send);
    if (sObs_)
        sObs_->onFetchCancel(this, name, fetchCancel);
}

void MoqSession::onSubscribeOk(const SubscribeOk& subscribeOk)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeOk] status invalid", logPreffix_);
        return;
    }
    auto context = requests_.takeAs<SubscribeContext>(subscribeOk.requestId);
    if (!context) {
        MOQ_LOG_WARN("{}[onSubscribeOk] requestId:{} not found", logPreffix_, subscribeOk.requestId);
        return;
    }

    const FullTrackName& ftn = context->subscribe.fullTrackName;
    std::shared_ptr<Track> obs = sObs_ ? sObs_->onSubscribeOk(this, subscribeOk, context->subscribe, context->replaces) : nullptr;
    if (!obs) {
        MOQ_LOG_WARN("{}[onSubscribeOk] subscribe observer is null", logPreffix_);
        return;
    }
    bindTrackAlias(subscribeOk.trackAlias, subscribeOk.requestId, context->subscribe.tiid, std::move(obs));
    PubSubInfo binding{ftn, false};
    binding.groupOrder = context->subscribe.groupOrder;
    pubNodeMap_.insert_or_assign(subscribeOk.requestId, std::move(binding));
    MOQ_LOG_INFO("{}[onSubscribeOk] requestId:{} ftn:{} tiid:{}", logPreffix_, subscribeOk.requestId, ftn.describe(), context->subscribe.tiid);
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

void MoqSession::onRequestError(const RequestError& error)
{
    MOQ_LOG_INFO("{}[onRequestError] requestId:{}", logPreffix_, error.requestId);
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
        if (context->replaces)
            onPublishDone({*context->replaces, PublishDoneStatusCode::GOING_AWAY});
        else if (sObs_)
            sObs_->onSubscribeError(this, context->subscribe.fullTrackName, error.errorCode);
        return;
    }
    if (const auto* context = std::get_if<FetchRequestContext>(&failed->context)) {
        if (sObs_) {
            sObs_->onFetchError(this, context->fetch.range.fullTrackName, error);
        }
        return;
    }
}

void MoqSession::sendGoAway(const GoAway& goAway)
{
    if (goingAway_ || !hasConnection() || goAway.newSessionUri.size() > 8192)
        return;
    if (!sendNative(sendControlId_, {moq::Type::GOAWAY, moq::GoAway{goAway.newSessionUri, goAway.timeoutMs}}, false))
        return;
    goingAway_ = true;
    if (!goAway.timeoutMs)
        return;
    auto expire = [](MoqSession& session) {
        if (session.goingAway_ && session.hasConnection() && !session.requestStreams_.empty())
            session.closeConnection("goaway_timeout", static_cast<uint16_t>(ErrorCode::GOAWAY_TIMEOUT));
    };
    if (!scheduleOnReactor(std::chrono::milliseconds(std::min<uint64_t>(goAway.timeoutMs, UINT32_MAX)), expire))
        expire(*this);
}

void MoqSession::sendUnSubscribe(const FullTrackName& fullTrackName, const UnSubscribe& unSubscribe)
{
    abortNativeRequest(unSubscribe.requestId);
}

void MoqSession::sendRequestError(const RequestError& error)
{
    moq::RequestError response;
    response.reason = error.reasonPhrase;
    switch (error.errorCode) {
        case RequestErrorCode::UNSUPPORTED_EXTENSION:
            response.code = moq::RequestErrorCode::UNSUPPORTED_EXTENSION;
            break;
        case RequestErrorCode::INVALID_RANGE:
            response.code = moq::RequestErrorCode::INVALID_RANGE;
            break;
        case RequestErrorCode::NOT_SUPPORTED:
            response.code = moq::RequestErrorCode::NOT_SUPPORTED;
            break;
        case RequestErrorCode::TRACK_NOT_EXIST:
            response.code = moq::RequestErrorCode::DOES_NOT_EXIST;
            break;
        case RequestErrorCode::UNINTERESTED:
            response.code = moq::RequestErrorCode::UNINTERESTED;
            break;
        case RequestErrorCode::TIMEOUT:
            response.code = moq::RequestErrorCode::TIMEOUT;
            break;
        default:
            response.code = moq::RequestErrorCode::INTERNAL_ERROR;
            break;
    }
    replyNative(error.requestId, {moq::Type::REQUEST_ERROR, std::move(response)}, true);
}

bool MoqSession::sendFetchOk(const FetchOk& fetchOk)
{
    return replyNative(
        fetchOk.requestId,
        {moq::Type::FETCH_OK, moq::FetchOk{static_cast<uint8_t>(fetchOk.endOfTrack), fetchOk.endLocation,
                                           requestStreams_.includeProperties(fetchOk.requestId) ? fetchOk.properties : moq::Properties{}}},
        false);
}

void MoqSession::sendFetchCancel(const FetchCancel& fetchCancel)
{
    if (!findFetchContext(fetchCancel.requestId, FetchDirection::Receive))
        return;
    abortNativeRequest(fetchCancel.requestId);
    clearFetchContext(fetchCancel.requestId, FetchDirection::Receive);
}

void MoqSession::sendSubscribeOk(SubscribeOk subscribeOk)
{
    if (auto sub = subNodeMap_.find(subscribeOk.requestId); sub != subNodeMap_.end())
        sub->second.waitingForPublisher = false;
    moq::SubscribeOk response{subscribeOk.trackAlias, {}, {}};
    if (requestStreams_.includeProperties(subscribeOk.requestId))
        response.properties = std::move(subscribeOk.properties);
    if (subscribeOk.largest)
        response.parameters.push_back({moq::ParameterType::LARGEST_OBJECT, *subscribeOk.largest});
    replyNative(subscribeOk.requestId, {moq::Type::SUBSCRIBE_OK, std::move(response)});
}

void MoqSession::sendNamespace(uint64_t id, const TrackNamespace& suffix, bool done)
{
    replyNative(id, {done ? moq::Type::NAMESPACE_DONE : moq::Type::NAMESPACE, suffix});
}

void MoqSession::sendSubscribeNamespaceOk(SubscribeNamespaceOk subscribeNamespaceOk)
{
    replyNative(subscribeNamespaceOk.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

void MoqSession::sendPublishNamespaceOk(PublishNamespaceOk publishNamespaceOk)
{
    replyNative(publishNamespaceOk.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

/* ==================== media ==================== */

MoqSession::ReceivedMedia* MoqSession::acceptMediaStream(MediaStreamContext context)
{
    if (!acceptInput(context.id, context.beforeSetup))
        return nullptr;
    auto& stream = recvStreams_[context.id];
    stream.id = context.id;
    return stream.ignored || stream.finished ? nullptr : &stream;
}

MoqSession::PublishAliasInstance* MoqSession::findPublication(uint64_t alias, std::optional<uint64_t> publication)
{
    auto it = trackMap_.find(alias);
    if (it == trackMap_.end() || (publication && it->second.publication != *publication))
        return nullptr;
    return &it->second;
}

void MoqSession::onSubgroupBegin(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupOptions& options, uint64_t publication)
{
    auto* stream = acceptMediaStream(context);
    if (!stream || stream->publication)
        return;
    const auto alias = subgroup.trackAlias.value;
    auto* binding = findPublication(alias, publication);
    if (!binding || binding->notified) {
        stream->ignored = true;
        return;
    }

    stream->alias = alias;
    stream->publication = publication;
    ++binding->startedStreams;
    binding->openStreams.insert(context.id);
    MOQ_LOG_DEBUG("{}[onSubgroupBegin] {} tiid:{}", logPreffix_, subgroup.logString(), binding->tiid);
    binding->track->onSubgroupBegin(subgroup, options);
    advancePublication(alias);
}

std::shared_ptr<Track> MoqSession::findTrackByAlias(TrackAlias alias, const ReceivedMedia* stream)
{
    if (!stream || !stream->publication || stream->alias != alias.value)
        return nullptr;
    auto* binding = findPublication(alias.value, stream->publication);
    return binding ? binding->track : nullptr;
}

void MoqSession::onObjectHeader(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream))
        track->onObjectHeader(subgroup, object);
}

void MoqSession::onObjectStatus(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream))
        track->onObjectStatus(subgroup, object);
}

void MoqSession::onObjectPayload(MediaStreamContext context,
                                 const SubgroupHeader& subgroup,
                                 const SubgroupObjectHeader& object,
                                 const uint8_t* data,
                                 size_t size,
                                 bool complete,
                                 bool fin)
{
    const auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream))
        track->onObjectPayload(subgroup, object, data, size, complete, fin);
}

void MoqSession::onEndOfStream(MediaStreamContext context, const SubgroupHeader& subgroup)
{
    auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream)) {
        stream->finished = true;
        const auto ended = *stream;
        track->onEndOfStream(subgroup);
        retireMediaStream(ended);
    }
}

void MoqSession::onObjectDatagram(const DatagramObjectHeader& header,
                                  const uint8_t* data,
                                  size_t size,
                                  std::optional<uint64_t> publication,
                                  bool beforeSetup)
{
    if (!connectionAlive_)
        return;
    if (connectionType_ == ConnectionType::WebSocket && (beforeSetup || !isSetupOk())) {
        closeConnection("websocket_before_setup", 4001);
        return;
    }
    // A preceding PUBLISH may have bound the alias while this datagram was queued.
    if (auto* binding = findPublication(header.trackAlias.value, publication)) {
        MOQ_LOG_DEBUG("{}[onObjectDatagram] {} sz:{} tiid:{}", logPreffix_, header.logString(), size, binding->tiid);
        binding->track->onDatagram(header, data, size);
    }
}

bool MoqSession::bindFetchTrack(uint64_t requestId, const FullTrackName& name, std::weak_ptr<Track> track, FetchDirection direction)
{
    if (track.expired())
        return false;
    return fetches_.try_emplace(requestId, FetchContext{name, std::move(track), direction}).second;
}

const MoqSession::FetchContext* MoqSession::findFetchContext(uint64_t requestId, FetchDirection direction) const
{
    auto it = fetches_.find(requestId);
    return it != fetches_.end() && it->second.direction == direction ? &it->second : nullptr;
}

std::shared_ptr<Track> MoqSession::findTrackByFetchRequestId(uint64_t requestId, FetchDirection direction)
{
    const auto* fetch = findFetchContext(requestId, direction);
    if (!fetch)
        return {};
    auto track = fetch->track.lock();
    if (!track)
        clearFetchContext(requestId, direction);
    return track;
}

void MoqSession::clearFetchContext(uint64_t requestId, FetchDirection direction)
{
    auto it = fetches_.find(requestId);
    if (it == fetches_.end() || it->second.direction != direction)
        return;
    if (direction == FetchDirection::Receive) {
        requests_.takeAs<FetchRequestContext>(requestId);
        if (hasConnection())
            qService_->setFetchDescending(connId_, requestId, false);
    }
    fetches_.erase(it);
    // A Fill can share the live subscription's request stream.
    if (!subNodeMap_.count(requestId)) {
        if (auto request = requestStreams_.take(requestId); request && hasConnection()) {
            if (qService_->sendStream(connId_, request->streamId, nullptr, 0, true) < 0)
                qService_->closeStream(connId_, request->streamId);
        }
    }
}

MoqSession::ReceivedMedia* MoqSession::acceptFetchStream(MediaStreamContext context)
{
    auto* stream = acceptMediaStream(context);
    return stream && !stream->publication ? stream : nullptr;
}

void MoqSession::onFetchStreamBegin(MediaStreamContext context, uint64_t requestId)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchStreamBegin(this, requestId, context.id);
    else
        MOQ_LOG_WARN("{}[onFetchStreamBegin] requestId:{} has no Track route", logPreffix_, requestId);
}

void MoqSession::onFetchObjectHeader(MediaStreamContext context, uint64_t requestId, const FetchObjectHeader& object)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchObjectHeader(this, requestId, context.id, object);
}

void MoqSession::onFetchObjectStatus(MediaStreamContext context, uint64_t requestId, const FetchObjectHeader& object)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchObjectStatus(this, requestId, context.id, object);
}

void MoqSession::onFetchObjectPayload(MediaStreamContext context,
                                      uint64_t requestId,
                                      const FetchObjectHeader& object,
                                      const uint8_t* data,
                                      size_t size,
                                      bool complete,
                                      bool fin)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchObjectPayload(this, requestId, context.id, object, data, size, complete, fin);
}

void MoqSession::onFetchStreamEnd(MediaStreamContext context, uint64_t requestId)
{
    auto* stream = acceptFetchStream(context);
    if (!stream)
        return;
    stream->finished = true;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchStreamEnd(this, requestId, context.id);
}

void MoqSession::onFetchStreamInterrupted(StreamId, uint64_t requestId)
{
    const auto* fetch = findFetchContext(requestId, FetchDirection::Receive);
    if (!connectionAlive_ || !sObs_ || !fetch)
        return;
    RequestError error;
    error.requestId = requestId;
    error.errorCode = RequestErrorCode::INTERNAL_ERROR;
    error.reasonPhrase = "Fetch response stream closed before FIN";
    // A reset can arrive either before or after FETCH_OK removed the pending request.
    const auto name = fetch->fullTrackName;
    clearFetchContext(requestId, FetchDirection::Receive);
    sObs_->onFetchError(this, name, error);
}

void MoqSession::onFetchSendResult(uint64_t requestId, bool success)
{
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Send))
        track->onFetchSendResult(this, requestId, success);
}

bool MoqSession::relayFetchStreamBegin(uint64_t requestId)
{
    return hasConnection() && findFetchContext(requestId, FetchDirection::Send) && qService_->relayFetchStreamBegin(connId_, requestId) > 0;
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

void MoqSession::abortFetchStream(uint64_t requestId, ResetStreamErrorCode reason)
{
    if (connectionAlive_)
        qService_->relayFetchAbort(connId_, requestId, static_cast<uint64_t>(reason));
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
    if (!sink)
        return 0;
    const auto sent = qService_->relayEndOfStream(connId_, *sink);
    if (sink->deadline != moq::Clock::time_point::max()) {
        const auto delay = std::chrono::ceil<std::chrono::milliseconds>(sink->deadline - moq::Clock::now());
        const auto expire = [group = *sink](MoqSession& session) {
            if (session.hasConnection())
                session.qService_->expireSubgroup(session.connId_, group);
        };
        if (delay.count() <= 0 || !scheduleOnReactor(delay, expire))
            expire(*this);
    }
    return std::max<ssize_t>(0, sent);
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

bool MoqSession::ownsInboundAlias(uint64_t alias, uint64_t publication) const
{
    auto it = trackMap_.find(alias);
    return it != trackMap_.end() && it->second.publication == publication;
}

void MoqSession::bindTrackAlias(TrackAlias alias, uint64_t requestId, const std::string& tiid, std::shared_ptr<Track> track)
{
    const auto publication = ++nextInboundPublication_;
    trackMap_[alias.value] = {std::move(track), tiid, requestId, publication};
    qService_->bindInboundAlias(connId_, alias.value, publication);
}

void MoqSession::unbindTrackAlias(TrackAlias alias, uint64_t requestId)
{
    auto it = trackMap_.find(alias.value);
    if (it == trackMap_.end() || it->second.requestId != requestId)
        return;
    if (connectionAlive_)
        qService_->unbindInboundAlias(connId_, alias.value, it->second.publication);
    if (connectionAlive_) {
        if (auto request = requestStreams_.take(requestId))
            qService_->closeStream(connId_, request->streamId);
    }
    trackMap_.erase(it);
}

void MoqSession::clearSubContext(const std::string& fullTrackName, uint64_t requestId)
{
    MOQ_LOG_INFO("{}[clearSubContext] fullTrackName:{} requestId:{}", logPreffix_, fullTrackName, requestId);

    requestStreams_.take(requestId);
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
