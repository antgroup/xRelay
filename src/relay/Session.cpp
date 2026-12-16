// SPDX-License-Identifier: MIT
#include "relay/Session.h"
#include "protocol/MediaCallback.h"
#include "protocol/MoqStream.h"
#include "relay/Relay.h"
#include "relay/RelayTypes.h"
#include "relay/Track.h"
#include "spdlog/spdlog.h"
#include "util/Logger.h"
#include "util/Util.h"
#include <CJsonObject.hpp>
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

Session::Session(uint64_t sessionId,
                 size_t maxSessionResources,
                 SessionRole localRole,
                 RequestScheduler requestScheduler,
                 RequestExecutor requestExecutor)
    : maxSessionResources_(maxSessionResources), requests_(localRole == SessionRole::Server ? 1 : 0), requestScheduler_(std::move(requestScheduler)),
      requestExecutor_(std::move(requestExecutor)), localRole_(localRole), bizSession_(*this)
{
    sessionId_ = sessionId;

    updateLogPrefix();
    sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
}

Session::~Session()
{
    MOQ_LOG_INFO("{}[~Session] deconstructor begin", logPreffix_);
    sObs_ = nullptr;
    channelMap_.clear();
    recvStreams_.clear();

    // Connections are closed by the xquic onConnectionDestroy callback or an explicit session closeConnection call.
    connectionAlive_ = false;
    MOQ_LOG_INFO("{}[~Session] deconstructor end", logPreffix_);
}

void Session::clearTrack()
{
    MOQ_LOG_INFO("{}[clearTrack] start", logPreffix_);
    if (sObs_) {
        sObs_->clearTrack(this);
        for (const auto& pending :
             requests_.takePendingIf([](const auto& context) { return std::holds_alternative<RequestManager::SubscribeContext>(context); })) {
            sObs_->onSubscribeError(this, std::get<RequestManager::SubscribeContext>(pending.context).subscribe.fullTrackName,
                                    RequestErrorCode::TRACK_NOT_EXIST);
        }
    }
    requests_.clearStreams();
    authTokens_ = {};
    pubNodeMap_.clear();
    subNodeMap_.clear();
    fetches_.clear();
    pubNamespaceMap_.clear();
    subNamespaceMap_.clear();
    MOQ_LOG_INFO("{}[clearTrack] end", logPreffix_);
}

void Session::closeConnection(const std::string& reason, uint16_t closeCode)
{
    closeReasonCode_ = reason;
    status_ = SessionStatusClosed;
    bizSession_.onSessionClosing();
    MOQ_LOG_INFO("{}[closeConnection] reason={}", logPreffix_, reason);
    if (connectionAlive_) {
        transport_->closeConnection(connId_, closeCode);
        connectionAlive_ = false;
        MOQ_LOG_INFO("{}[closeConnection] close", logPreffix_);
    }
}

void Session::attachConnection(Transport* service, uint64_t connId, ConnectionType type)
{
    transport_ = service;
    connId_ = connId;
    connectionType_ = type;
    connectionAlive_ = true;
}

void Session::detachConnection()
{
    connectionAlive_ = false;
    status_ = SessionStatusClosed;
    sendControlId_ = receiveControlId_ = 0;
    peerGoingAway_ = false;
    bizSession_.onDetached();
    bidiChannelVersion_ = 0;
}

void Session::setSignalObserver(SessionSignalObserver* obs)
{
    sObs_ = obs;
}

void Session::sendSetup()
{
    sendControlId_ = transport_->openStream(connId_, MCUniStream);
    if (!sendControlId_ || !sendNative(sendControlId_,
                                       {moq::Type::SETUP, moq::Setup{{{4, moq::AuthTokenCache::capacity},
                                                                      {6, moq::kMaxFilterRanges},
                                                                      {7, std::string("xRelay")},
                                                                      {PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION}}}},
                                       false))
        closeConnection("setup_send_failed");
}

bool Session::sendNative(StreamId stream, const moq::Message& message, bool fin)
{
    if (!hasConnection())
        return false;
    auto n = moq::encodeMessage(sendBuffer_.get(), sendBufferSize_, message);
    if (!n && sendBufferSize_ < UINT16_MAX + 11u) {
        sendBufferSize_ = UINT16_MAX + 11u;
        sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
        n = moq::encodeMessage(sendBuffer_.get(), sendBufferSize_, message);
    }
    if (n && transport_->sendStream(connId_, stream, sendBuffer_.get(), n, fin) == static_cast<ssize_t>(n))
        return true;
    transport_->closeStream(connId_, stream);
    return false;
}

void Session::handleSetup(StreamId stream, const moq::Setup& setup)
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
    transport_->setSessionReady(connId_);
    if (sObs_)
        sObs_->onClientSetup(this);
}

void Session::handleGoAway(StreamId stream, const moq::GoAway& goAway)
{
    if (stream == receiveControlId_) {
        peerGoingAway_ = true;
        return;
    }
    auto* request = requests_.forStream(stream);
    if (!request || goingAway_ || peerGoingAway_)
        return;
    const auto id = request->requestId;
    // Wait for transport close before replacing a subscription or offer.
    if ((id & 1) && !findFetchContext(id, FetchDirection::Receive)) {
        request->reissueOnClose = true;
        transport_->closeStream(connId_, stream, static_cast<uint64_t>(ResetStreamErrorCode::CANCELLED));
        return;
    }
    handleRequestGoAway(id, goAway);
}

void Session::onMoqMessage(StreamId stream, const moq::Message& message)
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

void Session::onStreamOpenFailed(uint64_t, StreamId streamId, MCStreamType)
{
    if (!connectionAlive_)
        return;
    if (streamId == sendControlId_)
        closeConnection("control_stream_open_failed");
    else {
        if (auto* request = requests_.forStream(streamId)) {
            auto pending = requests_.find(request->requestId);
            if (pending && std::holds_alternative<RequestManager::PublishContext>(pending->context))
                sendPublishSkipped(std::get<RequestManager::PublishContext>(pending->context).publish.fullTrackName);
        }
        closeNativeRequest(streamId);
    }
}

void Session::onStreamClose(uint64_t, StreamId streamId, const StreamCloseStats&)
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

void Session::onProtocolViolation(uint64_t, StreamId, bool, const char* reason, uint16_t code)
{
    if (connectionAlive_)
        closeConnection(reason, code);
}

bool Session::acceptInput(StreamId id, bool beforeSetup)
{
    if (!connectionAlive_)
        return false;
    if (connectionType_ == ConnectionType::WebSocket && beforeSetup) {
        closeConnection("websocket_before_setup", 4001);
        return false;
    }
    return true;
}

void Session::onStreamData(uint64_t, StreamId streamId, const uint8_t* data, size_t len, bool end, bool before)
{
    if (!acceptInput(streamId, before))
        return;
    if (!isSetupOk() || !isBidiChannelEnabled()) {
        transport_->closeStream(connId_, streamId);
        return;
    }
    bizSession_.handleStreamCreate(streamId);
    bizSession_.handleStreamData(streamId, data, len, end);
}

Session::RequestKey Session::makeTrackRequestKey(const FullTrackName& fullTrackName)
{
    return "track:" + fullTrackName.describe();
}

Session::RequestKey Session::makeUserTrackRequestKey(const FullTrackName& fullTrackName)
{
    return "user:" + logPreffix_ + "|ftn:" + fullTrackName.describe();
}

Session::RequestKey Session::makeFetchRequestKey(uint64_t requestId) const
{
    return "fetch:" + std::to_string(requestId);
}

bool Session::admitResource(std::optional<uint64_t> requestId)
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
    if (resources >= maxSessionResources_) {
        closeConnection("resource_limit");
        return false;
    }
    return true;
}

void Session::onPublishNamespace(const PublishNamespace& publishNamespace)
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

void Session::onPublishNamespaceDone(const PublishNamespaceDone& publishNamespaceDone)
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
        MOQ_LOG_WARN("{}[onPublishNamespaceDone] namespace was not published, ns:{}", logPreffix_, publishNamespaceDone.trackNamespace.describe());
    }
}

void Session::onPublish(const Publish& publish)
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
    if (!relay::extractSeqTimestamp(normalizedPublish.params).has_value()) {
        relay::upsertSeqTimestamp(normalizedPublish.params, relay::currentTimeMillis());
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

TrackAlias Session::downstreamAlias(const FullTrackName& name, uint64_t generation)
{
    auto channel = channelMap_.find(name.describe());
    if (channel != channelMap_.end() && channel->second.generation == generation)
        return channel->second.mockAlias;
    auto pending = requests_.findByKey(makeUserTrackRequestKey(name));
    if (pending) {
        auto* publish = std::get_if<RequestManager::PublishContext>(&pending->context);
        if (publish && publish->generation == generation)
            return publish->publish.trackAlias;
    }
    return TrackAlias(nextTrackAlias_++);
}

bool Session::bindAliasChannel(const FullTrackName& fullTrackName,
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
    channelIt->second.tiid = relay::hash6(channelKey);
    MOQ_LOG_INFO("{}[bindAliasChannel] ftn:{} sourceAlias:{} mockAlias:{} trackId:{} requestId:{} channelMap size:{}", logPreffix_, channelKey,
                 sourceAlias.value, mockAlias.value, fullTrackName.trackName, requestId, channelMap_.size());
    return true;
}

bool Session::scheduleOnReactor(std::chrono::milliseconds delay, std::function<void(Session&)> callback)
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

bool Session::scheduleRequestTimeout(uint64_t requestId, std::chrono::milliseconds timeout)
{
    return scheduleOnReactor(timeout, [requestId](Session& session) { session.onRequestTimeout(requestId); });
}

std::optional<RequestManager::Entry> Session::cancelPendingRequest(uint64_t id)
{
    auto cancelled = requests_.cancelPending(id);
    if (!cancelled)
        return std::nullopt;
    if (cancelled->stream && hasConnection())
        transport_->closeStream(connId_, *cancelled->stream);
    return std::move(cancelled->pending);
}

void Session::onRequestTimeout(uint64_t requestId)
{
    if (auto sub = subNodeMap_.find(requestId); sub != subNodeMap_.end() && sub->second.waitingForPublisher) {
        sendRequestError({requestId, RequestErrorCode::TIMEOUT, "publisher wait expired"});
        onUnSubscribe(UnSubscribe{requestId});
        return;
    }
    auto timedOut = cancelPendingRequest(requestId);
    if (!timedOut)
        return;
    MOQ_LOG_WARN("{}[onRequestTimeout] requestId:{} key:{}", logPreffix_, requestId, timedOut->dedupKey.value_or(""));
    if (const auto* subscribe = std::get_if<RequestManager::SubscribeContext>(&timedOut->context)) {
        if (subscribe->replaces)
            onPublishDone({*subscribe->replaces, PublishDoneStatusCode::GOING_AWAY});
        else if (sObs_)
            sObs_->onSubscribeError(this, subscribe->subscribe.fullTrackName, RequestErrorCode::TIMEOUT);
        return;
    }
    if (const auto* fetch = std::get_if<RequestManager::FetchRequestContext>(&timedOut->context)) {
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

void Session::sendPublishSkipped(const FullTrackName& name)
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

uint64_t Session::sendPublish(Publish publish)
{
    bool withProperties = true;
    for (const auto& [id, sub] : subNamespaceMap_) {
        if (sub.discoveryOnly || !publish.fullTrackName.trackNamespace.startsWith(sub.fullTrackName.trackNamespace))
            continue;
        if (sub.filters && !sub.filters->matches(publish.properties))
            return 0;
        withProperties = requests_.includeProperties(id);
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
    auto sourceSeqTimestampOpt = relay::extractSeqTimestamp(publish.params);
    uint64_t sourceSeqTimestamp = sourceSeqTimestampOpt.value_or(relay::currentTimeMillis());
    TrackAlias sourceAlias = publish.trackAlias;
    TrackAlias mockAlias = downstreamAlias(publish.fullTrackName, sourceSeqTimestamp);

    publish.requestId = requests_.allocateId();
    publish.trackAlias = mockAlias;
    publish.groupOrder = GroupOrder::OldestFirst;
    const uint64_t requestId = publish.requestId;

    if (requests_.addPending(requestId, requestKey, RequestManager::PublishContext{publish, sourceAlias, sourceSeqTimestamp}) !=
        RequestManager::AddResult::Added) {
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

void Session::onPublishOk(const PublishOk& publishOk)
{
    MOQ_LOG_INFO("{}[onPublishOk] requestId:{}", logPreffix_, publishOk.requestId);
    if (!isSetupOk()) {
        return;
    }
    auto context = requests_.takeAs<RequestManager::PublishContext>(publishOk.requestId);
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

void Session::onPublishDone(PublishDone publishDone)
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

void Session::retireMediaStream(const ReceivedMedia& stream)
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

void Session::advancePublication(uint64_t alias, bool expire)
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

void Session::sendPublishDone(const FullTrackName& fullTrackName, const TrackAlias& alias, PublishDone publishDone)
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
        auto count = transport_->subgroupCount(connId_, ait->second.mockAlias.value);
        if (!count) {
            closeConnection("subgroup_count_unavailable");
            return;
        }
        publishDone.streamCount = *count;
    }

    moq::PublishDone done{static_cast<uint64_t>(publishDone.statusCode), publishDone.streamCount, publishDone.reasonPhrase};
    replyNative(publishDone.requestId, {moq::Type::PUBLISH_DONE, std::move(done)}, true);
}

void Session::onSubscribe(const Subscribe& subscribe)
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
        if (!relay::extractSeqTimestamp(normalizedSubscribe.params).has_value()) {
            relay::upsertSeqTimestamp(normalizedSubscribe.params, relay::currentTimeMillis());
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

void Session::onSubscribeUpdate(const SubscribeUpdate& subscribeUpdate)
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

void Session::onFetch(const Fetch& fetch)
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

void Session::rejectSubscribe(uint64_t requestId, RequestErrorCode errorCode)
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

void Session::onSubscribeNamespace(const SubscribeNamespace& subscribeNamespace)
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

void Session::registerNamespaceSubscription(const SubscribeNamespace& subscribeNamespace)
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

bool Session::sendSubscribe(Subscribe subscribe, std::optional<uint64_t> replaces)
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

    subscribe.requestId = requests_.allocateId();
    const uint64_t requestId = subscribe.requestId;

    if (requests_.addPending(requestId, requestKey, RequestManager::SubscribeContext{subscribe, replaces}) != RequestManager::AddResult::Added) {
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

void Session::cancelPendingSubscribe(const FullTrackName& name)
{
    const auto pending = requests_.findByKey(makeTrackRequestKey(name));
    if (pending)
        cancelPendingRequest(pending->requestId);
}

std::optional<uint64_t> Session::sendFetch(Fetch fetch, std::weak_ptr<Track> track)
{
    if (!admitResource())
        return std::nullopt;
    if (!isSetupOk() || !hasConnection()) {
        return std::nullopt;
    }

    fetch.requestId = requests_.allocateId();
    const uint64_t requestId = fetch.requestId;
    const FullTrackName fullTrackName = fetch.range.fullTrackName;
    const RequestKey requestKey = makeFetchRequestKey(requestId);
    if (requests_.addPending(requestId, requestKey, RequestManager::FetchRequestContext{fetch}) != RequestManager::AddResult::Added) {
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
        transport_->setFetchDescending(connId_, requestId, true);
    if (!openNativeRequest(requestId, {moq::Type::FETCH, std::move(wire)})) {
        if (descending)
            transport_->setFetchDescending(connId_, requestId, false);
        return std::nullopt;
    }
    if (!bindFetchTrack(requestId, fullTrackName, std::move(track), FetchDirection::Receive)) {
        requests_.takeAs<RequestManager::FetchRequestContext>(requestId);
        abortNativeRequest(requestId);
        if (descending)
            transport_->setFetchDescending(connId_, requestId, false);
        return std::nullopt;
    }
    return requestId;
}

void Session::onFetchOk(const FetchOk& fetchOk)
{
    if (!isSetupOk() || !findFetchContext(fetchOk.requestId, FetchDirection::Receive)) {
        return;
    }
    auto context = requests_.takeAs<RequestManager::FetchRequestContext>(fetchOk.requestId);
    if (!context) {
        MOQ_LOG_WARN("{}[onFetchOk] requestId:{} not found", logPreffix_, fetchOk.requestId);
        return;
    }
    if (sObs_) {
        sObs_->onFetchOk(this, context->fetch.range.fullTrackName, fetchOk);
    }
}

void Session::onFetchCancel(const FetchCancel& fetchCancel)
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

void Session::onSubscribeOk(const SubscribeOk& subscribeOk)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeOk] status invalid", logPreffix_);
        return;
    }
    auto context = requests_.takeAs<RequestManager::SubscribeContext>(subscribeOk.requestId);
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

void Session::onUnSubscribe(const UnSubscribe& unSubscribe)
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

void Session::onRequestError(const RequestError& error)
{
    MOQ_LOG_INFO("{}[onRequestError] requestId:{}", logPreffix_, error.requestId);
    auto failed = requests_.take(error.requestId);
    if (!failed) {
        MOQ_LOG_WARN("{}[onRequestError] requestId:{} not found", logPreffix_, error.requestId);
        return;
    }

    if (const auto* context = std::get_if<RequestManager::PublishContext>(&failed->context)) {
        MOQ_LOG_INFO("{}[onRequestError] publish failed, requestId:{} ftn:{}", logPreffix_, error.requestId,
                     context->publish.fullTrackName.describe());
        return;
    }
    if (const auto* context = std::get_if<RequestManager::SubscribeContext>(&failed->context)) {
        MOQ_LOG_INFO("{}[onRequestError] subscribe failed, requestId:{} ftn:{}", logPreffix_, error.requestId,
                     context->subscribe.fullTrackName.describe());
        if (context->replaces)
            onPublishDone({*context->replaces, PublishDoneStatusCode::GOING_AWAY});
        else if (sObs_)
            sObs_->onSubscribeError(this, context->subscribe.fullTrackName, error.errorCode);
        return;
    }
    if (const auto* context = std::get_if<RequestManager::FetchRequestContext>(&failed->context)) {
        if (sObs_) {
            sObs_->onFetchError(this, context->fetch.range.fullTrackName, error);
        }
        return;
    }
}

void Session::sendGoAway(const GoAway& goAway)
{
    if (goingAway_ || !hasConnection() || goAway.newSessionUri.size() > 8192)
        return;
    if (!sendNative(sendControlId_, {moq::Type::GOAWAY, moq::GoAway{goAway.newSessionUri, goAway.timeoutMs}}, false))
        return;
    goingAway_ = true;
    if (!goAway.timeoutMs)
        return;
    auto expire = [](Session& session) {
        if (session.goingAway_ && session.hasConnection() && !session.requests_.streamsEmpty())
            session.closeConnection("goaway_timeout", static_cast<uint16_t>(ErrorCode::GOAWAY_TIMEOUT));
    };
    if (!scheduleOnReactor(std::chrono::milliseconds(std::min<uint64_t>(goAway.timeoutMs, UINT32_MAX)), expire))
        expire(*this);
}

void Session::sendUnSubscribe(const FullTrackName& fullTrackName, const UnSubscribe& unSubscribe)
{
    abortNativeRequest(unSubscribe.requestId);
}

void Session::sendRequestError(const RequestError& error)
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

bool Session::sendFetchOk(const FetchOk& fetchOk)
{
    return replyNative(fetchOk.requestId,
                       {moq::Type::FETCH_OK, moq::FetchOk{static_cast<uint8_t>(fetchOk.endOfTrack), fetchOk.endLocation,
                                                          requests_.includeProperties(fetchOk.requestId) ? fetchOk.properties : moq::Properties{}}},
                       false);
}

void Session::sendFetchCancel(const FetchCancel& fetchCancel)
{
    if (!findFetchContext(fetchCancel.requestId, FetchDirection::Receive))
        return;
    abortNativeRequest(fetchCancel.requestId);
    clearFetchContext(fetchCancel.requestId, FetchDirection::Receive);
}

void Session::sendSubscribeOk(SubscribeOk subscribeOk)
{
    if (auto sub = subNodeMap_.find(subscribeOk.requestId); sub != subNodeMap_.end())
        sub->second.waitingForPublisher = false;
    moq::SubscribeOk response{subscribeOk.trackAlias, {}, {}};
    if (requests_.includeProperties(subscribeOk.requestId))
        response.properties = std::move(subscribeOk.properties);
    if (subscribeOk.largest)
        response.parameters.push_back({moq::ParameterType::LARGEST_OBJECT, *subscribeOk.largest});
    replyNative(subscribeOk.requestId, {moq::Type::SUBSCRIBE_OK, std::move(response)});
}

void Session::sendNamespace(uint64_t id, const TrackNamespace& suffix, bool done)
{
    replyNative(id, {done ? moq::Type::NAMESPACE_DONE : moq::Type::NAMESPACE, suffix});
}

void Session::sendSubscribeNamespaceOk(SubscribeNamespaceOk subscribeNamespaceOk)
{
    replyNative(subscribeNamespaceOk.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

void Session::sendPublishNamespaceOk(PublishNamespaceOk publishNamespaceOk)
{
    replyNative(publishNamespaceOk.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

/* ==================== media ==================== */

Session::ReceivedMedia* Session::acceptMediaStream(MediaStreamContext context)
{
    if (!acceptInput(context.id, context.beforeSetup))
        return nullptr;
    auto& stream = recvStreams_[context.id];
    stream.id = context.id;
    return stream.ignored || stream.finished ? nullptr : &stream;
}

Session::PublishAliasInstance* Session::findPublication(uint64_t alias, std::optional<uint64_t> publication)
{
    auto it = trackMap_.find(alias);
    if (it == trackMap_.end() || (publication && it->second.publication != *publication))
        return nullptr;
    return &it->second;
}

void Session::onSubgroupBegin(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupOptions& options, uint64_t publication)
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

std::shared_ptr<Track> Session::findTrackByAlias(TrackAlias alias, const ReceivedMedia* stream)
{
    if (!stream || !stream->publication || stream->alias != alias.value)
        return nullptr;
    auto* binding = findPublication(alias.value, stream->publication);
    return binding ? binding->track : nullptr;
}

void Session::onObjectHeader(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream))
        track->onObjectHeader(subgroup, object);
}

void Session::onObjectStatus(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream))
        track->onObjectStatus(subgroup, object);
}

void Session::onObjectPayload(MediaStreamContext context,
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

void Session::onEndOfStream(MediaStreamContext context, const SubgroupHeader& subgroup)
{
    auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream)) {
        stream->finished = true;
        const auto ended = *stream;
        track->onEndOfStream(subgroup);
        retireMediaStream(ended);
    }
}

void Session::onObjectDatagram(const DatagramObjectHeader& header,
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

bool Session::bindFetchTrack(uint64_t requestId, const FullTrackName& name, std::weak_ptr<Track> track, FetchDirection direction)
{
    if (track.expired())
        return false;
    return fetches_.try_emplace(requestId, FetchContext{name, std::move(track), direction}).second;
}

const Session::FetchContext* Session::findFetchContext(uint64_t requestId, FetchDirection direction) const
{
    auto it = fetches_.find(requestId);
    return it != fetches_.end() && it->second.direction == direction ? &it->second : nullptr;
}

std::shared_ptr<Track> Session::findTrackByFetchRequestId(uint64_t requestId, FetchDirection direction)
{
    const auto* fetch = findFetchContext(requestId, direction);
    if (!fetch)
        return {};
    auto track = fetch->track.lock();
    if (!track)
        clearFetchContext(requestId, direction);
    return track;
}

void Session::clearFetchContext(uint64_t requestId, FetchDirection direction)
{
    auto it = fetches_.find(requestId);
    if (it == fetches_.end() || it->second.direction != direction)
        return;
    if (direction == FetchDirection::Receive) {
        requests_.takeAs<RequestManager::FetchRequestContext>(requestId);
        if (hasConnection())
            transport_->setFetchDescending(connId_, requestId, false);
    }
    fetches_.erase(it);
    // A Fill can share the live subscription's request stream.
    if (!subNodeMap_.count(requestId)) {
        if (auto request = requests_.unbind(requestId); request && hasConnection()) {
            if (transport_->sendStream(connId_, request->streamId, nullptr, 0, true) < 0)
                transport_->closeStream(connId_, request->streamId);
        }
    }
}

Session::ReceivedMedia* Session::acceptFetchStream(MediaStreamContext context)
{
    auto* stream = acceptMediaStream(context);
    return stream && !stream->publication ? stream : nullptr;
}

void Session::onFetchStreamBegin(MediaStreamContext context, uint64_t requestId)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchStreamBegin(this, requestId, context.id);
    else
        MOQ_LOG_WARN("{}[onFetchStreamBegin] requestId:{} has no Track route", logPreffix_, requestId);
}

void Session::onFetchObjectHeader(MediaStreamContext context, uint64_t requestId, const FetchObjectHeader& object)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchObjectHeader(this, requestId, context.id, object);
}

void Session::onFetchObjectStatus(MediaStreamContext context, uint64_t requestId, const FetchObjectHeader& object)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchObjectStatus(this, requestId, context.id, object);
}

void Session::onFetchObjectPayload(MediaStreamContext context,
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

void Session::onFetchStreamEnd(MediaStreamContext context, uint64_t requestId)
{
    auto* stream = acceptFetchStream(context);
    if (!stream)
        return;
    stream->finished = true;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->receiveFetchStreamEnd(this, requestId, context.id);
}

void Session::onFetchStreamInterrupted(StreamId, uint64_t requestId)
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

void Session::onFetchSendResult(uint64_t requestId, bool success)
{
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Send))
        track->onFetchSendResult(this, requestId, success);
}

bool Session::relayFetchStreamBegin(uint64_t requestId)
{
    return hasConnection() && findFetchContext(requestId, FetchDirection::Send) && transport_->relayFetchStreamBegin(connId_, requestId) > 0;
}

int Session::relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& objectHeader)
{
    return hasConnection() ? transport_->relayFetchObjectHeader(connId_, requestId, objectHeader) : -1;
}

int Session::relayFetchObjectStatus(uint64_t requestId, const FetchObjectHeader& objectHeader)
{
    return relayFetchObjectHeader(requestId, objectHeader);
}

int Session::relayFetchObjectPayload(uint64_t requestId, const FetchObjectHeader&, const uint8_t* payload, size_t size, bool, bool streamEof)
{
    return hasConnection() ? transport_->relayFetchObjectPayload(connId_, requestId, payload, size, streamEof) : -1;
}

bool Session::relayFetchStreamEnd(uint64_t requestId)
{
    return hasConnection() && transport_->relayFetchStreamEnd(connId_, requestId) > 0;
}

void Session::abortFetchStream(uint64_t requestId, ResetStreamErrorCode reason)
{
    if (connectionAlive_)
        transport_->relayFetchAbort(connId_, requestId, static_cast<uint64_t>(reason));
}

std::optional<SubgroupHeader> Session::downstreamSubgroup(const std::string& name, SubgroupHeader subgroup)
{
    const auto channel = channelMap_.find(name);
    if (!hasConnection() || channel == channelMap_.end())
        return std::nullopt;
    subgroup.trackAlias = channel->second.mockAlias;
    return subgroup;
}

int Session::relaySubgroupBegin(const std::string& name, const SubgroupHeader& subgroup, const SubgroupOptions&)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, transport_->relaySubgroupBegin(connId_, *sink)) : 0;
}

int Session::relayObjectHeader(const std::string& name, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, transport_->relayObjectHeader(connId_, *sink, object)) : 0;
}

int Session::relayObjectStatus(const std::string& name, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, transport_->relayObjectStatus(connId_, *sink, object)) : 0;
}

int Session::relayObjectPayload(const std::string& name,
                                const SubgroupHeader& subgroup,
                                const SubgroupObjectHeader&,
                                const uint8_t* bytes,
                                size_t size,
                                bool,
                                bool fin)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, transport_->relayObjectPayload(connId_, *sink, bytes, size, fin)) : 0;
}

int Session::relayEndOfStream(const std::string& name, const SubgroupHeader& subgroup)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    if (!sink)
        return 0;
    const auto sent = transport_->relayEndOfStream(connId_, *sink);
    if (sink->deadline != moq::Clock::time_point::max()) {
        const auto delay = std::chrono::ceil<std::chrono::milliseconds>(sink->deadline - moq::Clock::now());
        const auto expire = [group = *sink](Session& session) {
            if (session.hasConnection())
                session.transport_->expireSubgroup(session.connId_, group);
        };
        if (delay.count() <= 0 || !scheduleOnReactor(delay, expire))
            expire(*this);
    }
    return std::max<ssize_t>(0, sent);
}

int Session::relayDatagram(const std::string& fullTrackName, const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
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
    return transport_->relayDatagram(connId_, sinkHeader, payload, size) > 0 ? size : 0;
}

bool Session::ownsInboundAlias(uint64_t alias, uint64_t publication) const
{
    auto it = trackMap_.find(alias);
    return it != trackMap_.end() && it->second.publication == publication;
}

void Session::bindTrackAlias(TrackAlias alias, uint64_t requestId, const std::string& tiid, std::shared_ptr<Track> track)
{
    const auto publication = ++nextInboundPublication_;
    trackMap_[alias.value] = {std::move(track), tiid, requestId, publication};
    transport_->bindInboundAlias(connId_, alias.value, publication);
}

void Session::unbindTrackAlias(TrackAlias alias, uint64_t requestId)
{
    auto it = trackMap_.find(alias.value);
    if (it == trackMap_.end() || it->second.requestId != requestId)
        return;
    if (connectionAlive_)
        transport_->unbindInboundAlias(connId_, alias.value, it->second.publication);
    if (connectionAlive_) {
        if (auto request = requests_.unbind(requestId))
            transport_->closeStream(connId_, request->streamId);
    }
    trackMap_.erase(it);
}

void Session::clearSubContext(const std::string& fullTrackName, uint64_t requestId)
{
    MOQ_LOG_INFO("{}[clearSubContext] fullTrackName:{} requestId:{}", logPreffix_, fullTrackName, requestId);

    requests_.unbind(requestId);
    // Clear subNodeMap.
    auto subIt = subNodeMap_.find(requestId);
    if (subIt != subNodeMap_.end()) {
        subNodeMap_.erase(subIt);
        MOQ_LOG_INFO("{}[clearSubContext] subNodeMap after erase size:{}", logPreffix_, subNodeMap_.size());
    }

    for (auto ait = channelMap_.begin(); ait != channelMap_.end();) {
        if (ait->first == fullTrackName && ait->second.requestId == requestId) {
            if (connectionAlive_)
                transport_->releaseSubgroups(connId_, ait->second.mockAlias.value);
            ait = channelMap_.erase(ait);
            MOQ_LOG_INFO("{}[clearSubContext] channelMap after erase size:{}", logPreffix_, channelMap_.size());
        }
        else {
            ++ait;
        }
    }
}

namespace {
using Type = moq::Type;
using P = moq::ParameterType;
using Error = moq::RequestErrorCode;

bool hasRangeFilter(const moq::Parameters& parameters)
{
    return std::any_of(parameters.begin(), parameters.end(), [](const auto& p) { return moq::isRangeFilter(p.type); });
}

bool unsupportedProperties(const moq::Properties& properties)
{
    return std::any_of(properties.begin(), properties.end(), [](const auto& p) { return p.type >= 0x4000 && p.type <= 0x7fff; });
}

}  // namespace

bool Session::acceptPeerRequest(uint64_t id)
{
    if (!requests_.rememberPeerId(id)) {
        closeConnection("invalid_request_id");
        return false;
    }
    if (requests_.peerRangeCount() > maxSessionResources_) {
        closeConnection("resource_limit");
        return false;
    }
    return true;
}

bool Session::bindRequest(uint64_t id, StreamId stream, bool withProperties)
{
    if (requests_.bind(id, stream, withProperties))
        return true;
    closeConnection("duplicate_request_stream");
    return false;
}

bool Session::openNativeRequest(uint64_t id, const moq::Message& message)
{
    const auto stream = hasConnection() && !goingAway_ && !peerGoingAway_ ? transport_->openStream(connId_, MCBidiStream) : 0;
    if (!stream || !sendNative(stream, message, false) || !bindRequest(id, stream)) {
        requests_.take(id);
        return false;
    }
    return true;
}

void Session::abortNativeRequest(uint64_t id)
{
    if (auto request = requests_.unbind(id); request && hasConnection())
        transport_->closeStream(connId_, request->streamId);
}

bool Session::replyNative(uint64_t id, const moq::Message& message, bool fin)
{
    auto* request = requests_.binding(id);
    if (!request)
        return false;
    const bool sent = sendNative(request->streamId, message, fin);
    if (fin)
        requests_.unbind(id);
    return sent;
}

void Session::closeNativeRequest(StreamId stream)
{
    const auto request = requests_.takeForStream(stream);
    if (!request)
        return;
    const auto id = request->requestId;
    const bool reissue = request->reissueOnClose && !request->sentGoAway;
    if (reissue && sObs_ && hasConnection() && !goingAway_ && !peerGoingAway_) {
        handleRequestGoAway(id, {});
        return;
    }
    if (requests_.find(id)) {
        onRequestError({id, RequestErrorCode::CANCELLED, "upstream request closed"});
        return;
    }
    if (auto pub = pubNamespaceMap_.find(id); pub != pubNamespaceMap_.end()) {
        if (sObs_)
            sObs_->onPublishNamespaceDone(this, pub->second.fullTrackName.trackNamespace, id);
        pubNamespaceMap_.erase(pub);
    }
    else if (auto sub = subNamespaceMap_.find(id); sub != subNamespaceMap_.end()) {
        auto prefix = sub->second.fullTrackName.trackNamespace;
        subNamespaceMap_.erase(sub);
        if (sObs_)
            sObs_->onUnSubscribeNamespace(this, prefix, id);
    }
    else if (subNodeMap_.count(id))
        onUnSubscribe(UnSubscribe{id});
    else if (auto fetch = fetches_.find(id); fetch != fetches_.end()) {
        if (fetch->second.direction == FetchDirection::Receive) {
            const auto name = fetch->second.fullTrackName;
            if (sObs_)
                sObs_->onFetchError(this, name, {id, RequestErrorCode::CANCELLED, "upstream FETCH closed"});
        }
        else
            onFetchCancel({id});
    }
    else if (pubNodeMap_.count(id)) {
        PublishDone done{};
        done.requestId = id;
        done.statusCode = PublishDoneStatusCode::INTERNAL_ERROR;
        done.reasonPhrase = "publisher stream closed";
        onPublishDone(std::move(done));
    }
}

void Session::handleRequestGoAway(uint64_t id, const moq::GoAway& goAway)
{
    if (!sObs_ || goingAway_ || peerGoingAway_)
        return;
    if (auto pending = requests_.find(id)) {
        if (auto* sub = std::get_if<RequestManager::SubscribeContext>(&pending->context)) {
            requests_.take(id);
            if (!sendSubscribe(sub->subscribe, sub->replaces)) {
                if (sub->replaces)
                    onPublishDone({*sub->replaces, PublishDoneStatusCode::GOING_AWAY});
                else
                    sObs_->onSubscribeError(this, sub->subscribe.fullTrackName, RequestErrorCode::CANCELLED);
            }
            return;
        }
        if (auto* offer = std::get_if<RequestManager::PublishContext>(&pending->context)) {
            requests_.take(id);
            offer->publish.trackAlias = offer->sourceAlias;
            sendPublish(std::move(offer->publish));
            return;
        }
    }
    // Only the initiator can reissue a request. Peer-owned requests remain live until closed.
    if (auto pub = pubNodeMap_.find(id); pub != pubNodeMap_.end()) {
        const auto name = pub->second.fullTrackName;
        sObs_->onRequestGoAway(this, name, id, goAway.timeout);
    }
    else if (auto sub = subNodeMap_.find(id); sub != subNodeMap_.end() && !sub->second.passive) {
        const auto name = sub->second.fullTrackName;
        sObs_->onRequestGoAway(this, name, id, goAway.timeout);
    }
    else if (auto fetch = fetches_.find(id); fetch != fetches_.end() && fetch->second.direction == FetchDirection::Receive) {
        const auto name = fetch->second.fullTrackName;
        sObs_->onRequestGoAway(this, name, id, goAway.timeout);
    }
}

bool Session::sendRequestGoAway(uint64_t id, const GoAway& goAway)
{
    auto request = requests_.binding(id);
    if (!hasConnection() || !request || request->sentGoAway || goAway.newSessionUri.size() > 8192)
        return false;
    const auto stream = request->streamId;
    if (!sendNative(stream, {moq::Type::GOAWAY, moq::GoAway{goAway.newSessionUri, goAway.timeoutMs}}, false))
        return false;
    request->sentGoAway = true;
    if (goAway.timeoutMs) {
        auto expire = [id, stream](Session& session) {
            auto* current = session.requests_.forStream(stream);
            if (!session.hasConnection() || !current || current->requestId != id)
                return;
            session.transport_->closeStream(session.connId_, stream, static_cast<uint64_t>(ResetStreamErrorCode::GOING_AWAY));
            session.closeNativeRequest(stream);
        };
        if (!scheduleOnReactor(std::chrono::milliseconds(std::min<uint64_t>(goAway.timeoutMs, UINT32_MAX)), expire))
            expire(*this);
    }
    return true;
}

bool Session::checkTokens(const moq::Parameters& parameters, const RejectRequest& reject)
{
    std::vector<std::string_view> tokens;
    for (const auto& p : parameters)
        if (p.type == moq::ParameterType::AUTHORIZATION_TOKEN)
            tokens.emplace_back(std::get<std::string>(p.value));
    if (tokens.empty())
        return true;
    // Alias state is session-local, even for a request that routing subsequently rejects.
    const auto error = authTokens_.process(tokens, false);
    if (error == ErrorCode::NO_ERROR)
        return true;
    if (error == ErrorCode::MALFORMED_AUTH_TOKEN)
        reject(moq::RequestErrorCode::MALFORMED_AUTH_TOKEN);
    else
        closeConnection("invalid_auth_token", static_cast<uint16_t>(error));
    return false;
}

void Session::handleNativeResponse(uint64_t id, const moq::Message& message)
{
    auto pending = requests_.find(id);
    if (!pending) {
        closeConnection("unexpected_response");
        return;
    }
    if ((message.type == Type::SUBSCRIBE_OK && unsupportedProperties(std::get<moq::SubscribeOk>(message.body).properties)) ||
        (message.type == Type::FETCH_OK && unsupportedProperties(std::get<moq::FetchOk>(message.body).properties))) {
        abortNativeRequest(id);
        onRequestError({id, RequestErrorCode::UNSUPPORTED_EXTENSION, "unsupported mandatory track property"});
        return;
    }
    if (message.type == Type::REQUEST_ERROR) {
        const auto& error = std::get<moq::RequestError>(message.body);
        auto code = RequestErrorCode::INTERNAL_ERROR;
        switch (error.code) {
            case moq::RequestErrorCode::UNSUPPORTED_EXTENSION:
                code = RequestErrorCode::UNSUPPORTED_EXTENSION;
                break;
            case moq::RequestErrorCode::DOES_NOT_EXIST:
                code = RequestErrorCode::TRACK_NOT_EXIST;
                break;
            case moq::RequestErrorCode::INVALID_RANGE:
                code = RequestErrorCode::INVALID_RANGE;
                break;
            case moq::RequestErrorCode::TIMEOUT:
                code = RequestErrorCode::TIMEOUT;
                break;
            case moq::RequestErrorCode::NOT_SUPPORTED:
                code = RequestErrorCode::NOT_SUPPORTED;
                break;
            default:
                break;
        }
        if (auto request = requests_.unbind(id))
            transport_->sendStream(connId_, request->streamId, nullptr, 0, true);
        onRequestError({id, code, error.reason});
        return;
    }
    if (message.type == Type::SUBSCRIBE_OK && std::holds_alternative<RequestManager::SubscribeContext>(pending->context)) {
        const auto& wire = std::get<moq::SubscribeOk>(message.body);
        if (trackMap_.count(wire.alias.value)) {
            closeConnection("duplicate_track_alias");
            return;
        }
        SubscribeOk ok{};
        ok.requestId = id;
        ok.trackAlias = wire.alias;
        ok.properties = wire.properties;
        for (const auto& param : wire.parameters) {
            if (param.type == moq::ParameterType::LARGEST_OBJECT)
                ok.largest = std::get<AbsoluteLocation>(param.value);
        }
        onSubscribeOk(ok);
        if (!pubNodeMap_.count(id))
            abortNativeRequest(id);
        return;
    }
    if (message.type == Type::REQUEST_OK && std::holds_alternative<RequestManager::PublishContext>(pending->context)) {
        PublishOk ok{};
        ok.requestId = id;
        ok.forward = std::get<RequestManager::PublishContext>(pending->context).publish.forward;
        ok.subscriberPriority = 128;
        ok.groupOrder = GroupOrder::OldestFirst;
        ok.locType = LocationType::LargestObject;
        onPublishOk(ok);
        return;
    }
    if (message.type == Type::FETCH_OK && std::holds_alternative<RequestManager::FetchRequestContext>(pending->context)) {
        const auto& wire = std::get<moq::FetchOk>(message.body);
        FetchOk ok;
        ok.requestId = id;
        ok.endOfTrack = wire.endOfTrack;
        ok.endLocation = wire.end;
        ok.properties = wire.properties;
        const auto& range = std::get<RequestManager::FetchRequestContext>(pending->context).fetch.range;
        if (wire.end < range.startLocation) {
            closeConnection("invalid_fetch_end");
            return;
        }
        // FETCH_OK and the last data byte can arrive in either order.
        // Keep the request stream cancellable until Track releases the fetch.
        onFetchOk(ok);
        return;
    }
    closeConnection("mismatched_response");
}

bool Session::overlapsNamespace(const TrackNamespace& prefix, bool discovery, uint64_t id) const
{
    for (const auto& [key, sub] : subNamespaceMap_) {
        const auto& existing = sub.fullTrackName.trackNamespace;
        if (key != id && sub.discoveryOnly == discovery && (prefix.startsWith(existing) || existing.startsWith(prefix)))
            return true;
    }
    return false;
}

void Session::handleNativeFollowup(StreamId stream, const moq::Message& message)
{
    if (message.type == Type::REQUEST_UPDATE && !acceptPeerRequest(std::get<moq::Update>(message.body).requestId))
        return;
    const auto* request = requests_.forStream(stream);
    if (!request || request->reissueOnClose)
        return;
    const auto id = request->requestId;
    const bool ack = message.type == Type::REQUEST_OK || message.type == Type::REQUEST_ERROR;
    // The response to the initial request precedes any acknowledgement of its updates.
    if (message.type == Type::SUBSCRIBE_OK || message.type == Type::FETCH_OK || (ack && (!request->pendingUpdate || requests_.find(id))))
        return handleNativeResponse(id, message);
    if (message.type == Type::PUBLISH_DONE) {
        const auto& wire = std::get<moq::PublishDone>(message.body);
        PublishDone done{};
        done.requestId = id;
        done.statusCode = static_cast<PublishDoneStatusCode>(wire.status);
        done.streamCount = wire.streamCount;
        done.reasonPhrase = wire.reason;
        requests_.unbind(id);
        onPublishDone(std::move(done));
        if (transport_->sendStream(connId_, stream, nullptr, 0, true) < 0)
            transport_->closeStream(connId_, stream);
        return;
    }
    if (message.type == Type::REQUEST_ERROR) {
        transport_->closeStream(connId_, stream);
        closeNativeRequest(stream);
        return;
    }
    if (message.type == Type::PUBLISH_STATE_NOTIFY)
        return handlePublisherState(id, std::get<moq::Parameters>(message.body), false);
    if (message.type == Type::REQUEST_OK)
        return handlePublisherState(id, std::get<moq::RequestOk>(message.body).parameters, true);
    handleRequestUpdate(id, stream, std::get<moq::Update>(message.body));
}

void Session::handlePublisherState(uint64_t id, const moq::Parameters& parameters, bool updateAccepted)
{
    if (auto pub = pubNodeMap_.find(id); pub != pubNodeMap_.end() && sObs_) {
        const auto name = pub->second.fullTrackName;
        for (const auto& p : parameters)
            if (p.type == P::LARGEST_OBJECT)
                sObs_->onPublisherLocation(this, name, id, std::get<AbsoluteLocation>(p.value));
    }
    if (!updateAccepted)
        return;
    auto* request = requests_.binding(id);
    if (!request || !request->pendingUpdate)
        return;
    auto next = std::move(request->pendingUpdate);
    // A notification or object may already have satisfied the queued request.
    if (auto pub = pubNodeMap_.find(id); next->newGroup.value_or(0) && pub != pubNodeMap_.end() && sObs_) {
        const auto status = sObs_->trackStatus(pub->second.fullTrackName);
        if (status && std::any_of(status->parameters.begin(), status->parameters.end(), [&](const auto& p) {
                return p.type == P::LARGEST_OBJECT && std::get<AbsoluteLocation>(p.value).group >= *next->newGroup;
            }))
            next->newGroup.reset();
    }
    if (next->forward || next->newGroup || next->subscriberPriority)
        sendRequestUpdate(std::move(*next));
}

bool Session::sendRequestUpdate(SubscribeUpdate subscribeUpdate)
{
    const auto id = subscribeUpdate.subscriptionRequestId;
    if (!subscribeUpdate.forward && !subscribeUpdate.newGroup && !subscribeUpdate.subscriberPriority)
        return false;
    auto* request = requests_.binding(id);
    if (!request)
        return false;
    if (request->pendingUpdate) {
        auto& next = *request->pendingUpdate;
        next.subscriptionRequestId = id;
        if (subscribeUpdate.forward)
            next.forward = subscribeUpdate.forward;
        if (subscribeUpdate.subscriberPriority)
            next.subscriberPriority = subscribeUpdate.subscriberPriority;
        if (subscribeUpdate.newGroup > next.newGroup)
            next.newGroup = subscribeUpdate.newGroup;
        return true;
    }
    moq::Update update{requests_.nextId(), {}};
    if (subscribeUpdate.forward)
        update.parameters.push_back({moq::ParameterType::FORWARD, static_cast<uint64_t>(*subscribeUpdate.forward)});
    if (subscribeUpdate.subscriberPriority)
        update.parameters.push_back({moq::ParameterType::SUBSCRIBER_PRIORITY, uint64_t{*subscribeUpdate.subscriberPriority}});
    if (subscribeUpdate.newGroup)
        update.parameters.push_back({moq::ParameterType::NEW_GROUP_REQUEST, *subscribeUpdate.newGroup});
    if (!sendNative(request->streamId, {Type::REQUEST_UPDATE, std::move(update)}, false))
        return false;
    requests_.allocateId();
    request->pendingUpdate = std::make_unique<SubscribeUpdate>();
    return true;
}

struct Session::TrackOptions
{
    bool withProperties = true;
    moq::Filters filters;
    std::optional<bool> forward;
    std::optional<uint8_t> priority;
    GroupOrder order = GroupOrder::Default;
    std::optional<AbsoluteLocation> largest;
    uint64_t rendezvousTimeoutMs = 0;
    std::optional<uint64_t> newGroup;
    std::optional<moq::Fill> fill;
    moq::DeliveryTimeouts timeouts;
    std::optional<uint64_t> fillTimeout;
    std::optional<moq::LocationFilter> filter;
};

bool Session::readTrackOptions(Type type, const moq::Parameters& parameters, TrackOptions& options, const RejectRequest& reject)
{
    const bool update = type == Type::REQUEST_UPDATE;
    auto fail = [&](Error code) {
        reject(code);
        return false;
    };
    for (const auto& p : parameters) {
        if (p.type == P::AUTHORIZATION_TOKEN || (!update && p.type == P::INCLUDE_PROPERTIES) ||
            (moq::isRangeFilter(p.type) && (!update || p.type != P::TRACK_PROPERTY_FILTER)))
            continue;
        if (update && (p.type == P::FILL_TIMEOUT || p.type == P::GROUP_ORDER || p.type == P::LARGEST_OBJECT || p.type == P::RENDEZVOUS_TIMEOUT))
            return fail(hasRangeFilter(parameters) ? Error::INVALID_FILTER : Error::NOT_SUPPORTED);
        switch (p.type) {
            case P::OBJECT_DELIVERY_TIMEOUT:
                options.timeouts.object = std::get<uint64_t>(p.value);
                break;
            case P::SUBGROUP_DELIVERY_TIMEOUT:
                options.timeouts.subgroup = std::get<uint64_t>(p.value);
                break;
            case P::FILL_TIMEOUT:
                options.fillTimeout = std::get<uint64_t>(p.value);
                break;
            case P::FILL_PARAMETERS: {
                const auto result = moq::decodeFill(std::get<std::string>(p.value), options.filters, options.fill.emplace());
                if (result == moq::FillResult::Malformed) {
                    closeConnection("invalid_fill_parameters", static_cast<uint16_t>(ErrorCode::PROTOCOL_VIOLATION));
                    return false;
                }
                if (result == moq::FillResult::InvalidFilter)
                    return fail(Error::INVALID_FILTER);
                break;
            }
            case P::FORWARD:
                options.forward = std::get<uint64_t>(p.value) != 0;
                break;
            case P::SUBSCRIBER_PRIORITY:
                options.priority = std::get<uint64_t>(p.value);
                break;
            case P::GROUP_ORDER:
                options.order = static_cast<GroupOrder>(std::get<uint64_t>(p.value));
                break;
            case P::LARGEST_OBJECT:
                options.largest = std::get<AbsoluteLocation>(p.value);
                break;
            case P::RENDEZVOUS_TIMEOUT:
                options.rendezvousTimeoutMs = std::get<uint64_t>(p.value);
                break;
            case P::NEW_GROUP_REQUEST:
                options.newGroup = std::get<uint64_t>(p.value);
                break;
            case P::LOCATION_FILTER:
                if (options.filter)
                    return fail(Error::INVALID_FILTER);
                options.filter = std::get<moq::LocationFilter>(p.value);
                if (options.filter->kind == moq::LocationFilter::Kind::AbsoluteRange && options.filter->end < options.filter->start)
                    return fail(Error::INVALID_FILTER);
                if (type == Type::PUBLISH && options.filter->kind != moq::LocationFilter::Kind::None)
                    return fail(Error::NOT_SUPPORTED);
                break;
            default:
                return fail(update && hasRangeFilter(parameters) ? Error::INVALID_FILTER : Error::NOT_SUPPORTED);
        }
    }
    return true;
}

void Session::handleRequestUpdate(uint64_t id, StreamId stream, const moq::Update& wire)
{
    auto sub = subNodeMap_.find(id);
    auto reject = [&](Error code) {
        replyNative(id, {Type::REQUEST_ERROR, moq::RequestError{code, 0, {}, std::nullopt}});
        if (sub != subNodeMap_.end()) {
            PublishDone done{};
            done.requestId = id;
            done.statusCode = PublishDoneStatusCode::UPDATE_FAILED;
            sendPublishDone(sub->second.fullTrackName, TrackAlias(0), done);
            onUnSubscribe(UnSubscribe{id});
        }
        else {
            transport_->sendStream(connId_, stream, nullptr, 0, true);
            closeNativeRequest(stream);
        }
    };
    if (!checkTokens(wire.parameters, reject))
        return;
    if (!wire.parameters.empty() &&
        std::all_of(wire.parameters.begin(), wire.parameters.end(), [](const auto& p) { return p.type == P::AUTHORIZATION_TOKEN; })) {
        replyNative(id, {Type::REQUEST_OK, moq::RequestOk{}});
        return;
    }
    if (sub != subNodeMap_.end())
        return updateSubscription(id, wire, sub->second, reject);
    if (auto fetch = fetches_.find(id); fetch != fetches_.end() && fetch->second.direction == FetchDirection::Send)
        return updateFetch(id, wire.parameters, fetch->second.fullTrackName, reject);
    if (auto ns = subNamespaceMap_.find(id); ns != subNamespaceMap_.end() && sObs_)
        return updateNamespace(id, wire.parameters, ns->second, reject);
    reject(Error::NOT_SUPPORTED);
}

void Session::updateFetch(uint64_t id, const moq::Parameters& parameters, const FullTrackName& name, const RejectRequest& reject)
{
    std::optional<uint8_t> priority;
    for (const auto& p : parameters) {
        if (p.type == P::SUBSCRIBER_PRIORITY)
            priority = std::get<uint64_t>(p.value);
        else if (p.type != P::AUTHORIZATION_TOKEN) {
            reject(Error::NOT_SUPPORTED);
            return;
        }
    }
    if (priority && (!sObs_ || !sObs_->onFetchPriority(this, name, id, *priority))) {
        reject(Error::INTERNAL_ERROR);
        return;
    }
    replyNative(id, {Type::REQUEST_OK, moq::RequestOk{}});
}

void Session::updateNamespace(uint64_t id, const moq::Parameters& parameters, PubSubInfo& state, const RejectRequest& reject)
{
    const auto oldPrefix = state.fullTrackName.trackNamespace;
    SubscribeNamespace next{id, oldPrefix, {}, state.discoveryOnly, state.forward, state.filters};
    for (const auto& p : parameters) {
        if (p.type == P::TRACK_NAMESPACE_PREFIX)
            next.trackNamespacePrefix = std::get<TrackNamespace>(p.value);
        else if (!state.discoveryOnly && p.type == P::FORWARD)
            next.forward = std::get<uint64_t>(p.value) != 0;
        else if (p.type != P::AUTHORIZATION_TOKEN && (state.discoveryOnly || p.type != P::TRACK_PROPERTY_FILTER)) {
            reject(Error::NOT_SUPPORTED);
            return;
        }
    }
    if (!moq::applyRangeFilters(parameters, next.filters, true)) {
        reject(Error::INVALID_FILTER);
        return;
    }
    const auto& prefix = next.trackNamespacePrefix;
    if (!(prefix == oldPrefix)) {
        if (prefix.size() && prefix[0] == ".session") {
            reject(Error::DOES_NOT_EXIST);
            return;
        }
        if (overlapsNamespace(prefix, state.discoveryOnly, id)) {
            reject(Error::PREFIX_OVERLAP);
            return;
        }
        // Reuse registration to acknowledge the update before replaying the new subtree.
        sObs_->onUnSubscribeNamespace(this, oldPrefix, id);
        subNamespaceMap_.erase(id);
        registerNamespaceSubscription(next);
        return;
    }
    state.forward = next.forward;
    state.filters = std::move(next.filters);
    replyNative(id, {Type::REQUEST_OK, moq::RequestOk{}});
}

void Session::updateSubscription(uint64_t id, const moq::Update& wire, PubSubInfo& state, const RejectRequest& reject)
{
    TrackOptions options;
    options.filters = state.filters;
    if (!moq::applyRangeFilters(wire.parameters, options.filters, true))
        return reject(Error::INVALID_FILTER);
    if (!readTrackOptions(Type::REQUEST_UPDATE, wire.parameters, options, reject))
        return;
    if (options.fill && !admitResource())
        return;
    SubscribeUpdate update;
    update.requestId = wire.requestId;
    update.subscriptionRequestId = id;
    update.changeFilters = hasRangeFilter(wire.parameters);
    update.filters = options.filters;
    update.forward = options.forward;
    update.newGroup = options.newGroup;
    update.subscriberPriority = options.priority;
    update.filter = options.filter;
    update.fill = std::move(options.fill);
    update.timeouts = options.timeouts;
    state.filters = update.filters;
    onSubscribeUpdate(update);
    moq::RequestOk ok;
    if ((update.filter || update.fill) && sObs_) {
        auto current = subNodeMap_.find(id);
        if (current != subNodeMap_.end()) {
            if (auto status = sObs_->trackStatus(current->second.fullTrackName))
                ok.parameters = std::move(status->parameters);
        }
    }
    replyNative(id, {Type::REQUEST_OK, std::move(ok)});
}

void Session::handleNativeRequest(StreamId stream, const moq::Message& message)
{
    const auto* publish = std::get_if<moq::Publish>(&message.body);
    const moq::TrackRequest* track = publish;
    if (!track)
        track = std::get_if<moq::TrackRequest>(&message.body);
    const auto id = track ? track->requestId : std::get<moq::NamespaceRequest>(message.body).requestId;
    if (!acceptPeerRequest(id))
        return;
    auto reject = [&](Error code) { sendNative(stream, {Type::REQUEST_ERROR, moq::RequestError{code, 0, {}, std::nullopt}}, true); };
    const auto& parameters = track ? track->parameters : std::get<moq::NamespaceRequest>(message.body).parameters;
    if (!checkTokens(parameters, reject))
        return;
    TrackOptions options;
    options.withProperties = std::none_of(parameters.begin(), parameters.end(),
                                          [](const auto& p) { return p.type == P::INCLUDE_PROPERTIES && std::get<uint64_t>(p.value) == 0; });
    if (publish && unsupportedProperties(publish->properties)) {
        reject(Error::UNSUPPORTED_EXTENSION);
        return;
    }
    if (!moq::applyRangeFilters(parameters, options.filters)) {
        reject(Error::INVALID_FILTER);
        return;
    }
    if (goingAway_ || peerGoingAway_) {
        reject(Error::GOING_AWAY);
        return;
    }
    if (track)
        return handleTrackRequest(stream, message.type, *track, publish, options, reject);
    handleNamespaceRequest(stream, message.type, std::get<moq::NamespaceRequest>(message.body), options, reject);
}

void Session::handleNamespaceRequest(StreamId stream,
                                     Type type,
                                     const moq::NamespaceRequest& request,
                                     const TrackOptions& options,
                                     const RejectRequest& reject)
{
    const auto id = request.requestId;
    const auto& prefix = request.prefix;
    if (prefix.size() && prefix[0] == ".session") {
        reject(Error::DOES_NOT_EXIST);
        return;
    }
    bool forward = true;
    for (const auto& p : request.parameters) {
        if (p.type == P::AUTHORIZATION_TOKEN || p.type == P::INCLUDE_PROPERTIES || moq::isRangeFilter(p.type))
            continue;
        if (p.type != P::FORWARD) {
            reject(Error::NOT_SUPPORTED);
            return;
        }
        forward = std::get<uint64_t>(p.value) != 0;
    }
    const bool discovery = type == Type::SUBSCRIBE_NAMESPACE;
    if (type != Type::PUBLISH_NAMESPACE && overlapsNamespace(prefix, discovery, id)) {
        reject(Error::PREFIX_OVERLAP);
        return;
    }
    if (!bindRequest(id, stream, options.withProperties))
        return;
    if (type == Type::PUBLISH_NAMESPACE)
        onPublishNamespace({id, prefix, {}});
    else
        onSubscribeNamespace({id, prefix, {}, discovery, forward, options.filters});
}

void Session::handleTrackRequest(StreamId stream,
                                 Type type,
                                 const moq::TrackRequest& wire,
                                 const moq::Publish* publish,
                                 TrackOptions& options,
                                 const RejectRequest& reject)
{
    const auto id = wire.requestId;
    const auto& ns = wire.name.trackNamespace.trackNamespace;
    if (!ns.empty() && ns.front() == ".session") {
        reject(Error::DOES_NOT_EXIST);
        return;
    }
    if (type == Type::TRACK_STATUS) {
        auto status = sObs_ ? sObs_->trackStatus(wire.name) : std::nullopt;
        if (status && !options.withProperties)
            status->properties.clear();
        if (status)
            sendNative(stream, {Type::REQUEST_OK, *status}, true);
        else
            reject(Error::DOES_NOT_EXIST);
        return;
    }
    if (publish && trackMap_.count(publish->alias.value)) {
        auto existing = pubNodeMap_.find(trackMap_.at(publish->alias.value).requestId);
        if (existing != pubNodeMap_.end() && existing->second.fullTrackName == wire.name)
            reject(Error::NOT_SUPPORTED);
        else
            closeConnection("duplicate_track_alias");
        return;
    }
    if (type == Type::SUBSCRIBE &&
        std::any_of(subNodeMap_.begin(), subNodeMap_.end(), [&](const auto& sub) { return sub.second.fullTrackName == wire.name; })) {
        reject(Error::NOT_SUPPORTED);
        return;
    }
    if (!readTrackOptions(type, wire.parameters, options, reject) || !bindRequest(id, stream, options.withProperties))
        return;

    if (type == Type::FETCH) {
        Fetch fetch;
        fetch.requestId = id;
        fetch.subscriberPriority = options.priority.value_or(128);
        fetch.groupOrder = options.order;
        const auto& filter = options.filter;
        fetch.range = {wire.name, {0, 0}, {UINT64_MAX, UINT64_MAX}, filter, options.filters, std::nullopt, options.fillTimeout};
        using Kind = moq::LocationFilter::Kind;
        if (filter && (filter->kind == Kind::AbsoluteRange || filter->kind == Kind::AbsoluteStart || filter->kind == Kind::GroupEnd)) {
            fetch.range.startLocation = filter->start;
            if (filter->kind == Kind::AbsoluteRange)
                fetch.range.endLocation = filter->end;
            if (filter->kind == Kind::GroupEnd)
                fetch.range.endLocation.group = filter->end.group;
        }
        onFetch(fetch);
    }
    else if (publish) {
        Publish pub;
        pub.requestId = id;
        pub.fullTrackName = wire.name;
        pub.trackAlias = publish->alias;
        pub.groupOrder = options.order;
        pub.forward = options.forward.value_or(true);
        pub.largest = options.largest;
        pub.timeouts = options.timeouts;
        pub.properties = publish->properties;
        onPublish(pub);
    }
    else {
        Subscribe sub{};
        sub.requestId = id;
        sub.fullTrackName = wire.name;
        sub.groupOrder = options.order;
        sub.priority = options.priority.value_or(128);
        sub.forward = options.forward.value_or(true);
        sub.locType = LocationType::LargestObject;
        sub.filters = options.filters;
        sub.timeouts = options.timeouts;
        sub.fill = std::move(options.fill);
        sub.rendezvousTimeoutMs = options.rendezvousTimeoutMs;
        sub.newGroup = options.newGroup;
        if (options.filter)
            sub.filter = *options.filter;
        onSubscribe(sub);
    }
}
