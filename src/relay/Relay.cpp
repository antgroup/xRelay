// SPDX-License-Identifier: MIT
#include "relay/Relay.h"
#include "relay/RelayTypes.h"
#include <algorithm>
#include <chrono>

Relay::Relay(const RelayConfig& config) : config_(config)
{
    timerWorker_ = std::make_unique<TaskRunner>();
    timerWorker_->start("relay worker");
    MOQ_LOG_INFO("[Relay] standalone mode, client authentication disabled, version:{}, git_sha:{}, build_time:{}", config_.buildVersion_,
                 config_.buildGitSha_, config_.buildGitTime_);
}

Relay::~Relay()
{
    if (timerWorker_)
        timerWorker_->stop();
    for (auto& [connId, session] : sessionsByConnId_) {
        session->detachConnection();
    }
}

void Relay::setTransport(Transport* transport)
{
    transport_ = transport;
    if (transport)
        scheduleIdleStreamScan(*transport);
}

void Relay::stop()
{
    // Join delayed-task producers before destroying the application reactor.
    if (timerWorker_)
        timerWorker_->stop();
    if (transport_)
        transport_->stop();
    disconnectAllSessions();
}

void Relay::disconnectAllSessions()
{
    for (auto& [connId, session] : sessionsByConnId_) {
        session->clearResources();
        session->detachConnection();
    }
    sessionsByConnId_.clear();
}

std::weak_ptr<ConnectionObserver> Relay::onConnectionCreate(uint64_t connId, ConnectionType type)
{
    MOQ_LOG_INFO("conn {} connected", connId);
    if (auto it = sessionsByConnId_.find(connId); it != sessionsByConnId_.end())
        return it->second;
    if (sessionsByConnId_.size() >= static_cast<size_t>(config_.maxConnections_)) {
        MOQ_LOG_WARN("[Relay][onConnectionCreate] connection limit reached: {}", config_.maxConnections_);
        transport_->closeConnection(connId);
        return {};
    }
    MOQ_LOG_INFO("[Relay][onConnectionCreate] conn {} connected begin", connId);

    auto session = std::make_shared<Session>(
        nextSessionId_++, config_.maxSessionResources_, Session::SessionRole::Server,
        [this](std::chrono::milliseconds delay, std::function<void()> task) {
            return timerWorker_ && timerWorker_->postDelayedTask(static_cast<uint64_t>(delay.count()), std::move(task));
        },
        [this](std::function<void()> task) { return postTimeout(std::move(task)); });
    session->attachConnection(transport_, connId, type);
    session->setSignalObserver(this);
    sessionsByConnId_.emplace(connId, session);
    session->status_ = Session::SessionStatusConnected;
    session->sendSetup();
    MOQ_LOG_INFO("[Relay][onConnectionCreate] connected session:{}", session->logPrefix_);
    return session;
}

void Relay::onConnectionDestroy(uint64_t connId)
{
    const auto it = sessionsByConnId_.find(connId);
    if (it == sessionsByConnId_.end())
        return;
    auto session = it->second;
    session->detachConnection();
    session->clearResources();
    sessionsByConnId_.erase(it);
}

void Relay::onError(const std::string& error, uint64_t connId)
{
    MOQ_LOG_ERROR("[Relay][onError] conn {} error: {}", connId, error);
}

void Relay::onClientSetup(Session*) {}

RequestErrorCode Relay::onPublishNamespace(Session* session, const PublishNamespace& publishNamespace)
{
    if (!session || !session->hasConnection() || !session->isSetupOk()) {
        return RequestErrorCode::CANCELLED;
    }
    auto result = namespaceTree_.addNamespacePublisher(publishNamespace, session);
    if (result != RequestErrorCode::NO_ERROR)
        return result;
    for (auto& [name, pending] : pendingSubscriptions_) {
        if (!name.trackNamespace.startsWith(publishNamespace.trackNamespace) || pending.publishers.count(session))
            continue;
        auto track = namespaceTree_.findTrack(name);
        if (!track)
            continue;
        const auto publishers = namespaceTree_.findNamespacePublishers(name.trackNamespace);
        if (std::find(publishers.begin(), publishers.end(), session) == publishers.end())
            continue;
        Subscribe upstream{};
        upstream.fullTrackName = name;
        upstream.locType = LocationType::LargestObject;
        upstream.groupOrder = GroupOrder::Default;
        bool waiting = false;
        for (const auto& sub : track->subscribers()) {
            waiting |= sub.waitingForPublisher;
            upstream.newGroup = std::max(upstream.newGroup, sub.newGroup);
        }
        if (waiting && session->sendSubscribe(std::move(upstream)))
            pending.publishers.insert(session);
    }
    return result;
}

void Relay::onPublishNamespaceDone(Session* session, const TrackNamespace& trackNamespace, uint64_t requestId)
{
    if (!session) {
        return;
    }
    if (!namespaceTree_.removeNamespacePublisher(trackNamespace, session, requestId)) {
        MOQ_LOG_WARN("[Relay][onPublishNamespaceDone] namespace registration not found, ns:{} requestId:{} session:{}", trackNamespace.describe(),
                     requestId, session->logPrefix_);
    }
}

RequestErrorCode Relay::onSubscribeNamespace(Session* session, const SubscribeNamespace& subscribeNamespace)
{
    if (!session->hasConnection() || !session->isSetupOk()) {
        return RequestErrorCode::CANCELLED;
    }

    const bool added = namespaceTree_.addNamespaceSubscriber(
        subscribeNamespace, session, SubscribeExtInfo{true, relay::extractSeqTimestamp(subscribeNamespace.params).value_or(0)});
    if (!added) {
        return RequestErrorCode::INTERNAL_ERROR;
    }
    return RequestErrorCode::NO_ERROR;
}

void Relay::syncNamespace(Session* session, const SubscribeNamespace& subscribeNamespace)
{
    if (subscribeNamespace.discoveryOnly)
        namespaceTree_.sendExistingNamespaces(subscribeNamespace.trackNamespacePrefix, session, subscribeNamespace.requestId);
    else
        namespaceTree_.publishExistingTracks(subscribeNamespace.trackNamespacePrefix, session, subscribeNamespace.forward);
}

RequestErrorCode Relay::onUnsubscribeNamespace(Session* session, const TrackNamespace& trackNamespace, std::optional<uint64_t> requestId)
{
    MOQ_LOG_INFO("[Relay][onUnsubscribeNamespace] ns:{}, session:{}", trackNamespace.describe(), session->logPrefix_);
    SubscriberRemoveEvent event(SubscriberRemoveReason::Unsubscribe);
    namespaceTree_.removeSubscribers({trackNamespace, ""},
                                     requestId ? SubscriberFilter::byRequest(session, *requestId) : SubscriberFilter::bySession(session), event);
    return RequestErrorCode::NO_ERROR;
}

std::shared_ptr<Track> Relay::onPublish(Session* session, const Publish& publish)
{
    if (!session->hasConnection() || !session->isSetupOk())
        return {};

    PublisherExtInfo publisherExtInfo;
    publisherExtInfo.pubNamespace = publish.fullTrackName.trackNamespace.describe();
    publisherExtInfo.seqTimestamp = relay::extractSeqTimestamp(publish.params).value_or(relay::currentTimeMillis());
    publisherExtInfo.start = kLocationMin;
    publisherExtInfo.endGroup = kLocationMax.group + 1;
    publisherExtInfo.priority = 128;
    publisherExtInfo.forward = publish.forward;
    auto track = namespaceTree_.setTrackPublisher(publish, session, publisherExtInfo);
    if (track)
        prunePendingSubscription(publish.fullTrackName);
    return track;
}

void Relay::onPublishOk(Session* session, const Publish& publish, const PublishOk& publishOk)
{
    const FullTrackName& fullTrackName = publish.fullTrackName;
    MOQ_LOG_INFO("[Relay][onPublishOk] ftn:{}, requestId:{}, session:{}", fullTrackName.describe(), publishOk.requestId, session->logPrefix_);
    const uint64_t publisherSeqTimestamp = relay::extractSeqTimestamp(publish.params).value_or(0);

    Subscribe subscribe;
    subscribe.fullTrackName = fullTrackName;
    subscribe.requestId = publishOk.requestId;
    subscribe.filters = publish.filters;
    subscribe.priority = publishOk.subscriberPriority;
    subscribe.groupOrder = publishOk.groupOrder;
    subscribe.forward = publishOk.forward;
    subscribe.locType = publishOk.locType;
    subscribe.start = publishOk.start;
    subscribe.endGroup = publishOk.endGroup.value_or(0);
    subscribe.tiid = relay::hash6(subscribe.fullTrackName.describe());

    if (!namespaceTree_.addTrackSubscriber(subscribe, session, SubscribeExtInfo{true, publisherSeqTimestamp})) {
        MOQ_LOG_WARN("[Relay][onPublishOk] add namespace track subscriber failed, ftn:{}, requestId:{}, publisherSeqTimestamp:{}, session:{}",
                     subscribe.fullTrackName.describe(), subscribe.requestId, publisherSeqTimestamp, session->logPrefix_);
        PublishDone publishDone;
        publishDone.requestId = subscribe.requestId;
        publishDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        publishDone.reasonPhrase = "publisher changed before subscriber bind";
        session->sendPublishDone(subscribe.fullTrackName, publish.trackAlias, publishDone);
        session->clearSubscription(subscribe.fullTrackName.describe(), subscribe.requestId);
        namespaceTree_.publishExistingTracks(fullTrackName.trackNamespace, session);
        return;
    }
}

void Relay::onPublishDraining(Session* session, const FullTrackName& name, const PublishDone& done)
{
    auto track = namespaceTree_.findTrack(name);
    if (track && track->publisher().session == session && track->publisher().requestId == done.requestId)
        track->notifyPublishDone(PublisherRemoveEvent(PublisherRemoveReason::Forward, done));
}

RequestErrorCode Relay::onPublishDone(Session* session, const FullTrackName& fullTrackName, const PublishDone& publishDone)
{
    uint64_t connId = session->connId();
    auto it = sessionsByConnId_.find(connId);
    if (it == sessionsByConnId_.end()) {
        return RequestErrorCode::CONN_NOT_EXIST;
    }
    MOQ_LOG_INFO("[Relay][onPublishDone] ftn:{}, session:{}", fullTrackName.describe(), session->logPrefix_);

    PublisherRemoveEvent event(PublisherRemoveReason::Forward, publishDone);
    namespaceTree_.removePublishers(fullTrackName, PublisherFilter::byRequest(session, publishDone.requestId), event);
    return RequestErrorCode::NO_ERROR;
}

RequestErrorCode Relay::onSubscribe(Session* session, const Subscribe& subscribe)
{
    if (!session->hasConnection() || !session->isSetupOk()) {
        return RequestErrorCode::CANCELLED;
    }

    Session* trackPublisher = namespaceTree_.findTrackPublisher(subscribe.fullTrackName);
    const std::vector<Session*> namespacePublishers =
        trackPublisher ? std::vector<Session*>{} : namespaceTree_.findNamespacePublishers(subscribe.fullTrackName.trackNamespace);
    if (!trackPublisher && namespacePublishers.empty() && !subscribe.rendezvousTimeoutMs) {
        return RequestErrorCode::TRACK_NOT_EXIST;
    }
    const bool added =
        namespaceTree_.addTrackSubscriber(subscribe, session, SubscribeExtInfo{false, relay::extractSeqTimestamp(subscribe.params).value_or(0)});
    if (!added) {
        return RequestErrorCode::INTERNAL_ERROR;
    }

    if (!trackPublisher) {
        auto& pending = pendingSubscriptions_[subscribe.fullTrackName];
        for (Session* namespacePublisher : namespacePublishers) {
            Subscribe upstreamSubscribe = subscribe;
            upstreamSubscribe.forward = true;
            if (namespacePublisher->sendSubscribe(std::move(upstreamSubscribe)))
                pending.publishers.insert(namespacePublisher);
        }
        if (pending.publishers.empty() && !subscribe.rendezvousTimeoutMs) {
            SubscriberRemoveEvent event(SubscriberRemoveReason::Unsubscribe);
            namespaceTree_.removeSubscribers(subscribe.fullTrackName, SubscriberFilter::byRequest(session, subscribe.requestId), event);
            prunePendingSubscription(subscribe.fullTrackName);
            return RequestErrorCode::TRACK_NOT_EXIST;
        }
    }
    return RequestErrorCode::NO_ERROR;
}

std::shared_ptr<Track>
Relay::onSubscribeOk(Session* session, const SubscribeOk& subscribeOk, const Subscribe& subscribe, std::optional<uint64_t> replacedRequestId)
{
    const FullTrackName& fullTrackName = subscribe.fullTrackName;
    if (replacedRequestId) {
        auto track = namespaceTree_.findTrack(fullTrackName);
        if (!track || track->publisher().session != session || track->publisher().requestId != *replacedRequestId)
            return nullptr;
        // A new upstream request for the same publication must preserve downstream subscriptions.
        session->unbindTrackAlias(track->sourceAlias_, *replacedRequestId);
        session->pubTracks().erase(*replacedRequestId);
        track->rebindPublisher(subscribeOk, subscribe.forward);
        return track;
    }
    // Multiple namespace owners may respond. Only the first live candidate wins.
    const auto pending = pendingSubscriptions_.find(fullTrackName);
    if (pending == pendingSubscriptions_.end() || !pending->second.publishers.count(session))
        return nullptr;
    MOQ_LOG_INFO("[Relay][onSubscribeOk] ftn:{}, session:{}", fullTrackName.describe(), session->logPrefix_);
    MOQ_LOG_DEBUG("[TRACE][SUB_OK->SET_PUB] session={} ftn:{} alias={} — SubscribeOk binds local publisher", session->logPrefix_,
                  fullTrackName.describe(), subscribeOk.trackAlias.value);
    Publish publish;
    publish.requestId = subscribeOk.requestId;
    publish.fullTrackName = fullTrackName;
    publish.trackAlias = subscribeOk.trackAlias;
    publish.groupOrder = subscribeOk.groupOrder;
    publish.largest = subscribeOk.largest;
    publish.forward = subscribe.forward;
    publish.params = subscribeOk.params;
    publish.properties = subscribeOk.properties;
    const std::string pubNamespace = fullTrackName.trackNamespace.describe();
    const uint64_t seqTimestamp = relay::extractSeqTimestamp(subscribeOk.params).value_or(relay::currentTimeMillis());
    const SubscribeRange range = relay::toSubscribeRange(subscribe, subscribeOk.largest);
    PublisherExtInfo publisherExtInfo;
    publisherExtInfo.pubNamespace = pubNamespace;
    publisherExtInfo.seqTimestamp = seqTimestamp;
    publisherExtInfo.start = range.start;
    publisherExtInfo.endGroup = subscribe.locType == LocationType::AbsoluteRange ? subscribe.endGroup + 1 : 0;
    publisherExtInfo.priority = subscribe.priority;
    publisherExtInfo.forward = subscribe.forward;
    auto track = namespaceTree_.setTrackPublisher(publish, session, publisherExtInfo);
    if (track) {
        prunePendingSubscription(fullTrackName);
        track->setOutstandingGroup(subscribe.newGroup);
        track->sendUpdateToPublisher();
    }
    else {
        onSubscribeError(session, fullTrackName, RequestErrorCode::TRACK_NOT_EXIST);
    }
    return track;
}

void Relay::onSubscribeError(Session* session, const FullTrackName& fullTrackName, RequestErrorCode error)
{
    auto pending = pendingSubscriptions_.find(fullTrackName);
    if (pending == pendingSubscriptions_.end() || !pending->second.publishers.erase(session))
        return;
    pending->second.hadTimeout |= error == RequestErrorCode::TIMEOUT;
    if (!pending->second.publishers.empty())
        return;

    const auto result = pending->second.hadTimeout ? RequestErrorCode::TIMEOUT : error;
    pending->second.hadTimeout = false;
    namespaceTree_.rejectPendingSubscribers(fullTrackName, result);
    prunePendingSubscription(fullTrackName);
}

void Relay::onPublisherLocation(Session* session, const FullTrackName& name, uint64_t requestId, AbsoluteLocation location)
{
    auto track = namespaceTree_.findTrack(name);
    if (track && track->publisher().session == session && track->publisher().requestId == requestId)
        track->updateLargest(location);
}

void Relay::onSubscribeUpdate(Session* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate)
{
    if (!namespaceTree_.updateTrackSubscriber(fullTrackName, session, subscribeUpdate.subscriptionRequestId, subscribeUpdate)) {
        MOQ_LOG_WARN("[Relay][onSubscribeUpdate] subscriber update ignored, ftn:{} subscriptionRequestId:{} session:{}", fullTrackName.describe(),
                     subscribeUpdate.subscriptionRequestId, session ? session->logPrefix_ : "null");
    }
}

RequestErrorCode Relay::onUnsubscribe(Session* session, const FullTrackName& fullTrackName, uint64_t requestId)
{
    MOQ_LOG_INFO("[Relay][onUnsubscribe] ftn:{}, session:{}", fullTrackName.describe(), session->logPrefix_);
    uint64_t connId = session->connId();
    if (sessionsByConnId_.find(connId) == sessionsByConnId_.end()) {
        return RequestErrorCode::CONN_NOT_EXIST;
    }
    SubscriberRemoveEvent event(SubscriberRemoveReason::Unsubscribe);
    namespaceTree_.removeSubscribers(fullTrackName, SubscriberFilter::byRequest(session, requestId), event);
    prunePendingSubscription(fullTrackName);
    return RequestErrorCode::NO_ERROR;
}

void Relay::prunePendingSubscription(const FullTrackName& name)
{
    auto pending = pendingSubscriptions_.find(name);
    if (pending == pendingSubscriptions_.end())
        return;
    auto track = namespaceTree_.findTrack(name);
    if (track && !track->publisher().session && !track->subscribers().empty())
        return;
    for (auto* upstream : pending->second.publishers)
        upstream->cancelPendingSubscribe(name);
    pendingSubscriptions_.erase(pending);
}

std::optional<moq::RequestOk> Relay::trackStatus(const FullTrackName& name)
{
    auto track = namespaceTree_.findTrack(name);
    if (!track || !track->publisher().session)
        return std::nullopt;
    moq::RequestOk ok;
    ok.properties = track->publisher().properties;
    if (track->publisher().largest)
        ok.parameters.push_back({moq::ParameterType::LARGEST_OBJECT, *track->publisher().largest});
    return ok;
}

void Relay::onFetch(Session* session, const Fetch& fetch)
{
    const auto sendError = [session, requestId = fetch.requestId](RequestErrorCode code, const std::string& reason) {
        if (!session) {
            return;
        }
        RequestError error;
        error.requestId = requestId;
        error.errorCode = code;
        error.reasonPhrase = reason;
        session->sendRequestError(error);
    };

    const auto& range = fetch.range;
    if (range.fullTrackName.trackNamespace.empty() || range.fullTrackName.trackName.empty()) {
        sendError(RequestErrorCode::INVALID_RANGE, "FETCH full track name is empty");
        return;
    }
    if (range.startLocation.group > range.endLocation.group ||
        (range.startLocation.group == range.endLocation.group && range.startLocation.object > range.endLocation.object)) {
        sendError(RequestErrorCode::INVALID_RANGE, "FETCH start is after end");
        return;
    }

    const FullTrackName& fullTrackName = range.fullTrackName;
    auto* publisher = namespaceTree_.findTrackPublisher(fullTrackName);
    if (!publisher)
        publisher = namespaceTree_.findNamespacePublisher(fullTrackName.trackNamespace);
    if (!publisher) {
        sendError(RequestErrorCode::TRACK_NOT_EXIST, "Fetch publisher not found on this Relay");
        return;
    }
    if (!namespaceTree_.addTrackFetcher(fetch, session, publisher)) {
        sendError(RequestErrorCode::INTERNAL_ERROR, "failed to add TrackFetcher");
        return;
    }
}

void Relay::onTrackEmpty(const std::shared_ptr<Track>& track)
{
    namespaceTree_.pruneTrackIfEmpty({track->trackNamespace_, track->trackName_}, track);
}

bool Relay::onFetchPriority(Session* session, const FullTrackName& name, uint64_t id, uint8_t priority)
{
    auto track = namespaceTree_.findTrack(name);
    return track && track->updateFetchPriority(session, id, priority);
}

void Relay::onFetchOk(Session* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk)
{
    if (!namespaceTree_.notifyFetchOk(session, fullTrackName, fetchOk)) {
        MOQ_LOG_WARN("[Relay][onFetchOk] TrackFetcher not found, ftn:{} requestId:{}", fullTrackName.describe(), fetchOk.requestId);
    }
}

void Relay::onFetchError(Session* session, const FullTrackName& fullTrackName, const RequestError& error)
{
    const size_t removed = namespaceTree_.removeFetchers(fullTrackName, FetcherFilter::byPublisherRequest(session, error.requestId),
                                                         FetcherRemoveEvent::requestError(error.errorCode, error.reasonPhrase));
    if (removed == 0) {
        MOQ_LOG_WARN("[Relay][onFetchError] TrackFetcher not found, ftn:{} requestId:{}", fullTrackName.describe(), error.requestId);
    }
}

void Relay::onFetchCancel(Session* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel)
{
    const size_t removed = namespaceTree_.removeFetchers(fullTrackName, FetcherFilter::byFetcherRequest(session, fetchCancel.requestId),
                                                         FetcherRemoveEvent::cancelled());
    if (removed == 0) {
        MOQ_LOG_WARN("[Relay][onFetchCancel] TrackFetcher not found, ftn:{} requestId:{}", fullTrackName.describe(), fetchCancel.requestId);
    }
}

BidiErrorCode Relay::onBizOpen(Session* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<BizTrack>& track)
{
    track = namespaceTree_.addBizEndpoint(fullTrackName, *session, streamId);
    return track ? BidiErrorCode::NO_ERROR : BidiErrorCode::INVALID_OPEN;
}

void Relay::onBizClose(Session* session, StreamId streamId, const FullTrackName& fullTrackName)
{
    namespaceTree_.removeBizEndpoint(fullTrackName, *session, streamId);
}

void Relay::onRequestGoAway(Session* session, const FullTrackName& name, uint64_t id, uint64_t timeoutMs)
{
    auto track = namespaceTree_.findTrack(name);
    if (!track)
        return;
    if (auto pub = session->pubTracks().find(id); pub != session->pubTracks().end()) {
        if (track->publisher().session != session || track->publisher().requestId != id)
            return;
        if (!pub->second.passive) {
            Subscribe next{};
            next.fullTrackName = name;
            next.forward = track->publisher().forward;
            next.groupOrder = pub->second.groupOrder;
            next.priority = track->publisher().priority;
            next.newGroup = track->publisher().outstandingGroup;
            if (!session->sendSubscribe(std::move(next), id))
                session->onPublishDone({id, PublishDoneStatusCode::GOING_AWAY});
            return;
        }
        // The publisher owns its PUBLISH request. Drain only subscribers of this track.
        std::vector<std::pair<Session*, uint64_t>> targets;
        for (const auto& sub : track->subscribers())
            if (sub.subscribeOkSent || sub.viaNamespace)
                targets.emplace_back(sub.session, sub.requestId);
        for (const auto& [peer, request] : targets)
            peer->sendRequestGoAway(request, GoAway{"", timeoutMs});
        return;
    }
    if (session->subTracks().count(id)) {
        Publish offer;
        offer.fullTrackName = name;
        offer.trackAlias = track->sourceAlias_;
        offer.properties = track->publisher().properties;
        offer.largest = track->publisher().largest;
        track->getPublishParamsCache(offer.params);
        session->onUnsubscribe({id});
        session->sendPublish(std::move(offer));
        return;
    }
    track->migrateFetch(session, id, timeoutMs);
}

void Relay::scheduleIdleStreamScan(Transport& transport)
{
    constexpr uint64_t scanIntervalMs = 5000;
    auto weak = weak_from_this();
    timerWorker_->postDelayedTask(scanIntervalMs, [this, weak, &transport] {
        transport.runInReactor([weak, &transport] {
            if (auto relay = weak.lock()) {
                for (const auto& [id, session] : relay->sessionsByConnId_)
                    transport.scanIdleStreams(id);
            }
        });
        scheduleIdleStreamScan(transport);
    });
}

bool Relay::postTimeout(std::function<void()> task)
{
    if (transport_->runInReactor(task))
        return true;
    // Keep an expired timeout pending while the application queue is full.
    // The task carries a weak session reference, so a reused ID is unaffected.
    constexpr uint64_t retryDelayMs = 10;
    return timerWorker_->postDelayedTask(retryDelayMs, [this, task = std::move(task)]() mutable { postTimeout(std::move(task)); });
}

void Relay::onSessionClosing(Session* session)
{
    if (!session) {
        return;
    }
    std::map<uint64_t, PubSubInfo>& pub = session->pubTracks();
    std::map<uint64_t, PubSubInfo>& sub = session->subTracks();
    const auto& fetch = session->fetchContexts();
    std::map<uint64_t, PubSubInfo>& namespacePub = session->pubNamespaces();
    std::map<uint64_t, PubSubInfo>& namespaceSub = session->subNamespaces();

    MOQ_LOG_INFO("[Relay][clearSessionTrack] begin session:{} sub size:{} pub size:{} fetch size:{} ns sub size:{} ns pub size:{}",
                 session->logPrefix_, sub.size(), pub.size(), fetch.size(), namespaceSub.size(), namespacePub.size());

    SubscriberRemoveEvent subscriberRemoveEvent(SubscriberRemoveReason::SessionClosed);
    for (auto item : sub) {
        namespaceTree_.removeSubscribers(item.second.fullTrackName, SubscriberFilter::byRequest(session, item.first), subscriberRemoveEvent);
        prunePendingSubscription(item.second.fullTrackName);
    }
    for (auto item : pub) {
        PublishDone publishDone;
        publishDone.requestId = item.first;
        publishDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        PublisherRemoveEvent event(PublisherRemoveReason::Fallback, publishDone);
        namespaceTree_.removePublishers(item.second.fullTrackName, PublisherFilter::byRequest(session, item.first), event);
    }
    for (const auto& item : namespaceSub) {
        namespaceTree_.removeSubscribers(item.second.fullTrackName, SubscriberFilter::byRequest(session, item.first), subscriberRemoveEvent);
    }
    for (const auto& item : namespacePub) {
        namespaceTree_.removeNamespacePublisher(item.second.fullTrackName.trackNamespace, session, item.first);
    }
    clearFetchers(session);
    MOQ_LOG_INFO("[Relay][clearSessionTrack] end session:{}", session->logPrefix_);
}

void Relay::clearFetchers(Session* session)
{
    if (!session) {
        return;
    }
    std::set<FullTrackName> names;
    for (const auto& [id, fetch] : session->fetchContexts())
        names.insert(fetch.fullTrackName);
    const auto event = FetcherRemoveEvent::sessionClosed(session);
    for (const auto& name : names)
        namespaceTree_.removeFetchers(name, FetcherFilter::bySession(session), event);
}
