// SPDX-License-Identifier: MIT
#include "MoqRelay.h"
#include "MoqUtil.h"
#include <chrono>
#include <set>

MoqRelay::MoqRelay(const RelayConfig& config) : config_(config)
{
    worker_ = std::make_unique<TaskRunner>();
    worker_->start("relay worker");
    MOQ_LOG_INFO("[Relay] standalone mode, client authentication disabled, version:{}, git_sha:{}, build_time:{}", config_.buildVersion_,
                 config_.buildGitSha_, config_.buildGitTime_);
}

MoqRelay::~MoqRelay()
{
    if (worker_)
        worker_->stop();
    for (auto& [connId, session] : connMap_) {
        session->detachConnection();
    }
}

void MoqRelay::setQservice(QService* service)
{
    qService_ = service;
    if (service)
        scheduleIdleStreamScan(*service);
}

void MoqRelay::stop()
{
    // Join delayed-task producers before destroying the application reactor.
    if (worker_) worker_->stop();
    if (qService_) qService_->stop();
    disconnectAllSessions();
}

void MoqRelay::disconnectAllSessions()
{
    for (auto& [connId, session] : connMap_) {
        session->clearTrack();
        session->detachConnection();
    }
    connMap_.clear();
}

std::weak_ptr<QConnectionObserver> MoqRelay::onConnectionCreate(uint64_t connId, ConnectionType type)
{
    MOQ_LOG_INFO("conn {} connected", connId);
    if (auto it = connMap_.find(connId); it != connMap_.end())
        return it->second;
    if (connMap_.size() >= static_cast<size_t>(config_.maxConnections_)) {
        MOQ_LOG_WARN("[Relay][onConnectionCreate] connection limit reached: {}", config_.maxConnections_);
        qService_->closeConnection(connId);
        return {};
    }
    MOQ_LOG_INFO("[Relay][onConnectionCreate] conn {} connected begin", connId);

    auto session = std::make_shared<MoqSession>(
        sessionId_++, config_, MoqSession::SessionRole::Server,
        [this](std::chrono::milliseconds delay, std::function<void()> task) {
            return worker_ && worker_->postDelayedTask(static_cast<uint64_t>(delay.count()), std::move(task));
        },
        [this](std::function<void()> task) { return postTimeout(std::move(task)); });
    session->attachConnection(qService_, connId, type);
    session->setSignalObserver(this);
    connMap_.emplace(connId, session);
    session->status_ = MoqSession::SessionStatusConnected;
    MOQ_LOG_INFO("[Relay][onConnectionCreate] connected session:{}", session->logPreffix_);
    return session;
}

void MoqRelay::onConnectionDestroy(uint64_t connId)
{
    const auto it = connMap_.find(connId);
    if (it == connMap_.end())
        return;
    auto session = it->second;
    session->detachConnection();
    session->clearTrack();
    connMap_.erase(it);
}

void MoqRelay::onError(const std::string& error, uint64_t connId)
{
    MOQ_LOG_ERROR("[Relay][onError] conn {} error: {}", connId, error);
}

void MoqRelay::scheduleIdleStreamScan(QService& service)
{
    constexpr uint64_t scanIntervalMs = 5000;
    auto weak = weak_from_this();
    worker_->postDelayedTask(scanIntervalMs, [this, weak, &service] {
        service.runInReactor([weak, &service] {
            if (auto relay = weak.lock()) {
                for (const auto& [id, session] : relay->connMap_)
                    service.scanIdleStreams(id);
            }
        });
        scheduleIdleStreamScan(service);
    });
}

bool MoqRelay::postTimeout(std::function<void()> task)
{
    if (qService_->runInReactor(task))
        return true;
    // Keep an expired timeout pending while the application queue is full.
    // The task carries a weak session reference, so a reused ID is unaffected.
    constexpr uint64_t retryDelayMs = 10;
    return worker_->postDelayedTask(retryDelayMs, [this, task = std::move(task)]() mutable { postTimeout(std::move(task)); });
}

void MoqRelay::onClientSetup(MoqSession*) {}

RequestErrorCode MoqRelay::onPublishNamespace(MoqSession* session, const PublishNamespace& publishNamespace)
{
    if (!session || !session->hasConnection() || !session->isSetupOk()) {
        return RequestErrorCode::CANCELLED;
    }
    return namespaceManager_.addNamespacePublisher(publishNamespace, session);
}

void MoqRelay::onPublishNamespaceDone(MoqSession* session, const TrackNamespace& trackNamespace, uint64_t requestId)
{
    if (!session) {
        return;
    }
    if (!namespaceManager_.removeNamespacePublisher(trackNamespace, session, requestId)) {
        MOQ_LOG_WARN("[Relay][onPublishNamespaceDone] namespace registration not found, ns:{} requestId:{} session:{}", trackNamespace.describe(),
                     requestId, session->logPreffix_);
    }
}

std::shared_ptr<Track> MoqRelay::onPublish(MoqSession* session, const Publish& publish)
{
    PublisherExtInfo publisherExtInfo;
    publisherExtInfo.pubNamespace = publish.fullTrackName.trackNamespace.describe();
    publisherExtInfo.seqTimestamp = MoqUtil::extractSeqTimestamp(publish.params).value_or(MoqUtil::currentTimeMillis());
    publisherExtInfo.start = kLocationMin;
    publisherExtInfo.endGroup = kLocationMax.group + 1;
    publisherExtInfo.priority = 128;
    publisherExtInfo.forward = publish.forward;
    return namespaceManager_.setTrackPublisher(publish, session, publisherExtInfo);
}

void MoqRelay::onPublishOk(MoqSession* session, const Publish& publish, const PublishOk& publishOk)
{
    const FullTrackName& fullTrackName = publish.fullTrackName;
    MOQ_LOG_INFO("[Relay][onPublishOk] ftn:{}, requestId:{}, session:{}", fullTrackName.describe(), publishOk.requestId, session->logPreffix_);
    const uint64_t publisherSeqTimestamp = MoqUtil::extractSeqTimestamp(publish.params).value_or(0);

    Subscribe subscribe;
    subscribe.fullTrackName = fullTrackName;
    subscribe.requestId = publishOk.requestId;
    subscribe.priority = publishOk.subscriberPriority;
    subscribe.groupOrder = publishOk.groupOrder;
    subscribe.forward = publishOk.forward;
    subscribe.locType = publishOk.locType;
    subscribe.start = publishOk.start;
    subscribe.endGroup = publishOk.endGroup.value_or(0);
    subscribe.tiid = MoqUtil::hash6(subscribe.fullTrackName.describe());

    if (!namespaceManager_.addTrackSubscriber(subscribe, session, SubscribeExtInfo{true, publisherSeqTimestamp})) {
        MOQ_LOG_WARN("[Relay][onPublishOk] add namespace track subscriber failed, ftn:{}, requestId:{}, publisherSeqTimestamp:{}, session:{}",
                     subscribe.fullTrackName.describe(), subscribe.requestId, publisherSeqTimestamp, session->logPreffix_);
        PublishDone publishDone;
        publishDone.requestId = subscribe.requestId;
        publishDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        publishDone.reasonPhrase = "publisher changed before subscriber bind";
        session->sendPublishDone(subscribe.fullTrackName, publish.trackAlias, publishDone);
        session->clearSubContext(subscribe.fullTrackName.describe(), subscribe.requestId);
        namespaceManager_.publishExistingTracksToSubscriber(fullTrackName.trackNamespace, session);
        return;
    }
}

void MoqRelay::onPublishDraining(MoqSession* session, const FullTrackName& name, const PublishDone& done)
{
    auto track = namespaceManager_.findTrack(name);
    if (track && track->publisher_.session == session && track->publisher_.requestId == done.requestId)
        track->notifyPublishDone(PublisherRemoveEvent(PublisherRemoveReason::Forward, done));
}

RequestErrorCode MoqRelay::onPublishDone(MoqSession* session, const FullTrackName& fullTrackName, const PublishDone& publishDone)
{
    uint64_t connId = session->getConnId();
    auto it = connMap_.find(connId);
    if (it == connMap_.end()) {
        return RequestErrorCode::CONN_NOT_EXIST;
    }
    MOQ_LOG_INFO("[Relay][onPublishDone] ftn:{}, session:{}", fullTrackName.describe(), session->logPreffix_);

    PublisherRemoveEvent event(PublisherRemoveReason::Forward, publishDone);
    namespaceManager_.removePublishers(fullTrackName, PublisherFilter::byRequest(session, publishDone.requestId), event);
    return RequestErrorCode::NO_ERROR;
}

RequestErrorCode MoqRelay::onSubscribe(MoqSession* session, const Subscribe& subscribe)
{
    if (!session->hasConnection() || !session->isSetupOk())
        return RequestErrorCode::CANCELLED;

    MoqSession* trackPublisher = namespaceManager_.queryPublisher(subscribe.fullTrackName);
    const std::vector<MoqSession*> namespacePublishers =
        trackPublisher ? std::vector<MoqSession*>{} : namespaceManager_.queryNamespacePublishers(subscribe.fullTrackName.trackNamespace);
    if (!trackPublisher && namespacePublishers.empty() && !pendingSubscriptions_.count(subscribe.fullTrackName)) {
        return RequestErrorCode::TRACK_NOT_EXIST;
    }
    const bool added =
        namespaceManager_.addTrackSubscriber(subscribe, session, SubscribeExtInfo{false, MoqUtil::extractSeqTimestamp(subscribe.params).value_or(0)});
    if (!added) {
        return RequestErrorCode::INTERNAL_ERROR;
    }

    if (!trackPublisher) {
        auto& pending = pendingSubscriptions_[subscribe.fullTrackName];
        for (MoqSession* namespacePublisher : namespacePublishers) {
            Subscribe upstreamSubscribe = subscribe;
            upstreamSubscribe.forward = true;
            if (namespacePublisher->sendSubscribe(std::move(upstreamSubscribe)))
                pending.upstreams.insert(namespacePublisher);
        }
        if (pending.upstreams.empty()) {
            pendingSubscriptions_.erase(subscribe.fullTrackName);
            SubscriberRemoveEvent event(SubscriberRemoveReason::Unsubscribe);
            namespaceManager_.removeSubscribers(subscribe.fullTrackName, SubscriberFilter::byRequest(session, subscribe.requestId), event);
            return RequestErrorCode::TRACK_NOT_EXIST;
        }
    }
    return RequestErrorCode::NO_ERROR;
}

std::shared_ptr<Track> MoqRelay::onSubscribeOk(MoqSession* session, const SubscribeOk& subscribeOk, const Subscribe& subscribe)
{
    const FullTrackName& fullTrackName = subscribe.fullTrackName;
    MOQ_LOG_INFO("[Relay][onSubscribeOk] ftn:{}, session:{}", fullTrackName.describe(), session->logPreffix_);
    MOQ_LOG_DEBUG("[TRACE][SUB_OK->SET_PUB] session={} ftn:{} alias={} — SubscribeOk binds local publisher", session->logPreffix_,
                  fullTrackName.describe(), subscribeOk.trackAlias.value);
    Publish publish;
    publish.requestId = subscribeOk.requestId;
    publish.fullTrackName = fullTrackName;
    publish.trackAlias = subscribeOk.trackAlias;
    publish.groupOrder = subscribeOk.groupOrder;
    publish.largest = subscribeOk.largest;
    publish.forward = subscribe.forward;
    publish.params = subscribeOk.params;
    const std::string pubNamespace = fullTrackName.trackNamespace.describe();
    const uint64_t seqTimestamp = MoqUtil::extractSeqTimestamp(subscribeOk.params).value_or(MoqUtil::currentTimeMillis());
    const SubscribeRange range = MoqUtil::toSubscribeRange(subscribe, subscribeOk.largest);
    PublisherExtInfo publisherExtInfo;
    publisherExtInfo.pubNamespace = pubNamespace;
    publisherExtInfo.seqTimestamp = seqTimestamp;
    publisherExtInfo.start = range.start;
    publisherExtInfo.endGroup = subscribe.locType == LocationType::AbsoluteRange ? subscribe.endGroup + 1 : 0;
    publisherExtInfo.priority = subscribe.priority;
    publisherExtInfo.forward = subscribe.forward;
    auto track = namespaceManager_.setTrackPublisher(publish, session, publisherExtInfo);
    if (track) {
        pendingSubscriptions_.erase(fullTrackName);
        track->notifyPublisherForward();
    }
    else {
        onSubscribeError(session, fullTrackName, RequestErrorCode::TRACK_NOT_EXIST);
    }
    return track;
}

void MoqRelay::onSubscribeError(MoqSession* session, const FullTrackName& fullTrackName, RequestErrorCode error)
{
    auto pending = pendingSubscriptions_.find(fullTrackName);
    if (pending == pendingSubscriptions_.end() || !pending->second.upstreams.erase(session))
        return;
    pending->second.timedOut |= error == RequestErrorCode::TIMEOUT;
    if (!pending->second.upstreams.empty())
        return;

    const auto result = pending->second.timedOut ? RequestErrorCode::TIMEOUT : error;
    pendingSubscriptions_.erase(pending);
    namespaceManager_.rejectPendingSubscribers(fullTrackName, result);
}

void MoqRelay::onSubscribeUpdate(MoqSession* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate)
{
    if (!namespaceManager_.updateTrackSubscriber(fullTrackName, session, subscribeUpdate.subscriptionRequestId, subscribeUpdate)) {
        MOQ_LOG_WARN("[Relay][onSubscribeUpdate] subscriber update ignored, ftn:{} subscriptionRequestId:{} session:{}", fullTrackName.describe(),
                     subscribeUpdate.subscriptionRequestId, session ? session->logPreffix_ : "null");
    }
}

RequestErrorCode MoqRelay::onUnSubscribe(MoqSession* session, const FullTrackName& fullTrackName, uint64_t requestId)
{
    MOQ_LOG_INFO("[Relay][onUnSubscribe] ftn:{}, session:{}", fullTrackName.describe(), session->logPreffix_);
    uint64_t connId = session->getConnId();
    if (connMap_.find(connId) == connMap_.end()) {
        return RequestErrorCode::CONN_NOT_EXIST;
    }
    SubscriberRemoveEvent event(SubscriberRemoveReason::Unsubscribe);
    namespaceManager_.removeSubscribers(fullTrackName, SubscriberFilter::byRequest(session, requestId), event);
    return RequestErrorCode::NO_ERROR;
}

RequestErrorCode MoqRelay::onSubscribeNamespace(MoqSession* session, const SubscribeNamespace& subscribeNamespace)
{
    if (!session->hasConnection() || !session->isSetupOk())
        return RequestErrorCode::CANCELLED;

    const bool added = namespaceManager_.addNamespaceSubscriber(
        subscribeNamespace, session, SubscribeExtInfo{true, MoqUtil::extractSeqTimestamp(subscribeNamespace.params).value_or(0)});
    return added ? RequestErrorCode::NO_ERROR : RequestErrorCode::INTERNAL_ERROR;
}

void MoqRelay::publishExistingTracksToSubscriber(const TrackNamespace& prefix, MoqSession* session)
{
    namespaceManager_.publishExistingTracksToSubscriber(prefix, session);
}

void MoqRelay::onSubscribeNamespaceOk(MoqSession*, const SubscribeNamespace&) {}

void MoqRelay::onSubscribeNamespaceError(MoqSession*, const RequestError&, const TrackNamespace&) {}

RequestErrorCode MoqRelay::onUnSubscribeNamespace(MoqSession* session, const TrackNamespace& trackNamespace)
{
    MOQ_LOG_INFO("[Relay][onUnSubscribeNamespace] ns:{}, session:{}", trackNamespace.describe(), session->logPreffix_);
    SubscriberRemoveEvent event(SubscriberRemoveReason::Unsubscribe);
    namespaceManager_.removeSubscribers({trackNamespace, ""}, SubscriberFilter::bySession(session), event);
    return RequestErrorCode::NO_ERROR;
}

void MoqRelay::onFetch(MoqSession* session, const Fetch& fetch)
{
    const auto sendError = [session, requestId = fetch.requestId](RequestErrorCode code, const std::string& reason) {
        if (!session) {
            return;
        }
        RequestError error;
        error.requestId = requestId;
        error.errorCode = code;
        error.reasonPhrase = reason;
        session->sendRequestError(error, MoqMsgType::FETCH_ERROR);
    };

    if (fetch.fetchType != FetchType::Standalone || !fetch.standalone.has_value()) {
        sendError(RequestErrorCode::NOT_SUPPORTED, "only standalone FETCH is supported");
        return;
    }

    const FetchStandalone& standalone = *fetch.standalone;
    if (standalone.fullTrackName.trackNamespace.empty() || standalone.fullTrackName.trackName.empty()) {
        sendError(RequestErrorCode::INVALID_RANGE, "FETCH full track name is empty");
        return;
    }
    if (standalone.startLocation.group > standalone.endLocation.group ||
        (standalone.startLocation.group == standalone.endLocation.group && standalone.startLocation.object > standalone.endLocation.object)) {
        sendError(RequestErrorCode::INVALID_RANGE, "FETCH start is after end");
        return;
    }

    const FullTrackName& fullTrackName = standalone.fullTrackName;
    if (!namespaceManager_.queryPublisher(fullTrackName)) {
        sendError(RequestErrorCode::TRACK_NOT_EXIST, "Fetch publisher not found on this Relay");
        return;
    }
    if (!namespaceManager_.addTrackFetcher(fetch, session)) {
        sendError(RequestErrorCode::INTERNAL_ERROR, "failed to add TrackFetcher");
        return;
    }
}

void MoqRelay::onFetchOk(MoqSession* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk)
{
    if (!namespaceManager_.notifyFetchOk(session, fullTrackName, fetchOk)) {
        MOQ_LOG_WARN("[Relay][onFetchOk] TrackFetcher not found, ftn:{} requestId:{}", fullTrackName.describe(), fetchOk.requestId);
    }
}

void MoqRelay::onFetchError(MoqSession* session, const FullTrackName& fullTrackName, const RequestError& error)
{
    const size_t removed = namespaceManager_.removeFetchers(fullTrackName, FetcherFilter::byPublisherRequest(session, error.requestId),
                                                            FetcherRemoveEvent::requestError(error.errorCode, error.reasonPhrase));
    if (removed == 0) {
        MOQ_LOG_WARN("[Relay][onFetchError] TrackFetcher not found, ftn:{} requestId:{}", fullTrackName.describe(), error.requestId);
    }
}

void MoqRelay::onFetchCancel(MoqSession* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel)
{
    const size_t removed = namespaceManager_.removeFetchers(fullTrackName, FetcherFilter::byFetcherRequest(session, fetchCancel.requestId),
                                                            FetcherRemoveEvent::cancelled());
    if (removed == 0) {
        MOQ_LOG_WARN("[Relay][onFetchCancel] TrackFetcher not found, ftn:{} requestId:{}", fullTrackName.describe(), fetchCancel.requestId);
    }
}

BidiErrorCode MoqRelay::onBizOpen(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<MoqBizTrack>& track)
{
    track = namespaceManager_.addBizEndpoint(fullTrackName, *session, streamId);
    return track ? BidiErrorCode::NO_ERROR : BidiErrorCode::INVALID_OPEN;
}

void MoqRelay::onBizClose(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName)
{
    namespaceManager_.removeBizEndpoint(fullTrackName, *session, streamId);
}

void MoqRelay::clearTrack(MoqSession* session)
{
    if (!session) {
        return;
    }
    std::map<uint64_t, PubSubInfo>& pub = session->getPubTrack();
    std::map<uint64_t, PubSubInfo>& sub = session->getSubTrack();
    std::map<uint64_t, PubSubInfo>& namespacePub = session->getPubNamespace();
    std::map<uint64_t, PubSubInfo>& namespaceSub = session->getSubNamespace();

    MOQ_LOG_INFO("[Relay][clearSessionTrack] begin session:{} sub size:{} pub size:{} fetch size:{} ns sub size:{} ns pub size:{}",
                 session->logPreffix_, sub.size(), pub.size(), session->fetchContexts().size(), namespaceSub.size(), namespacePub.size());

    SubscriberRemoveEvent subscriberRemoveEvent(SubscriberRemoveReason::SessionClosed);
    for (auto item : sub) {
        namespaceManager_.removeSubscribers(item.second.fullTrackName, SubscriberFilter::byRequest(session, item.first), subscriberRemoveEvent);
    }
    for (auto item : pub) {
        PublishDone publishDone;
        publishDone.requestId = item.first;
        publishDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        PublisherRemoveEvent event(PublisherRemoveReason::Fallback, publishDone);
        namespaceManager_.removePublishers(item.second.fullTrackName, PublisherFilter::byRequest(session, item.first), event);
    }
    for (const auto& item : namespaceSub) {
        namespaceManager_.removeSubscribers(item.second.fullTrackName, SubscriberFilter::byRequest(session, item.first), subscriberRemoveEvent);
    }
    for (const auto& item : namespacePub) {
        namespaceManager_.removeNamespacePublisher(item.second.fullTrackName.trackNamespace, session, item.first);
    }
    clearFetchers(session);
    MOQ_LOG_INFO("[Relay][clearSessionTrack] end session:{}", session->logPreffix_);
}

void MoqRelay::clearFetchers(MoqSession* session)
{
    if (!session) {
        return;
    }
    // Each removal clears all of this session's requests on the track and mutates fetchContexts().
    std::set<FullTrackName> tracks;
    for (const auto& item : session->fetchContexts())
        tracks.insert(item.second.fullTrackName);

    const auto filter = FetcherFilter::bySession(session);
    const auto event = FetcherRemoveEvent::sessionClosed(session);
    for (const auto& name : tracks)
        namespaceManager_.removeFetchers(name, filter, event);
}
