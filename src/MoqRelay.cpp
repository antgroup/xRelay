// SPDX-License-Identifier: MIT
#include "MoqRelay.h"
#include "MoqUtil.h"
#include <chrono>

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

void MoqRelay::onSubscribeNamespaceOk(MoqSession*, const SubscribeNamespace&) {}
void MoqRelay::onSubscribeNamespaceError(MoqSession*, const RequestError&, const TrackNamespace&) {}

void MoqRelay::onConnectionCreate(uint64_t connId, ConnectionType type)
{
    MOQ_LOG_INFO("conn {} connected", connId);
    // Deduplicate before constructing a session: xquic guarantees unique connIds,
    // but keep the connected begin log as a diagnostic entry point if an ID is already present.
    if (connMap_.find(connId) != connMap_.end()) {
        return;
    }
    if (connMap_.size() >= static_cast<size_t>(config_.maxConnections_)) {
        MOQ_LOG_WARN("[Relay][onConnectionCreate] connection limit reached: {}", config_.maxConnections_);
        qService_->closeConnection(connId);
        return;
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
    {
        // Dedup: if another thread already inserted this connId, skip.
        if (connMap_.find(connId) != connMap_.end()) {
            return;
        }
        connMap_[connId] = session;
    }

    session->status_ = MoqSession::SessionStatusConnected;
    if (type == ConnectionType::Quic)
        session->sendSetup();
    MOQ_LOG_INFO("[Relay][onConnectionCreate] connected session:{}", session->logPreffix_);
}

void MoqRelay::setQservice(QService* service)
{
    qService_ = service;
    if (service)
        scheduleIdleStreamScan(*service);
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

void MoqRelay::clearTrack(MoqSession* session)
{
    if (!session) {
        return;
    }
    std::map<uint64_t, PubSubInfo>& pub = session->getPubTrack();
    std::map<uint64_t, PubSubInfo>& sub = session->getSubTrack();
    std::map<uint64_t, FullTrackName>& fetch = session->getFetchTrack();
    std::map<uint64_t, PubSubInfo>& namespacePub = session->getPubNamespace();
    std::map<uint64_t, PubSubInfo>& namespaceSub = session->getSubNamespace();

    MOQ_LOG_INFO("[Relay][clearSessionTrack] begin session:{} sub size:{} pub size:{} fetch size:{} ns sub size:{} ns pub size:{}",
                 session->logPreffix_, sub.size(), pub.size(), fetch.size(), namespaceSub.size(), namespacePub.size());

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
    const auto fetches = session->getFetchTrack();
    const FetcherRemoveEvent event = FetcherRemoveEvent::sessionClosed(session);
    for (const auto& item : fetches) {
        namespaceManager_.removeFetchers(item.second, FetcherFilter::bySession(session), event);
    }
    session->getFetchTrack().clear();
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

void MoqRelay::onSubscribeUpdate(MoqSession* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate)
{
    if (!namespaceManager_.updateTrackSubscriber(fullTrackName, session, subscribeUpdate.subscriptionRequestId, subscribeUpdate)) {
        MOQ_LOG_WARN("[Relay][onSubscribeUpdate] subscriber update ignored, ftn:{} subscriptionRequestId:{} session:{}", fullTrackName.describe(),
                     subscribeUpdate.subscriptionRequestId, session ? session->logPreffix_ : "null");
    }
}

std::shared_ptr<MediaCallback> MoqRelay::onSubscribeOk(MoqSession* session, const SubscribeOk& subscribeOk, const Subscribe& subscribe)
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

RequestErrorCode MoqRelay::onUnSubscribeNamespace(MoqSession* session, const TrackNamespace& trackNamespace)
{
    MOQ_LOG_INFO("[Relay][onUnSubscribeNamespace] ns:{}, session:{}", trackNamespace.describe(), session->logPreffix_);
    SubscriberRemoveEvent event(SubscriberRemoveReason::Unsubscribe);
    namespaceManager_.removeSubscribers({trackNamespace, ""}, SubscriberFilter::bySession(session), event);
    return RequestErrorCode::NO_ERROR;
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

void MoqRelay::onPublish(MoqSession* session, const Publish& publish)
{
    if (!session->hasConnection() || !session->isSetupOk()) {
        session->onPublishRestore(publish, RequestErrorCode::CANCELLED, nullptr);
        return;
    }

    PublisherExtInfo publisherExtInfo;
    publisherExtInfo.pubNamespace = publish.fullTrackName.trackNamespace.describe();
    publisherExtInfo.seqTimestamp = MoqUtil::extractSeqTimestamp(publish.params).value_or(MoqUtil::currentTimeMillis());
    publisherExtInfo.start = kLocationMin;
    publisherExtInfo.endGroup = kLocationMax.group + 1;
    publisherExtInfo.priority = 128;
    publisherExtInfo.forward = publish.forward;
    auto track = namespaceManager_.setTrackPublisher(publish, session, publisherExtInfo);
    session->onPublishRestore(publish, track ? RequestErrorCode::NO_ERROR : RequestErrorCode::UNINTERESTED, track);
    if (track) {
        track->notifyPublisherForward();
    }
}

void MoqRelay::onSubscribe(MoqSession* session, const Subscribe& subscribe)
{
    if (!session->hasConnection() || !session->isSetupOk()) {
        session->onSubscribeRestore(subscribe, RequestErrorCode::CANCELLED);
        return;
    }

    MoqSession* trackPublisher = namespaceManager_.queryPublisher(subscribe.fullTrackName);
    const std::vector<MoqSession*> namespacePublishers =
        trackPublisher ? std::vector<MoqSession*>{} : namespaceManager_.queryNamespacePublishers(subscribe.fullTrackName.trackNamespace);
    if (!trackPublisher && namespacePublishers.empty() && !pendingSubscriptions_.count(subscribe.fullTrackName)) {
        session->onSubscribeRestore(subscribe, RequestErrorCode::TRACK_NOT_EXIST);
        return;
    }
    const bool added =
        namespaceManager_.addTrackSubscriber(subscribe, session, SubscribeExtInfo{false, MoqUtil::extractSeqTimestamp(subscribe.params).value_or(0)});
    if (!added) {
        session->onSubscribeRestore(subscribe, RequestErrorCode::INTERNAL_ERROR);
        return;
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
            session->onSubscribeRestore(subscribe, RequestErrorCode::TRACK_NOT_EXIST);
            return;
        }
    }
    session->onSubscribeRestore(subscribe, RequestErrorCode::NO_ERROR);
}

void MoqRelay::onSubscribeNamespace(MoqSession* session, const SubscribeNamespace& subscribeNamespace)
{
    if (!session->hasConnection() || !session->isSetupOk()) {
        session->onSubscribeNamespaceRestore(subscribeNamespace, RequestErrorCode::CANCELLED);
        return;
    }

    const bool added = namespaceManager_.addNamespaceSubscriber(
        subscribeNamespace, session, SubscribeExtInfo{true, MoqUtil::extractSeqTimestamp(subscribeNamespace.params).value_or(0)});
    if (!added) {
        session->onSubscribeNamespaceRestore(subscribeNamespace, RequestErrorCode::INTERNAL_ERROR);
        return;
    }
    session->onSubscribeNamespaceRestore(subscribeNamespace, RequestErrorCode::NO_ERROR);
    namespaceManager_.publishExistingTracksToSubscriber(subscribeNamespace.trackNamespacePrefix, session);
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

std::shared_ptr<MoqSession> MoqRelay::sessionFor(uint64_t conn) const
{
    auto it = connMap_.find(conn);
    return it == connMap_.end() ? nullptr : it->second;
}

template <typename Message, typename Handler>
void MoqRelay::handleSignal(uint64_t conn, StreamId stream, const Message& message, bool beforeSetup, Handler handler)
{
    if (auto session = sessionFor(conn); session && session->acceptSignal(stream, beforeSetup))
        (session.get()->*handler)(message);
}

void MoqRelay::onMoqMessage(uint64_t conn, StreamId stream, const moq::Message& message, size_t)
{
    if (auto session = sessionFor(conn))
        session->handleMoqMessage(stream, message);
}

void MoqRelay::onClientSetup(uint64_t conn, StreamId stream, const ClientSetup& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onClientSetup);
}

void MoqRelay::onServerSetup(uint64_t conn, StreamId stream, const ServerSetup& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onServerSetup);
}

void MoqRelay::onPublishNamespace(uint64_t conn, StreamId stream, const PublishNamespace& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onPublishNamespace);
}

void MoqRelay::onPublishNamespaceDone(uint64_t conn, StreamId stream, const PublishNamespaceDone& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onPublishNamespaceDone);
}

void MoqRelay::onPublish(uint64_t conn, StreamId stream, const Publish& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onPublish);
}

void MoqRelay::onPublishOk(uint64_t conn, StreamId stream, const PublishOk& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onPublishOk);
}

void MoqRelay::onPublishDone(uint64_t conn, StreamId stream, const PublishDone& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onPublishDone);
}

void MoqRelay::onSubscribe(uint64_t conn, StreamId stream, const Subscribe& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onSubscribe);
}

void MoqRelay::onSubscribeUpdate(uint64_t conn, StreamId stream, const SubscribeUpdate& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onSubscribeUpdate);
}

void MoqRelay::onSubscribeNamespace(uint64_t conn, StreamId stream, const SubscribeNamespace& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onSubscribeNamespace);
}

void MoqRelay::onSubscribeOk(uint64_t conn, StreamId stream, const SubscribeOk& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onSubscribeOk);
}

void MoqRelay::onFetch(uint64_t conn, StreamId stream, const Fetch& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onFetch);
}

void MoqRelay::onFetchOk(uint64_t conn, StreamId stream, const FetchOk& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onFetchOk);
}

void MoqRelay::onFetchCancel(uint64_t conn, StreamId stream, const FetchCancel& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onFetchCancel);
}

void MoqRelay::onSubscribeNamespaceOk(uint64_t conn, StreamId stream, const SubscribeNamespaceOk& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onSubscribeNamespaceOk);
}

void MoqRelay::onUnSubscribe(uint64_t conn, StreamId stream, const UnSubscribe& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onUnSubscribe);
}

void MoqRelay::onUnSubscribeNamespace(uint64_t conn, StreamId stream, const UnSubscribeNamespace& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onUnSubscribeNamespace);
}

void MoqRelay::onGoAway(uint64_t conn, StreamId stream, const GoAway& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onGoAway);
}

void MoqRelay::onMaxRequestId(uint64_t conn, StreamId stream, const MaxRequestId& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onMaxRequestId);
}

void MoqRelay::onRequestsBlocked(uint64_t conn, StreamId stream, const RequestsBlocked& message, bool beforeSetup)
{
    handleSignal(conn, stream, message, beforeSetup, &MoqSession::onRequestsBlocked);
}

void MoqRelay::onRequestError(uint64_t conn, StreamId stream, const RequestError& error, bool beforeSetup, MoqMsgType type)
{
    if (auto session = sessionFor(conn); session && session->acceptSignal(stream, beforeSetup))
        session->onRequestError(error, type);
}

void MoqRelay::handleMedia(uint64_t conn, StreamId stream, bool beforeSetup, const std::function<void(MoqSession&)>& event)
{
    if (auto s = sessionFor(conn); s && s->acceptInput(stream, beforeSetup))
        s->handleMediaEvent(stream, event);
}

void MoqRelay::onSubgroupBegin(uint64_t conn,
                               StreamId stream,
                               const SubgroupHeader& subgroup,
                               const SubgroupOptions& options,
                               uint64_t publication,
                               bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.handleSubgroupBegin(subgroup, options, publication); });
}

void MoqRelay::onObjectHeader(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.onObjectHeader(subgroup, object); });
}

void MoqRelay::onObjectStatus(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.onObjectStatus(subgroup, object); });
}

void MoqRelay::onObjectPayload(uint64_t conn,
                               StreamId stream,
                               const SubgroupHeader& subgroup,
                               const SubgroupObjectHeader& object,
                               const uint8_t* data,
                               size_t size,
                               bool complete,
                               bool fin,
                               bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.onObjectPayload(subgroup, object, data, size, complete, fin); });
}

void MoqRelay::onEndOfStream(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.onEndOfStream(subgroup); });
}

void MoqRelay::onFetchStreamBegin(uint64_t conn, StreamId stream, uint64_t request, bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.onFetchStreamBegin(request, stream); });
}

void MoqRelay::onFetchObjectHeader(uint64_t conn, StreamId stream, uint64_t request, const FetchObjectHeader& object, bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.onFetchObjectHeader(request, stream, object); });
}

void MoqRelay::onFetchObjectStatus(uint64_t conn, StreamId stream, uint64_t request, const FetchObjectHeader& object, bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.onFetchObjectStatus(request, stream, object); });
}

void MoqRelay::onFetchObjectPayload(uint64_t conn,
                                    StreamId stream,
                                    uint64_t request,
                                    const FetchObjectHeader& object,
                                    const uint8_t* data,
                                    size_t size,
                                    bool complete,
                                    bool fin,
                                    bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup,
                [&](MoqSession& session) { session.onFetchObjectPayload(request, stream, object, data, size, complete, fin); });
}

void MoqRelay::onFetchStreamEnd(uint64_t conn, StreamId stream, uint64_t request, bool beforeSetup)
{
    handleMedia(conn, stream, beforeSetup, [&](MoqSession& session) { session.onFetchStreamEnd(request, stream); });
}

void MoqRelay::onFetchSendResult(uint64_t conn, uint64_t requestId, bool success)
{
    auto session = sessionFor(conn);
    if (!session)
        return;
    auto& fetches = session->getFetchTrack();
    const auto fetch = fetches.find(requestId);
    if (fetch == fetches.end())
        return;
    if (auto track = namespaceManager_.findTrack(fetch->second))
        track->onFetchSendResult(session.get(), requestId, success);
}

void MoqRelay::onStreamData(uint64_t conn, StreamId id, const uint8_t* data, size_t size, bool fin, bool before)
{
    if (auto s = sessionFor(conn); s && s->acceptInput(id, before))
        s->handleBizData(id, data, size, fin);
}

void MoqRelay::onFetchStreamInterrupted(uint64_t conn, StreamId, uint64_t request)
{
    if (auto s = sessionFor(conn))
        s->handleFetchStreamInterruption(request);
}

void MoqRelay::onObjectDatagram(uint64_t conn,
                                const DatagramObjectHeader& header,
                                const uint8_t* data,
                                size_t size,
                                std::optional<uint64_t> publication,
                                bool before)
{
    if (auto s = sessionFor(conn); s && s->connectionAlive_) {
        if (s->connectionType_ == ConnectionType::WebSocket && (before || !s->isSetupOk()))
            s->closeConnection("websocket_before_setup", 4001);
        else if (!publication || s->ownsInboundAlias(header.trackAlias.value, *publication))
            s->onDatagram(header, data, size);
    }
}

void MoqRelay::onProtocolViolation(uint64_t conn, StreamId, bool, const char* reason, uint16_t code)
{
    if (auto s = sessionFor(conn); s && s->connectionAlive_)
        s->closeConnection(reason, code);
}

void MoqRelay::onStreamCreate(uint64_t connId, StreamId streamId, MCStreamType type, CreateDir direction, bool beforeSetup)
{
    const auto it = connMap_.find(connId);
    if (it != connMap_.end()) {
        auto session = it->second;
        session->handleStreamCreate(streamId, type, direction, beforeSetup);
    }
}

void MoqRelay::onStreamOpenFailed(uint64_t connId, StreamId streamId, MCStreamType streamType)
{
    if (auto session = sessionFor(connId))
        session->handleStreamOpenFailed(streamId, streamType);
}

void MoqRelay::onStreamClose(uint64_t connId, StreamId streamId, const StreamCloseStats& stats)
{
    const auto it = connMap_.find(connId);
    if (it != connMap_.end()) {
        auto session = it->second;
        session->handleStreamClose(streamId, stats);
    }
}

void MoqRelay::onMaxStreamsUpdate(uint64_t connId, MCStreamType type, uint64_t maxStreams)
{
    const auto it = connMap_.find(connId);
    if (it != connMap_.end()) {
        auto session = it->second;
        session->handleMaxStreamsUpdate(type, maxStreams);
    }
}
