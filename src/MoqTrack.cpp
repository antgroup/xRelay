// SPDX-License-Identifier: MIT
#include "MoqTrack.h"

#include "MoqSession.h"

#include <algorithm>
#include <utility>

namespace {

template <typename T>
bool matchesOptional(const std::optional<T>& expected, const T& actual)
{
    return !expected || actual == *expected;
}

template <typename Subscriber>
bool matchesSubscriber(const SubscriberFilter& filter, const Subscriber& subscriber)
{
    if (!subscriber.session) {
        return false;
    }
    return (!filter.session || subscriber.session == filter.session) && matchesOptional(filter.requestId, subscriber.requestId) &&
           matchesOptional(filter.seqTimestamp, subscriber.seqTimestamp);
}

void cancelFetchPublisher(const TrackFetcher& fetcher)
{
    if (!fetcher.publisherSession || !fetcher.publisherRequestId.has_value()) {
        return;
    }
    FetchCancel cancel;
    cancel.requestId = *fetcher.publisherRequestId;
    fetcher.publisherSession->sendFetchCancel(cancel);
}

}  // namespace

Track::Track() = default;

Track::~Track() = default;

PublisherFilter PublisherFilter::bySession(MoqSession* session)
{
    PublisherFilter filter;
    filter.session = session;
    return filter;
}

PublisherFilter PublisherFilter::byRequest(MoqSession* session, uint64_t requestId)
{
    PublisherFilter filter = bySession(session);
    filter.requestId = requestId;
    return filter;
}

bool PublisherFilter::empty() const
{
    return !session && !requestId && !pubNamespace && !seqTimestamp;
}

bool PublisherFilter::matches(const TrackPublisher& publisher) const
{
    if (!publisher.session) {
        return false;
    }
    return (!session || publisher.session == session) && matchesOptional(requestId, publisher.requestId) &&
           matchesOptional(pubNamespace, publisher.pubNamespace) && matchesOptional(seqTimestamp, publisher.seqTimestamp);
}

SubscriberFilter SubscriberFilter::bySession(MoqSession* session)
{
    SubscriberFilter filter;
    filter.session = session;
    return filter;
}

SubscriberFilter SubscriberFilter::byRequest(MoqSession* session, uint64_t requestId)
{
    SubscriberFilter filter = bySession(session);
    filter.requestId = requestId;
    return filter;
}

bool SubscriberFilter::empty() const
{
    return !session && !requestId && !seqTimestamp;
}

bool SubscriberFilter::matches(const TrackSubscriber& subscriber) const
{
    return matchesSubscriber(*this, subscriber);
}

bool SubscriberFilter::matches(const NamespaceSubscriber& subscriber) const
{
    return matchesSubscriber(*this, subscriber);
}

FetcherRemoveEvent FetcherRemoveEvent::cancelled()
{
    return FetcherRemoveEvent{};
}

FetcherRemoveEvent FetcherRemoveEvent::sessionClosed(MoqSession* session)
{
    FetcherRemoveEvent event;
    event.reason = FetcherRemoveReason::SessionClosed;
    event.session = session;
    return event;
}

FetcherRemoveEvent FetcherRemoveEvent::requestError(RequestErrorCode code, std::string reason)
{
    FetcherRemoveEvent event;
    event.reason = FetcherRemoveReason::RequestError;
    event.errorCode = code;
    event.reasonPhrase = std::move(reason);
    return event;
}

FetcherRemoveEvent FetcherRemoveEvent::completed()
{
    FetcherRemoveEvent event;
    event.reason = FetcherRemoveReason::Completed;
    return event;
}

// ======================= Track =======================

void Track::notifySubscribeOk(TrackSubscriber& subscriber)
{
    if (subscriber.haveSentSubOk || subscriber.haveSentSubError) {
        return;
    }
    // Do not send SubscribeOk for a track established through a Namespace subscription.
    if (subscriber.isNamespaceSubscribe) {
        return;
    }
    std::optional<TrackAlias> mockAlias;
    if (publisher_.session) {
        FullTrackName fullTrackName;
        fullTrackName.trackNamespace = trackNamespace_;
        fullTrackName.trackName = trackId_;
        uint64_t sourceSeqTimestamp = publisher_.seqTimestamp;
        mockAlias = subscriber.session->downstreamAlias(fullTrackName, sourceSeqTimestamp);
        if (!subscriber.session->bindAliasChannel(fullTrackName, alias_, *mockAlias, subscriber.requestId, sourceSeqTimestamp))
            return;
    }
    if (!mockAlias.has_value()) {
        MOQ_LOG_WARN("onUpdatePublisher: cannot create mockAlias for track {}", trackId_);
        return;  // Skip this subscriber.
    }

    SubscribeOk subscribeOk;
    subscribeOk.requestId = subscriber.requestId;
    subscribeOk.trackAlias = mockAlias.value();  // Use mockAlias.
    subscribeOk.expires = std::chrono::milliseconds(0);
    subscribeOk.groupOrder = GroupOrder::NewestFirst;
    subscribeOk.largest = publisher_.largest;

    Parameters publishParams;
    if (getPublishParamsCache(publishParams)) {
        subscribeOk.params = publishParams;
    }
    if (subscriber.session) {
        subscriber.session->sendSubscribeOk(subscribeOk);
        subscriber.haveSentSubOk = true;
    }
}

void Track::onUpdatePublisher()
{
    // Send delayed SubscribeOk messages to all subscribers.
    for (auto& subscriber : subscribers_) {
        notifySubscribeOk(subscriber);
    }
    setFetchPublisher(publisher_.session);
}

std::optional<bool> Track::subscriberForward() const
{
    return subscribers_.empty() ? std::nullopt : std::optional<bool>{subscribers_.front().forward};
}

bool Track::shouldForwardToSubscriber(const TrackSubscriber& subscriber) const
{
    return subscriber.session && subscriber.forward;
}

void Track::notifyPublisherForward()
{
    if (!publisher_.session || publisher_.forward) {
        return;
    }

    auto firstSubscriber = std::find_if(subscribers_.begin(), subscribers_.end(), [](const TrackSubscriber& subscriber) {
        return subscriber.forward && (subscriber.isNamespaceSubscribe || subscriber.haveSentSubOk);
    });
    if (firstSubscriber == subscribers_.end()) {
        return;
    }

    if (!publisher_.start.has_value() || !publisher_.endGroup.has_value()) {
        MOQ_LOG_WARN("[Track][notify_publisher_forward] ns:{} track:{} action=update_skip reason=wire_snapshot_missing "
                     "subscriberRequestId:{} publisherRequestId:{}",
                     trackNamespace_.describe(), trackId_, firstSubscriber->requestId, publisher_.requestId);
        return;
    }

    SubscribeUpdate outgoing;
    outgoing.subscriptionRequestId = publisher_.requestId;
    outgoing.start = publisher_.start;
    outgoing.endGroup = publisher_.endGroup;
    outgoing.priority = publisher_.priority;
    outgoing.forward = true;
    if (!publisher_.session->sendSubscribeUpdate(outgoing)) {
        MOQ_LOG_WARN("[Track][notify_publisher_forward] ns:{} track:{} action=update_send reason=send_failed "
                     "subscriberRequestId:{} publisherRequestId:{} forward:1",
                     trackNamespace_.describe(), trackId_, firstSubscriber->requestId, publisher_.requestId);
        return;
    }

    publisher_.forward = true;
    MOQ_LOG_INFO("[Track][notify_publisher_forward] ns:{} track:{} action=update_send subscriberRequestId:{} publisherRequestId:{} "
                 "forward:1",
                 trackNamespace_.describe(), trackId_, firstSubscriber->requestId, publisher_.requestId);
}

void Track::onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options)
{
    stat_.pubGroupCnt++;

    FullTrackName ftn{trackNamespace_, trackId_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (shouldForwardToSubscriber(subscriber)) {
            subscriber.session->relaySubgroupBegin(fullName, header, options);
        }
    }
}

void Track::onObjectHeader(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader)
{
    MOQ_LOG_DEBUG("[Track][onObjectHeader] ns:{} track:{} {} {} subs:{}", trackNamespace_.describe(), trackId_, subGroupHeader.logString(),
                  objectHeader.logString(), subscribers_.size());

    FullTrackName ftn{trackNamespace_, trackId_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (!shouldForwardToSubscriber(subscriber)) {
            continue;
        }

        subscriber.session->relayObjectHeader(fullName, subGroupHeader, objectHeader);
    }
}

void Track::onObjectStatus(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader)
{
    MOQ_LOG_DEBUG("[Track][onObjectStatus] ns:{} track:{} {} {} subs:{}", trackNamespace_.describe(), trackId_, subGroupHeader.logString(),
                  objectHeader.logString(), subscribers_.size());
    publisher_.updateLargest(AbsoluteLocation{subGroupHeader.groupId, objectHeader.objectId});

    FullTrackName ftn{trackNamespace_, trackId_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (!shouldForwardToSubscriber(subscriber)) {
            continue;
        }

        subscriber.session->relayObjectStatus(fullName, subGroupHeader, objectHeader);
    }
}

void Track::onObjectPayload(const SubgroupHeader& subGroupHeader,
                            const SubgroupObjectHeader& header,
                            const uint8_t* payload,
                            size_t size,
                            bool objectComplete,
                            bool streamEof)
{
    MOQ_LOG_DEBUG("[Track][onObjectPayload] ns:{} track:{} alias:{} gid:{} sgid:{} oid:{} sz:{} eof:{} subs:{}", trackNamespace_.describe(), trackId_,
                  subGroupHeader.trackAlias.value, subGroupHeader.groupId, subGroupHeader.subGroupId, header.objectId, size, streamEof,
                  subscribers_.size());
    if (objectComplete) {
        publisher_.updateLargest(AbsoluteLocation{subGroupHeader.groupId, header.objectId});
    }
    stat_.pubPayloadSizeSum += size;

    FullTrackName ftn{trackNamespace_, trackId_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (!shouldForwardToSubscriber(subscriber)) {
            continue;
        }

        const int sent = subscriber.session->relayObjectPayload(fullName, subGroupHeader, header, payload, size, objectComplete, streamEof);
        if (sent > 0) {
            subscriber.payloadSizeSum->fetch_add(static_cast<uint64_t>(sent), std::memory_order_relaxed);
        }
    }
}

void Track::onEndOfStream(const SubgroupHeader& subGroupHeader)
{
    MOQ_LOG_DEBUG("[Track][onEndOfStream] ns:{} track:{} {} subs:{}", trackNamespace_.describe(), trackId_, subGroupHeader.logString(),
                  subscribers_.size());

    FullTrackName ftn{trackNamespace_, trackId_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        subscriber.session->relayEndOfStream(fullName, subGroupHeader);
    }
}

void Track::onDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    if (publisher_.haveSendPublishDone)
        return;
    MOQ_LOG_DEBUG("[Track][onDatagram] ns:{} track:{} {} sz:{} subs:{}", trackNamespace_.describe(), trackId_, header.logString(), size,
                  subscribers_.size());
    publisher_.updateLargest(AbsoluteLocation{header.groupId, header.objectId});
    stat_.pubPayloadSizeSum += size;

    FullTrackName ftn{trackNamespace_, trackId_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (!shouldForwardToSubscriber(subscriber)) {
            continue;
        }
        size_t sent = subscriber.session->relayDatagram(fullName, header, payload, size);
        subscriber.payloadSizeSum->fetch_add(sent, std::memory_order_relaxed);
    }
}

bool Track::addSubscriber(MoqSession* s, const Subscribe& subscribe, const SubscribeExtInfo& subscribeExtInfo)
{
    if (!s || publisher_.haveSendPublishDone)
        return false;
    const uint64_t requestId = subscribe.requestId;
    if (subscribeExtInfo.isNamespaceSubscribe && (!publisher_.session || publisher_.seqTimestamp != subscribeExtInfo.seqTimestamp)) {
        MOQ_LOG_INFO("[Track][add_subscriber] reject stale namespace publish, ns:{} track:{} expectedSeqTimestamp:{} currentSeqTimestamp:{}",
                     trackNamespace_.describe(), trackId_, subscribeExtInfo.seqTimestamp, publisher_.seqTimestamp);
        return false;
    }
    auto subscriberIt =
        std::find_if(subscribers_.begin(), subscribers_.end(), [s](const TrackSubscriber& subscriber) { return subscriber.session == s; });

    TrackSubscriber subscriber;
    subscriber.session = s;
    subscriber.requestId = requestId;
    subscriber.isNamespaceSubscribe = subscribeExtInfo.isNamespaceSubscribe;
    subscriber.seqTimestamp = subscribeExtInfo.seqTimestamp;
    subscriber.start = subscribe.start;
    subscriber.endGroup = subscribe.locType == LocationType::AbsoluteRange ? std::optional<uint64_t>{subscribe.endGroup} : std::nullopt;
    subscriber.priority = subscribe.priority;
    subscriber.forward = subscribe.forward;
    subscriber.sessionLogPrefix = s->logPreffix_;
    MOQ_LOG_DEBUG("[TRACE][SUB_ADD] ns:{} track:{} sub_session={} publisher.session={} existing_subs={} — BEFORE add subscriber",
                  trackNamespace_.describe(), trackId_, (void*)s, (void*)publisher_.session, subscribers_.size());

    size_t targetIdx = (subscriberIt == subscribers_.end()) ? subscribers_.size() : static_cast<size_t>(subscriberIt - subscribers_.begin());

    if (subscriberIt != subscribers_.end()) {
        if (subscriberIt->requestId != requestId) {
            uint64_t oldRequestId = subscriberIt->requestId;
            TrackSubscriber newSub;
            newSub.session = s;
            newSub.requestId = requestId;
            newSub.isNamespaceSubscribe = subscribeExtInfo.isNamespaceSubscribe;
            newSub.seqTimestamp = subscribeExtInfo.seqTimestamp;
            newSub.start = subscribe.start;
            newSub.endGroup = subscribe.locType == LocationType::AbsoluteRange ? std::optional<uint64_t>{subscribe.endGroup} : std::nullopt;
            newSub.priority = subscribe.priority;
            newSub.forward = subscribe.forward;
            newSub.sessionLogPrefix = s->logPreffix_;
            *subscriberIt = newSub;
            MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} subscriber reset, old requestId:{} new requestId:{}", trackNamespace_.describe(),
                         trackId_, oldRequestId, requestId);
            if (publisher_.session) {
                notifySubscribeOk(*subscriberIt);
            }
        }
        else {
            MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} idempotent subscriber, requestId:{}", trackNamespace_.describe(), trackId_,
                         requestId);
        }
    }
    else {
        subscribers_.push_back(subscriber);
        targetIdx = subscribers_.size() - 1;
        TrackSubscriber* targetSubscriber = &subscribers_.back();
        if (publisher_.session && targetSubscriber) {
            notifySubscribeOk(*targetSubscriber);
        }
        MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} subscriber added, total subscribers:{}", trackNamespace_.describe(), trackId_,
                     subscribers_.size());
    }

    if (publisher_.session) {
        TrackSubscriber& targetSub = subscribers_[targetIdx];
        MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} publisher ready, notifying subscriber", trackNamespace_.describe(), trackId_);
        notifySubscribeOk(targetSub);
        MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} notifySubscribeOk done", trackNamespace_.describe(), trackId_);
    }
    return true;
}

bool Track::updateSubscriber(MoqSession* session, uint64_t requestId, const SubscribeUpdate& subscribeUpdate)
{
    auto subscriber = std::find_if(subscribers_.begin(), subscribers_.end(), [session, requestId](const TrackSubscriber& item) {
        return item.session == session && item.requestId == requestId;
    });
    if (subscriber == subscribers_.end()) {
        MOQ_LOG_WARN("[Track][update_subscriber] ns:{} track:{} subscriber not found, requestId:{}", trackNamespace_.describe(), trackId_, requestId);
        return false;
    }
    if (!subscribeUpdate.forward.has_value()) {
        return false;
    }

    const bool oldForward = subscriber->forward;
    const bool newForward = *subscribeUpdate.forward;
    if (subscribeUpdate.start.has_value()) {
        subscriber->start = subscribeUpdate.start;
    }
    if (subscribeUpdate.endGroup.has_value()) {
        subscriber->endGroup = *subscribeUpdate.endGroup;
    }
    subscriber->priority = subscribeUpdate.priority;
    subscriber->forward = newForward;
    if (oldForward == newForward) {
        MOQ_LOG_INFO("[Track][update_subscriber] ns:{} track:{} action=update_skip reason=same_value requestId:{} forward:{}",
                     trackNamespace_.describe(), trackId_, requestId, newForward);
        return true;
    }

    MOQ_LOG_INFO("[Track][update_subscriber] ns:{} track:{} action=local_update requestId:{} oldForward:{} newForward:{}", trackNamespace_.describe(),
                 trackId_, requestId, oldForward, newForward);
    return true;
}

bool Track::addFetcher(MoqSession* session, const Fetch& fetch)
{
    if (!session || fetch.fetchType != FetchType::Standalone || !fetch.standalone.has_value()) {
        return false;
    }
    auto existing = std::find_if(fetchers_.begin(), fetchers_.end(), [session, &fetch](const TrackFetcher& fetcher) {
        return fetcher.fetcherSession == session && fetcher.fetcherRequestId == fetch.requestId;
    });
    if (existing != fetchers_.end()) {
        return true;
    }

    TrackFetcher fetcher;
    fetcher.fetcherSession = session;
    fetcher.fetcherRequestId = fetch.requestId;
    fetcher.range = *fetch.standalone;
    fetcher.subscriberPriority = fetch.subscriberPriority;
    fetcher.groupOrder = fetch.groupOrder;
    fetcher.params = fetch.params;
    session->setFetchContext(fetch.requestId, fetch.standalone->fullTrackName);
    fetchers_.push_back(std::move(fetcher));

    if (publisher_.session) {
        setFetchPublisher(publisher_.session);
    }
    return true;
}

void Track::setFetchPublisher(MoqSession* session)
{
    if (!session) {
        return;
    }
    for (size_t i = 0; i < fetchers_.size();) {
        TrackFetcher& fetcher = fetchers_[i];
        if (fetcher.state != TrackFetcherState::WaitingPublisher) {
            ++i;
            continue;
        }
        if (fetcher.publisherSession && fetcher.publisherSession != session) {
            ++i;
            continue;
        }

        fetcher.publisherSession = session;

        Fetch upstreamFetch;
        upstreamFetch.subscriberPriority = fetcher.subscriberPriority;
        upstreamFetch.groupOrder = fetcher.groupOrder;
        upstreamFetch.fetchType = FetchType::Standalone;
        upstreamFetch.standalone = fetcher.range;
        upstreamFetch.params = fetcher.params;

        fetcher.publisherRequestId = session->sendFetch(std::move(upstreamFetch));
        if (fetcher.publisherRequestId.has_value()) {
            if (session->bindFetchTrack(*fetcher.publisherRequestId, weak_from_this())) {
                fetcher.state = TrackFetcherState::WaitingFetchOk;
                ++i;
                continue;
            }
            FetchCancel cancel;
            cancel.requestId = *fetcher.publisherRequestId;
            session->sendFetchCancel(cancel);
        }

        removeFetcherInternal(i, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to submit upstream FETCH"));
    }
}

bool Track::notifyFetchOk(MoqSession* session, const FetchOk& fetchOk)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [session, &fetchOk](const TrackFetcher& current) {
        return current.publisherSession == session && current.publisherRequestId == fetchOk.requestId &&
               current.state == TrackFetcherState::WaitingFetchOk;
    });
    if (fetcher == fetchers_.end()) {
        return false;
    }
    const size_t index = static_cast<size_t>(std::distance(fetchers_.begin(), fetcher));
    if (!fetcher->fetcherSession) {
        return false;
    }
    FetchOk downstreamOk = fetchOk;
    downstreamOk.requestId = fetcher->fetcherRequestId;
    if (!fetcher->fetcherSession->sendFetchOk(downstreamOk)) {
        FetchCancel cancel;
        cancel.requestId = fetchOk.requestId;
        session->sendFetchCancel(cancel);
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to send downstream FETCH_OK"));
        return false;
    }
    fetcher->state = TrackFetcherState::Accepted;
    if (fetcher->publisherStreamEnded && fetcher->fetcherStreamEnded) {
        removeFetcherInternal(index, FetcherRemoveEvent::completed());
    }
    return true;
}

void Track::onFetchStreamBegin(uint64_t requestId, uint64_t streamId)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [requestId](const TrackFetcher& current) {
        return current.publisherRequestId == requestId && current.state != TrackFetcherState::WaitingPublisher;
    });
    if (fetcher == fetchers_.end()) {
        MOQ_LOG_WARN("[Track][onFetchStreamBegin] requestId:{} not found", requestId);
        return;
    }
    const size_t index = static_cast<size_t>(std::distance(fetchers_.begin(), fetcher));
    if (fetcher->publisherStreamEnded || (fetcher->publisherStreamId.has_value() && *fetcher->publisherStreamId != streamId)) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "unexpected upstream Fetch response stream"));
        return;
    }
    fetcher->publisherStreamId = streamId;
    if (!beginFetcherStream(*fetcher)) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to begin downstream Fetch stream"));
        return;
    }
}

void Track::onFetchObjectHeader(uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [requestId, streamId](const TrackFetcher& current) {
        return current.publisherRequestId == requestId && current.publisherStreamId == streamId && !current.publisherStreamEnded;
    });
    if (fetcher == fetchers_.end()) {
        return;
    }
    const size_t index = static_cast<size_t>(std::distance(fetchers_.begin(), fetcher));
    if (!fetcher->fetcherStreamStarted || !fetcher->fetcherSession) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index,
                              FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to relay downstream Fetch object header"));
        return;
    }

    if (fetcher->fetcherSession->relayFetchObjectHeader(fetcher->fetcherRequestId, header) <= 0) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index,
                              FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to relay downstream Fetch object header"));
    }
}

void Track::onFetchObjectStatus(uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [requestId, streamId](const TrackFetcher& current) {
        return current.publisherRequestId == requestId && current.publisherStreamId == streamId && !current.publisherStreamEnded;
    });
    if (fetcher == fetchers_.end()) {
        return;
    }
    const size_t index = static_cast<size_t>(std::distance(fetchers_.begin(), fetcher));
    if (!fetcher->fetcherStreamStarted || !fetcher->fetcherSession) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index,
                              FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to relay downstream Fetch object status"));
        return;
    }

    if (fetcher->fetcherSession->relayFetchObjectStatus(fetcher->fetcherRequestId, header) > 0) {
        return;
    }
    cancelFetchPublisher(*fetcher);
    removeFetcherInternal(index,
                          FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to relay downstream Fetch object status"));
}

void Track::onFetchObjectPayload(uint64_t requestId,
                                 uint64_t streamId,
                                 const FetchObjectHeader& objectHeader,
                                 const uint8_t* payload,
                                 size_t size,
                                 bool objectComplete,
                                 bool streamEof)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [requestId, streamId](const TrackFetcher& current) {
        return current.publisherRequestId == requestId && current.publisherStreamId == streamId && !current.publisherStreamEnded;
    });
    if (fetcher == fetchers_.end()) {
        return;
    }
    const size_t index = static_cast<size_t>(std::distance(fetchers_.begin(), fetcher));
    if (!fetcher->fetcherStreamStarted || !fetcher->fetcherSession) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index,
                              FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to relay downstream Fetch object payload"));
        return;
    }

    if (fetcher->fetcherSession->relayFetchObjectPayload(fetcher->fetcherRequestId, objectHeader, payload, size, objectComplete, streamEof) > 0) {
        return;
    }
    cancelFetchPublisher(*fetcher);
    removeFetcherInternal(index,
                          FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to relay downstream Fetch object payload"));
}

void Track::onFetchStreamEnd(uint64_t requestId, uint64_t streamId)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [requestId, streamId](const TrackFetcher& current) {
        return current.publisherRequestId == requestId && current.publisherStreamId == streamId;
    });
    if (fetcher == fetchers_.end() || fetcher->publisherStreamEnded) {
        return;
    }
    const size_t index = static_cast<size_t>(std::distance(fetchers_.begin(), fetcher));
    fetcher->publisherStreamEnded = true;
    if (!fetcher->fetcherStreamStarted || !fetcher->fetcherSession) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to end downstream Fetch stream"));
        return;
    }

    if (!fetcher->fetcherSession->relayFetchStreamEnd(fetcher->fetcherRequestId)) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to end downstream Fetch stream"));
    }
}

void Track::onFetchSendResult(MoqSession* session, uint64_t requestId, bool success)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [session, requestId](const TrackFetcher& current) {
        return current.fetcherSession == session && current.fetcherRequestId == requestId;
    });
    if (fetcher == fetchers_.end())
        return;
    const size_t index = static_cast<size_t>(std::distance(fetchers_.begin(), fetcher));
    if (!success) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to send downstream Fetch stream"));
        return;
    }
    fetcher->fetcherStreamEnded = true;
    if (fetcher->publisherStreamEnded && fetcher->state == TrackFetcherState::Accepted)
        removeFetcherInternal(index, FetcherRemoveEvent::completed());
}

bool Track::removeFetcherInternal(size_t index, const FetcherRemoveEvent& event)
{
    if (index >= fetchers_.size()) {
        return false;
    }
    TrackFetcher removed = fetchers_[index];

    const auto cancelPublisher = [&removed, &event]() {
        if (removed.publisherSession && removed.publisherSession != event.session && removed.publisherRequestId.has_value()) {
            FetchCancel cancel;
            cancel.requestId = *removed.publisherRequestId;
            removed.publisherSession->sendFetchCancel(cancel);
        }
    };
    const auto notifyFetcher = [&removed](RequestErrorCode code, const std::string& reason) {
        if (!removed.fetcherSession || removed.state == TrackFetcherState::Accepted) {
            return;
        }
        RequestError error;
        error.requestId = removed.fetcherRequestId;
        error.errorCode = code;
        error.reasonPhrase = reason;
        removed.fetcherSession->sendRequestError(error, MoqMsgType::FETCH_ERROR);
    };
    const auto abortFetcher = [&removed]() {
        if (removed.fetcherSession && removed.fetcherStreamStarted) {
            removed.fetcherSession->abortFetchStream(removed.fetcherRequestId);
        }
    };

    switch (event.reason) {
        case FetcherRemoveReason::Cancelled:
            cancelPublisher();
            abortFetcher();
            break;
        case FetcherRemoveReason::SessionClosed:
            if (removed.fetcherSession == event.session) {
                cancelPublisher();
            }
            else if (removed.publisherSession == event.session) {
                abortFetcher();
                notifyFetcher(RequestErrorCode::CONN_NOT_EXIST, "Fetch publisher session closed");
            }
            break;
        case FetcherRemoveReason::RequestError:
            abortFetcher();
            notifyFetcher(event.errorCode, event.reasonPhrase);
            break;
        case FetcherRemoveReason::Completed:
            break;
    }

    if (removed.fetcherSession) {
        removed.fetcherSession->clearFetchContext(removed.fetcherRequestId);
    }
    if (removed.publisherSession && removed.publisherRequestId.has_value()) {
        removed.publisherSession->clearFetchContext(*removed.publisherRequestId);
    }

    fetchers_[index] = std::move(fetchers_.back());
    fetchers_.pop_back();
    return true;
}

size_t Track::removeFetchers(const FetcherFilter& filter, const FetcherRemoveEvent& event)
{
    if (filter.empty()) {
        MOQ_LOG_WARN("[Track][remove_fetchers] reject empty filter, ns:{} track:{}", trackNamespace_.describe(), trackId_);
        return 0;
    }

    size_t removed = 0;
    for (size_t i = 0; i < fetchers_.size();) {
        if (!filter.matches(fetchers_[i])) {
            ++i;
            continue;
        }
        if (removeFetcherInternal(i, event)) {
            ++removed;
        }
        else {
            ++i;
        }
    }
    return removed;
}

void Track::notifyPublishDone(const PublisherRemoveEvent& event)
{
    if (publisher_.haveSendPublishDone) {
        return;
    }
    if (!event.publishDone.has_value()) {
        return;
    }
    MOQ_LOG_INFO("[Track][notify_publish_done] ns:{} trackName:{}", trackNamespace_.describe(), trackId_);
    FullTrackName ftn;
    ftn.trackNamespace = trackNamespace_;
    ftn.trackName = trackId_;
    for (auto& subscriber : subscribers_) {
        PublishDone downstreamDone = event.publishDone.value();
        downstreamDone.requestId = subscriber.requestId;  // Replace the publisher's requestId with the subscriber's requestId.
        if (subscriber.isNamespaceSubscribe && downstreamDone.statusCode == PublishDoneStatusCode::GOING_AWAY) {
            downstreamDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        }
        std::string reason = event.getRemoveReason();
        if (!reason.empty()) {
            downstreamDone.reasonPhrase = reason;
        }
        subscriber.session->sendPublishDone(ftn, alias_, downstreamDone);
    }
    publisher_.haveSendPublishDone = true;
}

bool Track::removeSubscriberInternal(size_t index, const SubscriberRemoveEvent& event)
{
    if (index >= subscribers_.size()) {
        return false;
    }
    TrackSubscriber removed = subscribers_[index];

    subscribers_[index] = subscribers_.back();
    subscribers_.pop_back();
    MOQ_LOG_INFO("[Track][remove_subscriber] ns:{} track:{} subscriber removed, remaining subscribers:{}", trackNamespace_.describe(), trackId_,
                 subscribers_.size());
    if (event.shouldClearSessionContext() && removed.session) {
        FullTrackName ftn{trackNamespace_, trackId_};
        removed.session->clearSubContext(ftn.describe(), removed.requestId);
    }

    return true;
}

size_t Track::removeSubscribers(const SubscriberFilter& filter, const SubscriberRemoveEvent& event)
{
    if (filter.empty()) {
        MOQ_LOG_WARN("[Track][remove_subscribers] reject empty filter, ns:{} track:{}", trackNamespace_.describe(), trackId_);
        return 0;
    }

    size_t removed = 0;
    for (size_t i = 0; i < subscribers_.size();) {
        if (!filter.matches(subscribers_[i])) {
            ++i;
            continue;
        }
        if (removeSubscriberInternal(i, event)) {
            ++removed;
        }
        else {
            ++i;
        }
    }
    return removed;
}

void Track::rejectPendingSubscribers(const FullTrackName& fullTrackName, RequestErrorCode error)
{
    const auto rejected = std::remove_if(subscribers_.begin(), subscribers_.end(), [&](const TrackSubscriber& subscriber) {
        if (subscriber.isNamespaceSubscribe || subscriber.haveSentSubOk || subscriber.haveSentSubError)
            return false;
        Subscribe subscribe;
        subscribe.fullTrackName = fullTrackName;
        subscribe.requestId = subscriber.requestId;
        subscriber.session->onSubscribeRestore(subscribe, error);
        return true;
    });
    subscribers_.erase(rejected, subscribers_.end());
}

void Track::clearSubscribers()
{
    MOQ_LOG_INFO("[Track][clear_subscribers] ns:{} track:{} clearing {} subscribers", trackNamespace_.describe(), trackId_, subscribers_.size());
    FullTrackName ftn{trackNamespace_, trackId_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (subscriber.session) {
            subscriber.session->clearSubContext(fullName, subscriber.requestId);
        }
    }
    subscribers_.clear();
}

bool Track::setPublisher(const Publish& publish, MoqSession* pub, const PublisherExtInfo& publisherExtInfo)
{
    if (!pub)
        return false;
    if (publisherExtInfo.seqTimestamp == 0) {
        MOQ_LOG_WARN("[Track][set_publisher] ns:{} track:{} invalid zero seqTimestamp", trackNamespace_.describe(), trackId_);
        return false;
    }

    if (publisher_.session && publisher_.seqTimestamp > 0 && publisherExtInfo.seqTimestamp <= publisher_.seqTimestamp) {
        MOQ_LOG_INFO("[Track][set_publisher] ns:{} track:{} ignore stale publisher, incoming seqTimestamp:{} current seqTimestamp:{}",
                     trackNamespace_.describe(), trackId_, publisherExtInfo.seqTimestamp, publisher_.seqTimestamp);
        return false;
    }

    MOQ_LOG_DEBUG("[TRACE][PUB_SET] ns:{} track:{} new_pub_session={} old_pub_session={} old_subs={} — BEFORE set_publisher",
                  trackNamespace_.describe(), trackId_, (void*)pub, (void*)publisher_.session, subscribers_.size());

    if (publisher_.session) {
        PublishDone publishDone;
        publishDone.requestId = publisher_.requestId;
        publishDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        publishDone.reasonPhrase = "publisher replaced by new publisher";
        PublisherRemoveEvent event(PublisherRemoveReason::Replaced, publishDone);
        removePublisher(event);
    }

    alias_ = publish.trackAlias;
    publisher_.requestId = publish.requestId;
    publisher_.session = pub;
    publisher_.haveSendPublishDone = false;  // Reset the flag for the new publisher so later notifications can be sent.
    publisher_.timestamp = MoqUtil::currentTimeMillis();
    publisher_.seqTimestamp = publisherExtInfo.seqTimestamp;
    publisher_.pubNamespace = publisherExtInfo.pubNamespace.empty() ? publish.fullTrackName.trackNamespace.describe() : publisherExtInfo.pubNamespace;
    publisher_.largest = publish.largest;
    publisher_.start = publisherExtInfo.start;
    publisher_.endGroup = publisherExtInfo.endGroup;
    publisher_.priority = publisherExtInfo.priority;
    publisher_.forward = publisherExtInfo.forward;
    stat_.pubGroupCnt = 0;

    Parameters publishParams = publish.params;
    if (!MoqUtil::extractSeqTimestamp(publishParams).has_value()) {
        MoqUtil::upsertSeqTimestamp(publishParams, publisherExtInfo.seqTimestamp);
    }
    setPublishParamsCache(publishParams);
    onUpdatePublisher();
    MOQ_LOG_INFO("[Track][set_publisher] ns:{} track:{} set_publisher DONE", trackNamespace_.describe(), trackId_);
    return true;
}

void Track::removePublisher(const PublisherRemoveEvent& event)
{
    MoqSession* removedSession = publisher_.session;
    const uint64_t removedRequestId = publisher_.requestId;
    if (publisher_.session) {
        publisher_.session->clearMediaObs(alias_, removedRequestId);
        if (event.reason == PublisherRemoveReason::Replaced) {
            publisher_.session->getPubTrack().erase(removedRequestId);
        }
    }
    if (!publisher_.haveSendPublishDone) {
        notifyPublishDone(event);
    }
    const std::string name = FullTrackName{trackNamespace_, trackId_}.describe();
    for (auto& subscriber : subscribers_)
        subscriber.session->clearSubContext(name, subscriber.requestId);
    subscribers_.clear();
    removeFetchers(FetcherFilter::bySession(removedSession), FetcherRemoveEvent::sessionClosed(removedSession));
    MOQ_LOG_INFO("[Track][remove_publisher] ns:{} track:{} reason:{} publisher cleared ", trackNamespace_.describe(), trackId_,
                 static_cast<int>(event.reason));

    publisher_.clear();
}

bool Track::beginFetcherStream(TrackFetcher& fetcher)
{
    if (fetcher.fetcherStreamStarted) {
        return true;
    }
    if (!fetcher.fetcherSession) {
        return false;
    }

    if (!fetcher.fetcherSession->relayFetchStreamBegin(fetcher.fetcherRequestId)) {
        return false;
    }
    fetcher.fetcherStreamStarted = true;
    return true;
}
