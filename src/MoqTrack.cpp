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

void resolveRelativeStart(moq::LocationFilter& filter, const std::optional<AbsoluteLocation>& largest)
{
    if (filter.kind != moq::LocationFilter::Kind::RelativeStart)
        return;
    const auto count = filter.start.group;
    uint64_t group = 0;
    if (largest) {
        if (!count)
            group = largest->group == UINT64_MAX ? UINT64_MAX : largest->group + 1;
        else if (largest->group >= count - 1)
            group = largest->group - (count - 1);
    }
    filter.start = {group, 0};
    filter.kind = moq::LocationFilter::Kind::AbsoluteStart;
}

SubgroupHeader timedSubgroup(SubgroupHeader group, const TrackPublisher& publisher, const TrackSubscriber& subscriber, bool fin)
{
    const auto publisherMs = fin ? group.firstObject.subgroup.value_or(publisher.timeouts.subgroup.value_or(0)) :
                                   group.firstObject.object.value_or(publisher.timeouts.object.value_or(0));
    const auto subscriberMs = fin ? subscriber.timeouts.subgroup : subscriber.timeouts.object;
    group.deadline = moq::deadline(group.receivedAt, moq::DeliveryTimeouts::shorter(publisherMs, subscriberMs.value_or(0)));
    return group;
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

void TrackSubscriber::resolveFilter(const std::optional<AbsoluteLocation>& largest)
{
    using Kind = moq::LocationFilter::Kind;
    after.reset();
    if (filter.kind == Kind::NextObject)
        after = largest;
    else
        resolveRelativeStart(filter, largest);
}

bool TrackSubscriber::matchesLocation(AbsoluteLocation location) const
{
    using Kind = moq::LocationFilter::Kind;
    switch (filter.kind) {
        case Kind::None:
            return true;
        case Kind::NextObject:
            return !after || *after < location;
        case Kind::AbsoluteStart:
            return filter.start <= location;
        case Kind::GroupEnd:
            return filter.start <= location && location.group <= filter.end.group;
        case Kind::AbsoluteRange:
            return filter.start <= location && location <= filter.end;
        default:
            return false;
    }
}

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
    subscribeOk.properties = publisher_.properties;
    subscribeOk.largest = publisher_.largest;

    RelayParameters publishParams;
    if (getPublishParamsCache(publishParams)) {
        subscribeOk.params = publishParams;
    }
    if (subscriber.session) {
        subscriber.resolveFilter(subscribeOk.largest);
        subscriber.waitingForPublisher = false;
        subscriber.session->sendSubscribeOk(subscribeOk);
        subscriber.haveSentSubOk = true;
        if (subscriber.initialFill) {
            startFill(subscriber, subscriber.requestId, *subscriber.initialFill);
            subscriber.initialFill.reset();
        }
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

bool Track::shouldForwardToSubscriber(const TrackSubscriber& subscriber,
                                      AbsoluteLocation location,
                                      const moq::Properties& properties,
                                      std::optional<uint64_t> subgroup,
                                      std::optional<uint64_t> priority) const
{
    return subscriber.session && subscriber.forward && subscriber.matchesLocation(location) &&
           (!subscriber.filters || subscriber.filters->matches(publisher_.properties, &properties, subgroup, location.object,
                                                               priority.value_or(publisher_.defaultPriority)));
}

void Track::notifyPublisherForward()
{
    if (!publisher_.session)
        return;
    SubscribeUpdate outgoing;
    outgoing.subscriptionRequestId = publisher_.requestId;
    for (auto& sub : subscribers_) {
        if (!sub.isNamespaceSubscribe && !sub.haveSentSubOk)
            continue;
        if (!publisher_.forward && sub.forward)
            outgoing.forward = true;
        if (sub.newGroup) {
            if ((*sub.newGroup == 0 || !publisher_.largest || *sub.newGroup > publisher_.largest->group) &&
                sub.newGroup > publisher_.outstandingGroup && sub.newGroup > outgoing.newGroup)
                outgoing.newGroup = sub.newGroup;
            sub.newGroup.reset();
        }
    }
    if (outgoing.newGroup && std::none_of(publisher_.properties.begin(), publisher_.properties.end(),
                                          [](const auto& p) { return p.type == moq::kDynamicGroups && std::get<uint64_t>(p.value) == 1; }))
        outgoing.newGroup.reset();
    if (!outgoing.forward && !outgoing.newGroup)
        return;
    if (publisher_.session->sendRequestUpdate(outgoing)) {
        if (outgoing.forward)
            publisher_.forward = true;
        if (outgoing.newGroup)
            publisher_.outstandingGroup = outgoing.newGroup;
    }
}

void Track::onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options)
{
    stat_.pubGroupCnt++;

    FullTrackName ftn{trackNamespace_, trackId_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        // Filtered subscriptions open the stream lazily at the first matching object.
        if (subscriber.session && subscriber.forward && !subscriber.filters && subscriber.filter.kind == moq::LocationFilter::Kind::None) {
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
        if (!shouldForwardToSubscriber(subscriber, {subGroupHeader.groupId, objectHeader.objectId}, objectHeader.properties,
                                       subGroupHeader.subGroupId, subGroupHeader.priority)) {
            continue;
        }

        // A change to Forward or Location applies only to subsequent object headers.
        if (subscriber.session->relayObjectHeader(fullName, timedSubgroup(subGroupHeader, publisher_, subscriber, false), objectHeader) > 0)
            subscriber.delivering.emplace(subGroupHeader.groupId, subGroupHeader.subGroupId);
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
        if (!shouldForwardToSubscriber(subscriber, {subGroupHeader.groupId, objectHeader.objectId}, objectHeader.properties,
                                       subGroupHeader.subGroupId, subGroupHeader.priority)) {
            continue;
        }

        subscriber.session->relayObjectStatus(fullName, timedSubgroup(subGroupHeader, publisher_, subscriber, false), objectHeader);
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
        const auto current = subscriber.delivering.find({subGroupHeader.groupId, subGroupHeader.subGroupId});
        if (current == subscriber.delivering.end())
            continue;
        if (objectComplete || streamEof)
            subscriber.delivering.erase(current);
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
        subscriber.delivering.erase({subGroupHeader.groupId, subGroupHeader.subGroupId});
        subscriber.session->relayEndOfStream(fullName, timedSubgroup(subGroupHeader, publisher_, subscriber, true));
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
        if (!shouldForwardToSubscriber(subscriber, {header.groupId, header.objectId}, header.properties, std::nullopt, header.priority)) {
            continue;
        }
        using Timeouts = moq::DeliveryTimeouts;
        auto source = publisher_.timeouts;
        source.read(header.properties);
        const auto objectMs = Timeouts::shorter(source.object.value_or(0), subscriber.timeouts.object.value_or(0));
        const auto groupMs = Timeouts::shorter(source.subgroup.value_or(0), subscriber.timeouts.subgroup.value_or(0));
        const uint64_t ms = Timeouts::shorter(objectMs, groupMs);
        size_t sent;
        if (ms) {
            auto timed = header;
            timed.deadline = moq::deadline(header.receivedAt, ms);
            sent = subscriber.session->relayDatagram(fullName, timed, payload, size);
        }
        else
            sent = subscriber.session->relayDatagram(fullName, header, payload, size);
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
    subscriber.filters = subscribe.filters;
    subscriber.order = subscribe.groupOrder;
    subscriber.timeouts = subscribe.timeouts;
    subscriber.initialFill = subscribe.fill;
    subscriber.filter = subscribe.filter;
    subscriber.waitingForPublisher = subscribe.rendezvousTimeoutMs > 0;
    subscriber.newGroup = subscribe.newGroup;
    subscriber.priority = subscribe.priority;
    subscriber.forward = subscribe.forward;
    subscriber.sessionLogPrefix = s->logPreffix_;
    MOQ_LOG_DEBUG("[TRACE][SUB_ADD] ns:{} track:{} sub_session={} publisher.session={} existing_subs={} — BEFORE add subscriber",
                  trackNamespace_.describe(), trackId_, (void*)s, (void*)publisher_.session, subscribers_.size());

    size_t targetIdx = (subscriberIt == subscribers_.end()) ? subscribers_.size() : static_cast<size_t>(subscriberIt - subscribers_.begin());

    if (subscriberIt != subscribers_.end()) {
        if (subscriberIt->requestId != requestId) {
            uint64_t oldRequestId = subscriberIt->requestId;
            *subscriberIt = std::move(subscriber);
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
    if (subscribeUpdate.timeouts.object)
        subscriber->timeouts.object = subscribeUpdate.timeouts.object;
    if (subscribeUpdate.timeouts.subgroup)
        subscriber->timeouts.subgroup = subscribeUpdate.timeouts.subgroup;
    if (subscribeUpdate.changeFilters)
        subscriber->filters = subscribeUpdate.filters;
    if (subscribeUpdate.filter) {
        subscriber->filter = *subscribeUpdate.filter;
        if (publisher_.session)
            subscriber->resolveFilter(publisher_.largest);
    }
    if (subscribeUpdate.subscriberPriority)
        subscriber->priority = *subscribeUpdate.subscriberPriority;
    if (subscribeUpdate.forward)
        subscriber->forward = *subscribeUpdate.forward;
    if (subscribeUpdate.newGroup)
        subscriber->newGroup = subscribeUpdate.newGroup;
    if (subscribeUpdate.fill)
        startFill(*subscriber, subscribeUpdate.requestId, *subscribeUpdate.fill);
    return true;
}

void Track::startFill(const TrackSubscriber& sub, uint64_t requestId, const moq::Fill& fill)
{
    if (!sub.forward || !publisher_.session || !publisher_.largest)
        return;
    using Kind = moq::LocationFilter::Kind;
    auto location = fill.location.value_or(sub.filter);
    if (location.kind == Kind::NextObject) {
        // An inherited Next Object is anchored at subscription time, not at the update.
        if (fill.location || (sub.after && !(*sub.after < *publisher_.largest)))
            return;
        if (sub.after) {
            const auto& start = *sub.after;
            location.start = start.object == UINT64_MAX ? AbsoluteLocation{start.group + 1, 0} : AbsoluteLocation{start.group, start.object + 1};
        }
    }
    resolveRelativeStart(location, publisher_.largest);
    auto end = *publisher_.largest;
    if (location.kind == Kind::AbsoluteRange && location.end < end)
        end = location.end;
    if (location.kind == Kind::GroupEnd && location.end.group < end.group)
        end = {location.end.group, UINT64_MAX};
    if (end < location.start)
        return;

    // Freeze the range before opening the upstream request. A later publication must not move the fill boundary.
    Fetch fetch;
    fetch.requestId = requestId;
    fetch.groupOrder = fill.order.value_or(sub.order);
    fetch.subscriberPriority = fill.priority.value_or(sub.priority);
    fetch.range = {{trackNamespace_, trackId_},
                   location.start,
                   end,
                   moq::LocationFilter{Kind::AbsoluteRange, location.start, end},
                   fill.filters,
                   sub.requestId,
                   fill.timeout};
    addFetcher(sub.session, fetch);
}

void Track::expireFetch(MoqSession* session, uint64_t requestId)
{
    const auto it = std::find_if(fetchers_.begin(), fetchers_.end(),
                                 [=](const TrackFetcher& f) { return f.fetcherSession == session && f.fetcherRequestId == requestId; });
    if (it == fetchers_.end() || it->publisherStreamEnded)
        return;
    const auto index = static_cast<size_t>(it - fetchers_.begin());
    cancelFetchPublisher(*it);
    it->publisherRequestId.reset();
    it->publisherSession = nullptr;
    const bool accepted = it->state == TrackFetcherState::Accepted;
    if (it->payloadPending || (!accepted && !publisher_.largest)) {
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::TIMEOUT, "fetch delivery timed out"));
        return;
    }
    auto end = accepted ? it->range.endLocation : std::min(*publisher_.largest, it->range.endLocation);
    if (end < it->range.startLocation) {
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INVALID_RANGE, "empty range"));
        return;
    }
    FetchOk ok{};
    ok.requestId = requestId;
    ok.endLocation = end;
    ok.properties = publisher_.properties;
    if (!it->range.fillSubscription && it->state != TrackFetcherState::Accepted && !session->sendFetchOk(ok)) {
        removeFetcherInternal(index, FetcherRemoveEvent::cancelled());
        return;
    }
    it->state = TrackFetcherState::Accepted;
    it->publisherStreamEnded = true;
    FetchObjectHeader gap;
    gap.flags = 0x20c;
    const bool descending = it->groupOrder == GroupOrder::NewestFirst;
    // In descending order objects within each group still increase (draft-22 section 3.2).
    const auto startGroup = it->range.startLocation.group;
    const auto last = descending && startGroup < end.group ? AbsoluteLocation{startGroup, UINT64_MAX} : end;
    gap.groupId = last.group;
    gap.objectId = last.object;
    const bool reachedEnd = it->lastSent && *it->lastSent == last;
    // A range marker always advances the group. Never encode a same-group marker as a new group.
    if (!reachedEnd && it->lastSent && it->lastSent->group == last.group) {
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::TIMEOUT, "incomplete final FETCH group"));
        return;
    }
    if (!beginFetcherStream(*it) ||
        (!reachedEnd && (!moq::rebaseFetchHeader(gap, it->lastSent, descending) || session->relayFetchObjectHeader(requestId, gap) <= 0)) ||
        !session->relayFetchStreamEnd(requestId))
        removeFetcherInternal(index, FetcherRemoveEvent::cancelled());
}

bool Track::addFetcher(MoqSession* session, const Fetch& fetch)
{
    if (!session) {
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
    fetcher.range = fetch.range;
    if (fetcher.range.filter && fetcher.range.filter->kind == moq::LocationFilter::Kind::RelativeStart && publisher_.largest) {
        auto relative = *fetcher.range.filter;
        resolveRelativeStart(relative, publisher_.largest);
        fetcher.range.startLocation = relative.start;
    }
    fetcher.subscriberPriority = fetch.subscriberPriority;
    fetcher.groupOrder = fetch.groupOrder;
    session->setFetchContext(fetch.requestId, fetch.range.fullTrackName);
    fetchers_.push_back(std::move(fetcher));

    if (fetch.range.timeout || fetch.range.fillSubscription) {
        const auto delay = std::chrono::milliseconds(std::min<uint64_t>(fetch.range.timeout.value_or(10000), 10000));
        if (!delay.count() || !session->scheduleOnReactor(delay, [weak = weak_from_this(), id = fetch.requestId](MoqSession& owner) {
                if (auto track = weak.lock())
                    track->expireFetch(&owner, id);
            })) {
            expireFetch(session, fetch.requestId);
            return true;
        }
    }

    if (publisher_.session) {
        setFetchPublisher(publisher_.session);
    }
    return true;
}

static std::optional<uint64_t> openUpstreamFetch(MoqSession* session, TrackFetcher& fetcher, std::weak_ptr<Track> track)
{
    Fetch upstreamFetch;
    upstreamFetch.subscriberPriority = fetcher.subscriberPriority;
    upstreamFetch.groupOrder = fetcher.groupOrder;
    upstreamFetch.range = fetcher.range;

    auto id = session->sendFetch(std::move(upstreamFetch));
    if (id && !session->bindFetchTrack(*id, std::move(track))) {
        session->sendFetchCancel({*id});
        return std::nullopt;
    }
    return id;
}

bool Track::updateFetchPriority(MoqSession* session, uint64_t id, uint8_t priority)
{
    const auto filter = FetcherFilter::byFetcherRequest(session, id);
    for (auto& fetcher : fetchers_) {
        if (!filter.matches(fetcher))
            continue;
        if (fetcher.subscriberPriority == priority)
            return true;
        if (fetcher.publisherRequestId && !fetcher.publisherStreamEnded) {
            SubscribeUpdate update;
            update.subscriptionRequestId = *fetcher.publisherRequestId;
            update.subscriberPriority = priority;
            if (!fetcher.publisherSession->sendRequestUpdate(update))
                return false;
        }
        fetcher.subscriberPriority = priority;
        return true;
    }
    return false;
}

void Track::migrateFetch(MoqSession* session, uint64_t requestId, uint64_t timeoutMs)
{
    for (auto& fetcher : fetchers_) {
        if (fetcher.publisherSession != session || fetcher.publisherRequestId != requestId || fetcher.publisherStreamEnded)
            continue;
        // Replaying an already forwarded object would corrupt the downstream FETCH delta chain.
        if (fetcher.lastSent) {
            if (!fetcher.range.fillSubscription)
                fetcher.fetcherSession->sendRequestGoAway(fetcher.fetcherRequestId, GoAway{"", timeoutMs});
            return;
        }
        auto next = openUpstreamFetch(session, fetcher, weak_from_this());
        if (!next)
            return;
        fetcher.publisherRequestId = *next;
        fetcher.publisherStreamId.reset();
        session->sendFetchCancel({requestId});
        return;
    }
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

        fetcher.publisherRequestId = openUpstreamFetch(session, fetcher, weak_from_this());
        if (fetcher.publisherRequestId) {
            fetcher.state = TrackFetcherState::WaitingFetchOk;
            ++i;
            continue;
        }
        removeFetcherInternal(i, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to submit upstream FETCH"));
    }
}

bool Track::notifyFetchOk(MoqSession* session, const FetchOk& fetchOk)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [session, &fetchOk](const TrackFetcher& current) {
        return current.publisherSession == session && current.publisherRequestId == fetchOk.requestId &&
               current.state != TrackFetcherState::WaitingPublisher;
    });
    if (fetcher == fetchers_.end()) {
        return false;
    }
    const size_t index = static_cast<size_t>(std::distance(fetchers_.begin(), fetcher));
    if (!fetcher->fetcherSession) {
        return false;
    }
    if (fetcher->state == TrackFetcherState::Accepted)
        return true;  // The replacement upstream request must not send a second downstream FETCH_OK.
    FetchOk downstreamOk = fetchOk;
    downstreamOk.requestId = fetcher->fetcherRequestId;
    if (!fetcher->range.fillSubscription && !fetcher->fetcherSession->sendFetchOk(downstreamOk)) {
        FetchCancel cancel;
        cancel.requestId = fetchOk.requestId;
        session->sendFetchCancel(cancel);
        removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to send downstream FETCH_OK"));
        return false;
    }
    fetcher->range.endLocation = std::min(fetcher->range.endLocation, fetchOk.endLocation);
    fetcher->state = TrackFetcherState::Accepted;
    if (fetcher->publisherStreamEnded && fetcher->fetcherStreamEnded) {
        removeFetcherInternal(index, FetcherRemoveEvent::completed());
    }
    return true;
}

void Track::receiveFetchStreamBegin(MoqSession* source, uint64_t requestId, uint64_t streamId)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [source, requestId](const TrackFetcher& current) {
        return current.publisherSession == source && current.publisherRequestId == requestId && current.state != TrackFetcherState::WaitingPublisher;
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

void Track::receiveFetchObjectHeader(MoqSession* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [source, requestId, streamId](const TrackFetcher& current) {
        return current.publisherSession == source && current.publisherRequestId == requestId && current.publisherStreamId == streamId &&
               !current.publisherStreamEnded;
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

    const FetchObjectHeader* outgoing = &header;
    FetchObjectHeader filtered;
    if (fetcher->range.filters) {
        const auto subgroup = (header.flags & 0x40) ? std::nullopt : std::optional<uint64_t>{header.subGroupId};
        fetcher->skipObject = header.flags < 128 &&
                              !fetcher->range.filters->matches(publisher_.properties, &header.properties, subgroup, header.objectId, header.priority);
        if (fetcher->skipObject)
            return;
        filtered = header;
        if (!moq::rebaseFetchHeader(filtered, fetcher->lastSent, fetcher->groupOrder == GroupOrder::NewestFirst)) {
            cancelFetchPublisher(*fetcher);
            removeFetcherInternal(index, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "invalid filtered FETCH order"));
            return;
        }
        outgoing = &filtered;
    }
    fetcher->lastSent = AbsoluteLocation{header.groupId, header.objectId};
    fetcher->payloadPending = header.payloadLength != 0;
    if (fetcher->fetcherSession->relayFetchObjectHeader(fetcher->fetcherRequestId, *outgoing) <= 0) {
        cancelFetchPublisher(*fetcher);
        removeFetcherInternal(index,
                              FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to relay downstream Fetch object header"));
    }
}

void Track::receiveFetchObjectStatus(MoqSession* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [source, requestId, streamId](const TrackFetcher& current) {
        return current.publisherSession == source && current.publisherRequestId == requestId && current.publisherStreamId == streamId &&
               !current.publisherStreamEnded;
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

void Track::receiveFetchObjectPayload(MoqSession* source,
                                      uint64_t requestId,
                                      uint64_t streamId,
                                      const FetchObjectHeader& objectHeader,
                                      const uint8_t* payload,
                                      size_t size,
                                      bool objectComplete,
                                      bool streamEof)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [source, requestId, streamId](const TrackFetcher& current) {
        return current.publisherSession == source && current.publisherRequestId == requestId && current.publisherStreamId == streamId &&
               !current.publisherStreamEnded;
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

    if (fetcher->skipObject)
        return;
    fetcher->payloadPending = !objectComplete;
    if (fetcher->fetcherSession->relayFetchObjectPayload(fetcher->fetcherRequestId, objectHeader, payload, size, objectComplete, streamEof) > 0) {
        return;
    }
    cancelFetchPublisher(*fetcher);
    removeFetcherInternal(index,
                          FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to relay downstream Fetch object payload"));
}

void Track::receiveFetchStreamEnd(MoqSession* source, uint64_t requestId, uint64_t streamId)
{
    auto fetcher = std::find_if(fetchers_.begin(), fetchers_.end(), [source, requestId, streamId](const TrackFetcher& current) {
        return current.publisherSession == source && current.publisherRequestId == requestId && current.publisherStreamId == streamId;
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
        if (!removed.fetcherSession || removed.range.fillSubscription || removed.state == TrackFetcherState::Accepted) {
            return;
        }
        RequestError error;
        error.requestId = removed.fetcherRequestId;
        error.errorCode = code;
        error.reasonPhrase = reason;
        removed.fetcherSession->sendRequestError(error);
    };
    if (removed.range.fillSubscription && !removed.fetcherStreamStarted &&
        (event.reason == FetcherRemoveReason::RequestError ||
         (event.reason == FetcherRemoveReason::SessionClosed && removed.publisherSession == event.session)))
        beginFetcherStream(removed);
    const auto abortFetcher = [&removed, &event]() {
        if (removed.fetcherSession && removed.fetcherStreamStarted) {
            auto code = ResetStreamErrorCode::INTERNAL_ERROR;
            if (event.reason == FetcherRemoveReason::Cancelled)
                code = ResetStreamErrorCode::CANCELLED;
            else if (event.errorCode == RequestErrorCode::TIMEOUT)
                code = ResetStreamErrorCode::UNKNOWN_OBJECT_STATUS;
            removed.fetcherSession->abortFetchStream(removed.fetcherRequestId, code);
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
    // Namespace-routed FETCH can be the only owner of a track, even on timeout or stream failure.
    if (empty() && removed.fetcherSession && removed.fetcherSession->sObs_)
        removed.fetcherSession->sObs_->onFetchTrackEmpty(shared_from_this());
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

    for (size_t i = fetchers_.size(); i > 0; --i) {
        const auto& fetcher = fetchers_[i - 1];
        if (fetcher.fetcherSession == removed.session && fetcher.range.fillSubscription == removed.requestId)
            removeFetcherInternal(i - 1, FetcherRemoveEvent::cancelled());
    }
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
        if (subscriber.waitingForPublisher && error != RequestErrorCode::UNSUPPORTED_EXTENSION)
            return false;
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
    publisher_.timeouts = publish.timeouts;
    publisher_.timeouts.read(publish.properties);
    publisher_.defaultPriority = 128;
    for (const auto& p : publish.properties)
        if (p.type == 0x0e)
            publisher_.defaultPriority = std::get<uint64_t>(p.value);
    publisher_.properties = publish.properties;
    publisher_.outstandingGroup.reset();
    publisher_.largest = publish.largest;
    publisher_.start = publisherExtInfo.start;
    publisher_.endGroup = publisherExtInfo.endGroup;
    publisher_.priority = publisherExtInfo.priority;
    publisher_.forward = publisherExtInfo.forward;
    stat_.pubGroupCnt = 0;

    RelayParameters publishParams = publish.params;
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
