// SPDX-License-Identifier: MIT
#include "relay/Track.h"
#include "relay/RelayTypes.h"

#include "relay/Session.h"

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

SubgroupHeader timedSubgroup(SubgroupHeader group, const TrackPublisher& publisher, const TrackSubscriber& subscriber, bool fin)
{
    const auto publisherMs = fin ? group.firstObject.subgroup.value_or(publisher.timeouts.subgroup.value_or(0)) :
                                   group.firstObject.object.value_or(publisher.timeouts.object.value_or(0));
    const auto subscriberMs = fin ? subscriber.timeouts.subgroup : subscriber.timeouts.object;
    group.deadline = moq::deadline(group.receivedAt, moq::DeliveryTimeouts::shorter(publisherMs, subscriberMs.value_or(0)));
    return group;
}

}  // namespace

PublisherFilter PublisherFilter::bySession(Session* session)
{
    PublisherFilter filter;
    filter.session = session;
    return filter;
}

PublisherFilter PublisherFilter::byRequest(Session* session, uint64_t requestId)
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

SubscriberFilter SubscriberFilter::bySession(Session* session)
{
    SubscriberFilter filter;
    filter.session = session;
    return filter;
}

SubscriberFilter SubscriberFilter::byRequest(Session* session, uint64_t requestId)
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

FetcherRemoveEvent FetcherRemoveEvent::sessionClosed(Session* session)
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

void TrackSubscriber::resolveFilter(const std::optional<AbsoluteLocation>& largest)
{
    using Kind = moq::LocationFilter::Kind;
    startAfter.reset();
    if (locationFilter.kind == Kind::NextObject)
        startAfter = largest;
    else
        locationFilter.resolveRelativeStart(largest);
}

bool TrackSubscriber::shouldForward(const TrackPublisher& publisher,
                                    AbsoluteLocation location,
                                    const moq::Properties& properties,
                                    std::optional<uint64_t> subgroup,
                                    std::optional<uint64_t> priority) const
{
    return session && forward && matchesLocation(location) &&
           (!rangeFilters ||
            rangeFilters->matches(publisher.properties, &properties, subgroup, location.object, priority.value_or(publisher.defaultPriority)));
}

bool TrackSubscriber::matchesLocation(AbsoluteLocation location) const
{
    using Kind = moq::LocationFilter::Kind;
    switch (locationFilter.kind) {
        case Kind::None:
            return true;
        case Kind::NextObject:
            return !startAfter || *startAfter < location;
        case Kind::AbsoluteStart:
            return locationFilter.start <= location;
        case Kind::GroupEnd:
            return locationFilter.start <= location && location.group <= locationFilter.end.group;
        case Kind::AbsoluteRange:
            return locationFilter.start <= location && location <= locationFilter.end;
        default:
            return false;
    }
}

// ======================= Track =======================

Track::Track() = default;

Track::~Track() = default;

bool Track::setPublisher(const Publish& publish, Session* pub, const PublisherExtInfo& publisherExtInfo)
{
    if (!pub)
        return false;
    if (publisherExtInfo.seqTimestamp == 0) {
        MOQ_LOG_WARN("[Track][set_publisher] ns:{} track:{} invalid zero seqTimestamp", trackNamespace_.describe(), trackName_);
        return false;
    }

    if (publisher_.session && publisher_.seqTimestamp > 0 && publisherExtInfo.seqTimestamp <= publisher_.seqTimestamp) {
        MOQ_LOG_INFO("[Track][set_publisher] ns:{} track:{} ignore stale publisher, incoming seqTimestamp:{} current seqTimestamp:{}",
                     trackNamespace_.describe(), trackName_, publisherExtInfo.seqTimestamp, publisher_.seqTimestamp);
        return false;
    }

    MOQ_LOG_DEBUG("[TRACE][PUB_SET] ns:{} track:{} new_pub_session={} old_pub_session={} old_subs={} — BEFORE set_publisher",
                  trackNamespace_.describe(), trackName_, (void*)pub, (void*)publisher_.session, subscribers_.size());

    if (publisher_.session) {
        PublishDone publishDone;
        publishDone.requestId = publisher_.requestId;
        publishDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        publishDone.reasonPhrase = "publisher replaced by new publisher";
        PublisherRemoveEvent event(PublisherRemoveReason::Replaced, publishDone);
        removePublisher(event);
    }

    sourceAlias_ = publish.trackAlias;
    publisher_.requestId = publish.requestId;
    publisher_.session = pub;
    publisher_.publishDoneSent = false;  // Reset the flag for the new publisher so later notifications can be sent.
    publisher_.startedAtMs = relay::currentTimeMillis();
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
    stats_.subgroupCount = 0;

    RelayParameters publishParams = publish.params;
    if (!relay::extractSeqTimestamp(publishParams).has_value()) {
        relay::upsertSeqTimestamp(publishParams, publisherExtInfo.seqTimestamp);
    }
    setPublishParamsCache(publishParams);
    onPublisherReady();
    MOQ_LOG_INFO("[Track][set_publisher] ns:{} track:{} set_publisher DONE", trackNamespace_.describe(), trackName_);
    return true;
}

void Track::rebindPublisher(const SubscribeOk& ok, bool forward)
{
    sourceAlias_ = ok.trackAlias;
    publisher_.requestId = ok.requestId;
    if (ok.largest)
        publisher_.updateLargest(*ok.largest);
    publisher_.forward = forward;
    sendUpdateToPublisher();
}

void Track::onPublisherReady()
{
    // Send delayed SubscribeOk messages to all subscribers.
    for (auto& subscriber : subscribers_) {
        notifySubscribeOk(subscriber);
    }
    startPendingFetches(publisher_.session);
}

void Track::removePublisher(const PublisherRemoveEvent& event)
{
    Session* removedSession = publisher_.session;
    const uint64_t removedRequestId = publisher_.requestId;
    if (publisher_.session) {
        publisher_.session->unbindTrackAlias(sourceAlias_, removedRequestId);
        if (event.reason == PublisherRemoveReason::Replaced) {
            publisher_.session->pubTracks().erase(removedRequestId);
        }
    }
    if (!publisher_.publishDoneSent) {
        notifyPublishDone(event);
    }
    const std::string name = FullTrackName{trackNamespace_, trackName_}.describe();
    for (auto& subscriber : subscribers_)
        subscriber.session->clearSubscription(name, subscriber.requestId);
    subscribers_.clear();
    removeFetchers(FetcherFilter::bySession(removedSession), FetcherRemoveEvent::sessionClosed(removedSession));
    MOQ_LOG_INFO("[Track][remove_publisher] ns:{} track:{} reason:{} publisher cleared ", trackNamespace_.describe(), trackName_,
                 static_cast<int>(event.reason));

    publisher_.clear();
}

bool Track::addSubscriber(Session* s, const Subscribe& subscribe, const SubscribeExtInfo& subscribeExtInfo)
{
    if (!s || publisher_.publishDoneSent)
        return false;
    const uint64_t requestId = subscribe.requestId;
    if (subscribeExtInfo.viaNamespace && (!publisher_.session || publisher_.seqTimestamp != subscribeExtInfo.seqTimestamp)) {
        MOQ_LOG_INFO("[Track][add_subscriber] reject stale namespace publish, ns:{} track:{} expectedSeqTimestamp:{} currentSeqTimestamp:{}",
                     trackNamespace_.describe(), trackName_, subscribeExtInfo.seqTimestamp, publisher_.seqTimestamp);
        return false;
    }
    auto subscriberIt =
        std::find_if(subscribers_.begin(), subscribers_.end(), [s](const TrackSubscriber& subscriber) { return subscriber.session == s; });

    TrackSubscriber subscriber;
    subscriber.session = s;
    subscriber.requestId = requestId;
    subscriber.viaNamespace = subscribeExtInfo.viaNamespace;
    subscriber.seqTimestamp = subscribeExtInfo.seqTimestamp;
    subscriber.rangeFilters = subscribe.filters;
    subscriber.groupOrder = subscribe.groupOrder;
    subscriber.timeouts = subscribe.timeouts;
    subscriber.initialFill = subscribe.fill;
    subscriber.locationFilter = subscribe.filter;
    subscriber.waitingForPublisher = subscribe.rendezvousTimeoutMs > 0;
    subscriber.newGroup = subscribe.newGroup;
    subscriber.priority = subscribe.priority;
    subscriber.forward = subscribe.forward;
    subscriber.sessionLogPrefix = s->logPrefix_;
    MOQ_LOG_DEBUG("[TRACE][SUB_ADD] ns:{} track:{} sub_session={} publisher.session={} existing_subs={} — BEFORE add subscriber",
                  trackNamespace_.describe(), trackName_, (void*)s, (void*)publisher_.session, subscribers_.size());

    size_t targetIdx = (subscriberIt == subscribers_.end()) ? subscribers_.size() : static_cast<size_t>(subscriberIt - subscribers_.begin());

    if (subscriberIt != subscribers_.end()) {
        if (subscriberIt->requestId != requestId) {
            uint64_t oldRequestId = subscriberIt->requestId;
            *subscriberIt = std::move(subscriber);
            MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} subscriber reset, old requestId:{} new requestId:{}", trackNamespace_.describe(),
                         trackName_, oldRequestId, requestId);
            if (publisher_.session) {
                notifySubscribeOk(*subscriberIt);
            }
        }
        else {
            MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} idempotent subscriber, requestId:{}", trackNamespace_.describe(), trackName_,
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
        MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} subscriber added, total subscribers:{}", trackNamespace_.describe(), trackName_,
                     subscribers_.size());
    }

    if (publisher_.session) {
        TrackSubscriber& targetSub = subscribers_[targetIdx];
        MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} publisher ready, notifying subscriber", trackNamespace_.describe(), trackName_);
        notifySubscribeOk(targetSub);
        MOQ_LOG_INFO("[Track][add_subscriber] ns:{} track:{} notifySubscribeOk done", trackNamespace_.describe(), trackName_);
    }
    return true;
}

bool Track::updateSubscriber(Session* session, uint64_t requestId, const SubscribeUpdate& subscribeUpdate)
{
    auto subscriber = std::find_if(subscribers_.begin(), subscribers_.end(), [session, requestId](const TrackSubscriber& item) {
        return item.session == session && item.requestId == requestId;
    });
    if (subscriber == subscribers_.end()) {
        MOQ_LOG_WARN("[Track][update_subscriber] ns:{} track:{} subscriber not found, requestId:{}", trackNamespace_.describe(), trackName_,
                     requestId);
        return false;
    }
    if (subscribeUpdate.timeouts.object)
        subscriber->timeouts.object = subscribeUpdate.timeouts.object;
    if (subscribeUpdate.timeouts.subgroup)
        subscriber->timeouts.subgroup = subscribeUpdate.timeouts.subgroup;
    if (subscribeUpdate.changeFilters)
        subscriber->rangeFilters = subscribeUpdate.filters;
    if (subscribeUpdate.filter) {
        subscriber->locationFilter = *subscribeUpdate.filter;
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

void Track::notifySubscribeOk(TrackSubscriber& subscriber)
{
    if (subscriber.subscribeOkSent || subscriber.subscribeErrorSent) {
        return;
    }
    // Do not send SubscribeOk for a track established through a Namespace subscription.
    if (subscriber.viaNamespace) {
        return;
    }
    std::optional<TrackAlias> downstreamAlias;
    if (publisher_.session) {
        FullTrackName fullTrackName;
        fullTrackName.trackNamespace = trackNamespace_;
        fullTrackName.trackName = trackName_;
        uint64_t sourceSeqTimestamp = publisher_.seqTimestamp;
        downstreamAlias = subscriber.session->downstreamAlias(fullTrackName, sourceSeqTimestamp);
        if (!subscriber.session->bindAliasChannel(fullTrackName, sourceAlias_, *downstreamAlias, subscriber.requestId, sourceSeqTimestamp))
            return;
    }
    if (!downstreamAlias.has_value()) {
        MOQ_LOG_WARN("notifySubscribeOk: cannot create downstream alias for track {}", trackName_);
        return;  // Skip this subscriber.
    }

    SubscribeOk subscribeOk;
    subscribeOk.requestId = subscriber.requestId;
    subscribeOk.trackAlias = downstreamAlias.value();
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
        subscriber.subscribeOkSent = true;
        if (subscriber.initialFill) {
            startFill(subscriber, subscriber.requestId, *subscriber.initialFill);
            subscriber.initialFill.reset();
        }
    }
}

void Track::notifyPublishDone(const PublisherRemoveEvent& event)
{
    if (publisher_.publishDoneSent) {
        return;
    }
    if (!event.publishDone.has_value()) {
        return;
    }
    MOQ_LOG_INFO("[Track][notify_publish_done] ns:{} trackName:{}", trackNamespace_.describe(), trackName_);
    FullTrackName ftn;
    ftn.trackNamespace = trackNamespace_;
    ftn.trackName = trackName_;
    for (auto& subscriber : subscribers_) {
        PublishDone downstreamDone = event.publishDone.value();
        downstreamDone.requestId = subscriber.requestId;  // Replace the publisher's requestId with the subscriber's requestId.
        if (subscriber.viaNamespace && downstreamDone.statusCode == PublishDoneStatusCode::GOING_AWAY) {
            downstreamDone.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        }
        std::string reason = event.getRemoveReason();
        if (!reason.empty()) {
            downstreamDone.reasonPhrase = reason;
        }
        subscriber.session->sendPublishDone(ftn, sourceAlias_, downstreamDone);
    }
    publisher_.publishDoneSent = true;
}

size_t Track::removeSubscribers(const SubscriberFilter& filter, const SubscriberRemoveEvent& event)
{
    if (filter.empty()) {
        MOQ_LOG_WARN("[Track][remove_subscribers] reject empty filter, ns:{} track:{}", trackNamespace_.describe(), trackName_);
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

bool Track::removeSubscriberInternal(size_t index, const SubscriberRemoveEvent& event)
{
    if (index >= subscribers_.size()) {
        return false;
    }
    TrackSubscriber removed = subscribers_[index];

    cancelFills(removed.session, removed.requestId);
    subscribers_[index] = subscribers_.back();
    subscribers_.pop_back();
    MOQ_LOG_INFO("[Track][remove_subscriber] ns:{} track:{} subscriber removed, remaining subscribers:{}", trackNamespace_.describe(), trackName_,
                 subscribers_.size());
    if (event.shouldClearSessionContext() && removed.session) {
        FullTrackName ftn{trackNamespace_, trackName_};
        removed.session->clearSubscription(ftn.describe(), removed.requestId);
    }

    return true;
}

void Track::rejectPendingSubscribers(RequestErrorCode error)
{
    const auto rejected = std::remove_if(subscribers_.begin(), subscribers_.end(), [&](const TrackSubscriber& subscriber) {
        if (subscriber.waitingForPublisher && error != RequestErrorCode::UNSUPPORTED_EXTENSION)
            return false;
        if (subscriber.viaNamespace || subscriber.subscribeOkSent || subscriber.subscribeErrorSent)
            return false;
        subscriber.session->rejectSubscribe(subscriber.requestId, error);
        return true;
    });
    subscribers_.erase(rejected, subscribers_.end());
}

void Track::clearSubscribers()
{
    MOQ_LOG_INFO("[Track][clear_subscribers] ns:{} track:{} clearing {} subscribers", trackNamespace_.describe(), trackName_, subscribers_.size());
    FullTrackName ftn{trackNamespace_, trackName_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (subscriber.session) {
            subscriber.session->clearSubscription(fullName, subscriber.requestId);
        }
    }
    subscribers_.clear();
}

void Track::sendUpdateToPublisher()
{
    if (!publisher_.session)
        return;
    SubscribeUpdate outgoing;
    outgoing.subscriptionRequestId = publisher_.requestId;
    for (auto& sub : subscribers_) {
        if (!sub.viaNamespace && !sub.subscribeOkSent)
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
    stats_.subgroupCount++;

    FullTrackName ftn{trackNamespace_, trackName_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        // Filtered subscriptions open the stream lazily at the first matching object.
        if (subscriber.session && subscriber.forward && !subscriber.rangeFilters &&
            subscriber.locationFilter.kind == moq::LocationFilter::Kind::None) {
            subscriber.session->relaySubgroupBegin(fullName, header, options);
        }
    }
}

void Track::onObjectHeader(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader)
{
    MOQ_LOG_DEBUG("[Track][onObjectHeader] ns:{} track:{} {} {} subs:{}", trackNamespace_.describe(), trackName_, subGroupHeader.logString(),
                  objectHeader.logString(), subscribers_.size());

    FullTrackName ftn{trackNamespace_, trackName_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (!subscriber.shouldForward(publisher_, {subGroupHeader.groupId, objectHeader.objectId}, objectHeader.properties, subGroupHeader.subgroupId,
                                      subGroupHeader.priority)) {
            continue;
        }

        // A change to Forward or Location applies only to subsequent object headers.
        if (subscriber.session->relayObjectHeader(fullName, timedSubgroup(subGroupHeader, publisher_, subscriber, false), objectHeader) > 0)
            subscriber.activeSubgroups.emplace(subGroupHeader.groupId, subGroupHeader.subgroupId);
    }
}

void Track::onObjectStatus(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader)
{
    MOQ_LOG_DEBUG("[Track][onObjectStatus] ns:{} track:{} {} {} subs:{}", trackNamespace_.describe(), trackName_, subGroupHeader.logString(),
                  objectHeader.logString(), subscribers_.size());
    publisher_.updateLargest(AbsoluteLocation{subGroupHeader.groupId, objectHeader.objectId});

    FullTrackName ftn{trackNamespace_, trackName_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (!subscriber.shouldForward(publisher_, {subGroupHeader.groupId, objectHeader.objectId}, objectHeader.properties, subGroupHeader.subgroupId,
                                      subGroupHeader.priority)) {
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
    MOQ_LOG_DEBUG("[Track][onObjectPayload] ns:{} track:{} alias:{} gid:{} sgid:{} oid:{} sz:{} eof:{} subs:{}", trackNamespace_.describe(),
                  trackName_, subGroupHeader.trackAlias.value, subGroupHeader.groupId, subGroupHeader.subgroupId, header.objectId, size, streamEof,
                  subscribers_.size());
    if (objectComplete) {
        publisher_.updateLargest(AbsoluteLocation{subGroupHeader.groupId, header.objectId});
    }
    stats_.payloadBytes += size;

    FullTrackName ftn{trackNamespace_, trackName_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        const auto current = subscriber.activeSubgroups.find({subGroupHeader.groupId, subGroupHeader.subgroupId});
        if (current == subscriber.activeSubgroups.end())
            continue;
        if (objectComplete || streamEof)
            subscriber.activeSubgroups.erase(current);
        const int sent = subscriber.session->relayObjectPayload(fullName, subGroupHeader, header, payload, size, objectComplete, streamEof);
        if (sent > 0) {
            subscriber.payloadBytes->fetch_add(static_cast<uint64_t>(sent), std::memory_order_relaxed);
        }
    }
}

void Track::onEndOfStream(const SubgroupHeader& subGroupHeader)
{
    MOQ_LOG_DEBUG("[Track][onEndOfStream] ns:{} track:{} {} subs:{}", trackNamespace_.describe(), trackName_, subGroupHeader.logString(),
                  subscribers_.size());

    FullTrackName ftn{trackNamespace_, trackName_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        subscriber.activeSubgroups.erase({subGroupHeader.groupId, subGroupHeader.subgroupId});
        subscriber.session->relayEndOfStream(fullName, timedSubgroup(subGroupHeader, publisher_, subscriber, true));
    }
}

void Track::onDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    if (publisher_.publishDoneSent)
        return;
    MOQ_LOG_DEBUG("[Track][onDatagram] ns:{} track:{} {} sz:{} subs:{}", trackNamespace_.describe(), trackName_, header.logString(), size,
                  subscribers_.size());
    publisher_.updateLargest(AbsoluteLocation{header.groupId, header.objectId});
    stats_.payloadBytes += size;

    FullTrackName ftn{trackNamespace_, trackName_};
    std::string fullName = ftn.describe();
    for (auto& subscriber : subscribers_) {
        if (!subscriber.shouldForward(publisher_, {header.groupId, header.objectId}, header.properties, std::nullopt, header.priority)) {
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
        subscriber.payloadBytes->fetch_add(sent, std::memory_order_relaxed);
    }
}

namespace {

// cancelFetch releases the publisher context. Detach it first so subsequent
// cleanup cannot send a second cancel or close a replacement request.
void cancelFetchPublisher(TrackFetcher& fetcher)
{
    if (fetcher.publisherSession && fetcher.publisherRequestId) {
        auto* publisher = std::exchange(fetcher.publisherSession, nullptr);
        const auto requestId = *fetcher.publisherRequestId;
        fetcher.publisherRequestId.reset();
        publisher->cancelFetch({requestId});
    }
}

std::optional<uint64_t> openUpstreamFetch(Session* session, const TrackFetcher& fetcher, std::weak_ptr<Track> track)
{
    Fetch upstreamFetch;
    upstreamFetch.subscriberPriority = fetcher.subscriberPriority;
    upstreamFetch.groupOrder = fetcher.groupOrder;
    upstreamFetch.range = fetcher.range;

    return session->sendFetch(std::move(upstreamFetch), std::move(track));
}

}  // namespace

Track::FetcherIt Track::findFetcher(const FetcherFilter& filter)
{
    if (!filter.publisherSession && !filter.fetcherSession)
        return fetchers_.end();
    return std::find_if(fetchers_.begin(), fetchers_.end(), [&](const TrackFetcher& fetcher) { return filter.matches(fetcher); });
}

Track::FetcherIt Track::findFetchStream(Session* source, uint64_t requestId, uint64_t streamId)
{
    auto fetcher = findFetcher(FetcherFilter::byPublisherRequest(source, requestId));
    if (fetcher == fetchers_.end() || fetcher->publisherStreamId != streamId || fetcher->publisherStreamEnded)
        return fetchers_.end();
    if (!fetcher->fetcherStreamStarted || !fetcher->fetcherSession) {
        failFetchRelay(fetcher, "downstream Fetch stream is unavailable");
        return fetchers_.end();
    }
    return fetcher;
}

bool Track::addFetcher(Session* session, const Fetch& fetch)
{
    if (!session) {
        return false;
    }
    if (findFetcher(FetcherFilter::byFetcherRequest(session, fetch.requestId)) != fetchers_.end()) {
        return true;
    }

    TrackFetcher fetcher;
    fetcher.fetcherSession = session;
    fetcher.fetcherRequestId = fetch.requestId;
    fetcher.range = fetch.range;
    if (fetcher.range.filter && fetcher.range.filter->kind == moq::LocationFilter::Kind::RelativeStart && publisher_.largest) {
        auto relative = *fetcher.range.filter;
        relative.resolveRelativeStart(publisher_.largest);
        fetcher.range.startLocation = relative.start;
    }
    fetcher.subscriberPriority = fetch.subscriberPriority;
    fetcher.groupOrder = fetch.groupOrder;
    if (!session->bindFetchTrack(fetch.requestId, fetch.range.fullTrackName, weak_from_this(), Session::FetchDirection::Send))
        return false;
    fetchers_.push_back(std::move(fetcher));

    if (fetch.range.timeout || fetch.range.fillSubscription) {
        const auto delay = std::chrono::milliseconds(std::min<uint64_t>(fetch.range.timeout.value_or(10000), 10000));
        if (!delay.count() || !session->scheduleOnReactor(delay, [weak = weak_from_this(), id = fetch.requestId](Session& owner) {
                if (auto track = weak.lock())
                    track->onFetchTimeout(&owner, id);
            })) {
            onFetchTimeout(session, fetch.requestId);
            return true;
        }
    }

    if (publisher_.session) {
        startPendingFetches(publisher_.session);
    }
    return true;
}

void Track::startPendingFetches(Session* session)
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
        removeFetcherInternal(fetchers_.begin() + i,
                              FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to submit upstream FETCH"));
    }
}

bool Track::updateFetchPriority(Session* session, uint64_t id, uint8_t priority)
{
    auto fetcher = findFetcher(FetcherFilter::byFetcherRequest(session, id));
    if (fetcher == fetchers_.end())
        return false;
    if (fetcher->subscriberPriority == priority)
        return true;
    if (fetcher->publisherRequestId && !fetcher->publisherStreamEnded) {
        SubscribeUpdate update;
        update.subscriptionRequestId = *fetcher->publisherRequestId;
        update.subscriberPriority = priority;
        if (!fetcher->publisherSession->sendRequestUpdate(update))
            return false;
    }
    fetcher->subscriberPriority = priority;
    return true;
}

void Track::migrateFetch(Session* session, uint64_t requestId, uint64_t timeoutMs)
{
    auto fetcher = findFetcher(FetcherFilter::byPublisherRequest(session, requestId));
    if (fetcher == fetchers_.end() || fetcher->publisherStreamEnded)
        return;
    // Replaying a forwarded object would corrupt the downstream FETCH delta chain.
    if (fetcher->lastSent) {
        if (!fetcher->range.fillSubscription)
            fetcher->fetcherSession->sendRequestGoAway(fetcher->fetcherRequestId, GoAway{"", timeoutMs});
        return;
    }
    auto next = openUpstreamFetch(session, *fetcher, weak_from_this());
    if (!next)
        return;
    fetcher->publisherRequestId = *next;
    fetcher->publisherStreamId.reset();
    session->cancelFetch({requestId});
}

bool Track::notifyFetchOk(Session* session, const FetchOk& fetchOk)
{
    auto fetcher = findFetcher(FetcherFilter::byPublisherRequest(session, fetchOk.requestId));
    if (fetcher == fetchers_.end() || fetcher->state == TrackFetcherState::WaitingPublisher || !fetcher->fetcherSession)
        return false;
    if (fetcher->state == TrackFetcherState::Accepted)
        return true;  // Upstream migration must not produce a second FETCH_OK.
    if (!fetcher->range.fillSubscription) {
        FetchOk downstreamOk = fetchOk;
        downstreamOk.requestId = fetcher->fetcherRequestId;
        if (!fetcher->fetcherSession->sendFetchOk(downstreamOk)) {
            failFetchRelay(fetcher, "failed to send downstream FETCH_OK");
            return false;
        }
    }
    fetcher->range.endLocation = std::min(fetcher->range.endLocation, fetchOk.endLocation);
    fetcher->state = TrackFetcherState::Accepted;
    finishFetchIfReady(fetcher);
    return true;
}

void Track::startFill(const TrackSubscriber& sub, uint64_t requestId, const moq::Fill& fill)
{
    if (!sub.forward || !publisher_.session || !publisher_.largest)
        return;
    using Kind = moq::LocationFilter::Kind;
    auto location = fill.location.value_or(sub.locationFilter);
    if (location.kind == Kind::NextObject) {
        // An inherited Next Object is anchored at subscription time, not at the update.
        if (fill.location || (sub.startAfter && !(*sub.startAfter < *publisher_.largest)))
            return;
        if (sub.startAfter) {
            const auto& start = *sub.startAfter;
            location.start = start.object == UINT64_MAX ? AbsoluteLocation{start.group + 1, 0} : AbsoluteLocation{start.group, start.object + 1};
        }
    }
    location.resolveRelativeStart(publisher_.largest);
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
    fetch.groupOrder = fill.order.value_or(sub.groupOrder);
    fetch.subscriberPriority = fill.priority.value_or(sub.priority);
    fetch.range = {{trackNamespace_, trackName_},
                   location.start,
                   end,
                   moq::LocationFilter{Kind::AbsoluteRange, location.start, end},
                   fill.filters,
                   sub.requestId,
                   fill.timeout};
    addFetcher(sub.session, fetch);
}

void Track::cancelFills(Session* session, uint64_t subscriptionId)
{
    for (size_t i = fetchers_.size(); i > 0; --i) {
        auto it = fetchers_.begin() + (i - 1);
        if (it->fetcherSession == session && it->range.fillSubscription == subscriptionId)
            removeFetcherInternal(it, FetcherRemoveEvent::cancelled());
    }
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

void Track::onFetchStreamBegin(Session* source, uint64_t requestId, uint64_t streamId)
{
    auto fetcher = findFetcher(FetcherFilter::byPublisherRequest(source, requestId));
    if (fetcher == fetchers_.end() || fetcher->state == TrackFetcherState::WaitingPublisher) {
        MOQ_LOG_WARN("[Track][onFetchStreamBegin] requestId:{} not found", requestId);
        return;
    }
    if (fetcher->publisherStreamEnded || (fetcher->publisherStreamId && *fetcher->publisherStreamId != streamId))
        return failFetchRelay(fetcher, "unexpected upstream Fetch response stream");
    fetcher->publisherStreamId = streamId;
    if (!beginFetcherStream(*fetcher))
        failFetchRelay(fetcher, "failed to begin downstream Fetch stream");
}

void Track::onFetchObjectHeader(Session* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto fetcher = findFetchStream(source, requestId, streamId);
    if (fetcher == fetchers_.end())
        return;

    const FetchObjectHeader* outgoing = &header;
    FetchObjectHeader filtered;
    if (fetcher->range.filters) {
        const auto subgroup = (header.flags & 0x40) ? std::nullopt : std::optional<uint64_t>{header.subgroupId};
        fetcher->skipObject = header.flags < 128 &&
                              !fetcher->range.filters->matches(publisher_.properties, &header.properties, subgroup, header.objectId, header.priority);
        if (fetcher->skipObject)
            return;
        filtered = header;
        if (!moq::rebaseFetchHeader(filtered, fetcher->lastSent, fetcher->groupOrder == GroupOrder::NewestFirst))
            return failFetchRelay(fetcher, "invalid filtered FETCH order");
        outgoing = &filtered;
    }
    fetcher->lastSent = AbsoluteLocation{header.groupId, header.objectId};
    fetcher->payloadPending = header.payloadLength != 0;
    if (fetcher->fetcherSession->relayFetchObjectHeader(fetcher->fetcherRequestId, *outgoing) <= 0)
        failFetchRelay(fetcher, "failed to relay downstream Fetch object header");
}

void Track::onFetchObjectStatus(Session* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto fetcher = findFetchStream(source, requestId, streamId);
    if (fetcher == fetchers_.end())
        return;
    if (fetcher->fetcherSession->relayFetchObjectStatus(fetcher->fetcherRequestId, header) <= 0)
        failFetchRelay(fetcher, "failed to relay downstream Fetch object status");
}

void Track::onFetchObjectPayload(Session* source,
                                 uint64_t requestId,
                                 uint64_t streamId,
                                 const FetchObjectHeader& objectHeader,
                                 const uint8_t* payload,
                                 size_t size,
                                 bool objectComplete,
                                 bool streamEof)
{
    auto fetcher = findFetchStream(source, requestId, streamId);
    if (fetcher == fetchers_.end())
        return;
    if (fetcher->skipObject)
        return;
    fetcher->payloadPending = !objectComplete;
    if (fetcher->fetcherSession->relayFetchObjectPayload(fetcher->fetcherRequestId, objectHeader, payload, size, objectComplete, streamEof) <= 0)
        failFetchRelay(fetcher, "failed to relay downstream Fetch object payload");
}

void Track::onFetchStreamEnd(Session* source, uint64_t requestId, uint64_t streamId)
{
    auto fetcher = findFetchStream(source, requestId, streamId);
    if (fetcher == fetchers_.end())
        return;
    fetcher->publisherStreamEnded = true;
    if (!fetcher->fetcherSession->relayFetchStreamEnd(fetcher->fetcherRequestId))
        failFetchRelay(fetcher, "failed to end downstream Fetch stream");
}

void Track::onFetchSendResult(Session* session, uint64_t requestId, bool success)
{
    auto fetcher = findFetcher(FetcherFilter::byFetcherRequest(session, requestId));
    if (fetcher == fetchers_.end())
        return;
    if (!success)
        return failFetchRelay(fetcher, "failed to send downstream Fetch stream");
    fetcher->fetcherSendComplete = true;
    finishFetchIfReady(fetcher);
}

void Track::finishFetchIfReady(FetcherIt fetcher)
{
    // FETCH_OK and the data stream are independent. Queuing FIN alone does
    // not tell us whether the transport owner accepted the final write.
    if (fetcher->completed())
        removeFetcherInternal(fetcher, FetcherRemoveEvent::completed());
}

void Track::failFetchRelay(FetcherIt fetcher, const char* reason)
{
    cancelFetchPublisher(*fetcher);
    removeFetcherInternal(fetcher, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, reason));
}

void Track::onFetchTimeout(Session* session, uint64_t requestId)
{
    auto it = findFetcher(FetcherFilter::byFetcherRequest(session, requestId));
    if (it == fetchers_.end() || it->publisherStreamEnded)
        return;
    cancelFetchPublisher(*it);
    const bool accepted = it->state == TrackFetcherState::Accepted;
    if (it->payloadPending || (!accepted && !publisher_.largest)) {
        removeFetcherInternal(it, FetcherRemoveEvent::requestError(RequestErrorCode::TIMEOUT, "fetch delivery timed out"));
        return;
    }
    auto end = accepted ? it->range.endLocation : std::min(*publisher_.largest, it->range.endLocation);
    if (end < it->range.startLocation) {
        removeFetcherInternal(it, FetcherRemoveEvent::requestError(RequestErrorCode::INVALID_RANGE, "empty range"));
        return;
    }
    FetchOk ok{};
    ok.requestId = requestId;
    ok.endLocation = end;
    ok.properties = publisher_.properties;
    if (!it->range.fillSubscription && it->state != TrackFetcherState::Accepted && !session->sendFetchOk(ok)) {
        removeFetcherInternal(it, FetcherRemoveEvent::cancelled());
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
        removeFetcherInternal(it, FetcherRemoveEvent::requestError(RequestErrorCode::TIMEOUT, "incomplete final FETCH group"));
        return;
    }
    if (!beginFetcherStream(*it) ||
        (!reachedEnd && (!moq::rebaseFetchHeader(gap, it->lastSent, descending) || session->relayFetchObjectHeader(requestId, gap) <= 0)) ||
        !session->relayFetchStreamEnd(requestId))
        removeFetcherInternal(it, FetcherRemoveEvent::cancelled());
}

void Track::reportFetchFailure(TrackFetcher& fetcher, RequestErrorCode code, const std::string& reason)
{
    auto* downstream = fetcher.fetcherSession;
    if (!downstream)
        return;

    // A Fill reports failure on its data stream. Its subscription stays live.
    if (fetcher.range.fillSubscription && !fetcher.fetcherStreamStarted)
        beginFetcherStream(fetcher);
    if (fetcher.fetcherStreamStarted) {
        auto reset = code == RequestErrorCode::TIMEOUT ? ResetStreamErrorCode::UNKNOWN_OBJECT_STATUS : ResetStreamErrorCode::INTERNAL_ERROR;
        downstream->abortFetchStream(fetcher.fetcherRequestId, reset);
    }
    if (!fetcher.range.fillSubscription && fetcher.state != TrackFetcherState::Accepted)
        downstream->sendRequestError({fetcher.fetcherRequestId, code, reason});
}

size_t Track::removeFetchers(const FetcherFilter& filter, const FetcherRemoveEvent& event)
{
    if (filter.empty()) {
        MOQ_LOG_WARN("[Track][remove_fetchers] reject empty filter, ns:{} track:{}", trackNamespace_.describe(), trackName_);
        return 0;
    }

    size_t removed = 0;
    for (size_t i = 0; i < fetchers_.size();) {
        if (!filter.matches(fetchers_[i])) {
            ++i;
            continue;
        }
        removeFetcherInternal(fetchers_.begin() + i, event);
        ++removed;
    }
    return removed;
}

void Track::removeFetcherInternal(FetcherIt fetcher, const FetcherRemoveEvent& event)
{
    // Detach first. Stream callbacks for this request must no longer find it.
    TrackFetcher removed = std::move(*fetcher);
    if (fetcher != fetchers_.end() - 1)
        *fetcher = std::move(fetchers_.back());
    fetchers_.pop_back();

    switch (event.reason) {
        case FetcherRemoveReason::Cancelled:
            cancelFetchPublisher(removed);
            if (removed.fetcherSession && removed.fetcherStreamStarted)
                removed.fetcherSession->abortFetchStream(removed.fetcherRequestId, ResetStreamErrorCode::CANCELLED);
            break;
        case FetcherRemoveReason::SessionClosed:
            if (removed.fetcherSession == event.session) {
                if (removed.publisherSession != event.session)
                    cancelFetchPublisher(removed);
            }
            else if (removed.publisherSession == event.session) {
                reportFetchFailure(removed, RequestErrorCode::CONN_NOT_EXIST, "Fetch publisher session closed");
            }
            break;
        case FetcherRemoveReason::RequestError:
            reportFetchFailure(removed, event.errorCode, event.reasonPhrase);
            break;
        case FetcherRemoveReason::Completed:
            break;
    }

    if (removed.fetcherSession)
        removed.fetcherSession->clearFetchContext(removed.fetcherRequestId, Session::FetchDirection::Send);
    if (removed.publisherSession && removed.publisherRequestId)
        removed.publisherSession->clearFetchContext(*removed.publisherRequestId, Session::FetchDirection::Receive);

    // Namespace-routed FETCH can be the only owner of a track, even on timeout or stream failure.
    if (empty() && removed.fetcherSession && removed.fetcherSession->signalObserver_)
        removed.fetcherSession->signalObserver_->onTrackEmpty(shared_from_this());
}
