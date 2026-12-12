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

SubgroupHeader timedSubgroup(SubgroupHeader group, const TrackPublisher& publisher, const TrackSubscriber& subscriber, bool fin)
{
    const auto publisherMs = fin ? group.firstObject.subgroup.value_or(publisher.timeouts.subgroup.value_or(0)) :
                                   group.firstObject.object.value_or(publisher.timeouts.object.value_or(0));
    const auto subscriberMs = fin ? subscriber.timeouts.subgroup : subscriber.timeouts.object;
    group.deadline = moq::deadline(group.receivedAt, moq::DeliveryTimeouts::shorter(publisherMs, subscriberMs.value_or(0)));
    return group;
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

// ======================= Track =======================

void TrackSubscriber::resolveFilter(const std::optional<AbsoluteLocation>& largest)
{
    using Kind = moq::LocationFilter::Kind;
    after.reset();
    if (filter.kind == Kind::NextObject)
        after = largest;
    else
        filter.resolveRelativeStart(largest);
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

    cancelFills(removed.session, removed.requestId);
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
