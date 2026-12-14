// SPDX-License-Identifier: MIT
#include "MoqTrack.h"

#include "MoqSession.h"

#include <algorithm>
#include <utility>

namespace {

// sendFetchCancel releases the publisher context. Detach it first so subsequent
// cleanup cannot send a second cancel or close a replacement request.
void cancelFetchPublisher(TrackFetcher& fetcher)
{
    if (fetcher.publisherSession && fetcher.publisherRequestId) {
        auto* publisher = std::exchange(fetcher.publisherSession, nullptr);
        const auto requestId = *fetcher.publisherRequestId;
        fetcher.publisherRequestId.reset();
        publisher->sendFetchCancel({requestId});
    }
}

std::optional<uint64_t> openUpstreamFetch(MoqSession* session, const TrackFetcher& fetcher, std::weak_ptr<Track> track)
{
    Fetch upstreamFetch;
    upstreamFetch.subscriberPriority = fetcher.subscriberPriority;
    upstreamFetch.groupOrder = fetcher.groupOrder;
    upstreamFetch.range = fetcher.range;

    return session->sendFetch(std::move(upstreamFetch), std::move(track));
}

}  // namespace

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

Track::FetcherIt Track::findFetcher(const FetcherFilter& filter)
{
    if (!filter.publisherSession && !filter.fetcherSession)
        return fetchers_.end();
    return std::find_if(fetchers_.begin(), fetchers_.end(), [&](const TrackFetcher& fetcher) { return filter.matches(fetcher); });
}

Track::FetcherIt Track::findFetchStream(MoqSession* source, uint64_t requestId, uint64_t streamId)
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

void Track::cancelFills(MoqSession* session, uint64_t subscriptionId)
{
    for (size_t i = fetchers_.size(); i > 0; --i) {
        auto it = fetchers_.begin() + (i - 1);
        if (it->fetcherSession == session && it->range.fillSubscription == subscriptionId)
            removeFetcherInternal(it, FetcherRemoveEvent::cancelled());
    }
}

bool Track::addFetcher(MoqSession* session, const Fetch& fetch)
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
    if (!session->bindFetchTrack(fetch.requestId, fetch.range.fullTrackName, weak_from_this(), MoqSession::FetchDirection::Send))
        return false;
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
        removeFetcherInternal(fetchers_.begin() + i,
                              FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, "failed to submit upstream FETCH"));
    }
}

bool Track::updateFetchPriority(MoqSession* session, uint64_t id, uint8_t priority)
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

void Track::migrateFetch(MoqSession* session, uint64_t requestId, uint64_t timeoutMs)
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
    session->sendFetchCancel({requestId});
}

bool Track::notifyFetchOk(MoqSession* session, const FetchOk& fetchOk)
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

void Track::receiveFetchStreamBegin(MoqSession* source, uint64_t requestId, uint64_t streamId)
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

void Track::receiveFetchObjectHeader(MoqSession* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto fetcher = findFetchStream(source, requestId, streamId);
    if (fetcher == fetchers_.end())
        return;

    const FetchObjectHeader* outgoing = &header;
    FetchObjectHeader filtered;
    if (fetcher->range.filters) {
        const auto subgroup = (header.flags & 0x40) ? std::nullopt : std::optional<uint64_t>{header.subGroupId};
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

void Track::receiveFetchObjectStatus(MoqSession* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto fetcher = findFetchStream(source, requestId, streamId);
    if (fetcher == fetchers_.end())
        return;
    if (fetcher->fetcherSession->relayFetchObjectStatus(fetcher->fetcherRequestId, header) <= 0)
        failFetchRelay(fetcher, "failed to relay downstream Fetch object status");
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
    auto fetcher = findFetchStream(source, requestId, streamId);
    if (fetcher == fetchers_.end())
        return;
    if (fetcher->skipObject)
        return;
    fetcher->payloadPending = !objectComplete;
    if (fetcher->fetcherSession->relayFetchObjectPayload(fetcher->fetcherRequestId, objectHeader, payload, size, objectComplete, streamEof) <= 0)
        failFetchRelay(fetcher, "failed to relay downstream Fetch object payload");
}

void Track::receiveFetchStreamEnd(MoqSession* source, uint64_t requestId, uint64_t streamId)
{
    auto fetcher = findFetchStream(source, requestId, streamId);
    if (fetcher == fetchers_.end())
        return;
    fetcher->publisherStreamEnded = true;
    if (!fetcher->fetcherSession->relayFetchStreamEnd(fetcher->fetcherRequestId))
        failFetchRelay(fetcher, "failed to end downstream Fetch stream");
}

void Track::onFetchSendResult(MoqSession* session, uint64_t requestId, bool success)
{
    auto fetcher = findFetcher(FetcherFilter::byFetcherRequest(session, requestId));
    if (fetcher == fetchers_.end())
        return;
    if (!success)
        return failFetchRelay(fetcher, "failed to send downstream Fetch stream");
    fetcher->downstreamSendComplete = true;
    finishFetchIfReady(fetcher);
}

void Track::finishFetchIfReady(FetcherIt fetcher)
{
    // FETCH_OK and the data stream are independent. Queuing FIN alone does
    // not tell us whether the transport owner accepted the final write.
    if (fetcher->state == TrackFetcherState::Accepted && fetcher->publisherStreamEnded && fetcher->downstreamSendComplete)
        removeFetcherInternal(fetcher, FetcherRemoveEvent::completed());
}

void Track::failFetchRelay(FetcherIt fetcher, const char* reason)
{
    cancelFetchPublisher(*fetcher);
    removeFetcherInternal(fetcher, FetcherRemoveEvent::requestError(RequestErrorCode::INTERNAL_ERROR, reason));
}

void Track::expireFetch(MoqSession* session, uint64_t requestId)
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
        removed.fetcherSession->clearFetchContext(removed.fetcherRequestId, MoqSession::FetchDirection::Send);
    if (removed.publisherSession && removed.publisherRequestId)
        removed.publisherSession->clearFetchContext(*removed.publisherRequestId, MoqSession::FetchDirection::Receive);

    // Namespace-routed FETCH can be the only owner of a track, even on timeout or stream failure.
    if (empty() && removed.fetcherSession && removed.fetcherSession->sObs_)
        removed.fetcherSession->sObs_->onFetchTrackEmpty(shared_from_this());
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
        removeFetcherInternal(fetchers_.begin() + i, event);
        ++removed;
    }
    return removed;
}
