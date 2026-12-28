// SPDX-License-Identifier: MIT
#pragma once

#include "relay/RelayTypes.h"
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "protocol/MoqTypes.h"
#include "transport/Connection.h"
#include "util/Logger.h"

class Session;

using TrackId = std::string;
using NamespacePath = std::vector<std::string>;

// ======================= Track =======================

struct TrackPublisher
{
    Session* session = nullptr;
    uint64_t requestId = 0;
    bool publishDoneSent = false;
    uint64_t seqTimestamp = 0;
    std::optional<AbsoluteLocation> largest;
    std::optional<uint64_t> outstandingGroup;
    moq::DeliveryTimeouts timeouts;
    uint8_t defaultPriority = 128;
    moq::Properties properties;
    uint8_t priority = 128;
    bool forward = true;

    void updateLargest(const AbsoluteLocation& location)
    {
        if (!largest.has_value() || *largest < location) {
            if (!largest || location.group > largest->group)
                outstandingGroup.reset();
            largest = location;
        }
    }

    void clear()
    {
        session = nullptr;
        publishDoneSent = false;
        // Retain the latest publication version watermark to distinguish local publication lifecycles.
        outstandingGroup.reset();
        largest.reset();
        properties.clear();
        priority = 128;
        forward = true;
    }
};

struct SubscribeExtInfo
{
    bool viaNamespace = false;
    uint64_t seqTimestamp = 0;
    std::optional<TrackAlias> downstreamAlias;
    moq::Filters filters;
    std::optional<moq::Fill> fill;
};

struct TrackSubscriber
{
    Session* session = nullptr;
    uint64_t requestId = 0;
    std::optional<TrackAlias> downstreamAlias;
    moq::Filters rangeFilters;
    GroupOrder groupOrder = GroupOrder::Default;
    moq::DeliveryTimeouts timeouts;
    std::optional<moq::Fill> initialFill;
    moq::LocationFilter locationFilter;
    std::optional<AbsoluteLocation> startAfter;
    bool waitingForPublisher = false;
    bool viaNamespace = false;
    std::optional<uint64_t> newGroup;
    uint8_t priority = 128;
    bool forward = true;
    std::set<std::pair<uint64_t, uint64_t>> activeSubgroups;

    void resolveFilter(const std::optional<AbsoluteLocation>& largest);
    bool shouldForward(const TrackPublisher& publisher,
                       AbsoluteLocation location,
                       const moq::Properties& properties,
                       std::optional<uint64_t> subgroup,
                       std::optional<uint64_t> priority) const;
    bool matchesLocation(AbsoluteLocation location) const;
};

enum class TrackFetcherState {
    WaitingPublisher,
    WaitingFetchOk,
    Accepted,
};

struct TrackFetcher
{
    Session* publisherSession = nullptr;
    std::optional<uint64_t> publisherRequestId;
    Session* fetcherSession = nullptr;
    moq::Fetch fetch;
    moq::Filters filters;
    std::optional<uint64_t> fillSubscription;
    AbsoluteLocation startLocation;
    AbsoluteLocation endLocation{UINT64_MAX, UINT64_MAX};
    TrackFetcherState state = TrackFetcherState::WaitingPublisher;
    std::optional<uint64_t> publisherStreamId;
    bool fetcherStreamStarted = false;
    bool payloadPending = false;
    bool skipObject = false;
    std::optional<AbsoluteLocation> lastSent;
    bool publisherStreamEnded = false;
    // Transport owner confirmed the last downstream write, independently of FETCH_OK and upstream FIN.
    bool fetcherSendComplete = false;

    bool completed() const
    {
        return state == TrackFetcherState::Accepted && publisherStreamEnded && fetcherSendComplete;
    }
};

struct FetcherFilter
{
    // Configured conditions are combined with AND; session matches either Fetch endpoint.
    // Mutating entry points must reject empty filters before matching.
    Session* session = nullptr;
    Session* fetcherSession = nullptr;
    std::optional<uint64_t> fetcherRequestId;
    Session* publisherSession = nullptr;
    std::optional<uint64_t> publisherRequestId;
    std::optional<TrackFetcherState> state;

    static FetcherFilter bySession(Session* value)
    {
        FetcherFilter filter;
        filter.session = value;
        return filter;
    }

    static FetcherFilter byFetcherRequest(Session* session, uint64_t requestId)
    {
        FetcherFilter filter;
        filter.fetcherSession = session;
        filter.fetcherRequestId = requestId;
        return filter;
    }

    static FetcherFilter byPublisherRequest(Session* session, uint64_t requestId)
    {
        FetcherFilter filter;
        filter.publisherSession = session;
        filter.publisherRequestId = requestId;
        return filter;
    }

    static FetcherFilter byState(TrackFetcherState value)
    {
        FetcherFilter filter;
        filter.state = value;
        return filter;
    }

    bool empty() const
    {
        return !session && !fetcherSession && !fetcherRequestId && !publisherSession && !publisherRequestId && !state;
    }

    bool matches(const TrackFetcher& fetcher) const
    {
        const bool sessionMatches = !session || fetcher.fetcherSession == session || fetcher.publisherSession == session;
        return sessionMatches && (!fetcherSession || fetcher.fetcherSession == fetcherSession) &&
               (!fetcherRequestId || fetcher.fetch.requestId == *fetcherRequestId) &&
               (!publisherSession || fetcher.publisherSession == publisherSession) &&
               (!publisherRequestId || fetcher.publisherRequestId == publisherRequestId) && (!state || fetcher.state == *state);
    }
};

enum class FetcherRemoveReason {
    Cancelled,
    SessionClosed,
    RequestError,
    Completed,
};

struct FetcherRemoveEvent
{
    static FetcherRemoveEvent cancelled();
    static FetcherRemoveEvent sessionClosed(Session* session);
    static FetcherRemoveEvent requestError(RequestErrorCode code, std::string reason);
    static FetcherRemoveEvent completed();

    FetcherRemoveReason reason = FetcherRemoveReason::Cancelled;
    Session* session = nullptr;
    RequestErrorCode errorCode = RequestErrorCode::NO_ERROR;
    std::string reasonPhrase;
};

class Track : public std::enable_shared_from_this<Track> {
public:
    Track();
    virtual ~Track();

    bool setPublisher(const moq::Publish& publish, Session* pub, uint64_t seqTimestamp);
    void rebindPublisher(const moq::Subscribe& subscribe, const moq::SubscribeOk& ok);
    moq::Publish makePublish() const;
    void updateLargest(const AbsoluteLocation& location)
    {
        publisher_.updateLargest(location);
    }
    void setOutstandingGroup(std::optional<uint64_t> group)
    {
        publisher_.outstandingGroup = group;
    }
    void notifyPublishDone(const PublishDone& done);
    void removePublisher(const PublishDone& done);

    bool addSubscriber(Session* session, const moq::Subscribe& subscribe, const SubscribeExtInfo& subscribeExtInfo);
    bool updateSubscriber(Session* session, uint64_t requestId, const SubscribeUpdate& subscribeUpdate);
    bool removeSubscriber(Session* session, uint64_t requestId);
    void rejectPendingSubscribers(RequestErrorCode error);

    // Combine subscribers' forward and newGroup requests into a single REQUEST_UPDATE when needed.
    void sendUpdateToPublisher();

    virtual void onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options);
    virtual void onObjectBegin(const SubgroupHeader& subGroupHeader,
                               const SubgroupObjectHeader& objectHeader,
                               const SharedPayload& payload,
                               bool complete,
                               bool fin);
    virtual void onObjectStatus(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader);
    virtual void onObjectPayload(const SubgroupHeader& subGroupHeader,
                                 const SubgroupObjectHeader& header,
                                 const SharedPayload& payload,
                                 bool objectComplete,
                                 bool streamEof);
    virtual void onEndOfStream(const SubgroupHeader& subGroupHeader);
    virtual void onDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size);

    bool addFetcher(Session* session, const moq::Fetch& fetch, moq::Filters filters, std::optional<uint64_t> fillSubscription = std::nullopt);
    void startPendingFetches(Session* session);
    bool updateFetchPriority(Session* session, uint64_t id, uint8_t priority);
    void migrateFetch(Session* session, uint64_t requestId, uint64_t timeoutMs);
    bool notifyFetchOk(Session* session, uint64_t requestId, const moq::FetchOk& fetchOk);
    void onFetchStreamBegin(Session* source, uint64_t requestId, uint64_t streamId);
    void onFetchObjectHeader(Session* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header);
    void onFetchObjectPayload(Session* source,
                              uint64_t requestId,
                              uint64_t streamId,
                              const FetchObjectHeader& objectHeader,
                              const uint8_t* payload,
                              size_t size,
                              bool objectComplete,
                              bool streamEof);
    void onFetchStreamEnd(Session* source, uint64_t requestId, uint64_t streamId);
    void onFetchSendResult(Session* session, uint64_t requestId, bool success);
    size_t removeFetchers(const FetcherFilter& filter, const FetcherRemoveEvent& event);

    const TrackPublisher& publisher() const
    {
        return publisher_;
    }
    const std::vector<TrackSubscriber>& subscribers() const
    {
        return subscribers_;
    }
    bool empty() const
    {
        return !publisher_.session && subscribers_.empty() && fetchers_.empty();
    }

    TrackNamespace trackNamespace_;
    std::string trackName_;
    TrackAlias sourceAlias_;

private:
    void onPublisherReady();
    using SubscriberIt = std::vector<TrackSubscriber>::iterator;
    SubscriberIt findSubscriber(Session* session, uint64_t requestId);
    void notifySubscribeOk(TrackSubscriber& subscriber);

    using FetcherIt = std::vector<TrackFetcher>::iterator;
    FetcherIt findFetcher(const FetcherFilter& filter);
    FetcherIt findFetchStream(Session* source, uint64_t requestId, uint64_t streamId);
    void startFill(const TrackSubscriber& subscriber, uint64_t requestId, const moq::Fill& fill);
    void cancelFills(Session* session, uint64_t subscriptionId);
    bool beginFetcherStream(TrackFetcher& fetcher);
    void finishFetchIfReady(FetcherIt fetcher);
    void failFetchRelay(FetcherIt fetcher, const char* reason);
    void onFetchTimeout(Session* session, uint64_t requestId);
    void reportFetchFailure(TrackFetcher& fetcher, RequestErrorCode code, const std::string& reason);
    void removeFetcherInternal(FetcherIt fetcher, const FetcherRemoveEvent& event);

    TrackPublisher publisher_;                  // Publisher session information associated with this track.
    std::vector<TrackSubscriber> subscribers_;  // non-owning

    // Direct FETCH and Fill share a lifetime. Only Fill refers to a live subscription.
    std::vector<TrackFetcher> fetchers_;
};
