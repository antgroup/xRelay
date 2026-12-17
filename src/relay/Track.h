// SPDX-License-Identifier: MIT
#pragma once

#include "relay/RelayTypes.h"
#include <atomic>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "protocol/MediaCallback.h"
#include "protocol/MoqTypes.h"
#include "transport/Connection.h"
#include "util/Logger.h"

class Session;
struct SubscriberFilter;

using TrackId = std::string;
using NamespacePath = std::vector<std::string>;

// ======================= Track =======================

struct TrackStat
{
    TrackStat()
    {
        lastStatAtMs = relay::currentTimeMillis();
    }
    std::atomic<uint64_t> subgroupCount = 0;
    std::atomic<uint64_t> payloadBytes = 0;
    std::atomic<int64_t> lastStatAtMs = 0;
    void reset()
    {
        payloadBytes = 0;
        lastStatAtMs = relay::currentTimeMillis();
    }
};

struct TrackPublisher
{
    Session* session = nullptr;
    uint64_t requestId = 0;
    bool publishDoneSent = false;
    uint64_t startedAtMs = 0;  // Timestamp of this publication, used for local publication lifecycle statistics.
    uint64_t seqTimestamp = 0;
    std::string pubNamespace;
    std::optional<AbsoluteLocation> largest;
    std::optional<uint64_t> outstandingGroup;
    moq::DeliveryTimeouts timeouts;
    uint8_t defaultPriority = 128;
    moq::Properties properties;
    std::optional<RelayParameters> cachedParams;
    std::optional<AbsoluteLocation> start;
    std::optional<uint64_t> endGroup;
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
        pubNamespace.clear();
        outstandingGroup.reset();
        largest.reset();
        properties.clear();
        cachedParams.reset();
        start.reset();
        endGroup.reset();
        priority = 128;
        forward = true;
    }
};

struct PublisherExtInfo
{
    std::string pubNamespace;
    uint64_t seqTimestamp = 0;
    std::optional<AbsoluteLocation> start;
    std::optional<uint64_t> endGroup;
    uint8_t priority = 128;
    bool forward = true;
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
    void resolveFilter(const std::optional<AbsoluteLocation>& largest);
    bool shouldForward(const TrackPublisher& publisher,
                       AbsoluteLocation location,
                       const moq::Properties& properties,
                       std::optional<uint64_t> subgroup,
                       std::optional<uint64_t> priority) const;
    bool matchesLocation(AbsoluteLocation location) const;
    bool waitingForPublisher = false;
    std::optional<uint64_t> newGroup;
    std::set<std::pair<uint64_t, uint64_t>> activeSubgroups;
    bool subscribeOkSent = false;
    bool subscribeErrorSent = false;  // Whether a subscription error has already been sent.
    bool viaNamespace = false;        // Whether this subscription was created by Namespace fanout.
    uint64_t seqTimestamp = 0;
    uint8_t priority = 128;
    bool forward = true;
    std::shared_ptr<std::atomic<uint64_t>> payloadBytes = std::make_shared<std::atomic<uint64_t>>(0);
    std::string sessionLogPrefix;  // cached copy of session->logPrefix_, safe for Worker thread reads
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
    uint64_t fetcherRequestId = 0;
    FetchRange range;
    uint8_t subscriberPriority = 128;
    GroupOrder groupOrder = GroupOrder::Default;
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
               (!fetcherRequestId || fetcher.fetcherRequestId == *fetcherRequestId) &&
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

enum class PublisherRemoveReason {
    Replaced,
    Forward,
    Fallback,
    Migration,
};

struct PublisherRemoveEvent
{
    PublisherRemoveEvent(PublisherRemoveReason reason, std::optional<PublishDone> publishDone = std::nullopt, bool clearSessionContext = false)
        : reason(reason), publishDone(std::move(publishDone)), clearSessionContext(clearSessionContext)
    {
    }

    std::string getRemoveReason() const
    {
        switch (reason) {
            case PublisherRemoveReason::Replaced:
                return "the publish is replaced by new publisher";
            case PublisherRemoveReason::Fallback:
                return "the publisher is gone";
            case PublisherRemoveReason::Migration:
            case PublisherRemoveReason::Forward:
                return "";
        }
        return "";
    }

    PublisherRemoveReason reason;
    std::optional<PublishDone> publishDone;
    bool clearSessionContext = false;
};

enum class SubscriberRemoveReason {
    Unsubscribe,
    SessionClosed,
    TrackStop,
};

struct SubscriberRemoveEvent
{
    explicit SubscriberRemoveEvent(SubscriberRemoveReason reason) : reason(reason) {}

    bool shouldClearSessionContext() const
    {
        return reason == SubscriberRemoveReason::TrackStop;
    }

    SubscriberRemoveReason reason;
};

class Track : public MediaCallback, public std::enable_shared_from_this<Track> {
public:
    Track();
    virtual ~Track();

    bool setPublisher(const Publish& publish, Session* pub, const PublisherExtInfo& publisherExtInfo);
    void rebindPublisher(const moq::Subscribe& subscribe, const moq::SubscribeOk& ok);
    void updateLargest(const AbsoluteLocation& location)
    {
        publisher_.updateLargest(location);
    }
    void setOutstandingGroup(std::optional<uint64_t> group)
    {
        publisher_.outstandingGroup = group;
    }
    // Notify waiting subscribers and start pending fetches.
    void onPublisherReady();
    void removePublisher(const PublisherRemoveEvent& event);
    void setPublishParamsCache(const RelayParameters& params)
    {
        publisher_.cachedParams = params;
    }

    bool getPublishParamsCache(RelayParameters& params) const
    {
        if (publisher_.cachedParams.has_value()) {
            params = *publisher_.cachedParams;
            return true;
        }
        return false;
    }

    bool addSubscriber(Session* s, const moq::Subscribe& subscribe, const SubscribeExtInfo& subscribeExtInfo);
    bool updateSubscriber(Session* session, uint64_t requestId, const SubscribeUpdate& subscribeUpdate);
    void notifySubscribeOk(TrackSubscriber& subscriber);
    void notifyPublishDone(const PublisherRemoveEvent& event);
    size_t removeSubscribers(const SubscriberFilter& filter, const SubscriberRemoveEvent& event);
    void rejectPendingSubscribers(RequestErrorCode error);
    void clearSubscribers();

    // Combine subscribers' forward and newGroup requests into a single REQUEST_UPDATE when needed.
    void sendUpdateToPublisher();

    virtual void onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options) override;
    virtual void onObjectHeader(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader) override;
    virtual void onObjectStatus(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader) override;
    virtual void onObjectPayload(const SubgroupHeader& subGroupHeader,
                                 const SubgroupObjectHeader& header,
                                 const uint8_t* payload,
                                 size_t size,
                                 bool objectComplete,
                                 bool streamEof) override;
    virtual void onEndOfStream(const SubgroupHeader& subGroupHeader) override;
    virtual void onDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size) override;

    bool addFetcher(Session* session, const Fetch& fetch);
    void startPendingFetches(Session* session);
    bool updateFetchPriority(Session* session, uint64_t id, uint8_t priority);
    void migrateFetch(Session* session, uint64_t requestId, uint64_t timeoutMs);
    bool notifyFetchOk(Session* session, const FetchOk& fetchOk);
    void onFetchStreamBegin(Session* source, uint64_t requestId, uint64_t streamId);
    void onFetchObjectHeader(Session* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header);
    void onFetchObjectStatus(Session* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header);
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
    TrackStat stats_;

private:
    using FetcherIt = std::vector<TrackFetcher>::iterator;
    bool removeSubscriberInternal(size_t index, const SubscriberRemoveEvent& event);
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

// ======================= Namespace lifecycle =======================

struct PublisherFilter
{
    // Configured conditions are combined with AND; an empty filter matches any live publisher.
    // Mutating entry points must reject empty filters before matching.
    Session* session = nullptr;
    std::optional<uint64_t> requestId;
    std::optional<std::string> pubNamespace;
    std::optional<uint64_t> seqTimestamp;

    static PublisherFilter bySession(Session* session);
    static PublisherFilter byRequest(Session* session, uint64_t requestId);

    bool empty() const;
    bool matches(const TrackPublisher& publisher) const;
};

struct NamespaceSubscriber
{
    bool discoveryOnly = false;
    bool forward = true;
    Session* session = nullptr;
    uint64_t requestId = 0;
    bool subscribeOkSent = false;
    bool subscribeErrorSent = false;
    uint64_t seqTimestamp = 0;
};

struct SubscriberFilter
{
    // Configured conditions are combined with AND; an empty filter matches any live subscriber.
    // Mutating entry points must reject empty filters before matching.
    Session* session = nullptr;
    std::optional<uint64_t> requestId;
    std::optional<uint64_t> seqTimestamp;

    static SubscriberFilter bySession(Session* session);
    static SubscriberFilter byRequest(Session* session, uint64_t requestId);

    bool empty() const;
    bool matches(const TrackSubscriber& subscriber) const;
    bool matches(const NamespaceSubscriber& subscriber) const;
};
