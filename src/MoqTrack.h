// SPDX-License-Identifier: MIT
#pragma once

#include <atomic>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "MConnection.h"
#include "MoqCallback.h"
#include "MoqLogger.h"
#include "MoqMessageDef.h"
#include "MoqUtil.h"

class MoqSession;
struct SubscriberFilter;

using TrackId = std::string;
using NamespacePath = std::vector<std::string>;

// ======================= Track =======================

struct TrackStat
{
    TrackStat()
    {
        lastStatTimestamp = MoqUtil::currentTimeMillis();
    }
    std::atomic<uint64_t> pubGroupCnt = 0;
    std::atomic<uint64_t> pubPayloadSizeSum = 0;
    std::atomic<int64_t> lastStatTimestamp = 0;
    void reset()
    {
        pubPayloadSizeSum = 0;
        lastStatTimestamp = MoqUtil::currentTimeMillis();
    }
};

struct TrackPublisher
{
    MoqSession* session = nullptr;
    uint64_t requestId = 0;
    bool haveSendPublishDone = false;
    uint64_t timestamp = 0;  // Timestamp of this publication, used for local publication lifecycle statistics.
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
        haveSendPublishDone = false;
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
    bool isNamespaceSubscribe = false;
    uint64_t seqTimestamp = 0;
};

struct TrackSubscriber
{
    MoqSession* session = nullptr;
    uint64_t requestId = 0;
    moq::Filters filters;
    GroupOrder order = GroupOrder::Default;
    moq::DeliveryTimeouts timeouts;
    std::optional<moq::Fill> initialFill;
    moq::LocationFilter filter;
    std::optional<AbsoluteLocation> after;
    void resolveFilter(const std::optional<AbsoluteLocation>& largest);
    bool matchesLocation(AbsoluteLocation location) const;
    bool waitingForPublisher = false;
    std::optional<uint64_t> newGroup;
    std::set<std::pair<uint64_t, uint64_t>> delivering;
    bool haveSentSubOk = false;
    bool haveSentSubError = false;      // Whether a subscription error has already been sent.
    bool isNamespaceSubscribe = false;  // Whether this subscription was created by Namespace fanout.
    uint64_t seqTimestamp = 0;
    uint8_t priority = 128;
    bool forward = true;
    std::shared_ptr<std::atomic<uint64_t>> payloadSizeSum = std::make_shared<std::atomic<uint64_t>>(0);
    std::string sessionLogPrefix;  // cached copy of session->logPreffix_, safe for Worker thread reads
};

enum class TrackFetcherState {
    WaitingPublisher,
    WaitingFetchOk,
    Accepted,
};

struct TrackFetcher
{
    MoqSession* publisherSession = nullptr;
    std::optional<uint64_t> publisherRequestId;
    MoqSession* fetcherSession = nullptr;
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
    bool downstreamSendComplete = false;
};

struct FetcherFilter
{
    // Configured conditions are combined with AND; session matches either Fetch endpoint.
    // Mutating entry points must reject empty filters before matching.
    MoqSession* session = nullptr;
    MoqSession* fetcherSession = nullptr;
    std::optional<uint64_t> fetcherRequestId;
    MoqSession* publisherSession = nullptr;
    std::optional<uint64_t> publisherRequestId;
    std::optional<TrackFetcherState> state;

    static FetcherFilter bySession(MoqSession* value)
    {
        FetcherFilter filter;
        filter.session = value;
        return filter;
    }

    static FetcherFilter byFetcherRequest(MoqSession* session, uint64_t requestId)
    {
        FetcherFilter filter;
        filter.fetcherSession = session;
        filter.fetcherRequestId = requestId;
        return filter;
    }

    static FetcherFilter byPublisherRequest(MoqSession* session, uint64_t requestId)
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
    static FetcherRemoveEvent sessionClosed(MoqSession* session);
    static FetcherRemoveEvent requestError(RequestErrorCode code, std::string reason);
    static FetcherRemoveEvent completed();

    FetcherRemoveReason reason = FetcherRemoveReason::Cancelled;
    MoqSession* session = nullptr;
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
    TrackNamespace trackNamespace_;
    std::string trackId_;
    TrackAlias alias_;
    TrackPublisher publisher_;                  // Publisher session information associated with this track.
    std::vector<TrackSubscriber> subscribers_;  // non-owning
    TrackStat stat_;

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

    bool empty() const
    {
        return !publisher_.session && subscribers_.empty() && fetchers_.empty();
    }

    void notifySubscribeOk(TrackSubscriber& subscriber);
    // Notify all subscribers that a new publisher has arrived.
    void onUpdatePublisher();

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
    void receiveFetchStreamBegin(MoqSession* source, uint64_t requestId, uint64_t streamId);
    void receiveFetchObjectHeader(MoqSession* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header);
    void receiveFetchObjectStatus(MoqSession* source, uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header);
    void receiveFetchObjectPayload(MoqSession* source,
                                   uint64_t requestId,
                                   uint64_t streamId,
                                   const FetchObjectHeader& objectHeader,
                                   const uint8_t* payload,
                                   size_t size,
                                   bool objectComplete,
                                   bool streamEof);
    void receiveFetchStreamEnd(MoqSession* source, uint64_t requestId, uint64_t streamId);
    void onFetchSendResult(MoqSession* session, uint64_t requestId, bool success);

    virtual void onConnectionError() override {}

    bool addSubscriber(MoqSession* s, const Subscribe& subscribe, const SubscribeExtInfo& subscribeExtInfo);
    bool updateSubscriber(MoqSession* session, uint64_t requestId, const SubscribeUpdate& subscribeUpdate);
    std::optional<bool> subscriberForward() const;
    void notifyPublisherForward();
    bool addFetcher(MoqSession* session, const Fetch& fetch);
    bool updateFetchPriority(MoqSession* session, uint64_t id, uint8_t priority);
    void migrateFetch(MoqSession* session, uint64_t requestId, uint64_t timeoutMs);
    void setFetchPublisher(MoqSession* session);
    bool notifyFetchOk(MoqSession* session, const FetchOk& fetchOk);
    size_t removeFetchers(const FetcherFilter& filter, const FetcherRemoveEvent& event);
    void notifyPublishDone(const PublisherRemoveEvent& event);
    size_t removeSubscribers(const SubscriberFilter& filter, const SubscriberRemoveEvent& event);
    void rejectPendingSubscribers(const FullTrackName& fullTrackName, RequestErrorCode error);
    void clearSubscribers();
    bool setPublisher(const Publish& publish, MoqSession* pub, const PublisherExtInfo& publisherExtInfo);
    void removePublisher(const PublisherRemoveEvent& event);

private:
    bool shouldForwardToSubscriber(const TrackSubscriber& subscriber,
                                   AbsoluteLocation location,
                                   const moq::Properties& properties,
                                   std::optional<uint64_t> subgroup,
                                   std::optional<uint64_t> priority) const;

    // Direct FETCH and Fill share a lifetime. Only Fill refers to a live subscription.
    std::vector<TrackFetcher> fetchers_;
    using FetcherIt = std::vector<TrackFetcher>::iterator;
    FetcherIt findFetcher(const FetcherFilter& filter);
    FetcherIt findFetchStream(MoqSession* source, uint64_t requestId, uint64_t streamId);
    void failFetchRelay(FetcherIt fetcher, const char* reason);
    void finishFetchIfReady(FetcherIt fetcher);
    void cancelFills(MoqSession* session, uint64_t subscriptionId);
    void startFill(const TrackSubscriber& subscriber, uint64_t requestId, const moq::Fill& fill);
    void expireFetch(MoqSession* session, uint64_t requestId);
    bool beginFetcherStream(TrackFetcher& fetcher);
    void reportFetchFailure(TrackFetcher& fetcher, RequestErrorCode code, const std::string& reason);
    void removeFetcherInternal(FetcherIt fetcher, const FetcherRemoveEvent& event);
    bool removeSubscriberInternal(size_t index, const SubscriberRemoveEvent& event);
};

// ======================= Namespace lifecycle =======================

struct PublisherFilter
{
    // Configured conditions are combined with AND; an empty filter matches any live publisher.
    // Mutating entry points must reject empty filters before matching.
    MoqSession* session = nullptr;
    std::optional<uint64_t> requestId;
    std::optional<std::string> pubNamespace;
    std::optional<uint64_t> seqTimestamp;

    static PublisherFilter bySession(MoqSession* session);
    static PublisherFilter byRequest(MoqSession* session, uint64_t requestId);

    bool empty() const;
    bool matches(const TrackPublisher& publisher) const;
};

struct NamespaceSubscriber
{
    bool discoveryOnly = false;
    bool forward = true;
    MoqSession* session = nullptr;
    uint64_t requestId = 0;
    bool haveSentSubOk = false;
    bool haveSentSubError = false;
    uint64_t seqTimestamp = 0;
};

struct SubscriberFilter
{
    // Configured conditions are combined with AND; an empty filter matches any live subscriber.
    // Mutating entry points must reject empty filters before matching.
    MoqSession* session = nullptr;
    std::optional<uint64_t> requestId;
    std::optional<uint64_t> seqTimestamp;

    static SubscriberFilter bySession(MoqSession* session);
    static SubscriberFilter byRequest(MoqSession* session, uint64_t requestId);

    bool empty() const;
    bool matches(const TrackSubscriber& subscriber) const;
    bool matches(const NamespaceSubscriber& subscriber) const;
};
