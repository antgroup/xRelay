// SPDX-License-Identifier: MIT
#pragma once

#include "relay/RelayTypes.h"
#include "relay/RequestManager.h"
#include "relay/biz/BizSession.h"
#include "spdlog/spdlog.h"
#include "transport/Connection.h"
#include "transport/Transport.h"
#include "util/Logger.h"
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

class Session;
struct SubscribeExtInfo;

class Track;  // Forward declaration.

class SessionSignalObserver {
public:
    SessionSignalObserver() {}
    virtual ~SessionSignalObserver() {}

    virtual void onClientSetup(Session* session) = 0;

    virtual RequestErrorCode onPublishNamespace(Session* session, const PublishNamespace& publishNamespace) = 0;
    virtual void onPublishNamespaceDone(Session* session, const TrackNamespace& trackNamespace, uint64_t requestId) = 0;
    virtual RequestErrorCode onSubscribeNamespace(Session* session, const SubscribeNamespace& subscribeNamespace) = 0;
    virtual void syncNamespace(Session* session, const SubscribeNamespace& subscribeNamespace) = 0;
    virtual void onUnsubscribeNamespace(Session* session, const TrackNamespace& trackNamespace, uint64_t requestId) = 0;

    virtual std::shared_ptr<Track> onPublish(Session* session, const moq::Publish& publish, uint64_t seqTimestamp) = 0;
    virtual void onPublishOk(Session* session, const moq::Publish& publish, const SubscribeExtInfo& info) = 0;
    virtual void onPublishDraining(Session* session, const FullTrackName& name, const PublishDone& done) = 0;
    virtual RequestErrorCode onPublishDone(Session* session, const FullTrackName& fullTrackName, const PublishDone& publishDone) = 0;

    virtual RequestErrorCode onSubscribe(Session* session, const moq::Subscribe& subscribe, const SubscribeExtInfo& info) = 0;
    virtual std::shared_ptr<Track>
    onSubscribeOk(Session* session, const moq::SubscribeOk& ok, const moq::Subscribe& subscribe, std::optional<uint64_t> replacedRequestId) = 0;
    virtual void onSubscribeError(Session* session, const FullTrackName& fullTrackName, RequestErrorCode error) = 0;
    virtual void onPublisherLocation(Session*, const FullTrackName&, uint64_t, AbsoluteLocation) = 0;
    virtual void onSubscribeUpdate(Session* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate) = 0;
    virtual RequestErrorCode onUnsubscribe(Session* session, const FullTrackName& fullTrackName, uint64_t requestId) = 0;
    virtual std::optional<moq::RequestOk> trackStatus(const FullTrackName& name) = 0;

    virtual void onFetch(Session* session, const moq::Fetch& fetch, moq::Filters filters) = 0;
    virtual void onTrackEmpty(const std::shared_ptr<Track>& track) = 0;
    virtual bool onFetchPriority(Session* session, const FullTrackName& name, uint64_t id, uint8_t priority) = 0;
    virtual void onFetchOk(Session* session, const moq::Fetch& fetch, const moq::FetchOk& fetchOk) = 0;
    virtual void onFetchError(Session* session, const FullTrackName& fullTrackName, const RequestError& error) = 0;
    virtual void onFetchCancel(Session* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel) = 0;

    virtual BidiErrorCode onBizOpen(Session* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<BizTrack>& track) = 0;
    virtual void onBizClose(Session* session, StreamId streamId, const FullTrackName& fullTrackName) = 0;

    virtual void onRequestGoAway(Session* session, const FullTrackName& name, uint64_t id, uint64_t timeoutMs) = 0;
    virtual void onSessionClosing(Session* session) = 0;
};
struct PubSubInfo
{
    FullTrackName fullTrackName;
    bool passive = true;
    bool discoveryOnly = false;
    moq::Filters filters;
    bool forward = true;
    GroupOrder groupOrder = GroupOrder::Default;
};
class Session : public ConnectionObserver, public std::enable_shared_from_this<Session> {
public:
    struct TrackSubscription
    {
        FullTrackName fullTrackName;
        // Only subscriptions established by our PUBLISH have a SUBSCRIBE_TRACKS origin.
        std::optional<uint64_t> subscribeTracksId;
        moq::Filters filters;
        std::optional<TrackAlias> downstreamAlias;
    };

    using RequestScheduler = std::function<bool(std::chrono::milliseconds, std::function<void()>)>;
    using RequestExecutor = std::function<bool(std::function<void()>)>;

    enum class SessionRole : uint8_t {
        Server = 0,     // The local endpoint accepts connections as a server.
        SdkClient = 1,  // The remote endpoint is a regular SDK client.
    };

    // Direction of the FETCH response on this connection.
    enum class FetchDirection { Receive, Send };
    struct FetchContext
    {
        FullTrackName fullTrackName;
        std::weak_ptr<Track> track;
        FetchDirection direction;
    };

    Session(uint64_t sessionId,
            moq::Version version,
            size_t maxSessionResources,
            SessionRole localRole = SessionRole::Server,
            RequestScheduler requestScheduler = {},
            RequestExecutor requestExecutor = {});
    ~Session() override;

    virtual void setSignalObserver(SessionSignalObserver* o);
    void attachConnection(Transport* service, uint64_t connId, ConnectionType type);
    void detachConnection();
    void closeConnection(const std::string& reason, uint16_t closeCode = 1000);

    bool hasConnection() const
    {
        return isAttached() && !transport_->isConnectionClosed(connId_);
    }

    void onMoqMessage(StreamId stream, const moq::Message& message) override;
    void onStreamOpenFailed(uint64_t, StreamId streamId, MCStreamType streamType) override;
    void onStreamClose(uint64_t, StreamId streamId, const StreamCloseStats& stats) override;
    void onStreamData(uint64_t, StreamId id, const uint8_t* data, size_t size, bool fin, bool before) override;
    void onProtocolViolation(uint64_t, StreamId, bool, const char* reason, uint16_t code) override;

    void sendSetup();
    void sendGoAway(const GoAway& goAway);
    bool sendRequestGoAway(uint64_t requestId, const GoAway& goAway);

    void onRequestError(const RequestError& error);
    virtual void sendRequestError(const RequestError& error);
    bool scheduleOnReactor(std::chrono::milliseconds delay, std::function<void(Session&)> callback);

    void onPublishNamespace(const PublishNamespace& publishNamespace);
    void onPublishNamespaceDone(const PublishNamespaceDone& publishNamespaceDone);
    void onSubscribeNamespace(const SubscribeNamespace& subscribeNamespace);
    void sendNamespace(uint64_t id, const TrackNamespace& suffix, bool done);
    void sendSubscribeNamespaceOk(SubscribeNamespaceOk subscribeNamespaceOk);
    void sendPublishNamespaceOk(PublishNamespaceOk publishNamespaceOk);

    void onPublish(const moq::Publish& publish, uint64_t seqTimestamp = 0);
    void sendPublishSkipped(uint64_t subscribeTracksId, const FullTrackName& name);
    uint64_t sendPublish(uint64_t subscribeTracksId, moq::Publish publish, uint64_t seqTimestamp);
    void onPublishOk(uint64_t requestId, const moq::PublishOk& ok);
    void onPublishDone(PublishDone publishDone);
    virtual void sendPublishDone(const FullTrackName& fullTrackName, PublishDone publishDone);
    std::optional<TrackAlias> bindDownstreamAlias(uint64_t requestId, uint64_t seqTimestamp);
    void unbindTrackAlias(TrackAlias alias, uint64_t requestId);

    void rejectSubscribe(uint64_t requestId, RequestErrorCode errorCode);
    bool sendSubscribe(moq::Subscribe subscribe, std::optional<uint64_t> replacedRequestId = std::nullopt);
    void onSubscribeOk(uint64_t requestId, const moq::SubscribeOk& subscribeOk);
    void sendSubscribeOk(uint64_t requestId, moq::SubscribeOk subscribeOk);
    void onSubscribeUpdate(const SubscribeUpdate& subscribeUpdate);
    void cancelPendingSubscribe(const FullTrackName& name);
    void onUnsubscribe(const UnSubscribe& unSubscribe);
    void sendUnSubscribe(const FullTrackName& fullTrackName, const UnSubscribe& unSubscribe);

    void onFetch(const moq::Fetch& fetch, moq::Filters filters);
    std::optional<uint64_t> sendFetch(moq::Fetch fetch, AbsoluteLocation startLocation, std::weak_ptr<Track> track);
    void onFetchOk(uint64_t requestId, const moq::FetchOk& fetchOk);
    bool sendFetchOk(uint64_t requestId, moq::FetchOk fetchOk);
    void onFetchCancel(const FetchCancel& fetchCancel);
    void cancelFetch(const FetchCancel& fetchCancel);
    void onTrackEmpty(const std::shared_ptr<Track>& track);

    bool sendRequestUpdate(const SubscribeUpdate& subscribeUpdate);

    void onSubgroupBegin(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupOptions& options, uint64_t publicationId) override;
    void onObjectBegin(MediaStreamContext stream,
                       const SubgroupHeader& subgroup,
                       const SubgroupObjectHeader& object,
                       const SharedPayload& payload,
                       bool complete,
                       bool fin) override;
    void onObjectStatus(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override;
    void onObjectPayload(MediaStreamContext stream,
                         const SubgroupHeader& subgroup,
                         const SubgroupObjectHeader& object,
                         const SharedPayload& payload,
                         bool complete,
                         bool fin) override;
    void onEndOfStream(MediaStreamContext stream, const SubgroupHeader& subgroup) override;
    void onObjectDatagram(const DatagramObjectHeader& header,
                          const uint8_t* data,
                          size_t size,
                          std::optional<uint64_t> publicationId,
                          bool before) override;
    // from relay
    int relaySubgroupBegin(const SubgroupHeader& header);
    int relayObjectBegin(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, const SharedPayload& payload, bool fin);
    int relayObjectStatus(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object);
    int relayObjectPayload(const SubgroupHeader& subgroup, const SharedPayload& payload, bool fin);
    int relayEndOfStream(const SubgroupHeader& subgroup);
    int relayDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size);

    bool bindFetchTrack(uint64_t requestId, const FullTrackName& name, std::weak_ptr<Track> track, FetchDirection direction);
    void clearFetchContext(uint64_t requestId, FetchDirection direction);
    void onFetchStreamBegin(MediaStreamContext stream, uint64_t request) override;
    void onFetchObjectHeader(MediaStreamContext stream, uint64_t request, const FetchObjectHeader& object) override;
    void onFetchObjectPayload(MediaStreamContext stream,
                              uint64_t request,
                              const FetchObjectHeader& object,
                              const uint8_t* data,
                              size_t size,
                              bool complete,
                              bool fin) override;
    void onFetchStreamEnd(MediaStreamContext stream, uint64_t request) override;
    void onFetchStreamInterrupted(StreamId stream, uint64_t request) override;
    void onFetchSendResult(uint64_t requestId, bool success) override;
    bool relayFetchStreamBegin(uint64_t requestId, GroupOrder order, std::optional<uint64_t> fillSubscription);
    int relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& objectHeader);
    int relayFetchObjectPayload(uint64_t requestId,
                                const FetchObjectHeader& objectHeader,
                                const uint8_t* payload,
                                size_t size,
                                bool objectComplete,
                                bool streamEof);
    bool relayFetchStreamEnd(uint64_t requestId);
    void abortFetchStream(uint64_t requestId, std::optional<RequestErrorCode> error = std::nullopt);

    BizSession& bizSession()
    {
        return bizSession_;
    }
    bool isBidiChannelEnabled() const
    {
        return bidiChannelVersion_ == BIDI_CHANNEL_VERSION;
    }

    const std::map<uint64_t, FetchContext>& fetchContexts() const
    {
        return fetches_;
    }
    const std::map<uint64_t, PubSubInfo>& pubTracks() const
    {
        return pubTracks_;
    }
    const std::map<uint64_t, TrackSubscription>& subTracks() const
    {
        return subTracks_;
    }
    const std::map<uint64_t, PubSubInfo>& pubNamespaces() const
    {
        return pubNamespaces_;
    }
    const std::map<uint64_t, PubSubInfo>& subNamespaces() const
    {
        return subNamespaces_;
    }

    const std::string& logPrefix() const
    {
        return logPrefix_;
    }
    const std::string& closeReasonCode() const
    {
        return closeReasonCode_;
    }
    uint64_t connId() const
    {
        return connectionAlive_ ? connId_ : 0;
    }
    bool isSetupOk() const
    {
        return status_ == SessionStatusSetupOk;
    }

    void clearPublication(uint64_t requestId);
    void clearSubscription(uint64_t requestId);
    void clearResources();

private:
    friend class BizSession;

    typedef enum SessionStatus {
        SessionStatusCreated,
        SessionStatusConnected,
        SessionStatusSetupOk,
        SessionStatusClosed,
    } SessionStatus;

    struct PublishAliasInstance
    {
        std::shared_ptr<Track> track;
        uint64_t requestId = 0;
        uint64_t publicationId = 0;
        uint64_t startedStreamCount = 0;
        uint64_t openStreamCount = 0;
        std::optional<PublishDone> publishDone;
        bool draining = false;

        bool hasStartedAllStreams() const
        {
            return publishDone && startedStreamCount >= publishDone->streamCount;
        }

        bool canFinish() const
        {
            return draining && openStreamCount == 0;
        }
    };

    struct ReceivedMedia
    {
        enum class State { Receiving, Ignored, Finished };

        std::optional<uint64_t> publicationId;
        uint64_t alias = 0;
        State state = State::Receiving;
    };

    using RejectRequest = std::function<void(moq::RequestErrorCode)>;

    // Media writes check the connection on submission. A separate WebSocket query waits for the owner thread.
    bool isAttached() const
    {
        return connectionAlive_ && transport_;
    }

    void updateLogPrefix();
    void handleRequest(StreamId stream, const moq::Message& message);
    void onSubscribe(StreamId stream, const moq::Subscribe& subscribe, moq::Filters filters, const RejectRequest& reject);
    void handlePublish(StreamId stream, const moq::Publish& publish, const RejectRequest& reject);
    void handleTrackStatus(StreamId stream, const moq::TrackRequest& request, const RejectRequest& reject);
    void
    handleNamespaceRequest(StreamId stream, moq::Type type, const moq::NamespaceRequest& request, moq::Filters filters, const RejectRequest& reject);
    void handleFollowup(StreamId stream, const moq::Message& message);
    void handleResponse(uint64_t id, const moq::Message& message, const RequestManager::RequestContext& pending);
    void handlePublisherState(uint64_t id, const std::optional<AbsoluteLocation>& largest, bool updateAccepted);
    bool readSubscriptionUpdate(const moq::Parameters& parameters, SubscribeUpdate& update, const RejectRequest& reject);
    bool readFill(const std::string& bytes, const moq::Filters& filters, moq::Fill& fill, const RejectRequest& reject);
    bool checkTokens(const moq::Parameters& parameters, const RejectRequest& reject);

    bool acceptInput(bool beforeSetup);
    void handleSetup(StreamId stream, const moq::Setup& setup);
    void handleGoAway(StreamId stream, const moq::GoAway& goAway);
    void handleRequestGoAway(uint64_t id, const moq::GoAway& goAway, std::optional<RequestManager::RequestContext> pending = std::nullopt);

    bool admitResource(std::optional<uint64_t> requestId = std::nullopt);
    bool acceptPeerRequest(uint64_t requestId);
    bool openRequest(uint64_t id, const moq::Message& message, std::chrono::milliseconds timeout);
    bool bindRequest(uint64_t id, StreamId stream, bool withProperties = true);
    bool sendMessage(StreamId stream, const moq::Message& message, bool fin);
    bool reply(uint64_t requestId, const moq::Message& message, bool fin = false);

    void handleRequestError(const RequestError& error, const RequestManager::RequestContext& pending);
    bool scheduleRequestTimeout(uint64_t requestId, std::chrono::milliseconds timeout);
    void onRequestTimeout(uint64_t requestId);
    void abortRequest(uint64_t id);
    void endRequest(StreamId stream, bool openFailed = false);

    void registerNamespaceSubscription(const SubscribeNamespace& subscribeNamespace);
    bool overlapsNamespace(const TrackNamespace& prefix, bool discovery, uint64_t id) const;
    bool hasSubscription(const FullTrackName& name) const;
    const PubSubInfo* findSubscribeTracks(uint64_t id, const FullTrackName& name) const;
    void bindTrackAlias(TrackAlias alias, uint64_t requestId, std::shared_ptr<Track> track);

    void handleRequestUpdate(uint64_t id, StreamId stream, const moq::Update& update);
    void updateSubscription(uint64_t id, const moq::Update& wire, TrackSubscription& state, const RejectRequest& reject);
    void updateNamespace(uint64_t id, const moq::Parameters& parameters, PubSubInfo& state, const RejectRequest& reject);
    void updateFetch(uint64_t id, const moq::Parameters& parameters, const FullTrackName& name, const RejectRequest& reject);

    ReceivedMedia* acceptMediaStream(MediaStreamContext context);
    PublishAliasInstance* findPublication(uint64_t alias, std::optional<uint64_t> publicationId);
    std::shared_ptr<Track> findTrackByAlias(TrackAlias alias, const ReceivedMedia* stream);
    void retireMediaStream(const ReceivedMedia& stream);
    void finishPublishIfReady(uint64_t alias, uint64_t publicationId);

    const FetchContext* findFetchContext(uint64_t requestId, FetchDirection direction) const;
    std::shared_ptr<Track> findTrackByFetchRequestId(uint64_t requestId, FetchDirection direction);
    ReceivedMedia* acceptFetchStream(MediaStreamContext context);

    // Session information
    int sessionId_ = 0;
    moq::Codec codec_;
    SessionRole localRole_ = SessionRole::Server;      // Local role: Server (accepts connections).
    SessionRole remoteRole_ = SessionRole::SdkClient;  // Remote role: SdkClient.
    std::string logPrefix_;

    // Connection information
    Transport* transport_ = nullptr;
    uint64_t connId_ = 0;
    ConnectionType connectionType_ = ConnectionType::Quic;
    bool connectionAlive_ = false;
    SessionStatus status_ = SessionStatusCreated;
    bool goingAway_ = false;  // Local GOAWAY has been sent.
    bool peerGoingAway_ = false;

    StreamId sendControlStreamId_ = 0;
    StreamId recvControlStreamId_ = 0;
    moq::AuthTokenCache authTokens_;
    uint64_t bidiChannelVersion_ = 0;

    // Pending requests
    const size_t maxSessionResources_;
    RequestManager requests_;

    // Callbacks
    SessionSignalObserver* signalObserver_ = nullptr;
    RequestScheduler requestScheduler_;
    RequestExecutor requestExecutor_;

    // Resource records
    std::map<uint64_t, PubSubInfo> pubNamespaces_;     // requestId -> ftn: namespaces published by this session
    std::map<uint64_t, PubSubInfo> subNamespaces_;     // requestId -> ftn: namespaces subscribed to by this session
    std::map<uint64_t, PubSubInfo> pubTracks_;         // requestId -> ftn: tracks published by this session
    std::map<uint64_t, TrackSubscription> subTracks_;  // requestId -> ftn: tracks subscribed to by this session
    std::map<uint64_t, FetchContext> fetches_;

    uint64_t nextTrackAlias_ = 0;
    uint64_t nextInboundPublication_ = 0;
    std::map<uint64_t, PublishAliasInstance> pubByAlias_;  // trackAlias -> inbound publication
    std::map<StreamId, ReceivedMedia> mediaStreams_;

    // Caches
    std::unique_ptr<uint8_t[]> sendBuffer_ = nullptr;
    size_t sendBufferSize_ = 1024 * 4;

    BizSession bizSession_;
    std::string closeReasonCode_ = "transport_closed";
};
