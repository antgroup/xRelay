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
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

class Session;
struct TrackStat;

class Track;  // Forward declaration.

class SessionSignalObserver {
public:
    SessionSignalObserver() {}
    virtual ~SessionSignalObserver() {}

    virtual void onClientSetup(Session* session) = 0;

    virtual RequestErrorCode onPublishNamespace(Session* session, const PublishNamespace& publishNamespace) = 0;
    virtual void onPublishNamespaceDone(Session* session, const TrackNamespace& trackNamespace, uint64_t requestId) = 0;
    virtual RequestErrorCode onSubscribeNamespace(Session* session, const SubscribeNamespace& subscribeNamespace) = 0;
    virtual void sendExistingTracks(Session* session, const SubscribeNamespace& subscribeNamespace) = 0;
    virtual RequestErrorCode
    onUnSubscribeNamespace(Session* session, const TrackNamespace& trackNamespace, std::optional<uint64_t> requestId = std::nullopt) = 0;

    virtual std::shared_ptr<Track> onPublish(Session* session, const Publish& publish) = 0;
    virtual void onPublishOk(Session* session, const Publish& publish, const PublishOk& publishOk) = 0;
    virtual void onPublishDraining(Session* session, const FullTrackName& name, const PublishDone& done) = 0;
    virtual RequestErrorCode onPublishDone(Session* session, const FullTrackName& fullTrackName, const PublishDone& publishDone) = 0;

    virtual RequestErrorCode onSubscribe(Session* session, const Subscribe& subscribe) = 0;
    virtual std::shared_ptr<Track>
    onSubscribeOk(Session* session, const SubscribeOk& ok, const Subscribe& subscribe, std::optional<uint64_t> replaces) = 0;
    virtual void onSubscribeError(Session* session, const FullTrackName& fullTrackName, RequestErrorCode error) = 0;
    virtual void onPublisherLocation(Session*, const FullTrackName&, uint64_t, AbsoluteLocation) = 0;
    virtual void onSubscribeUpdate(Session* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate) = 0;
    virtual RequestErrorCode onUnSubscribe(Session* session, const FullTrackName& fullTrackName, uint64_t requestId) = 0;
    virtual std::optional<moq::RequestOk> trackStatus(const FullTrackName& name) = 0;

    virtual void onFetch(Session* session, const Fetch& fetch) = 0;
    virtual void onFetchTrackEmpty(const std::shared_ptr<Track>& track) = 0;
    virtual bool onFetchPriority(Session* session, const FullTrackName& name, uint64_t id, uint8_t priority) = 0;
    virtual void onFetchOk(Session* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk) = 0;
    virtual void onFetchError(Session* session, const FullTrackName& fullTrackName, const RequestError& error) = 0;
    virtual void onFetchCancel(Session* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel) = 0;

    virtual BidiErrorCode onBizOpen(Session* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<BizTrack>& track) = 0;
    virtual void onBizClose(Session* session, StreamId streamId, const FullTrackName& fullTrackName) = 0;

    virtual void onRequestGoAway(Session* session, const FullTrackName& name, uint64_t id, uint64_t timeoutMs) = 0;
    virtual void clearTrack(Session* session) = 0;
};
struct PubSubInfo
{
    FullTrackName fullTrackName;
    bool passive = true;
    bool discoveryOnly = false;
    moq::Filters filters;
    bool forward = true;
    bool waitingForPublisher = false;
    GroupOrder groupOrder = GroupOrder::Default;
};
class Session : public ConnectionObserver, public std::enable_shared_from_this<Session> {
public:
    typedef enum SessionStatus {
        SessionStatusCreated,
        SessionStatusConnected,
        SessionStatusSetupOk,
        SessionStatusClosed,
    } SessionStatus;
    struct TrackChannel
    {
        uint64_t generation = 0;
        uint64_t requestId = 0;  // subscribe requestId for lifecycle cleanup
        TrackAlias mockAlias;
        std::string trackName;  // track name for diagnostics
        std::string tiid;       // FIXME: The Relay layer could use this as the key for its core forwarding data structure.
    };
    struct PublishAliasInstance
    {
        std::shared_ptr<Track> track;
        std::string tiid;
        uint64_t requestId = 0;
        uint64_t publication = 0;
        uint64_t startedStreams = 0;
        std::set<StreamId> openStreams;
        std::optional<PublishDone> done;
        bool notified = false;
    };
    using RequestKey = RequestManager::RequestKey;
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
    // Forwarding information
    struct ReceivedMedia
    {
        std::optional<uint64_t> publication;
        uint64_t alias = 0;
        StreamId id;
        bool ignored = false;
        bool finished = false;
    };

    Session(uint64_t sessionId,
            size_t maxSessionResources,
            SessionRole localRole = SessionRole::Server,
            RequestScheduler requestScheduler = {},
            RequestExecutor requestExecutor = {});
    ~Session() override;

    virtual void setSignalObserver(SessionSignalObserver* o);
    void attachConnection(Transport* service, uint64_t connId, ConnectionType type);
    void detachConnection();
    void closeConnection(const std::string& reason, uint16_t closeCode = 1000);
    std::weak_ptr<Session> getWeakPtr()
    {
        return weak_from_this();
    }

    bool hasConnection() const
    {
        return connectionAlive_ && transport_ && !transport_->isConnectionClosed(connId_);
    }

    void onMoqMessage(StreamId stream, const moq::Message& message) override;
    void onStreamOpenFailed(uint64_t, StreamId streamId, MCStreamType streamType) override;
    void onStreamClose(uint64_t, StreamId streamId, const StreamCloseStats& stats) override;
    void onStreamData(uint64_t, StreamId id, const uint8_t* data, size_t size, bool fin, bool before) override;
    void onProtocolViolation(uint64_t, StreamId, bool, const char* reason, uint16_t code) override;
    bool acceptInput(StreamId id, bool beforeSetup);

    void sendSetup();
    void sendGoAway(const GoAway& goAway);
    bool sendRequestGoAway(uint64_t requestId, const GoAway& goAway);

    RequestKey makeTrackRequestKey(const FullTrackName& fullTrackName);
    RequestKey makeUserTrackRequestKey(const FullTrackName& fullTrackName);
    bool hasManagedRequest(const RequestKey& key) const
    {
        return requests_.contains(key);
    }
    void onRequestError(const RequestError& error);
    virtual void sendRequestError(const RequestError& error);
    bool scheduleOnReactor(std::chrono::milliseconds delay, std::function<void(Session&)> callback);

    void onPublishNamespace(const PublishNamespace& publishNamespace);
    void onPublishNamespaceDone(const PublishNamespaceDone& publishNamespaceDone);
    void onSubscribeNamespace(const SubscribeNamespace& subscribeNamespace);
    void sendNamespace(uint64_t id, const TrackNamespace& suffix, bool done);
    void sendSubscribeNamespaceOk(SubscribeNamespaceOk subscribeNamespaceOk);
    void sendPublishNamespaceOk(PublishNamespaceOk publishNamespaceOk);

    void onPublish(const Publish& publish);
    void sendPublishSkipped(const FullTrackName& name);
    uint64_t sendPublish(Publish publish);
    void onPublishOk(const PublishOk& publishOk);
    void onPublishDone(PublishDone publishDone);
    virtual void sendPublishDone(const FullTrackName& fullTrackName, const TrackAlias& alias, PublishDone publishDone);
    TrackAlias downstreamAlias(const FullTrackName& name, uint64_t generation);
    bool bindAliasChannel(const FullTrackName& fullTrackName,
                          const TrackAlias& sourceAlias,
                          const TrackAlias& mockAlias,
                          uint64_t requestId,
                          uint64_t generation);
    bool ownsInboundAlias(uint64_t alias, uint64_t publication) const;
    void unbindTrackAlias(TrackAlias alias, uint64_t requestId);

    void onSubscribe(const Subscribe& subscribe);
    void rejectSubscribe(uint64_t requestId, RequestErrorCode errorCode);
    bool sendSubscribe(Subscribe subscribe, std::optional<uint64_t> replaces = std::nullopt);
    void onSubscribeOk(const SubscribeOk& subscribeOk);
    void sendSubscribeOk(SubscribeOk subscribeOk);
    void onSubscribeUpdate(const SubscribeUpdate& subscribeUpdate);
    void cancelPendingSubscribe(const FullTrackName& name);
    void onUnSubscribe(const UnSubscribe& unSubscribe);
    void sendUnSubscribe(const FullTrackName& fullTrackName, const UnSubscribe& unSubscribe);

    void onFetch(const Fetch& fetch);
    std::optional<uint64_t> sendFetch(Fetch fetch, std::weak_ptr<Track> track);
    void onFetchOk(const FetchOk& fetchOk);
    bool sendFetchOk(const FetchOk& fetchOk);
    void onFetchCancel(const FetchCancel& fetchCancel);
    void sendFetchCancel(const FetchCancel& fetchCancel);

    bool sendRequestUpdate(SubscribeUpdate subscribeUpdate);

    void onSubgroupBegin(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupOptions& options, uint64_t publication) override;
    void onObjectHeader(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override;
    void onObjectStatus(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override;
    void onObjectPayload(MediaStreamContext stream,
                         const SubgroupHeader& subgroup,
                         const SubgroupObjectHeader& object,
                         const uint8_t* data,
                         size_t size,
                         bool complete,
                         bool fin) override;
    void onEndOfStream(MediaStreamContext stream, const SubgroupHeader& subgroup) override;
    void
    onObjectDatagram(const DatagramObjectHeader& header, const uint8_t* data, size_t size, std::optional<uint64_t> publication, bool before) override;
    // from relay
    int relaySubgroupBegin(const std::string& fullTrackName, const SubgroupHeader& header, const SubgroupOptions& options);

    int relayObjectHeader(const std::string& fullTrackName, const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader);
    int relayObjectStatus(const std::string& fullTrackName, const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader);
    int relayObjectPayload(const std::string& fullTrackName,
                           const SubgroupHeader& subGroupHeader,
                           const SubgroupObjectHeader& objectHeader,
                           const uint8_t* payload,
                           size_t size,
                           bool objectComplete,
                           bool streamEof);
    int relayEndOfStream(const std::string& fullTrackName, const SubgroupHeader& subGroupHeader);
    int relayDatagram(const std::string& fullTrackName, const DatagramObjectHeader& header, const uint8_t* payload, size_t size);

    bool bindFetchTrack(uint64_t requestId, const FullTrackName& name, std::weak_ptr<Track> track, FetchDirection direction);
    void clearFetchContext(uint64_t requestId, FetchDirection direction);
    void onFetchStreamBegin(MediaStreamContext stream, uint64_t request) override;
    void onFetchObjectHeader(MediaStreamContext stream, uint64_t request, const FetchObjectHeader& object) override;
    void onFetchObjectStatus(MediaStreamContext stream, uint64_t request, const FetchObjectHeader& object) override;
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
    bool relayFetchStreamBegin(uint64_t requestId);
    int relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& objectHeader);
    int relayFetchObjectStatus(uint64_t requestId, const FetchObjectHeader& objectHeader);
    int relayFetchObjectPayload(uint64_t requestId,
                                const FetchObjectHeader& objectHeader,
                                const uint8_t* payload,
                                size_t size,
                                bool objectComplete,
                                bool streamEof);
    bool relayFetchStreamEnd(uint64_t requestId);
    void abortFetchStream(uint64_t requestId, ResetStreamErrorCode reason);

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
    const std::string& closeReasonCode() const
    {
        return closeReasonCode_;
    }
    std::map<uint64_t, PubSubInfo>& getPubTrack()
    {
        return pubNodeMap_;
    }
    std::map<uint64_t, PubSubInfo>& getSubTrack()
    {
        return subNodeMap_;
    }
    std::map<uint64_t, PubSubInfo>& getPubNamespace()
    {
        return pubNamespaceMap_;
    }
    std::map<uint64_t, PubSubInfo>& getSubNamespace()
    {
        return subNamespaceMap_;
    }
    uint64_t getConnId() const
    {
        return connectionAlive_ ? connId_ : 0;
    }
    bool isConnectOk()
    {
        return status_ == SessionStatusSetupOk || status_ == SessionStatusConnected;
    }
    bool isSetupOk()
    {
        return status_ == SessionStatusSetupOk;
    }
    // Client-mode methods
    void updateLogPrefix()
    {
        auto roleStr = [](SessionRole role) -> std::string {
            switch (role) {
                case SessionRole::Server:
                    return "S";
                case SessionRole::SdkClient:
                    return "C";
                default:
                    return "?";
            }
        };
        logPreffix_ = "[S" + std::to_string(sessionId_) + "_" + roleStr(localRole_) + ":" + roleStr(remoteRole_) + "]";
    }

    void clearSubContext(const std::string& fullTrackName, uint64_t requestId);
    void clearTrack();

private:
    using RejectRequest = std::function<void(moq::RequestErrorCode)>;
    struct TrackOptions;

    void handleNativeRequest(StreamId stream, const moq::Message& message);
    void handleTrackRequest(StreamId stream,
                            moq::Type type,
                            const moq::TrackRequest& request,
                            const moq::Publish* publish,
                            TrackOptions& options,
                            const RejectRequest& reject);
    void handleNamespaceRequest(StreamId stream,
                                moq::Type type,
                                const moq::NamespaceRequest& request,
                                const TrackOptions& options,
                                const RejectRequest& reject);
    void handleNativeFollowup(StreamId stream, const moq::Message& message);
    void handleNativeResponse(uint64_t id, const moq::Message& message);
    void handlePublisherState(uint64_t id, const moq::Parameters& parameters, bool updateAccepted);
    bool readTrackOptions(moq::Type type, const moq::Parameters& parameters, TrackOptions& options, const RejectRequest& reject);
    bool checkTokens(const moq::Parameters& parameters, const RejectRequest& reject);

    void handleSetup(StreamId stream, const moq::Setup& setup);
    void handleGoAway(StreamId stream, const moq::GoAway& goAway);
    void handleRequestGoAway(uint64_t id, const moq::GoAway& goAway);

    RequestKey makeFetchRequestKey(uint64_t requestId) const;
    bool admitResource(std::optional<uint64_t> requestId = std::nullopt);
    bool acceptPeerRequest(uint64_t requestId);
    bool openNativeRequest(uint64_t id, const moq::Message& message);
    bool bindRequest(uint64_t id, StreamId stream, bool withProperties = true);
    bool sendNative(StreamId stream, const moq::Message& message, bool fin);
    bool replyNative(uint64_t requestId, const moq::Message& message, bool fin = false);

    bool scheduleRequestTimeout(uint64_t requestId, std::chrono::milliseconds timeout);
    void onRequestTimeout(uint64_t requestId);
    std::optional<RequestManager::Entry> cancelPendingRequest(uint64_t id);
    void abortNativeRequest(uint64_t id);
    void closeNativeRequest(StreamId stream);

    void registerNamespaceSubscription(const SubscribeNamespace& subscribeNamespace);
    bool overlapsNamespace(const TrackNamespace& prefix, bool discovery, uint64_t id) const;
    void bindTrackAlias(TrackAlias alias, uint64_t requestId, const std::string& tiid, std::shared_ptr<Track> track);

    void handleRequestUpdate(uint64_t id, StreamId stream, const moq::Update& update);
    void updateSubscription(uint64_t id, const moq::Update& wire, PubSubInfo& state, const RejectRequest& reject);
    void updateNamespace(uint64_t id, const moq::Parameters& parameters, PubSubInfo& state, const RejectRequest& reject);
    void updateFetch(uint64_t id, const moq::Parameters& parameters, const FullTrackName& name, const RejectRequest& reject);

    ReceivedMedia* acceptMediaStream(MediaStreamContext context);
    PublishAliasInstance* findPublication(uint64_t alias, std::optional<uint64_t> publication);
    std::shared_ptr<Track> findTrackByAlias(TrackAlias alias, const ReceivedMedia* stream);
    void retireMediaStream(const ReceivedMedia& stream);
    void advancePublication(uint64_t alias, bool expire = false);
    std::optional<SubgroupHeader> downstreamSubgroup(const std::string& name, SubgroupHeader subgroup);

    const FetchContext* findFetchContext(uint64_t requestId, FetchDirection direction) const;
    std::shared_ptr<Track> findTrackByFetchRequestId(uint64_t requestId, FetchDirection direction);
    ReceivedMedia* acceptFetchStream(MediaStreamContext context);

public:
    // Session information
    int sessionId_ = 0;
    SessionRole localRole_ = SessionRole::Server;      // Local role: Server (accepts connections).
    SessionRole remoteRole_ = SessionRole::SdkClient;  // Remote role: SdkClient.
    std::string logPreffix_;
    std::string peerLogPrefix_;  // Peer log session identifier carried in SETUP.

    // Connection information
    Transport* transport_ = nullptr;
    uint64_t connId_ = 0;
    ConnectionType connectionType_ = ConnectionType::Quic;
    bool connectionAlive_ = false;
    SessionStatus status_ = SessionStatusCreated;
    bool goingAway_ = false;  // Local GOAWAY has been sent.
    bool peerGoingAway_ = false;

    StreamId sendControlId_ = 0;
    StreamId receiveControlId_ = 0;
    moq::AuthTokenCache authTokens_;
    uint64_t bidiChannelVersion_ = 0;

    // Pending requests
    const size_t maxSessionResources_;
    RequestManager requests_;

    // Callbacks
    SessionSignalObserver* sObs_ = nullptr;
    RequestScheduler requestScheduler_;
    RequestExecutor requestExecutor_;

    // Resource records
    std::map<uint64_t, PubSubInfo> pubNamespaceMap_;  // requestId -> ftn: namespaces published by this session
    std::map<uint64_t, PubSubInfo> subNamespaceMap_;  // requestId -> ftn: namespaces subscribed to by this session
    std::map<uint64_t, PubSubInfo> pubNodeMap_;       // requestId -> ftn: tracks published by this session
    std::map<uint64_t, PubSubInfo> subNodeMap_;       // requestId -> ftn: tracks subscribed to by this session
    std::map<uint64_t, FetchContext> fetches_;

    std::map<std::string, TrackChannel> channelMap_;  // fullTrackName -> TrackChannel (stores the subscriber's mock alias)
    uint64_t nextTrackAlias_ = 0;
    uint64_t nextInboundPublication_ = 0;
    std::map<uint64_t, PublishAliasInstance> trackMap_;  // trackAlias -> Track
    std::map<StreamId, ReceivedMedia> recvStreams_;

    // Caches
    std::unique_ptr<uint8_t[]> sendBuffer_ = nullptr;
    size_t sendBufferSize_ = 1024 * 4;

private:
    friend class BizSession;
    BizSession bizSession_;
    std::string closeReasonCode_ = "transport_closed";
};
