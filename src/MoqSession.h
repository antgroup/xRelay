// SPDX-License-Identifier: MIT
#pragma once

#include "MConnection.h"
#include "MoqLogger.h"
#include "MoqMessage.h"
#include "QService.h"
#include "RelayConfig.h"
#include "RequestRegistry.h"
#include "biz/MoqBizSession.h"
#include "spdlog/spdlog.h"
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

class MoqSession;
struct TrackStat;

class Track;  // Forward declaration.

class MoqSessionSignalObserver {
public:
    MoqSessionSignalObserver() {}
    virtual ~MoqSessionSignalObserver() {}

    virtual void onClientSetup(MoqSession* session) = 0;

    virtual RequestErrorCode onPublishNamespace(MoqSession* session, const PublishNamespace& publishNamespace) = 0;
    virtual void onPublishNamespaceDone(MoqSession* session, const TrackNamespace& trackNamespace, uint64_t requestId) = 0;

    virtual std::shared_ptr<Track> onPublish(MoqSession* session, const Publish& publish) = 0;
    virtual void onPublishOk(MoqSession* session, const Publish& publish, const PublishOk& publishOk) = 0;
    virtual void onPublishDraining(MoqSession* session, const FullTrackName& name, const PublishDone& done) = 0;
    virtual RequestErrorCode onPublishDone(MoqSession* session, const FullTrackName& fullTrackName, const PublishDone& publishDone) = 0;

    virtual RequestErrorCode onSubscribe(MoqSession* session, const Subscribe& subscribe) = 0;
    virtual std::shared_ptr<Track> onSubscribeOk(MoqSession* session, const SubscribeOk& ok, const Subscribe& subscribe) = 0;
    virtual void onSubscribeError(MoqSession* session, const FullTrackName& fullTrackName, RequestErrorCode error) = 0;
    virtual void onSubscribeUpdate(MoqSession* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate) = 0;
    virtual RequestErrorCode onUnSubscribe(MoqSession* session, const FullTrackName& fullTrackName, uint64_t requestId) = 0;

    virtual RequestErrorCode onSubscribeNamespace(MoqSession* session, const SubscribeNamespace& subscribeNamespace) = 0;
    virtual void publishExistingTracksToSubscriber(const TrackNamespace& prefix, MoqSession* session) = 0;
    virtual void onSubscribeNamespaceOk(MoqSession* session, const SubscribeNamespace& subscribeNamespace) = 0;
    virtual void onSubscribeNamespaceError(MoqSession* session, const RequestError& error, const TrackNamespace& trackNamespace) = 0;
    virtual RequestErrorCode onUnSubscribeNamespace(MoqSession* session, const TrackNamespace& trackNamespace) = 0;

    virtual void onFetch(MoqSession* session, const Fetch& fetch) = 0;
    virtual void onFetchOk(MoqSession* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk) = 0;
    virtual void onFetchError(MoqSession* session, const FullTrackName& fullTrackName, const RequestError& error) = 0;
    virtual void onFetchCancel(MoqSession* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel) = 0;

    virtual BidiErrorCode
    onBizOpen(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<MoqBizTrack>& track) = 0;
    virtual void onBizClose(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName) = 0;
    virtual void clearTrack(MoqSession* session) = 0;
};
struct PubSubInfo
{
    FullTrackName fullTrackName;
    bool passive = true;
    LocationType locType{LocationType::NextGroupStart};
    std::optional<AbsoluteLocation> largestLocation;
};
class MoqSession : public QConnectionObserver, public std::enable_shared_from_this<MoqSession> {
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
    struct SubscribeContext
    {
        Subscribe subscribe;
    };
    struct SubscribeNamespaceContext
    {
        SubscribeNamespace subscribeNamespace;
    };
    struct PublishContext
    {
        Publish publish;
        TrackAlias sourceAlias;
        uint64_t generation;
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
    struct ReceivedMedia
    {
        std::optional<uint64_t> publication;
        uint64_t alias = 0;
        StreamId id;
        bool ignored = false;
        bool finished = false;
    };
    struct FetchRequestContext
    {
        Fetch fetch;
    };
    using RequestContext = std::variant<SubscribeContext, SubscribeNamespaceContext, PublishContext, FetchRequestContext>;
    using RequestKey = std::string;
    using Requests = RequestRegistry<uint64_t, RequestKey, RequestContext>;
    using RequestScheduler = std::function<bool(std::chrono::milliseconds, std::function<void()>)>;
    using RequestExecutor = std::function<bool(std::function<void()>)>;

    enum class SessionRole : uint8_t {
        Server = 0,     // The local endpoint accepts connections as a server.
        SdkClient = 1,  // The remote endpoint is a regular SDK client.
    };

    MoqSession(uint64_t sessionId,
               const RelayConfig& c,
               SessionRole localRole = SessionRole::Server,
               RequestScheduler requestScheduler = {},
               RequestExecutor requestExecutor = {});
    ~MoqSession() override;

    std::weak_ptr<MoqSession> getWeakPtr()
    {
        return weak_from_this();
    }
    bool hasConnection() const { return connectionAlive_ && qService_ && !qService_->isConnectionClosed(connId_); }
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

    void attachConnection(QService* service, uint64_t connId, ConnectionType type);
    void detachConnection();
    virtual void setSignalObserver(MoqSessionSignalObserver* o);

    // QConnectionObserver callbacks run on the application Reactor.
    void onStreamCreate(uint64_t, StreamId streamId, MCStreamType type, CreateDir direction, bool beforeSetup = false) override;
    void onStreamOpenFailed(uint64_t, StreamId streamId, MCStreamType type) override;
    void onStreamData(uint64_t, StreamId id, const uint8_t* data, size_t size, bool fin, bool before) override;
    void onStreamClose(uint64_t, StreamId streamId, const StreamCloseStats& stats) override;
    void onProtocolViolation(uint64_t, StreamId id, bool before, const char* reason, uint16_t code) override;

    // signal
    void onClientSetup(const ClientSetup& clientSetup) override;
    void onServerSetup(const ServerSetup& serverSetup) override;
    void sendServerSetup(const ServerSetup& serverSetup);
    void onMaxRequestId(const MaxRequestId& maxRequestId) override;
    void onRequestsBlocked(const RequestsBlocked& requestsBlocked) override;
    MoqBizSession& bizSession()
    {
        return bizSession_;
    }
    bool isBidiChannelEnabled() const
    {
        return bidiChannelVersion_ == BIDI_CHANNEL_VERSION;
    }

    void onPublishNamespace(const PublishNamespace& publishNamespace) override;
    void sendPublishNamespaceOk(PublishNamespaceOk publishNamespaceOk);
    void onPublishNamespaceDone(const PublishNamespaceDone& publishNamespaceDone) override;

    void onPublish(const Publish& publish) override;
    uint64_t sendPublish(Publish publish);
    void onPublishOk(const PublishOk& publishOk) override;
    void unbindTrackAlias(TrackAlias alias, uint64_t requestId);
    void onPublishDone(PublishDone publishDone) override;
    virtual void sendPublishDone(const FullTrackName& fullTrackName, const TrackAlias& alias, PublishDone publishDone);

    void onSubscribe(const Subscribe& subscribe) override;
    void rejectSubscribe(uint64_t requestId, RequestErrorCode errorCode);
    bool sendSubscribe(Subscribe subscribe);
    void onSubscribeOk(const SubscribeOk& subscribeOk) override;
    void sendSubscribeOk(SubscribeOk subscribeOk);
    void onSubscribeUpdate(const SubscribeUpdate& subscribeUpdate) override;
    bool sendSubscribeUpdate(SubscribeUpdate subscribeUpdate);
    void onUnSubscribe(const UnSubscribe& unSubscribe) override;
    void sendUnSubscribe(const FullTrackName& fullTrackName, const UnSubscribe& unSubscribe);

    void onSubscribeNamespace(const SubscribeNamespace& subscribeNamespace) override;
    void sendSubscribeNamespace(SubscribeNamespace subscribeNamespace);
    void onSubscribeNamespaceOk(const SubscribeNamespaceOk& subscribeNamespaceOk) override;
    void sendSubscribeNamespaceOk(SubscribeNamespaceOk subscribeNamespaceOk);
    void onUnSubscribeNamespace(const UnSubscribeNamespace& unSubscribeNamespace) override;
    virtual void sendUnSubscribeNamespace(const TrackNamespace& trackNamespace, const UnSubscribeNamespace& unSubscribeNamespace);

    void onFetch(const Fetch& fetch) override;
    std::optional<uint64_t> sendFetch(Fetch fetch, std::weak_ptr<Track> track);
    void onFetchOk(const FetchOk& fetchOk) override;
    bool sendFetchOk(const FetchOk& fetchOk);
    void onFetchCancel(const FetchCancel& fetchCancel) override;
    void sendFetchCancel(const FetchCancel& fetchCancel);

    void sendRemoteRequest(const RequestContext& request);
    void deferRemoteRequest(const RequestContext& request);
    RequestKey makeTrackRequestKey(const FullTrackName& fullTrackName);
    RequestKey makeNamespaceRequestKey(const TrackNamespace& trackNamespace);
    RequestKey makeUserTrackRequestKey(const FullTrackName& fullTrackName);
    RequestKey makeRemoteRequestKey(const RequestContext& request);
    bool hasManagedRequest(const RequestKey& key) const
    {
        return requests_.contains(key);
    }
    void onRequestError(const RequestError& error, const MoqMsgType& type) override;
    virtual void sendRequestError(const RequestError& error, const MoqMsgType& type);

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

    // Direction of the FETCH response on this connection.
    enum class FetchDirection { Receive, Send };
    struct FetchContext
    {
        FullTrackName fullTrackName;
        std::weak_ptr<Track> track;
        FetchDirection direction;
    };
    const std::map<uint64_t, FetchContext>& fetchContexts() const
    {
        return fetches_;
    }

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

    TrackAlias downstreamAlias(const FullTrackName& name, uint64_t generation);
    bool bindAliasChannel(const FullTrackName& fullTrackName,
                          const TrackAlias& sourceAlias,
                          const TrackAlias& mockAlias,
                          uint64_t requestId,
                          uint64_t generation);
    void clearSubContext(const std::string& fullTrackName, uint64_t requestId);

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
    void abortFetchStream(uint64_t requestId);

    void sendGoAway(const GoAway& goAway);
    void onGoAway(const GoAway& goAway) override;
    void sendUnSubOnGoAway();
    void sendPubDoneOnGoAway();
    void closeConnection(const std::string& reason, uint16_t closeCode = 1000);
    const std::string& closeReasonCode() const
    {
        return closeReasonCode_;
    }
    void clearTrack();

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

private:
    friend class MoqBizSession;

    bool acceptInput(StreamId id, bool beforeSetup);
    bool acceptSignal(StreamId id, bool beforeSetup) override;
    bool admitResource(std::optional<uint64_t> requestId = std::nullopt);

    void bindTrackAlias(TrackAlias alias, uint64_t requestId, const std::string& tiid, std::shared_ptr<Track> track);
    void retireMediaStream(const ReceivedMedia& stream);
    void advancePublication(uint64_t alias, bool expire = false);

    ReceivedMedia* acceptMediaStream(MediaStreamContext context);
    PublishAliasInstance* findPublication(uint64_t alias, std::optional<uint64_t> publication);
    std::shared_ptr<Track> findTrackByAlias(TrackAlias alias, const ReceivedMedia* stream);
    const FetchContext* findFetchContext(uint64_t requestId, FetchDirection direction) const;
    std::shared_ptr<Track> findTrackByFetchRequestId(uint64_t requestId, FetchDirection direction);
    ReceivedMedia* acceptFetchStream(MediaStreamContext context);
    std::optional<SubgroupHeader> downstreamSubgroup(const std::string& name, SubgroupHeader subgroup);

    RequestKey makeFetchRequestKey(uint64_t requestId) const;
    bool scheduleRequestTimeout(uint64_t requestId, std::chrono::milliseconds timeout);
    void onRequestTimeout(uint64_t requestId);

public:
    // Session identity
    RelayConfig config_;
    int sessionId_ = 0;
    SessionRole localRole_ = SessionRole::Server;      // Local role: Server (accepts connections).
    SessionRole remoteRole_ = SessionRole::SdkClient;  // Remote role: SdkClient.
    std::string logPreffix_;
    std::string peerLogPrefix_;  // Peer log session identifier carried in SETUP.

    // Connection and callback targets
    QService* qService_ = nullptr;
    MoqSessionSignalObserver* sObs_ = nullptr;
    uint64_t connId_ = 0;
    ConnectionType connectionType_ = ConnectionType::Quic;
    bool connectionAlive_ = false;
    SessionStatus status_ = SessionStatusCreated;
    bool goingAway_ = false;  // Whether GOAWAY has been sent or received.

    // Control stream and negotiated protocol
    StreamId signalStreamId_ = 0;
    bool signalStreamEstablished_ = false;
    uint64_t selectedVersion_ = 0;
    uint64_t bidiChannelVersion_ = 0;
    std::unique_ptr<MoqMsgWriter> msgWriter_;
    size_t sendBufferSize_ = 1024 * 4;
    std::unique_ptr<uint8_t[]> sendBuffer_ = nullptr;

    // Request IDs, pending operations and timeouts
    uint64_t requestId_ = 0;
    std::optional<uint64_t> peerMaxRequestId_;
    Requests requests_;
    RequestScheduler requestScheduler_;
    RequestExecutor requestExecutor_;

    // Publications and subscriptions
    std::map<uint64_t, PubSubInfo> pubNodeMap_;       // requestId -> ftn: tracks published by this session
    std::map<uint64_t, PubSubInfo> subNodeMap_;       // requestId -> ftn: tracks subscribed to by this session
    std::map<uint64_t, PubSubInfo> pubNamespaceMap_;  // requestId -> ftn: namespaces published by this session
    std::map<uint64_t, PubSubInfo> subNamespaceMap_;  // requestId -> ftn: namespaces subscribed to by this session

    // Inbound publications and media streams
    uint64_t nextInboundPublication_ = 0;
    std::map<uint64_t, PublishAliasInstance> trackMap_;  // trackAlias -> Track
    std::map<StreamId, ReceivedMedia> recvStreams_;

    // Downstream aliases
    uint64_t nextTrackAlias_ = 0;
    std::map<std::string, TrackChannel> channelMap_;  // fullTrackName -> TrackChannel (stores the subscriber's mock alias)

private:
    std::map<uint64_t, FetchContext> fetches_;
    std::string closeReasonCode_ = "transport_closed";
    MoqBizSession bizSession_;
};
