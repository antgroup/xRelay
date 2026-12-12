// SPDX-License-Identifier: MIT
#pragma once

#include "MConnection.h"
#include "MoqLogger.h"
#include "MoqNamespace.h"
#include "MoqSession.h"
#include "QServerDef.h"
#include "QService.h"
#include "TaskRunner.h"
#include "quic_server/reactor/Reactor.h"
#include "util/Util.h"
#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <set>
#include <shared_mutex>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

class MoqRelay;

class MoqRelay : public QServiceObserver, public MoqSessionSignalObserver, public std::enable_shared_from_this<MoqRelay> {
public:
    MoqRelay(const RelayConfig& config);
    virtual ~MoqRelay();

    void setQservice(QService* service);
    void stop();

    // After transport callbacks have stopped, detach remaining application sessions.
    void disconnectAllSessions();

    // implementation of QServiceObserver
    virtual void onConnectionCreate(uint64_t connId, ConnectionType type) override;
    virtual void onConnectionDestroy(uint64_t connId) override;
    virtual void onError(const std::string& error, uint64_t connId) override;
    void onStreamCreate(uint64_t connId, StreamId streamId, MCStreamType type, CreateDir direction, bool beforeSetup) override;
    void onStreamOpenFailed(uint64_t connId, StreamId streamId, MCStreamType type) override;
    void onStreamClose(uint64_t connId, StreamId streamId, const StreamCloseStats& stats) override;
    size_t moqStreamLimit() const override
    {
        return config_.maxSessionResources_;
    }
    void onMoqMessage(uint64_t conn, StreamId stream, const moq::Message& message, size_t wireSize) override;
    void onClientSetup(uint64_t conn, StreamId stream, const ClientSetup&, bool beforeSetup) override;
    void onServerSetup(uint64_t conn, StreamId stream, const ServerSetup&, bool beforeSetup) override;
    void onPublishNamespace(uint64_t conn, StreamId stream, const PublishNamespace&, bool beforeSetup) override;
    void onPublishNamespaceDone(uint64_t conn, StreamId stream, const PublishNamespaceDone&, bool beforeSetup) override;
    void onPublish(uint64_t conn, StreamId stream, const Publish&, bool beforeSetup) override;
    void onPublishOk(uint64_t conn, StreamId stream, const PublishOk&, bool beforeSetup) override;
    void onPublishDone(uint64_t conn, StreamId stream, const PublishDone&, bool beforeSetup) override;
    void onSubscribe(uint64_t conn, StreamId stream, const Subscribe&, bool beforeSetup) override;
    void onSubscribeUpdate(uint64_t conn, StreamId stream, const SubscribeUpdate&, bool beforeSetup) override;
    void onSubscribeNamespace(uint64_t conn, StreamId stream, const SubscribeNamespace&, bool beforeSetup) override;
    void onSubscribeOk(uint64_t conn, StreamId stream, const SubscribeOk&, bool beforeSetup) override;
    void onFetch(uint64_t conn, StreamId stream, const Fetch&, bool beforeSetup) override;
    void onFetchOk(uint64_t conn, StreamId stream, const FetchOk&, bool beforeSetup) override;
    void onFetchCancel(uint64_t conn, StreamId stream, const FetchCancel&, bool beforeSetup) override;
    void onSubscribeNamespaceOk(uint64_t conn, StreamId stream, const SubscribeNamespaceOk&, bool beforeSetup) override;
    void onUnSubscribe(uint64_t conn, StreamId stream, const UnSubscribe&, bool beforeSetup) override;
    void onUnSubscribeNamespace(uint64_t conn, StreamId stream, const UnSubscribeNamespace&, bool beforeSetup) override;
    void onGoAway(uint64_t conn, StreamId stream, const GoAway&, bool beforeSetup) override;
    void onMaxRequestId(uint64_t conn, StreamId stream, const MaxRequestId&, bool beforeSetup) override;
    void onRequestsBlocked(uint64_t conn, StreamId stream, const RequestsBlocked&, bool beforeSetup) override;
    void onRequestError(uint64_t conn, StreamId stream, const RequestError&, bool beforeSetup, MoqMsgType type) override;
    void onSubgroupBegin(uint64_t conn,
                         StreamId stream,
                         const SubgroupHeader& subgroup,
                         const SubgroupOptions& options,
                         uint64_t publication,
                         bool beforeSetup) override;
    void
    onObjectHeader(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool beforeSetup) override;
    void
    onObjectStatus(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool beforeSetup) override;
    void onObjectPayload(uint64_t conn,
                         StreamId stream,
                         const SubgroupHeader& subgroup,
                         const SubgroupObjectHeader& object,
                         const uint8_t* data,
                         size_t size,
                         bool complete,
                         bool fin,
                         bool beforeSetup) override;
    void onEndOfStream(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, bool beforeSetup) override;
    void onFetchStreamBegin(uint64_t conn, StreamId stream, uint64_t request, bool beforeSetup) override;
    void onFetchObjectHeader(uint64_t conn, StreamId stream, uint64_t request, const FetchObjectHeader& object, bool beforeSetup) override;
    void onFetchObjectStatus(uint64_t conn, StreamId stream, uint64_t request, const FetchObjectHeader& object, bool beforeSetup) override;
    void onFetchObjectPayload(uint64_t conn,
                              StreamId stream,
                              uint64_t request,
                              const FetchObjectHeader& object,
                              const uint8_t* data,
                              size_t size,
                              bool complete,
                              bool fin,
                              bool beforeSetup) override;
    void onFetchStreamEnd(uint64_t conn, StreamId stream, uint64_t request, bool beforeSetup) override;
    void onFetchSendResult(uint64_t conn, uint64_t requestId, bool success) override;
    void onStreamData(uint64_t conn, StreamId id, const uint8_t* data, size_t size, bool fin, bool before) override;
    void onFetchStreamInterrupted(uint64_t conn, StreamId stream, uint64_t request) override;
    void onObjectDatagram(uint64_t conn,
                          const DatagramObjectHeader& header,
                          const uint8_t* data,
                          size_t size,
                          std::optional<uint64_t> publication,
                          bool before) override;
    void onProtocolViolation(uint64_t conn, StreamId id, bool before, const char* reason, uint16_t code) override;
    void onMaxStreamsUpdate(uint64_t connId, MCStreamType type, uint64_t maxStreams) override;
    void clearTrack(MoqSession* session) override;

    // implementation of MoqSessionSignalObserver
    virtual void onClientSetup(MoqSession* session) override;
    virtual RequestErrorCode onPublishNamespace(MoqSession* session, const PublishNamespace& publishNamespace) override;
    virtual void onPublishNamespaceDone(MoqSession* session, const TrackNamespace& trackNamespace, uint64_t requestId) override;
    virtual void onPublishOk(MoqSession* session, const Publish& publish, const PublishOk& publishOk) override;
    virtual void onPublish(MoqSession* session, const Publish& publish) override;
    void onPublishDraining(MoqSession* session, const FullTrackName& name, const PublishDone& done) override;
    virtual RequestErrorCode onPublishDone(MoqSession* session, const FullTrackName& fullTrackName, const PublishDone& publishDone) override;
    virtual void onSubscribe(MoqSession* session, const Subscribe& subscribe) override;
    virtual void onSubscribeUpdate(MoqSession* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate) override;
    virtual RequestErrorCode onUnSubscribe(MoqSession* session, const FullTrackName& fullTrackName, uint64_t requestId) override;
    virtual std::shared_ptr<MediaCallback> onSubscribeOk(MoqSession* session, const SubscribeOk& ok, const Subscribe& subscribe) override;
    void onSubscribeError(MoqSession* session, const FullTrackName& fullTrackName, RequestErrorCode error) override;
    virtual void onSubscribeNamespace(MoqSession* session, const SubscribeNamespace& subscribeNamespace) override;
    virtual RequestErrorCode onUnSubscribeNamespace(MoqSession* session, const TrackNamespace& trackNamespace) override;
    virtual void onSubscribeNamespaceOk(MoqSession* session, const SubscribeNamespace& subscribeNamespace) override;
    virtual void onSubscribeNamespaceError(MoqSession* session, const RequestError& error, const TrackNamespace& trackNamespace) override;
    virtual void onFetch(MoqSession* session, const Fetch& fetch) override;
    virtual void onFetchOk(MoqSession* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk) override;
    virtual void onFetchError(MoqSession* session, const FullTrackName& fullTrackName, const RequestError& error) override;
    virtual void onFetchCancel(MoqSession* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel) override;
    BidiErrorCode onBizOpen(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<MoqBizTrack>& track) override;
    virtual void onBizClose(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName) override;

private:
    template <typename Message, typename Handler>
    void handleSignal(uint64_t conn, StreamId stream, const Message& message, bool beforeSetup, Handler handler);
    void handleMedia(uint64_t conn, StreamId stream, bool beforeSetup, const std::function<void(MoqSession&)>& event);
    std::shared_ptr<MoqSession> sessionFor(uint64_t conn) const;
    void clearFetchers(MoqSession* session);
    int sessionId_ = 0;
    RelayConfig config_;
    QService* qService_ = nullptr;
    std::unique_ptr<TaskRunner> worker_;
    void scheduleIdleStreamScan(QService& service);
    bool postTimeout(std::function<void()> task);

    // Namespaces
    MoqNamespaceManager namespaceManager_;
    struct PendingSubscribe
    {
        std::set<MoqSession*> upstreams;
        bool timedOut = false;
    };
    std::map<FullTrackName, PendingSubscribe> pendingSubscriptions_;

    // Connection records
    std::map<uint64_t, std::shared_ptr<MoqSession>> connMap_;
};
