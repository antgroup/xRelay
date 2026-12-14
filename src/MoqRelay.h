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
    std::weak_ptr<QConnectionObserver> onConnectionCreate(uint64_t connId, ConnectionType type) override;
    virtual void onConnectionDestroy(uint64_t connId) override;
    virtual void onError(const std::string& error, uint64_t connId) override;
    size_t moqStreamLimit() const override
    {
        return config_.maxSessionResources_;
    }

    // implementation of MoqSessionSignalObserver
    virtual void onClientSetup(MoqSession* session) override;

    virtual RequestErrorCode onPublishNamespace(MoqSession* session, const PublishNamespace& publishNamespace) override;
    virtual void onPublishNamespaceDone(MoqSession* session, const TrackNamespace& trackNamespace, uint64_t requestId) override;

    virtual std::shared_ptr<Track> onPublish(MoqSession* session, const Publish& publish) override;
    virtual void onPublishOk(MoqSession* session, const Publish& publish, const PublishOk& publishOk) override;
    void onPublishDraining(MoqSession* session, const FullTrackName& name, const PublishDone& done) override;
    virtual RequestErrorCode onPublishDone(MoqSession* session, const FullTrackName& fullTrackName, const PublishDone& publishDone) override;

    virtual RequestErrorCode onSubscribe(MoqSession* session, const Subscribe& subscribe) override;
    virtual std::shared_ptr<Track> onSubscribeOk(MoqSession* session, const SubscribeOk& ok, const Subscribe& subscribe) override;
    void onSubscribeError(MoqSession* session, const FullTrackName& fullTrackName, RequestErrorCode error) override;
    virtual void onSubscribeUpdate(MoqSession* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate) override;
    virtual RequestErrorCode onUnSubscribe(MoqSession* session, const FullTrackName& fullTrackName, uint64_t requestId) override;

    virtual RequestErrorCode onSubscribeNamespace(MoqSession* session, const SubscribeNamespace& subscribeNamespace) override;
    virtual void publishExistingTracksToSubscriber(const TrackNamespace& prefix, MoqSession* session) override;
    virtual void onSubscribeNamespaceOk(MoqSession* session, const SubscribeNamespace& subscribeNamespace) override;
    virtual void onSubscribeNamespaceError(MoqSession* session, const RequestError& error, const TrackNamespace& trackNamespace) override;
    virtual RequestErrorCode onUnSubscribeNamespace(MoqSession* session, const TrackNamespace& trackNamespace) override;

    virtual void onFetch(MoqSession* session, const Fetch& fetch) override;
    virtual void onFetchOk(MoqSession* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk) override;
    virtual void onFetchError(MoqSession* session, const FullTrackName& fullTrackName, const RequestError& error) override;
    virtual void onFetchCancel(MoqSession* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel) override;

    BidiErrorCode onBizOpen(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<MoqBizTrack>& track) override;
    virtual void onBizClose(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName) override;
    void clearTrack(MoqSession* session) override;

private:
    void scheduleIdleStreamScan(QService& service);
    bool postTimeout(std::function<void()> task);
    void clearFetchers(MoqSession* session);

    RelayConfig config_;
    QService* qService_ = nullptr;
    std::unique_ptr<TaskRunner> worker_;

    // Sessions by connection ID
    int sessionId_ = 0;
    std::map<uint64_t, std::shared_ptr<MoqSession>> connMap_;

    // Track routing and pending upstream subscriptions
    MoqNamespaceManager namespaceManager_;
    struct PendingSubscribe
    {
        std::set<MoqSession*> upstreams;
        bool timedOut = false;
    };
    std::map<FullTrackName, PendingSubscribe> pendingSubscriptions_;
};
