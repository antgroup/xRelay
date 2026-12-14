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
    void clearTrack(MoqSession* session) override;

    // implementation of MoqSessionSignalObserver
    virtual void onClientSetup(MoqSession* session) override;
    virtual RequestErrorCode onPublishNamespace(MoqSession* session, const PublishNamespace& publishNamespace) override;
    virtual void onPublishNamespaceDone(MoqSession* session, const TrackNamespace& trackNamespace, uint64_t requestId) override;
    virtual void onPublishOk(MoqSession* session, const Publish& publish, const PublishOk& publishOk) override;
    virtual std::shared_ptr<Track> onPublish(MoqSession* session, const Publish& publish) override;
    void onPublishDraining(MoqSession* session, const FullTrackName& name, const PublishDone& done) override;
    virtual RequestErrorCode onPublishDone(MoqSession* session, const FullTrackName& fullTrackName, const PublishDone& publishDone) override;
    virtual RequestErrorCode onSubscribe(MoqSession* session, const Subscribe& subscribe) override;
    void onPublisherLocation(MoqSession*, const FullTrackName&, uint64_t, AbsoluteLocation) override;
    virtual void onSubscribeUpdate(MoqSession* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate) override;
    virtual RequestErrorCode onUnSubscribe(MoqSession* session, const FullTrackName& fullTrackName, uint64_t requestId) override;
    virtual void onRequestGoAway(MoqSession* session, const FullTrackName& name, uint64_t id, uint64_t timeoutMs) override;
    virtual std::shared_ptr<Track>
    onSubscribeOk(MoqSession* session, const SubscribeOk& ok, const Subscribe& subscribe, std::optional<uint64_t> replaces) override;
    void onSubscribeError(MoqSession* session, const FullTrackName& fullTrackName, RequestErrorCode error) override;
    virtual void sendExistingTracks(MoqSession* session, const SubscribeNamespace& subscribeNamespace) override;
    virtual RequestErrorCode onSubscribeNamespace(MoqSession* session, const SubscribeNamespace& subscribeNamespace) override;
    virtual std::optional<moq::RequestOk> trackStatus(const FullTrackName& name) override;
    virtual RequestErrorCode
    onUnSubscribeNamespace(MoqSession* session, const TrackNamespace& trackNamespace, std::optional<uint64_t> requestId = std::nullopt) override;
    virtual void onFetch(MoqSession* session, const Fetch& fetch) override;
    void onFetchTrackEmpty(const std::shared_ptr<Track>& track) override;
    bool onFetchPriority(MoqSession* session, const FullTrackName& name, uint64_t id, uint8_t priority) override;
    virtual void onFetchOk(MoqSession* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk) override;
    virtual void onFetchError(MoqSession* session, const FullTrackName& fullTrackName, const RequestError& error) override;
    virtual void onFetchCancel(MoqSession* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel) override;
    BidiErrorCode onBizOpen(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<MoqBizTrack>& track) override;
    virtual void onBizClose(MoqSession* session, StreamId streamId, const FullTrackName& fullTrackName) override;

private:
    void clearFetchers(MoqSession* session);
    int sessionId_ = 0;
    RelayConfig config_;
    QService* qService_ = nullptr;
    std::unique_ptr<TaskRunner> worker_;
    void scheduleIdleStreamScan(QService& service);
    bool postTimeout(std::function<void()> task);

    // Namespaces
    MoqNamespaceManager namespaceManager_;
    void prunePendingSubscription(const FullTrackName& name);
    struct PendingSubscribe
    {
        std::set<MoqSession*> upstreams;
        bool timedOut = false;
    };
    std::map<FullTrackName, PendingSubscribe> pendingSubscriptions_;

    // Connection records
    std::map<uint64_t, std::shared_ptr<MoqSession>> connMap_;
};
