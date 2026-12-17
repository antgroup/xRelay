// SPDX-License-Identifier: MIT
#pragma once

#include "RelayConfig.h"
#include "relay/NamespaceTree.h"
#include "relay/Session.h"
#include "transport/Connection.h"
#include "transport/Transport.h"
#include "transport/TransportTypes.h"
#include "transport/reactor/Reactor.h"
#include "util/Logger.h"
#include "util/TaskRunner.h"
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

class Relay;

class Relay : public TransportObserver, public SessionSignalObserver, public std::enable_shared_from_this<Relay> {
public:
    Relay(const RelayConfig& config);
    virtual ~Relay();
    void setTransport(Transport* transport);
    void stop();
    // After transport callbacks have stopped, detach remaining application sessions.
    void disconnectAllSessions();

    // implementation of TransportObserver
    std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t connId, ConnectionType type) override;
    virtual void onConnectionDestroy(uint64_t connId) override;
    virtual void onError(const std::string& error, uint64_t connId) override;
    size_t moqStreamLimit() const override
    {
        return config_.maxSessionResources_;
    }

    // implementation of SessionSignalObserver
    virtual void onClientSetup(Session* session) override;
    virtual RequestErrorCode onPublishNamespace(Session* session, const PublishNamespace& publishNamespace) override;
    virtual void onPublishNamespaceDone(Session* session, const TrackNamespace& trackNamespace, uint64_t requestId) override;
    virtual RequestErrorCode onSubscribeNamespace(Session* session, const SubscribeNamespace& subscribeNamespace) override;
    virtual void syncNamespace(Session* session, const SubscribeNamespace& subscribeNamespace) override;
    virtual RequestErrorCode
    onUnsubscribeNamespace(Session* session, const TrackNamespace& trackNamespace, std::optional<uint64_t> requestId = std::nullopt) override;

    virtual std::shared_ptr<Track> onPublish(Session* session, const moq::Publish& publish, uint64_t seqTimestamp) override;
    virtual void onPublishOk(Session* session, const moq::Publish& publish, const SubscribeExtInfo& info) override;
    void onPublishDraining(Session* session, const FullTrackName& name, const PublishDone& done) override;
    virtual RequestErrorCode onPublishDone(Session* session, const FullTrackName& fullTrackName, const PublishDone& publishDone) override;

    virtual RequestErrorCode onSubscribe(Session* session, const moq::Subscribe& subscribe, const SubscribeExtInfo& info) override;
    virtual std::shared_ptr<Track>
    onSubscribeOk(Session* session, const moq::SubscribeOk& ok, const moq::Subscribe& subscribe, std::optional<uint64_t> replacedRequestId) override;
    void onSubscribeError(Session* session, const FullTrackName& fullTrackName, RequestErrorCode error) override;
    void onPublisherLocation(Session*, const FullTrackName&, uint64_t, AbsoluteLocation) override;
    virtual void onSubscribeUpdate(Session* session, const FullTrackName& fullTrackName, const SubscribeUpdate& subscribeUpdate) override;
    virtual RequestErrorCode onUnsubscribe(Session* session, const FullTrackName& fullTrackName, uint64_t requestId) override;
    virtual std::optional<moq::RequestOk> trackStatus(const FullTrackName& name) override;

    virtual void onFetch(Session* session, const moq::Fetch& fetch, moq::Filters filters) override;
    void onTrackEmpty(const std::shared_ptr<Track>& track) override;
    bool onFetchPriority(Session* session, const FullTrackName& name, uint64_t id, uint8_t priority) override;
    virtual void onFetchOk(Session* session, const moq::Fetch& fetch, const moq::FetchOk& fetchOk) override;
    virtual void onFetchError(Session* session, const FullTrackName& fullTrackName, const RequestError& error) override;
    virtual void onFetchCancel(Session* session, const FullTrackName& fullTrackName, const FetchCancel& fetchCancel) override;

    BidiErrorCode onBizOpen(Session* session, StreamId streamId, const FullTrackName& fullTrackName, std::shared_ptr<BizTrack>& track) override;
    virtual void onBizClose(Session* session, StreamId streamId, const FullTrackName& fullTrackName) override;
    virtual void onRequestGoAway(Session* session, const FullTrackName& name, uint64_t id, uint64_t timeoutMs) override;
    void onSessionClosing(Session* session) override;

private:
    void scheduleIdleStreamScan(Transport& transport);
    bool postTimeout(std::function<void()> task);
    void prunePendingSubscription(const FullTrackName& name);
    void clearFetchers(Session* session);

    RelayConfig config_;
    int nextSessionId_ = 0;
    Transport* transport_ = nullptr;
    std::unique_ptr<TaskRunner> timerWorker_;

    // Namespaces
    NamespaceTree namespaceTree_;
    struct PendingSubscribe
    {
        std::set<Session*> publishers;
        bool hadTimeout = false;
    };
    std::map<FullTrackName, PendingSubscribe> pendingSubscriptions_;
    // Connection records
    std::map<uint64_t, std::shared_ptr<Session>> sessionsByConnId_;
};
