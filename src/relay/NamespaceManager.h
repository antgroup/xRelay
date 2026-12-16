// SPDX-License-Identifier: MIT
#pragma once

#include "relay/Session.h"
#include "relay/Track.h"
#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

class NamespaceManager {
public:
    NamespaceManager();
    ~NamespaceManager();

    bool eraseNode(const NamespacePath& path);
    bool pruneEmptyUpwards(const NamespacePath& path);

    std::shared_ptr<Track> findTrack(const FullTrackName& fullTrackName) const;
    std::shared_ptr<Track> ensureTrack(const FullTrackName& fullTrackName);
    std::shared_ptr<BizTrack> addBizEndpoint(const FullTrackName& name, Session& session, StreamId streamId);
    void removeBizEndpoint(const FullTrackName& name, Session& session, StreamId streamId);
    void pruneTrackIfEmpty(const FullTrackName& fullTrackName, const std::shared_ptr<Track>& expectedTrack);
    bool eraseTrack(const NamespacePath& leafPath, std::string_view trackId);
    bool eraseTrackAndPrune(const NamespacePath& leafPath, std::string_view trackId);

    std::shared_ptr<Track> setTrackPublisher(const Publish& publish, Session* pub, const PublisherExtInfo& publisherExtInfo);
    size_t removePublishers(const FullTrackName& fullTrackName, const PublisherFilter& filter, const PublisherRemoveEvent& event);
    Session* queryPublisher(const FullTrackName& fullTrackName, const PublisherFilter& filter = {});

    RequestErrorCode addNamespacePublisher(const PublishNamespace& publishNamespace, Session* publisher);
    bool removeNamespacePublisher(const TrackNamespace& trackNamespace, Session* publisher, uint64_t requestId);
    Session* queryNamespacePublisher(const TrackNamespace& trackNamespace) const;
    std::vector<Session*> queryNamespacePublishers(const TrackNamespace& trackNamespace) const;

    bool addTrackSubscriber(const Subscribe& subscribe, Session* sub, const SubscribeExtInfo& subscribeExtInfo);
    bool updateTrackSubscriber(const FullTrackName& fullTrackName, Session* sub, uint64_t requestId, const SubscribeUpdate& subscribeUpdate);
    std::shared_ptr<Track> addTrackFetcher(const Fetch& fetch, Session* session, Session* publisher);
    bool notifyFetchOk(Session* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk);
    size_t removeFetchers(const FullTrackName& fullTrackName, const FetcherFilter& filter, const FetcherRemoveEvent& event);
    bool addNamespaceSubscriber(const SubscribeNamespace& subscribeNamespace, Session* sub, const SubscribeExtInfo& subscribeExtInfo);
    bool isNamespaceSubscriber(const FullTrackName& fullTrackName, Session* sub) const;
    size_t removeSubscribers(const FullTrackName& fullTrackName, const SubscriberFilter& filter, const SubscriberRemoveEvent& event);
    void rejectPendingSubscribers(const FullTrackName& fullTrackName, RequestErrorCode error);

    void publishExistingTracksToSubscriber(const TrackNamespace& trackNamespace, Session* session, bool forward = true);
    void sendExistingNamespaces(const TrackNamespace& prefix, Session* session, uint64_t requestId);
    void publishNewTrackToSubscribers(const std::shared_ptr<Track>& track, const Publish& publish);

private:
    void notifyNamespaceUnlocked(const TrackNamespace& name, bool done);
    class NamespaceNode;

    bool pruneEmptyUpwardsUnlock(const NamespacePath& path);
    NamespaceNode* findNodeUnlocked(const NamespacePath& path) const;
    NamespaceNode& ensureNodeUnlocked(const NamespacePath& path);

private:
    std::unique_ptr<NamespaceNode> root_;
    mutable std::shared_mutex mu_;
};
