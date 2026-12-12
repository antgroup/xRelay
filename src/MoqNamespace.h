// SPDX-License-Identifier: MIT
#pragma once

#include "MoqSession.h"
#include "MoqTrack.h"
#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

class MoqNamespaceManager {
public:
    MoqNamespaceManager();
    ~MoqNamespaceManager();

    bool eraseNode(const NamespacePath& path);
    bool pruneEmptyUpwards(const NamespacePath& path);

    std::shared_ptr<Track> findTrack(const FullTrackName& fullTrackName) const;
    std::shared_ptr<Track> ensureTrack(const FullTrackName& fullTrackName);
    std::shared_ptr<MoqBizTrack> addBizEndpoint(const FullTrackName& name, MoqSession& session, StreamId streamId);
    void removeBizEndpoint(const FullTrackName& name, MoqSession& session, StreamId streamId);
    void pruneTrackIfEmpty(const FullTrackName& fullTrackName, const std::shared_ptr<Track>& expectedTrack);
    bool eraseTrack(const NamespacePath& leafPath, std::string_view trackId);
    bool eraseTrackAndPrune(const NamespacePath& leafPath, std::string_view trackId);

    std::shared_ptr<Track> setTrackPublisher(const Publish& publish, MoqSession* pub, const PublisherExtInfo& publisherExtInfo);
    size_t removePublishers(const FullTrackName& fullTrackName, const PublisherFilter& filter, const PublisherRemoveEvent& event);
    MoqSession* queryPublisher(const FullTrackName& fullTrackName, const PublisherFilter& filter = {});

    RequestErrorCode addNamespacePublisher(const PublishNamespace& publishNamespace, MoqSession* publisher);
    bool removeNamespacePublisher(const TrackNamespace& trackNamespace, MoqSession* publisher, uint64_t requestId);
    MoqSession* queryNamespacePublisher(const TrackNamespace& trackNamespace) const;
    std::vector<MoqSession*> queryNamespacePublishers(const TrackNamespace& trackNamespace) const;

    bool addTrackSubscriber(const Subscribe& subscribe, MoqSession* sub, const SubscribeExtInfo& subscribeExtInfo);
    bool updateTrackSubscriber(const FullTrackName& fullTrackName, MoqSession* sub, uint64_t requestId, const SubscribeUpdate& subscribeUpdate);
    std::shared_ptr<Track> addTrackFetcher(const Fetch& fetch, MoqSession* session, MoqSession* publisher);
    bool notifyFetchOk(MoqSession* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk);
    size_t removeFetchers(const FullTrackName& fullTrackName, const FetcherFilter& filter, const FetcherRemoveEvent& event);
    bool addNamespaceSubscriber(const SubscribeNamespace& subscribeNamespace, MoqSession* sub, const SubscribeExtInfo& subscribeExtInfo);
    bool isNamespaceSubscriber(const FullTrackName& fullTrackName, MoqSession* sub) const;
    size_t removeSubscribers(const FullTrackName& fullTrackName, const SubscriberFilter& filter, const SubscriberRemoveEvent& event);
    void rejectPendingSubscribers(const FullTrackName& fullTrackName, RequestErrorCode error);

    void publishExistingTracksToSubscriber(const TrackNamespace& trackNamespace, MoqSession* session, bool forward = true);
    void sendExistingNamespaces(const TrackNamespace& prefix, MoqSession* session, uint64_t requestId);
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
