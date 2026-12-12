// SPDX-License-Identifier: MIT
#include "MoqNamespace.h"

#include "MoqLogger.h"
#include "MoqUtil.h"
#include "biz/MoqBizTrack.h"
#include <algorithm>
#include <functional>
#include <mutex>

class MoqNamespaceManager::NamespaceNode {
public:
    explicit NamespaceNode(std::string name = {}) : name_(std::move(name)) {}

    const std::string& name() const
    {
        return name_;
    }

    NamespaceNode* getChild(std::string_view name) const
    {
        auto it = children_.find(std::string(name));
        return it == children_.end() ? nullptr : it->second.get();
    }

    NamespaceNode& getOrCreateChild(std::string name)
    {
        auto it = children_.find(name);
        if (it != children_.end())
            return *it->second;

        auto p = std::make_unique<NamespaceNode>(std::move(name));
        auto* raw = p.get();
        children_.emplace(raw->name(), std::move(p));
        return *raw;
    }

    bool eraseChild(std::string_view name)
    {
        return children_.erase(std::string(name)) > 0;
    }

    bool empty() const
    {
        bool nodeNoPublish = true;
        bool nodeNoSubscribe = true;

        if (!nsSubscribers_.empty()) {
            nodeNoSubscribe = false;
        }
        for (auto& track : tracks_) {
            if (track.second->publisher_.session) {
                nodeNoPublish = false;
            }
            if (!track.second->subscribers_.empty()) {
                nodeNoSubscribe = false;
            }
            if (!track.second->fetchers_.empty()) {
                nodeNoSubscribe = false;
            }
        }
        return children_.empty() && nodeNoPublish && nodeNoSubscribe && bizTracks_.empty() && namespacePublishers_.empty();
    }

    std::shared_ptr<Track> getTrack(std::string_view trackId)
    {
        auto it = tracks_.find(std::string(trackId));
        return it == tracks_.end() ? nullptr : it->second;
    }

    std::shared_ptr<Track> getOrCreateTrack(const FullTrackName& fullTrackName)
    {
        auto [it, inserted] = tracks_.try_emplace(fullTrackName.trackName);
        if (inserted) {
            it->second = std::make_shared<Track>();
            it->second->trackNamespace_ = fullTrackName.trackNamespace;
            it->second->trackId_ = fullTrackName.trackName;
            MOQ_LOG_INFO("[NAMESPACE] ns:{} insert track {}", name_, it->second->trackId_);
        }
        return it->second;
    }

    bool eraseTrack(std::string_view trackId)
    {
        MOQ_LOG_INFO("[NAMESPACE] ns:{} erase track {}", name_, trackId);
        return tracks_.erase(std::string(trackId)) > 0;
    }

    const std::unordered_map<std::string, std::unique_ptr<NamespaceNode>>& children() const
    {
        return children_;
    }

    const std::unordered_map<std::string, std::shared_ptr<Track>>& tracks() const
    {
        return tracks_;
    }

    std::unordered_map<std::string, std::shared_ptr<Track>>& tracks()
    {
        return tracks_;
    }

    template <typename F>
    void traverse(F&& visitor, const std::string& parentPath)
    {
        traverseImpl(visitor, parentPath);
    }

private:
    template <typename F>
    void traverseImpl(F& visitor, const std::string& parentPath)
    {
        std::string currentPath = parentPath.empty() ? name_ : parentPath + "/" + name_;
        visitor(*this, currentPath);
        for (auto& [childName, childNode] : children_) {
            childNode->traverseImpl(visitor, currentPath);
        }
    }

    std::string name_;
    std::unordered_map<std::string, std::unique_ptr<NamespaceNode>> children_;
    std::unordered_map<std::string, std::shared_ptr<Track>> tracks_;

public:
    struct NamespacePublisher
    {
        MoqSession* session = nullptr;
        uint64_t requestId = 0;
    };

    std::unordered_map<std::string, std::shared_ptr<MoqBizTrack>> bizTracks_;
    std::vector<NamespaceSubscriber> nsSubscribers_;
    std::vector<NamespacePublisher> namespacePublishers_;
};

MoqNamespaceManager::MoqNamespaceManager() : root_(std::make_unique<NamespaceNode>("")) {}

MoqNamespaceManager::~MoqNamespaceManager() = default;

bool MoqNamespaceManager::eraseNode(const NamespacePath& path)
{
    if (path.empty()) {
        return false;
    }

    std::lock_guard<std::shared_mutex> lk(mu_);
    NamespaceNode* parent = root_.get();
    for (size_t i = 0; i + 1 < path.size(); ++i) {
        parent = parent->getChild(path[i]);
        if (!parent) {
            return false;
        }
    }
    return parent->eraseChild(path.back());
}

bool MoqNamespaceManager::pruneEmptyUpwards(const NamespacePath& path)
{
    std::lock_guard<std::shared_mutex> lk(mu_);
    return pruneEmptyUpwardsUnlock(path);
}

void MoqNamespaceManager::pruneTrackIfEmpty(const FullTrackName& fullTrackName, const std::shared_ptr<Track>& expectedTrack)
{
    if (!expectedTrack || fullTrackName.trackName.empty()) {
        return;
    }

    std::lock_guard<std::shared_mutex> lk(mu_);
    auto* node = findNodeUnlocked(fullTrackName.trackNamespace.trackNamespace);
    auto track = node ? node->getTrack(fullTrackName.trackName) : nullptr;
    if (track != expectedTrack || !track->empty()) {
        return;
    }

    node->eraseTrack(fullTrackName.trackName);
    pruneEmptyUpwardsUnlock(fullTrackName.trackNamespace.trackNamespace);
}

bool MoqNamespaceManager::pruneEmptyUpwardsUnlock(const NamespacePath& path)
{
    if (path.empty()) {
        return false;
    }

    std::vector<NamespaceNode*> nodes;
    nodes.reserve(path.size() + 1);

    NamespaceNode* cur = root_.get();
    nodes.push_back(cur);

    for (const auto& seg : path) {
        cur = cur->getChild(seg);
        if (!cur) {
            return false;
        }
        nodes.push_back(cur);
    }

    for (int i = static_cast<int>(path.size()); i >= 1; --i) {
        NamespaceNode* node = nodes[i];
        NamespaceNode* parent = nodes[i - 1];
        if (!node->empty()) {
            break;
        }
        parent->eraseChild(path[i - 1]);
    }
    return true;
}

std::shared_ptr<Track> MoqNamespaceManager::findTrack(const FullTrackName& fullTrackName) const
{
    if (fullTrackName.trackName.empty()) {
        return nullptr;
    }

    std::shared_lock<std::shared_mutex> lk(mu_);
    auto* node = findNodeUnlocked(fullTrackName.trackNamespace.trackNamespace);
    return node ? node->getTrack(fullTrackName.trackName) : nullptr;
}

std::shared_ptr<Track> MoqNamespaceManager::ensureTrack(const FullTrackName& fullTrackName)
{
    std::lock_guard<std::shared_mutex> lk(mu_);
    auto& node = ensureNodeUnlocked(fullTrackName.trackNamespace.trackNamespace);
    return node.getOrCreateTrack(fullTrackName);
}

bool MoqNamespaceManager::eraseTrack(const NamespacePath& leafPath, std::string_view trackId)
{
    std::lock_guard<std::shared_mutex> lk(mu_);
    auto* node = findNodeUnlocked(leafPath);
    return node ? node->eraseTrack(trackId) : false;
}

bool MoqNamespaceManager::eraseTrackAndPrune(const NamespacePath& leafPath, std::string_view trackId)
{
    if (!eraseTrack(leafPath, trackId)) {
        return false;
    }
    return pruneEmptyUpwards(leafPath);
}

std::shared_ptr<Track> MoqNamespaceManager::setTrackPublisher(const Publish& publish, MoqSession* pub, const PublisherExtInfo& publisherExtInfo)
{
    const FullTrackName& fullTrackName = publish.fullTrackName;
    std::shared_ptr<Track> track;
    {
        std::lock_guard<std::shared_mutex> lk(mu_);
        const NamespacePath& leafPath = fullTrackName.trackNamespace.trackNamespace;
        auto& node = ensureNodeUnlocked(leafPath);
        track = node.getOrCreateTrack(fullTrackName);
        if (!track->setPublisher(publish, pub, publisherExtInfo)) {
            return nullptr;
        }

        publishNewTrackToSubscribers(track, publish);
    }
    MOQ_LOG_INFO("[Namespace][set_track_publisher] ftn:{}", fullTrackName.describe());
    return track;
}

size_t MoqNamespaceManager::removePublishers(const FullTrackName& fullTrackName, const PublisherFilter& filter, const PublisherRemoveEvent& event)
{
    if (filter.empty()) {
        MOQ_LOG_WARN("[Namespace][remove_publishers] reject empty filter, ftn:{}", fullTrackName.describe());
        return 0;
    }

    std::lock_guard<std::shared_mutex> lk(mu_);
    auto* node = findNodeUnlocked(fullTrackName.trackNamespace.trackNamespace);
    if (!node) {
        return 0;
    }

    if (fullTrackName.trackName.empty()) {
        return 0;
    }
    auto track = node->getTrack(fullTrackName.trackName);
    if (!track || !filter.matches(track->publisher_)) {
        return 0;
    }

    MoqSession* publisherSession = track->publisher_.session;
    const uint64_t requestId = track->publisher_.requestId;
    PublisherRemoveEvent resolvedEvent = event;
    if (resolvedEvent.publishDone) {
        resolvedEvent.publishDone->requestId = requestId;
    }
    track->removePublisher(resolvedEvent);
    if (event.clearSessionContext && publisherSession) {
        publisherSession->getPubTrack().erase(requestId);
    }
    if (track->empty()) {
        node->eraseTrack(fullTrackName.trackName);
    }
    pruneEmptyUpwardsUnlock(fullTrackName.trackNamespace.trackNamespace);
    return 1;
}

bool MoqNamespaceManager::addTrackSubscriber(const Subscribe& subscribe, MoqSession* sub, const SubscribeExtInfo& subscribeExtInfo)
{
    const NamespacePath& leafPath = subscribe.fullTrackName.trackNamespace.trackNamespace;
    std::shared_ptr<Track> track;
    bool added = false;
    {
        std::lock_guard<std::shared_mutex> lk(mu_);
        auto& node = ensureNodeUnlocked(leafPath);
        track = node.getOrCreateTrack(subscribe.fullTrackName);
        added = track->addSubscriber(sub, subscribe, subscribeExtInfo);
        if (!added && track->empty()) {
            node.eraseTrack(subscribe.fullTrackName.trackName);
            pruneEmptyUpwardsUnlock(leafPath);
        }
    }
    if (added) {
        track->notifyPublisherForward();
    }
    return added;
}

bool MoqNamespaceManager::updateTrackSubscriber(const FullTrackName& fullTrackName,
                                                MoqSession* sub,
                                                uint64_t requestId,
                                                const SubscribeUpdate& subscribeUpdate)
{
    auto track = findTrack(fullTrackName);
    if (!track) {
        MOQ_LOG_WARN("[Namespace][update_track_subscriber] track not found, ftn:{} requestId:{}", fullTrackName.describe(), requestId);
        return false;
    }
    const bool updated = track->updateSubscriber(sub, requestId, subscribeUpdate);
    if (updated) {
        track->notifyPublisherForward();
    }
    return updated;
}

std::shared_ptr<Track> MoqNamespaceManager::addTrackFetcher(const Fetch& fetch, MoqSession* session, MoqSession* publisher)
{
    const FullTrackName& fullTrackName = fetch.range.fullTrackName;

    auto track = ensureTrack(fullTrackName);
    if (!track->addFetcher(session, fetch)) {
        pruneTrackIfEmpty(fullTrackName, track);
        return nullptr;
    }
    // A namespace announcement routes this FETCH without establishing a live publication.
    if (!track->publisher_.session)
        track->setFetchPublisher(publisher);
    return track;
}

bool MoqNamespaceManager::notifyFetchOk(MoqSession* session, const FullTrackName& fullTrackName, const FetchOk& fetchOk)
{
    auto track = findTrack(fullTrackName);
    if (!track) {
        return false;
    }

    const bool notified = track->notifyFetchOk(session, fetchOk);
    pruneTrackIfEmpty(fullTrackName, track);
    return notified;
}

size_t MoqNamespaceManager::removeFetchers(const FullTrackName& fullTrackName, const FetcherFilter& filter, const FetcherRemoveEvent& event)
{
    auto track = findTrack(fullTrackName);
    if (!track) {
        return 0;
    }

    const size_t removed = track->removeFetchers(filter, event);
    pruneTrackIfEmpty(fullTrackName, track);
    return removed;
}

bool MoqNamespaceManager::isNamespaceSubscriber(const FullTrackName& fullTrackName, MoqSession* sub) const
{
    std::shared_lock<std::shared_mutex> lk(mu_);
    const NamespacePath& leafPath = fullTrackName.trackNamespace.trackNamespace;
    auto* node = findNodeUnlocked(leafPath);
    if (!node || !sub) {
        return false;
    }

    auto track = node->getTrack(fullTrackName.trackName);
    if (!track) {
        return false;
    }

    for (const auto& subscriber : track->subscribers_) {
        if (subscriber.session == sub) {
            return subscriber.isNamespaceSubscribe;
        }
    }
    return false;
}

bool MoqNamespaceManager::addNamespaceSubscriber(const SubscribeNamespace& subscribeNamespace,
                                                 MoqSession* sub,
                                                 const SubscribeExtInfo& subscribeExtInfo)
{
    std::lock_guard<std::shared_mutex> lk(mu_);
    auto& node = ensureNodeUnlocked(subscribeNamespace.trackNamespacePrefix.trackNamespace);
    for (auto& subscriber : node.nsSubscribers_) {
        if (subscriber.session == sub && subscriber.requestId == subscribeNamespace.requestId) {
            return true;
        }
    }
    NamespaceSubscriber subscriber;
    subscriber.session = sub;
    subscriber.requestId = subscribeNamespace.requestId;
    subscriber.haveSentSubOk = true;
    subscriber.seqTimestamp = subscribeExtInfo.seqTimestamp;
    subscriber.discoveryOnly = subscribeNamespace.discoveryOnly;
    subscriber.forward = subscribeNamespace.forward;
    node.nsSubscribers_.push_back(subscriber);
    return true;
}

size_t MoqNamespaceManager::removeSubscribers(const FullTrackName& fullTrackName, const SubscriberFilter& filter, const SubscriberRemoveEvent& event)
{
    if (filter.empty()) {
        MOQ_LOG_WARN("[Namespace][remove_subscribers] reject empty filter, ftn:{}", fullTrackName.describe());
        return 0;
    }

    std::lock_guard<std::shared_mutex> lk(mu_);
    auto* node = findNodeUnlocked(fullTrackName.trackNamespace.trackNamespace);
    if (!node) {
        return 0;
    }

    size_t removedCount = 0;
    if (fullTrackName.trackName.empty()) {
        auto& subscribers = node->nsSubscribers_;
        std::vector<NamespaceSubscriber> removedNamespaceSubscribers;
        for (auto it = subscribers.begin(); it != subscribers.end();) {
            if (!filter.matches(*it)) {
                ++it;
                continue;
            }
            removedNamespaceSubscribers.push_back(*it);
            it = subscribers.erase(it);
            ++removedCount;
        }

        for (const auto& subscriber : removedNamespaceSubscribers) {
            if (event.shouldClearSessionContext() && subscriber.session) {
                subscriber.session->getSubNamespace().erase(subscriber.requestId);
            }

        }
    }
    else {
        auto track = node->getTrack(fullTrackName.trackName);
        if (!track) {
            return 0;
        }
        removedCount = track->removeSubscribers(filter, event);
        if (removedCount > 0 && track->empty()) {
            node->eraseTrack(fullTrackName.trackName);
        }
    }

    if (removedCount > 0) {
        pruneEmptyUpwardsUnlock(fullTrackName.trackNamespace.trackNamespace);
    }
    return removedCount;
}

void MoqNamespaceManager::rejectPendingSubscribers(const FullTrackName& fullTrackName, RequestErrorCode error)
{
    std::lock_guard<std::shared_mutex> lk(mu_);
    const auto& path = fullTrackName.trackNamespace.trackNamespace;
    auto* node = findNodeUnlocked(path);
    if (!node)
        return;
    if (auto track = node->getTrack(fullTrackName.trackName)) {
        track->rejectPendingSubscribers(fullTrackName, error);
        if (track->empty()) {
            node->eraseTrack(fullTrackName.trackName);
            pruneEmptyUpwardsUnlock(path);
        }
    }
}

void MoqNamespaceManager::sendExistingNamespaces(const TrackNamespace& prefix, MoqSession* session, uint64_t requestId)
{
    std::shared_lock<std::shared_mutex> lock(mu_);
    auto* node = findNodeUnlocked(prefix.trackNamespace);
    if (!node)
        return;
    TrackNamespace suffix;
    std::function<void(NamespaceNode*)> visit = [&](NamespaceNode* current) {
        if (!current->namespacePublishers_.empty())
            session->sendNamespace(requestId, suffix, false);
        for (auto& [segment, child] : current->children()) {
            suffix.trackNamespace.push_back(segment);
            visit(child.get());
            suffix.trackNamespace.pop_back();
        }
    };
    visit(node);
}

void MoqNamespaceManager::notifyNamespaceUnlocked(const TrackNamespace& name, bool done)
{
    const auto& path = name.trackNamespace;
    auto* node = root_.get();
    for (size_t depth = 0; node; ++depth) {
        for (const auto& sub : node->nsSubscribers_) {
            if (!sub.discoveryOnly || !sub.session)
                continue;
            TrackNamespace suffix;
            suffix.trackNamespace.assign(path.begin() + depth, path.end());
            sub.session->sendNamespace(sub.requestId, suffix, done);
        }
        if (depth == path.size())
            break;
        node = node->getChild(path[depth]);
    }
}

void MoqNamespaceManager::publishExistingTracksToSubscriber(const TrackNamespace& trackNamespace, MoqSession* session, bool forward)
{
    std::lock_guard<std::shared_mutex> lk(mu_);
    NamespaceNode* node = findNodeUnlocked(trackNamespace.trackNamespace);
    if (!node || !session) {
        return;
    }
    std::function<void(NamespaceNode*)> visit = [&](NamespaceNode* cur) {
        for (auto& [trackName, track] : cur->tracks()) {
            if (!track->publisher_.session || track->publisher_.session == session) {
                continue;
            }
            FullTrackName fullTrackName;
            fullTrackName.trackNamespace = track->trackNamespace_;
            fullTrackName.trackName = track->trackId_;
            auto subscriberIt = std::find_if(track->subscribers_.begin(), track->subscribers_.end(),
                                             [session](const TrackSubscriber& subscriber) { return subscriber.session == session; });
            if (subscriberIt != track->subscribers_.end()) {
                MOQ_LOG_INFO("[Namespace][publish_existing_tracks_to_subscriber] skip existing subscriber, ftn:{}, session:{}",
                             fullTrackName.describe(), session->logPreffix_);
                continue;
            }
            Publish publish;
            publish.fullTrackName = fullTrackName;
            publish.trackAlias = track->alias_;  // todo mock alias
            publish.groupOrder = GroupOrder::OldestFirst;
            publish.forward = forward;
            publish.properties = track->publisher_.properties;
            publish.largest = track->publisher_.largest;
            RelayParameters publishParams;
            if (track->getPublishParamsCache(publishParams)) {
                publish.params = publishParams;
            }
            session->sendPublish(publish);
        }
        for (auto& [childName, child] : cur->children()) {
            visit(child.get());
        }
    };
    visit(node);
}

MoqSession* MoqNamespaceManager::queryPublisher(const FullTrackName& fullTrackName, const PublisherFilter& filter)
{
    auto track = findTrack(fullTrackName);
    return track && filter.matches(track->publisher_) ? track->publisher_.session : nullptr;
}

RequestErrorCode MoqNamespaceManager::addNamespacePublisher(const PublishNamespace& publishNamespace, MoqSession* publisher)
{
    if (!publisher || publishNamespace.trackNamespace.empty()) {
        return RequestErrorCode::INTERNAL_ERROR;
    }

    std::lock_guard<std::shared_mutex> lk(mu_);
    auto& node = ensureNodeUnlocked(publishNamespace.trackNamespace.trackNamespace);
    auto& publishers = node.namespacePublishers_;
    const auto current = std::find_if(publishers.begin(), publishers.end(), [publisher](const NamespaceNode::NamespacePublisher& entry) {
        return entry.session == publisher;
    });
    if (current != publishers.end()) {
        if (current->requestId == publishNamespace.requestId) {
            return RequestErrorCode::NO_ERROR;
        }
        MOQ_LOG_WARN("[Namespace][add_namespace_publisher] session already published namespace, ns:{} existingRequestId:{} incomingRequestId:{} session:{}",
                     publishNamespace.trackNamespace.describe(), current->requestId, publishNamespace.requestId, publisher->logPreffix_);
        return RequestErrorCode::UNINTERESTED;
    }

    publishers.push_back({publisher, publishNamespace.requestId});
    if (publishers.size() == 1)
        notifyNamespaceUnlocked(publishNamespace.trackNamespace, false);
    MOQ_LOG_INFO("[Namespace][add_namespace_publisher] ns:{} requestId:{} session:{}", publishNamespace.trackNamespace.describe(),
                 publishNamespace.requestId, publisher->logPreffix_);
    return RequestErrorCode::NO_ERROR;
}

bool MoqNamespaceManager::removeNamespacePublisher(const TrackNamespace& trackNamespace, MoqSession* publisher, uint64_t requestId)
{
    if (!publisher || trackNamespace.empty()) {
        return false;
    }

    std::lock_guard<std::shared_mutex> lk(mu_);
    auto* node = findNodeUnlocked(trackNamespace.trackNamespace);
    if (!node) {
        return false;
    }

    auto& publishers = node->namespacePublishers_;
    const auto oldSize = publishers.size();
    publishers.erase(std::remove_if(publishers.begin(), publishers.end(), [publisher, requestId](const NamespaceNode::NamespacePublisher& entry) {
                         return entry.session == publisher && entry.requestId == requestId;
                     }),
                     publishers.end());
    if (publishers.size() == oldSize) {
        return false;
    }
    if (publishers.empty())
        notifyNamespaceUnlocked(trackNamespace, true);
    pruneEmptyUpwardsUnlock(trackNamespace.trackNamespace);
    MOQ_LOG_INFO("[Namespace][remove_namespace_publisher] ns:{} requestId:{} session:{}", trackNamespace.describe(), requestId,
                 publisher->logPreffix_);
    return true;
}

MoqSession* MoqNamespaceManager::queryNamespacePublisher(const TrackNamespace& trackNamespace) const
{
    auto publishers = queryNamespacePublishers(trackNamespace);
    // queryNamespacePublishers() walks from the root toward the requested
    // namespace. Preserve this legacy single-result API's closest-prefix
    // behavior by returning the last matching publisher.
    return publishers.empty() ? nullptr : publishers.back();
}

std::vector<MoqSession*> MoqNamespaceManager::queryNamespacePublishers(const TrackNamespace& trackNamespace) const
{
    std::shared_lock<std::shared_mutex> lk(mu_);
    const NamespaceNode* current = root_.get();
    std::vector<MoqSession*> publishers;
    const auto appendPublishers = [&publishers](const NamespaceNode* node) {
        for (const auto& entry : node->namespacePublishers_) {
            if (!entry.session || !entry.session->isSetupOk() || !entry.session->hasConnection()) {
                continue;
            }
            if (std::find(publishers.begin(), publishers.end(), entry.session) == publishers.end()) {
                publishers.push_back(entry.session);
            }
        }
    };
    if (const auto* exact = findNodeUnlocked(trackNamespace.trackNamespace)) {
        appendPublishers(exact);
        if (!publishers.empty())
            return publishers;
    }
    appendPublishers(current);
    for (const auto& segment : trackNamespace.trackNamespace) {
        current = current->getChild(segment);
        if (!current) {
            break;
        }
        appendPublishers(current);
    }
    return publishers;
}

MoqNamespaceManager::NamespaceNode* MoqNamespaceManager::findNodeUnlocked(const NamespacePath& path) const
{
    const NamespaceNode* cur = root_.get();
    for (const auto& seg : path) {
        auto* child = cur->getChild(seg);
        if (!child) {
            return nullptr;
        }
        cur = child;
    }
    return const_cast<NamespaceNode*>(cur);
}

MoqNamespaceManager::NamespaceNode& MoqNamespaceManager::ensureNodeUnlocked(const NamespacePath& path)
{
    NamespaceNode* cur = root_.get();
    for (const auto& seg : path) {
        cur = &cur->getOrCreateChild(seg);
    }
    return *cur;
}

void MoqNamespaceManager::publishNewTrackToSubscribers(const std::shared_ptr<Track>& track, const Publish& sourcePublish)
{
    NamespaceNode* cur = root_.get();
    const auto& path = sourcePublish.fullTrackName.trackNamespace.trackNamespace;
    for (size_t depth = 0; cur; ++depth) {
        for (auto& subscriber : cur->nsSubscribers_) {
            if (subscriber.discoveryOnly || !subscriber.session || subscriber.session == track->publisher_.session || subscriber.haveSentSubError ||
                !subscriber.haveSentSubOk) {
                continue;
            }
            Publish publish;
            publish.fullTrackName = sourcePublish.fullTrackName;
            publish.trackAlias = track->alias_;
            publish.groupOrder = GroupOrder::OldestFirst;
            publish.forward = subscriber.forward;
            publish.properties = track->publisher_.properties;
            publish.largest = track->publisher_.largest;
            RelayParameters publishParams;
            if (track->getPublishParamsCache(publishParams)) {
                publish.params = publishParams;
            }
            subscriber.session->sendPublish(publish);
        }
        if (depth == path.size())
            break;
        cur = cur->getChild(path[depth]);
    }
}

std::shared_ptr<MoqBizTrack> MoqNamespaceManager::addBizEndpoint(const FullTrackName& name, MoqSession& session, StreamId streamId)
{
    const auto roomPath = MoqUtil::bizRoomPath(name);
    if (!roomPath || !streamId) {
        return nullptr;
    }

    std::lock_guard<std::shared_mutex> lock(mu_);
    auto& tracks = ensureNodeUnlocked(*roomPath).bizTracks_;
    auto [it, inserted] = tracks.try_emplace(name.trackName);
    if (inserted) {
        it->second = std::make_shared<MoqBizTrack>();
    }
    it->second->addEndpoint(session, streamId);
    return it->second;
}

void MoqNamespaceManager::removeBizEndpoint(const FullTrackName& name, MoqSession& session, StreamId streamId)
{
    const auto roomPath = MoqUtil::bizRoomPath(name);
    if (!roomPath) {
        return;
    }

    std::lock_guard<std::shared_mutex> lock(mu_);
    auto* room = findNodeUnlocked(*roomPath);
    if (!room) {
        return;
    }

    const auto it = room->bizTracks_.find(name.trackName);
    if (it != room->bizTracks_.end() && it->second->removeEndpoint(session, streamId) && it->second->empty()) {
        room->bizTracks_.erase(it);
        pruneEmptyUpwardsUnlock(*roomPath);
    }
}
