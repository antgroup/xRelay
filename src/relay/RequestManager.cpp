// SPDX-License-Identifier: MIT
#include "relay/RequestManager.h"

uint64_t RequestManager::allocateId()
{
    const auto id = nextId_;
    nextId_ += 2;
    return id;
}

bool RequestManager::bind(uint64_t id, StreamId stream, bool includeProperties)
{
    if (requestIdByStream_.count(stream) || !bindingsById_.emplace(id, Binding{id, stream, includeProperties}).second)
        return false;
    requestIdByStream_.emplace(stream, id);
    return true;
}

RequestManager::Binding* RequestManager::binding(uint64_t id)
{
    auto it = bindingsById_.find(id);
    return it == bindingsById_.end() ? nullptr : &it->second;
}

RequestManager::Binding* RequestManager::bindingForStream(StreamId stream)
{
    auto it = requestIdByStream_.find(stream);
    return it == requestIdByStream_.end() ? nullptr : binding(it->second);
}

bool RequestManager::includeProperties(uint64_t id) const
{
    auto it = bindingsById_.find(id);
    return it == bindingsById_.end() || it->second.includeProperties;
}

std::optional<RequestManager::Binding> RequestManager::unbind(uint64_t id)
{
    auto node = bindingsById_.extract(id);
    if (node.empty())
        return std::nullopt;
    requestIdByStream_.erase(node.mapped().streamId);
    return std::move(node.mapped());
}

std::optional<RequestManager::Binding> RequestManager::unbindStream(StreamId stream)
{
    auto it = requestIdByStream_.find(stream);
    return it == requestIdByStream_.end() ? std::nullopt : unbind(it->second);
}

bool RequestManager::streamsEmpty() const
{
    return bindingsById_.empty();
}

void RequestManager::clearStreams()
{
    requestIdByStream_.clear();
    bindingsById_.clear();
    peerIdRanges_.clear();
}

bool RequestManager::acceptPeerId(uint64_t id)
{
    const auto sequence = id >> 1;
    auto next = peerIdRanges_.upper_bound(sequence);
    auto prev = next == peerIdRanges_.begin() ? peerIdRanges_.end() : std::prev(next);
    if ((id & 1) || (prev != peerIdRanges_.end() && prev->second >= sequence))
        return false;
    uint64_t last = sequence;
    if (next != peerIdRanges_.end() && next->first == sequence + 1) {
        last = next->second;
        peerIdRanges_.erase(next);
    }
    if (prev != peerIdRanges_.end() && prev->second + 1 == sequence)
        prev->second = last;
    else
        peerIdRanges_.emplace(sequence, last);
    return true;
}

size_t RequestManager::peerRangeCount() const
{
    return peerIdRanges_.size();
}

RequestManager::AddResult RequestManager::addPending(uint64_t requestId, RequestContext context)
{
    return addPendingImpl(requestId, std::nullopt, std::move(context));
}

RequestManager::AddResult RequestManager::addPending(uint64_t requestId, const RequestKey& dedupKey, RequestContext context)
{
    return addPendingImpl(requestId, std::optional<RequestKey>{dedupKey}, std::move(context));
}

RequestManager::AddResult RequestManager::addDeferred(const RequestKey& dedupKey, RequestContext context)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (requestIdByKey_.find(dedupKey) != requestIdByKey_.end() || deferredByKey_.find(dedupKey) != deferredByKey_.end()) {
        return AddResult::DuplicateKey;
    }
    deferredByKey_.emplace(dedupKey, std::move(context));
    return AddResult::Added;
}

std::vector<RequestManager::DeferredEntry> RequestManager::takeDeferred()
{
    std::vector<DeferredEntry> deferred;
    std::lock_guard<std::mutex> lock(mutex_);
    deferred.reserve(deferredByKey_.size());
    for (auto& [key, context] : deferredByKey_) {
        deferred.push_back(DeferredEntry{key, std::move(context)});
    }
    deferredByKey_.clear();
    return deferred;
}

std::optional<RequestManager::Entry> RequestManager::takePending(uint64_t requestId)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = pendingById_.find(requestId);
    if (it == pendingById_.end()) {
        return std::nullopt;
    }

    return extractPending(it);
}

std::optional<RequestManager::Cancelled> RequestManager::cancelPending(uint64_t requestId)
{
    auto pending = takePending(requestId);
    if (!pending)
        return std::nullopt;
    auto binding = unbind(requestId);
    return Cancelled{std::move(*pending), binding ? std::optional<StreamId>{binding->streamId} : std::nullopt};
}

std::optional<RequestManager::Entry> RequestManager::findPending(uint64_t requestId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = pendingById_.find(requestId);
    if (it == pendingById_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<RequestManager::Entry> RequestManager::findPending(const RequestKey& key) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto id = requestIdByKey_.find(key);
    if (id == requestIdByKey_.end())
        return std::nullopt;
    return pendingById_.at(id->second);
}

bool RequestManager::contains(const RequestKey& dedupKey) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return requestIdByKey_.find(dedupKey) != requestIdByKey_.end() || deferredByKey_.find(dedupKey) != deferredByKey_.end();
}

size_t RequestManager::size() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return pendingById_.size() + deferredByKey_.size();
}

RequestManager::Entry RequestManager::extractPending(PendingMap::iterator it)
{
    Entry entry = std::move(it->second);
    if (entry.dedupKey)
        requestIdByKey_.erase(*entry.dedupKey);
    pendingById_.erase(it);
    return entry;
}

RequestManager::AddResult RequestManager::addPendingImpl(uint64_t requestId, std::optional<RequestKey> dedupKey, RequestContext context)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (pendingById_.find(requestId) != pendingById_.end()) {
        return AddResult::DuplicateRequestId;
    }
    if (dedupKey && (requestIdByKey_.find(*dedupKey) != requestIdByKey_.end() || deferredByKey_.find(*dedupKey) != deferredByKey_.end())) {
        return AddResult::DuplicateKey;
    }

    if (dedupKey) {
        requestIdByKey_.emplace(*dedupKey, requestId);
    }
    pendingById_.emplace(requestId, Entry{requestId, std::move(dedupKey), std::move(context)});
    return AddResult::Added;
}
