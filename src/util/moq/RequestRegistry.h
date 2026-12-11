// SPDX-License-Identifier: MIT
#pragma once

#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

template <typename RequestId, typename Key, typename Context>
class RequestRegistry {
public:
    enum class AddResult {
        Added,
        DuplicateRequestId,
        DuplicateKey,
    };

    struct Entry
    {
        RequestId requestId;
        std::optional<Key> dedupKey;
        Context context;
    };

    struct DeferredEntry
    {
        Key dedupKey;
        Context context;
    };

    AddResult addPending(const RequestId& requestId, Context context)
    {
        return addPendingImpl(requestId, std::nullopt, std::move(context));
    }

    AddResult addPending(const RequestId& requestId, const Key& dedupKey, Context context)
    {
        return addPendingImpl(requestId, std::optional<Key>{dedupKey}, std::move(context));
    }

    AddResult addDeferred(const Key& dedupKey, Context context)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (requestIdByKey_.find(dedupKey) != requestIdByKey_.end() || deferredByKey_.find(dedupKey) != deferredByKey_.end()) {
            return AddResult::DuplicateKey;
        }
        deferredByKey_.emplace(dedupKey, std::move(context));
        return AddResult::Added;
    }

    std::vector<DeferredEntry> takeDeferred()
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

    std::optional<Entry> take(const RequestId& requestId)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = pendingById_.find(requestId);
        if (it == pendingById_.end()) {
            return std::nullopt;
        }

        Entry entry = std::move(it->second);
        if (entry.dedupKey) {
            requestIdByKey_.erase(*entry.dedupKey);
        }
        pendingById_.erase(it);
        return entry;
    }

    template <typename Predicate>
    std::vector<Entry> takePendingIf(Predicate matches)
    {
        std::vector<Entry> taken;
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = pendingById_.begin(); it != pendingById_.end();) {
            if (!matches(it->second.context)) {
                ++it;
                continue;
            }
            if (it->second.dedupKey)
                requestIdByKey_.erase(*it->second.dedupKey);
            taken.push_back(std::move(it->second));
            it = pendingById_.erase(it);
        }
        return taken;
    }

    std::optional<Entry> find(const RequestId& requestId) const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = pendingById_.find(requestId);
        if (it == pendingById_.end()) {
            return std::nullopt;
        }
        return it->second;
    }

    std::optional<Entry> findByKey(const Key& key) const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto id = requestIdByKey_.find(key);
        if (id == requestIdByKey_.end())
            return std::nullopt;
        return pendingById_.at(id->second);
    }

    bool contains(const Key& dedupKey) const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return requestIdByKey_.find(dedupKey) != requestIdByKey_.end() || deferredByKey_.find(dedupKey) != deferredByKey_.end();
    }

    size_t size() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return pendingById_.size() + deferredByKey_.size();
    }

private:
    AddResult addPendingImpl(const RequestId& requestId, std::optional<Key> dedupKey, Context context)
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

    mutable std::mutex mutex_;
    std::unordered_map<RequestId, Entry> pendingById_;
    std::unordered_map<Key, RequestId> requestIdByKey_;
    std::unordered_map<Key, Context> deferredByKey_;
};
