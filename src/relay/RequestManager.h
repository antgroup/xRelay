// SPDX-License-Identifier: MIT
#pragma once

#include "relay/RelayTypes.h"
#include "transport/Stream.h"
#include <map>
#include <mutex>
#include <unordered_map>

// One instance per session. Response completion releases pending state;
// stream bindings survive until the corresponding request stream ends.
class RequestManager {
public:
    explicit RequestManager(uint64_t firstId = 0) : nextId_(firstId) {}
    uint64_t nextId() const
    {
        return nextId_;
    }
    uint64_t allocateId();

    struct SubscribeContext
    {
        Subscribe subscribe;
        std::optional<uint64_t> replacedRequestId;
    };
    struct PublishContext
    {
        Publish publish;
        TrackAlias sourceAlias;
        uint64_t seqTimestamp;
    };
    struct FetchRequestContext
    {
        Fetch fetch;
    };
    using RequestContext = std::variant<SubscribeContext, PublishContext, FetchRequestContext>;
    using RequestKey = std::string;

    struct Binding
    {
        uint64_t requestId;
        StreamId streamId;
        bool includeProperties = true;
        bool sentGoAway = false;
        bool reissueOnClose = false;
        // Non-null while awaiting REQUEST_OK. Further changes coalesce here.
        std::unique_ptr<SubscribeUpdate> pendingUpdate;
    };
    bool bind(uint64_t id, StreamId stream, bool includeProperties = true);
    Binding* binding(uint64_t id);
    Binding* bindingForStream(StreamId stream);
    bool includeProperties(uint64_t id) const;
    std::optional<Binding> unbind(uint64_t id);
    std::optional<Binding> unbindStream(StreamId stream);
    bool streamsEmpty() const;
    void clearStreams();
    // Peer IDs are even and can arrive out of order on different streams.
    // Remember completed, rejected and update IDs until the session ends.
    bool acceptPeerId(uint64_t id);
    size_t peerRangeCount() const;

    enum class AddResult {
        Added,
        DuplicateRequestId,
        DuplicateKey,
    };
    struct Entry
    {
        uint64_t requestId;
        std::optional<RequestKey> dedupKey;
        RequestContext context;
    };
    struct Cancelled
    {
        Entry pending;
        std::optional<StreamId> streamId;
    };
    struct DeferredEntry
    {
        RequestKey dedupKey;
        RequestContext context;
    };
    AddResult addPending(uint64_t requestId, RequestContext context);
    AddResult addPending(uint64_t requestId, const RequestKey& dedupKey, RequestContext context);
    AddResult addDeferred(const RequestKey& dedupKey, RequestContext context);
    std::vector<DeferredEntry> takeDeferred();
    std::optional<Entry> takePending(uint64_t requestId);
    // A mismatched response must leave the request and its deduplication key intact.
    template <typename T>
    std::optional<T> takePending(uint64_t requestId)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = pendingById_.find(requestId);
        if (it == pendingById_.end() || !std::holds_alternative<T>(it->second.context))
            return std::nullopt;
        return std::get<T>(extractPending(it).context);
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
            taken.push_back(extractPending(it++));
        }
        return taken;
    }

    // A late timeout must leave an already accepted request stream alive.
    std::optional<Cancelled> cancelPending(uint64_t requestId);

    std::optional<Entry> findPending(uint64_t requestId) const;
    std::optional<Entry> findPending(const RequestKey& key) const;
    bool contains(const RequestKey& dedupKey) const;
    size_t size() const;

private:
    using PendingMap = std::unordered_map<uint64_t, Entry>;
    Entry extractPending(PendingMap::iterator it);
    AddResult addPendingImpl(uint64_t requestId, std::optional<RequestKey> dedupKey, RequestContext context);
    uint64_t nextId_;
    std::unordered_map<uint64_t, Binding> bindingsById_;
    std::unordered_map<StreamId, uint64_t> requestIdByStream_;
    std::map<uint64_t, uint64_t> peerIdRanges_;
    mutable std::mutex mutex_;
    PendingMap pendingById_;
    std::unordered_map<RequestKey, uint64_t> requestIdByKey_;
    std::unordered_map<RequestKey, RequestContext> deferredByKey_;
};
