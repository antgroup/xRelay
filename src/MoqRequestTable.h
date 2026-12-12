// SPDX-License-Identifier: MIT
#pragma once

#include "MStream.h"
#include "MoqMessageDef.h"
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <unordered_map>
#include <utility>

// One table per session, used only on the application reactor. RequestRegistry
// holds pending responses. These bindings live until the request stream ends.
class MoqRequestTable {
public:
    struct Entry
    {
        uint64_t requestId;
        StreamId streamId;
        bool includeProperties = true;
        bool sentGoAway = false;
        bool reissueOnClose = false;
        // Non-null while awaiting REQUEST_OK. Further changes coalesce here.
        std::unique_ptr<SubscribeUpdate> pendingUpdate;
    };

    bool bind(uint64_t id, StreamId stream, bool includeProperties = true)
    {
        if (byStream_.count(stream) || !byId_.emplace(id, Entry{id, stream, includeProperties}).second)
            return false;
        byStream_.emplace(stream, id);
        return true;
    }

    Entry* find(uint64_t id)
    {
        auto it = byId_.find(id);
        return it == byId_.end() ? nullptr : &it->second;
    }

    Entry* forStream(StreamId stream)
    {
        auto it = byStream_.find(stream);
        return it == byStream_.end() ? nullptr : find(it->second);
    }

    bool includeProperties(uint64_t id) const
    {
        auto it = byId_.find(id);
        return it == byId_.end() || it->second.includeProperties;
    }

    std::optional<Entry> take(uint64_t id)
    {
        auto node = byId_.extract(id);
        if (node.empty())
            return std::nullopt;
        byStream_.erase(node.mapped().streamId);
        return std::move(node.mapped());
    }

    std::optional<Entry> takeForStream(StreamId stream)
    {
        auto it = byStream_.find(stream);
        return it == byStream_.end() ? std::nullopt : take(it->second);
    }

    bool empty() const
    {
        return byId_.empty();
    }

    void clear()
    {
        byStream_.clear();
        byId_.clear();
        peerRanges_.clear();
    }

    // Peer IDs are even and can arrive out of order on different streams.
    // Remember completed, rejected and update IDs until the session ends.
    bool rememberPeerId(uint64_t id)
    {
        const auto sequence = id >> 1;
        auto next = peerRanges_.upper_bound(sequence);
        auto prev = next == peerRanges_.begin() ? peerRanges_.end() : std::prev(next);
        if ((id & 1) || (prev != peerRanges_.end() && prev->second >= sequence))
            return false;
        uint64_t last = sequence;
        if (next != peerRanges_.end() && next->first == sequence + 1) {
            last = next->second;
            peerRanges_.erase(next);
        }
        if (prev != peerRanges_.end() && prev->second + 1 == sequence)
            prev->second = last;
        else
            peerRanges_.emplace(sequence, last);
        return true;
    }

    size_t peerRangeCount() const
    {
        return peerRanges_.size();
    }

private:
    std::unordered_map<uint64_t, Entry> byId_;
    std::unordered_map<StreamId, uint64_t> byStream_;
    std::map<uint64_t, uint64_t> peerRanges_;
};
