// SPDX-License-Identifier: MIT
#pragma once
#include <bitset>
#include <cstdint>
#include <mutex>

inline uint64_t ConnShardId(uint64_t id)
{
    return id >> 16;
}

class ConnIdPool {
public:
    explicit ConnIdPool(uint32_t shard) : shard_(shard) {}

    uint64_t acquire()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (size_t local = 1; local < used_.size(); ++local) {
            if (!used_[local]) {
                used_.set(local);
                return (static_cast<uint64_t>(shard_) << 16) | local;
            }
        }
        return 0;
    }

    void release(uint64_t id)
    {
        const auto local = id & 0xffff;
        std::lock_guard<std::mutex> lock(mutex_);
        if (ConnShardId(id) == shard_ && local && local < used_.size())
            used_.reset(local);
    }

private:
    const uint32_t shard_;
    std::mutex mutex_;
    std::bitset<1024> used_;
};
