// SPDX-License-Identifier: MIT
#pragma once

#include <cstddef>
#include <cstdint>

namespace ShardCid {
inline constexpr size_t kCidLen = 12;
inline constexpr size_t kPrefixLen = 2;
inline constexpr uint8_t kFirstByteMask = 0xe0;
inline constexpr uint8_t kFirstByteValue = 0x80;
inline constexpr uint8_t kShardMask = 0x1f;
inline constexpr uint8_t kSecondByteMagic = 0xa5;
inline constexpr int kMaxShardCount = kShardMask + 1;

inline bool EncodePrefix(uint8_t* cid, size_t cidLen, int shard)
{
    if (!cid || cidLen < kPrefixLen || shard < 0 || shard >= kMaxShardCount)
        return false;
    cid[0] = static_cast<uint8_t>(kFirstByteValue | shard);
    cid[1] = kSecondByteMagic;
    return true;
}

inline bool DecodeShard(const uint8_t* dcid, size_t dcidLen, size_t cidLen, int shardCount, int& shardOut)
{
    if (!dcid || dcidLen != cidLen || cidLen < kPrefixLen || shardCount <= 0 || shardCount > kMaxShardCount)
        return false;
    if ((dcid[0] & kFirstByteMask) != kFirstByteValue || dcid[1] != kSecondByteMagic)
        return false;
    const int shard = dcid[0] & kShardMask;
    if (shard >= shardCount)
        return false;
    shardOut = shard;
    return true;
}
}  // namespace ShardCid
