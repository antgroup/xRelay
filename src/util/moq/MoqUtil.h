// SPDX-License-Identifier: MIT
#ifndef MOQ_UTIL_H
#define MOQ_UTIL_H

#include <byteswap.h>
#include <chrono>
#include <cstdint>
#include <fcntl.h>
#include <fstream>
#include <libgen.h>
#include <limits.h>
#include <limits>
#include <net/if.h>
#include <netdb.h>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "CJsonObject.hpp"
#include "MoqLogger.h"
#include "MoqMessageDef.h"
#include <xquic_typedef.h>

#define XQC_VINT_MASK ((1 << 6) - 1)
#define xqc_cpymem(dst, src, n) (((unsigned char*)memcpy(dst, src, n)) + (n))

constexpr uint64_t kEightByteLimit = (UINT64_C(1) << (7 * 8)) - 1;
constexpr AbsoluteLocation kLocationMin;
constexpr AbsoluteLocation kLocationMax{kEightByteLimit, kEightByteLimit};
constexpr uint8_t SG_HAS_EXTENSIONS = 0x1;
constexpr uint8_t SG_SUBGROUP_VALUE = 0x2;
constexpr uint8_t SG_HAS_SUBGROUP_ID = 0x4;
constexpr uint8_t SG_HAS_END_OF_GROUP = 0x8;
constexpr uint8_t SG_PRIORITY_NOT_PRESENT = 0x20;
constexpr uint64_t PARAM_KEY_SEQ_TIMESTAMP = 0xA3;

class MoqSession;

class MoqUtil {
public:
    static std::optional<std::vector<std::string>> bizRoomPath(const FullTrackName& fullTrackName);

    static int64_t currentTimeMillis()
    {
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    }

    static int64_t currentTimeMicros()
    {
        return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    }

    // FNV-1a 64-bit hash, stable across platforms,
    // for mapping strings to deterministic 64-bit keys.
    static uint64_t hashString(const std::string& str)
    {
        constexpr uint64_t kFnvOffsetBasis = 1469598103934665603ULL;
        constexpr uint64_t kFnvPrime = 1099511628211ULL;
        uint64_t hash = kFnvOffsetBasis;
        for (const unsigned char ch : str) {
            hash ^= ch;
            hash *= kFnvPrime;
        }
        return hash;
    }

    // Encode six-character IDs in base36 (0-9a-z), with 36^6, approximately 2.18e9, possible values.
    // hash6: map FNV-1a to six base36 characters, stable across Relays for the same string (track-level subscription/cascade identity).
    static std::string hash6(const std::string& str)
    {
        constexpr char kBase36[] = "0123456789abcdefghijklmnopqrstuvwxyz";
        constexpr uint64_t kMod = 2176782336ULL;  // 36^6
        uint64_t v = hashString(str) % kMod;
        std::string out(6, '0');
        for (int i = 5; i >= 0; --i) {
            out[i] = kBase36[v % 36];
            v /= 36;
        }
        return out;
    }

    // random6: generate six random base36 characters as a per-publication instance nonce.
    static std::string random6()
    {
        constexpr char kBase36[] = "0123456789abcdefghijklmnopqrstuvwxyz";
        constexpr uint64_t kMod = 2176782336ULL;  // 36^6
        uint64_t v = randomUint64() % kMod;
        std::string out(6, '0');
        for (int i = 5; i >= 0; --i) {
            out[i] = kBase36[v % 36];
            v /= 36;
        }
        return out;
    }

    static std::optional<uint64_t> extractSeqTimestamp(const Parameters& params)
    {
        for (const auto& param : params) {
            if (param.key != PARAM_KEY_SEQ_TIMESTAMP) {
                continue;
            }

            neb::CJsonObject obj;
            if (!obj.Parse(param.asString)) {
                MOQ_LOG_WARN("[MoqUtil][extractSeqTimestamp] parse failed:{}", param.asString);
                return std::nullopt;
            }

            uint64_t seqTimestamp = 0;
            if (!obj.Get("seqTimestamp", seqTimestamp)) {
                MOQ_LOG_WARN("[MoqUtil][extractSeqTimestamp] have no seqTimestamp");
                return std::nullopt;
            }
            if (seqTimestamp == 0) {
                MOQ_LOG_WARN("[MoqUtil][extractSeqTimestamp] invalid zero seqTimestamp");
                return std::nullopt;
            }
            return seqTimestamp;
        }
        return std::nullopt;
    }

    static void upsertSeqTimestamp(Parameters& params, uint64_t seqTimestamp)
    {
        for (size_t i = 0; i < params.size(); ++i) {
            const auto& param = params.at(i);
            if (param.key != PARAM_KEY_SEQ_TIMESTAMP) {
                continue;
            }

            neb::CJsonObject obj;
            if (!param.asString.empty()) {
                obj.Parse(param.asString);
            }
            uint64_t oldSeqTimestamp = 0;
            if (obj.Get("seqTimestamp", oldSeqTimestamp)) {
                obj.Replace("seqTimestamp", static_cast<uint64>(seqTimestamp));
            }
            else {
                obj.Add("seqTimestamp", static_cast<uint64>(seqTimestamp));
            }
            params.modifyString(i, obj.ToString());
            return;
        }

        neb::CJsonObject obj;
        obj.Add("seqTimestamp", static_cast<uint64>(seqTimestamp));
        params.insertParam(Parameter(PARAM_KEY_SEQ_TIMESTAMP, obj.ToString()));
    }

    static std::string getExecDir()
    {
        char path[PATH_MAX];
        ssize_t len = readlink("/proc/self/exe", path, sizeof(path) - 1);
        if (len != -1) {
            path[len] = '\0';
            return std::string(dirname(path));
        }
        return ".";
    }

    static bool checkMsgAllowed(MoqMsgType type)
    {
        switch (type) {
            case MoqMsgType::CLIENT_SETUP:
            case MoqMsgType::SERVER_SETUP:
            case MoqMsgType::PUBLISH_NAMESPACE:
            case MoqMsgType::PUBLISH:
            case MoqMsgType::SUBSCRIBE:
            case MoqMsgType::PUBLISH_DONE:
            case MoqMsgType::UNSUBSCRIBE:
                return true;

            default:
                return false;
        }
        return false;
    }

    static void printBinary(const uint8_t* buf, size_t bufLen, const char* prefix = nullptr)
    {
        // if (!buf || buf_len == 0) {
        //     printf("%s<empty buffer>\n", prefix ? prefix : "");
        //     return;
        // }

        // for (size_t i = 0; i < buf_len; ++i) {
        //     // Insert a newline every 16 bytes, except before the first byte.
        //     if (i % 16 == 0) {
        //         if (i != 0) putchar('\n');
        //         if (prefix) printf("%s", prefix);
        //     } else if (i % 8 == 0) {
        //         putchar(' ');  // Group every eight bytes with a space.
        //     }
        //     putchar(' ');  // Space between bytes.

        //     // Print each byte in binary, from most significant to least significant bit.
        //     for (int j = 7; j >= 0; --j) {
        //         putchar((buf[i] >> j) & 0x1 ? '1' : '0');
        //     }
        // }
        // putchar('\n');
        // putchar('\n');
    }

    static uint64_t getDraftMajorVersion(uint64_t version)
    {
        if (version & 0x00ff0000) {
            return (version & 0x00ff0000) >> 16;
        }
        else {
            return (version & 0x0000ffff);
        }
    }

    static SubscribeRange toSubscribeRange(std::optional<AbsoluteLocation> start,
                                           std::optional<AbsoluteLocation> end,
                                           LocationType locType,
                                           std::optional<AbsoluteLocation> largest)
    {
        SubscribeRange result;
        result.end = kLocationMax;
        switch (locType) {
            case LocationType::NextGroupStart:
                result.start.group = (largest.has_value() ? largest->group + 1 : kLocationMin.group);
                result.start.object = 0;
                break;
            case LocationType::LargestObject:
                result.start.group = largest.value_or(kLocationMin).group;
                result.start.object = largest ? largest->object + 1 : kLocationMin.object;
                break;
            case LocationType::AbsoluteRange:
                // moxygen uses exclusive end objects, so no need to subtract 1 here
                result.end = *end;
            case LocationType::AbsoluteStart:
                result.start.group = start->group;
                result.start.object = start->object;
                if (largest && result.start < *largest) {
                    result.start = AbsoluteLocation{largest->group, largest->object + 1};
                }
                break;
            case LocationType::LargestGroup:
                result.start.group = largest.value_or(kLocationMin).group;
                result.start.object = 0;
                break;
        }
        return result;
    }

    static SubscribeRange toSubscribeRange(const Subscribe& sub, std::optional<AbsoluteLocation> largest)
    {
        std::optional<AbsoluteLocation> end;
        if (sub.endGroup > 0) {
            end = AbsoluteLocation({sub.endGroup, 0});
        }
        return toSubscribeRange(sub.start, end, sub.locType, std::move(largest));
    }

    static bool isValidSubgroupType(uint64_t version, uint64_t streamType)
    {
        if ((streamType & 0x10) == 0) {  // subgroup bit
            return false;
        }
        if ((streamType & 0x06) == 0x06) {  // invalid subgroup type
            return false;
        }
        const uint64_t max = version == kNativeMoqVersion ? 0x7D : 0x1D;
        return (streamType <= max);
    }

    static SubgroupOptions getSubgroupOptions(uint64_t version, StreamType streamType)
    {
        SubgroupOptions options;
        auto streamTypeInt = static_cast<int>(streamType);
        auto majorVersion = MoqUtil::getDraftMajorVersion(version);

        options.hasExtensions = streamTypeInt & SG_HAS_EXTENSIONS;
        options.subgroupIdFormat = streamTypeInt & SG_HAS_SUBGROUP_ID  ? SubgroupIDFormat::Present :
                                   (streamTypeInt & SG_SUBGROUP_VALUE) ? SubgroupIDFormat::FirstObject :
                                                                         SubgroupIDFormat::Zero;
        options.hasEndOfGroup = static_cast<int>(streamType) & SG_HAS_END_OF_GROUP;
        // In Draft 15+, check if priority is not present
        if (majorVersion >= 15) {
            options.priorityPresent = !(streamTypeInt & SG_PRIORITY_NOT_PRESENT);
        }
        return options;
    }

    static StreamType
    getSubgroupStreamType(uint64_t version, SubgroupIDFormat format, bool includeExtensions, bool endOfGroup, bool priorityPresent = true)
    {
        auto majorVersion = MoqUtil::getDraftMajorVersion(version);
        return StreamType(static_cast<int>(StreamType::SUBGROUP_HEADER_MASK) | (format == SubgroupIDFormat::Present ? SG_HAS_SUBGROUP_ID : 0) |
                          (format == SubgroupIDFormat::FirstObject ? SG_SUBGROUP_VALUE : 0) | (includeExtensions ? SG_HAS_EXTENSIONS : 0) |
                          (endOfGroup ? SG_HAS_END_OF_GROUP : 0) | (majorVersion >= 15 && !priorityPresent ? SG_PRIORITY_NOT_PRESENT : 0));
    }

    // Generate a random uint64 in the inclusive range [min, max].
    // Use a thread_local engine for thread safety without locking; default to the full uint64 range.
    static uint64_t randomUint64(uint64_t min = 0, uint64_t max = std::numeric_limits<uint64_t>::max())
    {
        if (min > max) {
            std::swap(min, max);
        }
        thread_local std::mt19937_64 engine{std::random_device{}()};
        if (min == 0 && max == std::numeric_limits<uint64_t>::max()) {
            return engine();
        }
        std::uniform_int_distribution<uint64_t> dist(min, max);
        return dist(engine);
    }
};

#endif
