// SPDX-License-Identifier: MIT
#ifndef QUIC_UTIL_H
#define QUIC_UTIL_H

#include <byteswap.h>
#include <cstring>
#include <netdb.h>
#include <string>

#include <xquic_typedef.h>

#define XQC_VINT_MASK ((1 << 6) - 1)
#define xqc_cpymem(dst, src, n) (((unsigned char*)memcpy(dst, src, n)) + (n))
#define XQC_MOQ_MSG_LENGTH_FIXED_SIZE 2

class QuicUtil {
public:
    static int readVint(const unsigned char* p, const unsigned char* end, uint64_t* valp)
    {
        uint64_t val;

        if (p >= end) {
            return 0;
        }

        switch (*p >> 6u) {
            case 0:
                *valp = *p;
                return 1;

            case 1:
                if (p + 1 >= end) {
                    return 0;
                }
                *valp = (p[0] & XQC_VINT_MASK) << 8 | p[1];
                return 2;

            case 2:
                if (p + 3 >= end) {
                    return 0;
                }
                *valp = (p[0] & XQC_VINT_MASK) << 24 | p[1] << 16 | p[2] << 8 | p[3] << 0;
                return 4;

            default:
                if (p + 7 >= end) {
                    return 0;
                }
                memcpy(&val, p, 8);
#if __BYTE_ORDER == __LITTLE_ENDIAN
                val = bswap_64(val);
#endif
                val &= (1ULL << 62) - 1;
                *valp = val;
                return 8;
        }
    }

    static uint16_t readVarintLength(const uint8_t* p, uint64_t* valp)
    {
        *valp = ((uint16_t)p[0] << 8) | (uint16_t)p[1];
        return XQC_MOQ_MSG_LENGTH_FIXED_SIZE;
    }

    static size_t getVarintLen(uint64_t n)
    {
        if (n < 64) {
            return 1;
        }

        if (n < 16384) {
            return 2;
        }

        if (n < 1073741824) {
            return 4;
        }

        return 8;
    }

    static uint8_t* writeVarint(uint8_t* p, uint64_t value)
    {
        uint8_t* rv;
        if (value < 64) {
            *p++ = (uint8_t)value;
            return p;
        }

        if (value < 16384) {
            rv = writeUint16be(p, (uint16_t)value);
            *p |= 0x40;
            return rv;
        }

        if (value < 1073741824) {
            rv = writeUint32be(p, (uint32_t)value);
            *p |= 0x80;
            return rv;
        }

        if (value >= 4611686018427387904ULL) {
            return NULL;
        }

        rv = writeUint64be(p, value);
        *p |= 0xc0;
        return rv;
    }

    // The protocol uses a 16-bit length.
    static uint8_t* writeVarintLength(uint8_t* p, uint64_t value)
    {
        p[0] = (uint8_t)((value >> 8) & 0xff);
        p[1] = (uint8_t)(value & 0xff);
        return p + XQC_MOQ_MSG_LENGTH_FIXED_SIZE;
    }

    static inline uint8_t* writeUint64be(uint8_t* p, uint64_t n)
    {
        n = bswap_64(n);
        return xqc_cpymem(p, (const uint8_t*)&n, sizeof(n));
    }

    static inline uint8_t* writeUint48be(uint8_t* p, uint64_t n)
    {
        n = bswap_64(n);
        return xqc_cpymem(p, ((const uint8_t*)&n) + 2, 6);
    }

    static inline uint8_t* writeUint32be(uint8_t* p, uint32_t n)
    {
        n = htonl(n);
        return xqc_cpymem(p, (const uint8_t*)&n, sizeof(n));
    }

    static inline uint8_t* writeUint24be(uint8_t* p, uint32_t n)
    {
        n = htonl(n);
        return xqc_cpymem(p, ((const uint8_t*)&n) + 1, 3);
    }

    static inline uint8_t* writeUint16be(uint8_t* p, uint16_t n)
    {
        n = htons(n);
        return xqc_cpymem(p, (const uint8_t*)&n, sizeof(n));
    }

    static inline uint8_t* writeUint8be(uint8_t* p, uint8_t n)
    {
        *p = n;
        return p + 1;
    }

    static inline uint8_t readUint8be(const uint8_t* p, const uint8_t* end, uint8_t* out)
    {
        if (p >= end) {
            return 0;
        }
        *out = *p;
        return 1;
    }
};

#endif