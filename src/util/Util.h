// SPDX-License-Identifier: MIT

#ifndef XRELAY_QUIC_SERVER_UTIL_H
#define XRELAY_QUIC_SERVER_UTIL_H

#include <map>
#include <stdint.h>
#include <string>
#include <vector>

typedef struct UrlInfo
{
    std::string url;
    std::string pro;
    std::string host;
    int port;
    std::string uri;
    std::map<std::string, std::string> param;
} UrlInfo;

class Util {
public:
    // static void stun_sha1(const uint8_t* msg, size_t len, size_t msg_len, uint8_t* sha, const void* key, size_t keylen, int padding);
    static uint32_t updateCrc32(uint32_t start, const void* buf, size_t len);
    static uint64_t timeMilli();
    static uint64_t timeMicro();
    static uint64_t timeSecond();
    static bool parseUrl(const std::string& url, UrlInfo& info);
    static std::vector<std::string> split(const std::string& str, const std::string& key);
    static std::string getMD5(const std::string& src);
    static int getMD5Hex(const uint8_t* data, size_t size, uint8_t* out);
    static std::string getDate(const std::string& format);
    static std::string base64Encode(const unsigned char* buffer, int length, bool newLine);
    static int base64Decode(const char* input, unsigned char** output, size_t* outputLen);
    static void deleteTmpFile(const std::string& path, uint64_t lasttime);
    // static void DeleteTmpFileBySpace(const std::string& path, uint64_t spaceLeft);
    static int getProcessNum(const std::string& name);
    static bool isDigital(const std::string& value);
    static uint64_t getDiskFreeSpace(const std::string& path);
    static std::vector<std::string> getLocalIp();
    static bool getSha1(const uint8_t* buffer, int len, uint8_t* out);
    // static std::vector<string> splitString(const std::string& str, const std::string& splitStr);
};

#endif  // XRELAY_QUIC_SERVER_UTIL_H
