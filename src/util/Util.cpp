// SPDX-License-Identifier: MIT

#include "util/Util.h"
#include <dirent.h>
#include <fstream>
#include <ifaddrs.h>
#include <iomanip>
#include <net/if.h>
#include <netdb.h>
#include <openssl/base64.h>
#include <openssl/bio.h>
#include <openssl/md5.h>
#include <openssl/sha.h>
#include <sstream>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/vfs.h>
#include <unistd.h>

using namespace std;

static const uint32_t kCrc32Polynomial = 0xEDB88320;

static uint32_t* loadCrc32Table()
{
    static uint32_t kCrc32Table[256];
    for (uint32_t i = 0; i < sizeof(kCrc32Table) / sizeof(uint32_t); ++i) {
        uint32_t c = i;
        for (size_t j = 0; j < 8; ++j) {
            if (c & 1) {
                c = kCrc32Polynomial ^ (c >> 1);
            }
            else {
                c >>= 1;
            }
        }
        kCrc32Table[i] = c;
    }
    return kCrc32Table;
}

uint32_t Util::updateCrc32(uint32_t start, const void* buf, size_t len)
{
    static uint32_t* kCrc32Table = loadCrc32Table();

    uint32_t c = start ^ 0xFFFFFFFF;
    const uint8_t* u = static_cast<const uint8_t*>(buf);
    for (size_t i = 0; i < len; ++i) {
        c = kCrc32Table[(c ^ u[i]) & 0xFF] ^ (c >> 8);
    }
    return c ^ 0xFFFFFFFF;
}

// void Util::stun_sha1(const uint8_t* msg, size_t len, size_t msg_len, uint8_t* sha, const void* key, size_t keylen, int padding)
// {
//     uint16_t fakelen = htons(msg_len);
//     uint8_t pad_char[64] = {0};

// #if (OPENSSL_VERSION_NUMBER < 0x10100000L) || (defined(LIBRESSL_VERSION_NUMBER) && LIBRESSL_VERSION_NUMBER < 0x2070000fL)
//     HMAC_CTX stackctx;
//     HMAC_CTX* ctx = &stackctx;
//     HMAC_CTX_init(ctx);
// #else
//     HMAC_CTX* ctx = HMAC_CTX_new();
// #endif /* OPENSSL_VERSION_NUMBER */

//     HMAC_Init_ex(ctx, key, keylen, EVP_sha1(), NULL);
//     HMAC_Update(ctx, msg, 2);
//     HMAC_Update(ctx, (unsigned char*)&fakelen, 2);
//     HMAC_Update(ctx, msg + 4, len - 28);

//     /* RFC 3489 specifies that the message's size should be 64 bytes,
//        and \x00 padding should be done */
//     if (padding && ((len - 24) % 64) > 0) {
//         uint16_t pad_size = 64 - ((len - 24) % 64);

//         HMAC_Update(ctx, pad_char, pad_size);
//     }

//     HMAC_Final(ctx, sha, NULL);

// #if (OPENSSL_VERSION_NUMBER < 0x10100000L) || (defined(LIBRESSL_VERSION_NUMBER) && LIBRESSL_VERSION_NUMBER < 0x2070000fL)
//     HMAC_CTX_cleanup(ctx);
// #else
//     HMAC_CTX_free(ctx);
// #endif /* OPENSSL_VERSION_NUMBER */
// }

uint64_t Util::timeMilli()
{
    return timeMicro() / 1000;
}

uint64_t Util::timeMicro()
{
    struct timeval tv{};
    struct timezone tz{};
    gettimeofday(&tv, &tz);
    return tv.tv_sec * 1000000 + tv.tv_usec;
}

uint64_t Util::timeSecond()
{
    return timeMicro() / 1000000;
}

bool Util::parseUrl(const string& url, UrlInfo& info)
{
    bool hasUri;
    info = {url, "", "", 0, ""};
    size_t pos = 0;
    if ((pos = url.find("://")) != string::npos) {
        info.pro = url.substr(0, pos);
        pos += 3;
        size_t p1 = url.find(":", pos);
        if (p1 != string::npos) {
            info.host = url.substr(pos, p1 - pos);
            pos = p1 + 1;
            size_t p2 = url.find("/", pos);
            string portstr;
            if (p2 != string::npos) {
                portstr = url.substr(pos, p2 - pos);
                hasUri = true;
                pos = p2 + 1;
            }
            else {
                portstr = url.substr(pos, url.length() - pos);
            }
            for (auto c : portstr) {
                if (c < '0' || c > '9')
                    return false;
            }
            info.port = atoi(portstr.c_str());
            if (hasUri) {
                size_t p3 = url.find("?", pos);
                if (p3 == string::npos) {
                    info.uri = url.substr(pos, url.length() - pos);
                }
                else {
                }
            }
            return true;
        }
        else {
            return false;
        }
        // if (p2 != string::npos && p1 != string::npos) {
        //     if (p2 > p1) {
        //         info.host = url.substr(pos, (p1 - pos));
        //         p1++;
        //         string portstr = url.substr(p1, p2 - p1);
        //         for (auto c : portstr) {
        //             if (c < '0' || c > '9')
        //                 return false;
        //         }
        //         info.port = atoi(portstr.c_str());
        //     }
        // }
        // if (p1 == string::npos) {
        //     info.host = url.substr(pos, p2 - pos);
        // }
        // if (p2 != string::npos) {
        //     info.uri = url.substr(p2 + 1, url.length() - p2);
        // }
        // std::vector<std::string> tokens = Util::split(url, "?");
        // if (tokens.size() > 1) {
        //     std::vector<std::string> kvs = Util::split(tokens[1], "&");
        //     for (auto a : kvs) {
        //         std::vector<std::string> kv = Util::split(a, "=");
        //         if (kv.size() == 2) {
        //             info.param[kv[0]] = kv[1];
        //         }
        //     }
        // }
        // return false;
    }
    return false;
}

std::vector<std::string> Util::split(const std::string& str, const std::string& key)
{
    std::vector<std::string> res;
    size_t pos = str.find(key);
    if (pos != std::string::npos) {
        std::string v = str.substr(0, pos);
        res.push_back(v);
        std::string left = str.substr(pos + key.size());
        std::vector<std::string> r = split(left, key);
        for (auto a : r) {
            res.push_back(a);
        }
    }
    else {
        res.push_back(str);
    }
    return res;
}

std::string Util::getMD5(const std::string& src)
{
    unsigned char buf[17] = {0};
    MD5((const unsigned char*)src.c_str(), src.length(), buf);
    // md5_t md5_st;
    // memset(&md5_st, 0, sizeof(md5_st));
    // MD5_init(&md5_st);
    // MD5_process(&md5_st, (const void*)src.data(), (unsigned int)src.length());
    // MD5_finish(&md5_st, buf);
    std::string result;
    result.resize(32);
    char* index = (char*)result.data();
    for (int i = 0; i < 16; i++) {
        sprintf(index + i * 2, "%02x", buf[i]);
    }
    return result;
}

int Util::getMD5Hex(const uint8_t* data, size_t size, uint8_t* out)
{
    MD5((const unsigned char*)data, size, out);
    // md5_t md5_st;
    // memset(&md5_st, 0, sizeof(md5_st));
    // MD5_init(&md5_st);
    // MD5_process(&md5_st, (const void*)src.data(), (unsigned int)src.length());
    // MD5_finish(&md5_st, buf);
    return 16;
}

std::string Util::getDate(const std::string& format)
{
    char buffer[20];
    time_t now = time(nullptr);
    tm time;
    localtime_r(&now, &time);
    strftime(buffer, sizeof(buffer), format.c_str(), &time);
    return buffer;
}

std::string Util::base64Encode(const unsigned char* buffer, int length, bool newLine)
{
    size_t base64Len = (length + 2) / 3 * 4;
    if (base64Len == 0) {
        return "";
    }
    std::string ret;
    ret.resize(base64Len);
    EVP_EncodeBlock((unsigned char*)ret.data(), buffer, length);
    return ret;
    // BIO* bmem = NULL;
    // BIO* b64 = NULL;
    // BUF_MEM* bptr;

    // b64 = BIO_new(BIO_f_base64());
    // if (!newLine) {
    //     BIO_set_flags(b64, BIO_FLAGS_BASE64_NO_NL);
    // }
    // bmem = BIO_new(BIO_s_mem());
    // b64 = BIO_push(b64, bmem);
    // BIO_write(b64, buffer, length);
    // BIO_flush(b64);
    // BIO_get_mem_ptr(b64, &bptr);
    // BIO_set_close(b64, BIO_NOCLOSE);
    // BIO_get_m
    // char* buff = (char*)malloc(bptr->length + 1);
    // memcpy(buff, bptr->data, bptr->length);
    // buff[bptr->length] = 0;
    // BIO_free_all(b64);
    // std::string ret(buff);
    // free(buff);
    // return ret;
}

int Util::base64Decode(const char* input, unsigned char** output, size_t* outputLen)
{
    size_t inputLen = strlen(input);
    size_t maxLen = (inputLen / 4) * 3 + 3;
    *output = (unsigned char*)malloc(maxLen);
    if (!*output) {
        fprintf(stderr, "Memory allocation failed\n");
        return -1;
    }

    int len = EVP_DecodeBlock(*output, (const unsigned char*)input, inputLen);
    if (len < 0) {
        fprintf(stderr, "Decoding failed\n");
        free(*output);
        return -1;
    }

    while (inputLen > 0 && input[inputLen - 1] == '=') {
        inputLen--;
        len--;
    }

    *outputLen = (size_t)len;
    return 0;
}

void Util::deleteTmpFile(const std::string& path, uint64_t lasttime)
{
    DIR* dir = NULL;
    struct dirent* entry = NULL;
    dir = opendir(path.c_str());

    if (dir == nullptr) {
        return;
    }
    entry = readdir(dir);
    while (entry != nullptr) {
        if ((strcmp(entry->d_name, "..") != 0) && (strcmp(entry->d_name, ".") != 0)) {
            std::string filename = path + entry->d_name;
            struct stat st;
            if (stat(filename.c_str(), &st) == 0) {
                if (S_ISREG(st.st_mode)) {
                    if (::time(nullptr) - st.st_mtime > (int64_t)lasttime) {
                        if (remove(filename.c_str()) == 0) {
                        }
                        else {
                            // MINFO("remove file:" << filename << " falied " << strerror(errno));
                        }
                    }
                }
            }
        }
        // free(entry);
        entry = readdir(dir);
    }
    closedir(dir);
}

bool cmp(pair<uint64_t, std::string> a, pair<uint64_t, std::string> b)
{
    return a.first < b.first;
}

// void Util::DeleteTmpFileBySpace(const std::string& path, uint64_t spaceLeft)
// {
//     uint64_t left = getDiskFreeSpace("/");
//     if (left < spaceLeft) {
//         // MINFO("left space:" << left << " < config left space: " << spaceLeft << " now remove file!");
//     }
//     else {
//         return;
//     }
//     DIR* dir = NULL;
//     struct dirent* entry = NULL;
//     struct stat statbuf;
//     vector<pair<uint64_t, std::string>> v;
//     dir = opendir(path.c_str());
//     if (dir == nullptr) {
//         // MINFO("open dir[" << path << "] failed [" << strerror(errno) << "]");
//         return;
//     }
//     entry = readdir(dir);
//     while (entry != nullptr) {
//         if ((strcmp(entry->d_name, "..") != 0) && (strcmp(entry->d_name, ".") != 0)) {
//             std::string filename = path + entry->d_name;
//             struct stat st;
//             if (stat(filename.c_str(), &st) == 0) {
//                 if (S_ISREG(st.st_mode)) {
//                     v.push_back(std::pair<uint64_t, std::string>(st.st_mtime, filename));
//                 }
//             }
//         }
//         entry = readdir(dir);
//     }
//     closedir(dir);
//     if (v.size() > 0) {
//         sort(v.begin(), v.end(), cmp);
//         do {
//             uint64_t left = getDiskFreeSpace("/");
//             if (left < spaceLeft) {
//                 vector<pair<uint64_t, std::string>>::iterator it = v.begin();
//                 if (it != v.end()) {
//                     {
//                         ofstream of(it->second);
//                         if (!of.is_open()) {
//                             // MWARN("file is opened by other [" << it->second << "]");
//                             continue;
//                         }
//                     }
//                     if (remove(it->second.c_str()) == 0) {
//                         // MINFO("remove file:" << it->second << " success");
//                     }
//                     else {
//                         // MINFO("remove file:" << it->second << " falied " << strerror(errno));
//                     }
//                 }
//                 else {
//                     break;
//                 }
//                 v.erase(it);
//             }
//             else {
//                 break;
//             }
//         } while (true);
//     }
// }

int Util::getProcessNum(const string& name)
{
    std::string cmd = "ps -ef|grep " + name + "|wc -l";
    FILE* fp = NULL;
    char buffer[100] = {0};
    fp = popen(cmd.c_str(), "r");
    if (fp) {
        int n = fread(buffer, 1, 100, fp);
        if (n > 1) {
            buffer[n - 1] = '\0';
            if (Util::isDigital(buffer)) {
                int num = atoi(buffer);
                if (num > 1) {
                    return (num - 2);
                }
            }
        }
        pclose(fp);
    }
    return 0;
}
bool Util::isDigital(const string& value)
{
    if (value.empty())
        return false;
    for (auto a : value) {
        if (!isdigit(a))
            return false;
    }
    return true;
}

uint64_t Util::getDiskFreeSpace(const std::string& path)
{
    struct statfs diskInfo;
    if (statfs(path.c_str(), &diskInfo) != 0)
        return 0;
    uint64_t totalBlocks = diskInfo.f_bsize;
    // uint64_t totalSize = totalBlocks * diskInfo.f_blocks;
    uint64_t freeSize = diskInfo.f_bfree * totalBlocks;
    return freeSize >> 20;
}

std::vector<std::string> Util::getLocalIp()
{
    struct ifaddrs *ifaddr, *ifa;
    int family, s, n;
    char host[NI_MAXHOST];
    std::vector<std::string> ips;
    if (getifaddrs(&ifaddr) != -1) {
        for (ifa = ifaddr, n = 0; ifa != NULL; ifa = ifa->ifa_next, n++) {
            if (ifa->ifa_addr == NULL)
                continue;
            /* Skip interfaces which are not up and running */
            if (!((ifa->ifa_flags & IFF_UP) && (ifa->ifa_flags & IFF_RUNNING)))
                continue;
            if (ifa->ifa_flags & IFF_LOOPBACK)
                continue;

            family = ifa->ifa_addr->sa_family;
            if (family != AF_INET)
                continue;

            s = getnameinfo(ifa->ifa_addr, (family == AF_INET) ? sizeof(struct sockaddr_in) : sizeof(struct sockaddr_in6), host, NI_MAXHOST, NULL, 0,
                            NI_NUMERICHOST);
            if (s != 0) {
                continue;
            }
            /* Skip 0.0.0.0, :: and local scoped addresses  */
            if (!strcmp(host, "0.0.0.0") || !strcmp(host, "::") || !strncmp(host, "fe80:", 5))
                continue;

            if (!strcmp(ifa->ifa_name, "vmnet1") || !strcmp(ifa->ifa_name, "vmnet8"))
                continue;

            ips.push_back(host);
        }
        freeifaddrs(ifaddr);
    }
    return ips;
}

bool Util::getSha1(const uint8_t* buffer, int len, uint8_t* out)
{
    SHA1(buffer, len, out);
    return true;
}
