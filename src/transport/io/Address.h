// SPDX-License-Identifier: MIT
#ifndef _ADDRES_H_
#define _ADDRES_H_

#include "util/Util.h"

#include <smmintrin.h>
#include <sstream>
#include <stdint.h>
#include <string.h>
#include <string>
#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#else
#include <WinSock2.h>
#endif
#include <string.h>
#include <sys/types.h>
#include <vector>

class Address {
public:
    Address() {}
    Address(const std::string& ip, const short port, const int fd) : fd_(fd)
    {
        addrIn_.sin_family = AF_INET;
        addrIn_.sin_addr.s_addr = inet_addr(ip.c_str());
        addrIn_.sin_port = htons(port);
    }
    Address(const std::string& addrstr)
    {
        std::vector<std::string> tokens = Util::split(addrstr, ":");
        addrIn_.sin_family = AF_INET;
        addrIn_.sin_addr.s_addr = inet_addr(tokens[0].c_str());
        addrIn_.sin_port = htons(atoi(tokens[1].c_str()));
    }
    Address(const int fd) : fd_(fd)
    {
        addrIn_.sin_family = AF_INET;
        addrIn_.sin_addr.s_addr = INADDR_ANY;
        addrIn_.sin_port = htons(0);  // Port 0 requests an ephemeral port.
    }
    Address(const Address& addr)
    {
        addrIn_ = addr.addrIn_;
        fd_ = addr.getfd();
    }
    const Address& operator=(const Address& addr)
    {
        this->addrIn_ = addr.addrIn_;
        fd_ = addr.getfd();
        return *this;
    }
    Address(const std::string& address, const int fd) : fd_(fd)
    {
        std::vector<std::string> tokens = Util::split(address, ":");
        if (tokens.size() == 2) {
            addrIn_.sin_family = AF_INET;
            addrIn_.sin_addr.s_addr = inet_addr(tokens[0].c_str());
            addrIn_.sin_port = htons(atoi(tokens[1].c_str()));
        }
    }
    Address(const sockaddr_in& addr, const int fd) : fd_(fd)
    {
        addrIn_ = addr;
    }
    bool operator==(const Address& address)
    {
        struct sockaddr_in c = address.getAddr();
        return (c.sin_family == addrIn_.sin_family && c.sin_addr.s_addr == addrIn_.sin_addr.s_addr && c.sin_port == addrIn_.sin_port);
    }
    bool operator!=(const Address& address)
    {
        return !(*this == address);
    }
    virtual ~Address() {}
    virtual struct sockaddr_in getAddr() const
    {
        return addrIn_;
    }
    virtual std::string getAddrStr() const
    {
        std::stringstream ss;
        ss << inet_ntoa(addrIn_.sin_addr) << ":" << ntohs(addrIn_.sin_port);
        return ss.str();
    }
    virtual std::string getIp() const
    {
        return std::string(inet_ntoa(addrIn_.sin_addr));
    }
    virtual int getPort() const
    {
        return ntohs(addrIn_.sin_port);
    }
    virtual void resetPort(int fd)
    {
        // Get the assigned ephemeral port.
        struct sockaddr_in tempAddr;
        socklen_t tempLen = sizeof(tempAddr);
        getsockname(fd, (struct sockaddr*)&tempAddr, &tempLen);
        this->addrIn_ = tempAddr;
    }
    void setfd(int fd)
    {
        fd_ = fd;
    }
    int getfd() const
    {
        return fd_;
    }
    uint64_t getUin64bit() const
    {
        uint64_t bytes = 0;
        memcpy((uint8_t*)&bytes, &addrIn_.sin_port, 2);
        memcpy((uint8_t*)&bytes + 4, &addrIn_.sin_addr.s_addr, 4);
        return bytes;
    }
    sockaddr_in getSockAddrIn()
    {
        return addrIn_;
    }
    sockaddr getSockAddr()
    {
        struct sockaddr* addr = (struct sockaddr*)&addrIn_;
        return *addr;
    }

private:
    struct sockaddr_in addrIn_;
    int fd_;
};

#endif /*_ADDRES_H_**/