// SPDX-License-Identifier: MIT
#include "transport/io/Socket.h"
#include "transport/io/Address.h"
#ifndef _WIN32
#include <netinet/in.h>
#include <unistd.h>
#else
#include <WinSock2.h>
#define close closesocket
#endif
#include <fcntl.h>
#include <strings.h>
#include <sys/time.h>
#include <unistd.h>

int Socket::createUdpSocket()
{
    int s = socket(AF_INET, SOCK_DGRAM, 0);
    return s;
}
int Socket::createTcpSocket()
{
    return 0;
}

bool Socket::bind(int socket, const Address& address, bool reuse)
{
    struct sockaddr_in addr = address.getAddr();
    /*set SO_REUSEPORT*/
    int opt = 1;
    if (reuse) {
        if (setsockopt(socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == 0 &&
            setsockopt(socket, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) == 0 && setsockopt(socket, SOL_SOCKET, SO_TIMESTAMP, &opt, sizeof(opt))) {
            perror("setsockopt");
        }
    }
    if (::bind(socket, (const sockaddr*)&addr, sizeof(sockaddr)) == 0) {
        return true;
    }
    perror("bind");
    return false;
}

bool Socket::bind2(int socket, const Address& address)
{
    struct sockaddr_in addr = address.getAddr();
    uint64_t startTime = Util::timeMilli();
    while (Util::timeMilli() - startTime < 1000) {
        if (::bind(socket, (const sockaddr*)&addr, sizeof(sockaddr)) == 0) {
            return true;
        }
        else {
            continue;
        }
    }
    perror("bind");
    return false;
}

static void setnonblocking(int sockfd)
{
    int flag = fcntl(sockfd, F_GETFL, 0);  // Get flags.
    if (flag < 0) {
        perror("fcntl F_GETFL fail");
        return;
    }
    if (fcntl(sockfd, F_SETFL, flag | O_NONBLOCK) < 0) {  // Set flags.
        perror("fcntl F_SETFL fail");
    }
}

int Socket::udpConnect(const Address& address, const int port)
{
    struct sockaddr_in myAddr;
    int fd = socket(PF_INET, SOCK_DGRAM, 0);

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    setsockopt(fd, SOL_SOCKET, SO_TIMESTAMP, &opt, sizeof(opt));
    setnonblocking(fd);
    bzero(&myAddr, sizeof(myAddr));
    myAddr.sin_family = PF_INET;
    myAddr.sin_port = htons(port);
    myAddr.sin_addr.s_addr = INADDR_ANY;
    if (::bind(fd, (struct sockaddr*)&myAddr, sizeof(struct sockaddr)) == -1) {
        perror("bind");
        exit(1);
    }
    else {
        printf("IP and port bind success \n");
    }
    if (fd == -1)
        return -1;
    struct sockaddr_in addr = address.getAddr();

    ::connect(fd, (struct sockaddr*)&addr, sizeof(struct sockaddr_in));
    return fd;
}

int Socket::recvFrom(int socket, Address& address, char* buffer)
{
    struct sockaddr_in addr;
#ifndef _WIN32
    socklen_t len = sizeof(addr);
#else
    int len = sizeof(addr);
#endif
    int ret = recvfrom(socket, buffer, 16 * 1024, 0, (struct sockaddr*)&addr, &len);
    static uint64_t errorTimes = 0;
    if (ret < 0 && (errorTimes % 1000 == 0)) {
        errorTimes++;
    }
    if (ret > 0) {
        address = Address(addr, socket);
    }
    return ret;
}

int Socket::recvFrom(int socket, Address& address, char* buffer, const uint32_t size)
{
    struct sockaddr_in addr;
#ifndef _WIN32
    socklen_t len = sizeof(addr);
#else
    int len = sizeof(addr);
#endif
    int ret = recvfrom(socket, buffer, size, 0, (struct sockaddr*)&addr, &len);
    static uint64_t errorTimes = 0;
    if (ret < 0 && (errorTimes % 1000 == 0)) {
        errorTimes++;
    }
    if (ret > 0) {
        address = Address(addr, socket);
    }
    return ret;
}

int Socket::recvMsg(int socket, Address& address, char* buffer, uint64_t* receivedTimeUs)
{
    struct iovec iov;
    iov.iov_base = buffer;
    iov.iov_len = 1500;

    struct sockaddr_in addr;
#ifndef _WIN32
    socklen_t len = sizeof(addr);
#else
    int len = sizeof(addr);
#endif

    struct msghdr msg;
    memset(&msg, 0, sizeof(msg));
    msg.msg_name = &addr;
    msg.msg_namelen = len;
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;

    char ctrl[CMSG_SPACE(sizeof(struct timeval))];
    msg.msg_control = (caddr_t)ctrl;
    msg.msg_controllen = sizeof(ctrl);

    int ret = recvmsg(socket, &msg, 0);
    // if(ret < 0){
    //     MrtpLog("recvMsg error[%d] errorStr[%s] ret[%d]", errno, strerror(errno), ret);
    // }

    struct timeval tv;
    struct cmsghdr* cmsg = (struct cmsghdr*)&ctrl;

    if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_TIMESTAMP && cmsg->cmsg_len == CMSG_LEN(sizeof(tv))) {
        memcpy(&tv, CMSG_DATA(cmsg), sizeof(tv));
        *receivedTimeUs = tv.tv_sec * 1000000 + tv.tv_usec;
    }

    if (ret > 0) {
        address = Address(addr, socket);
    }
    return ret;
}

int Socket::recvMsg(int socket, Address& address, char* buffer, const uint32_t size, uint64_t* receivedTimeUs)
{
    struct iovec iov;
    iov.iov_base = buffer;
    iov.iov_len = size;

    struct sockaddr_in addr;
#ifndef _WIN32
    socklen_t len = sizeof(addr);
#else
    int len = sizeof(addr);
#endif

    struct msghdr msg;
    memset(&msg, 0, sizeof(msg));
    msg.msg_name = &addr;
    msg.msg_namelen = len;
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;

    char ctrl[CMSG_SPACE(sizeof(struct timeval))];
    msg.msg_control = (caddr_t)ctrl;
    msg.msg_controllen = sizeof(ctrl);

    int ret = recvmsg(socket, &msg, 0);
    // if(ret < 0){
    //     MrtpLog("recvMsg error[%d] errorStr[%s] ret[%d]", errno, strerror(errno), ret);
    // }

    struct timeval tv;
    struct cmsghdr* cmsg = (struct cmsghdr*)&ctrl;

    if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_TIMESTAMP && cmsg->cmsg_len == CMSG_LEN(sizeof(tv))) {
        memcpy(&tv, CMSG_DATA(cmsg), sizeof(tv));
        *receivedTimeUs = tv.tv_sec * 1000000 + tv.tv_usec;
    }

    if (ret > 0) {
        address = Address(addr, socket);
    }
    return ret;
}

int Socket::sendTo(int socket, const Address& address, char* buffer, uint32_t len)
{
    sockaddr_in addr = address.getAddr();
    int addrLen = sizeof(addr);
    int ret = sendto(socket, buffer, len, 0, (const sockaddr*)&addr, addrLen);
    if (ret <= 0) {
        // MrtpLog("sendTo error[%d] errorStr[%s] ret[%d]", errno, strerror(errno), ret);
        printf("%s\n", address.getAddrStr().c_str());
        perror("sendto:");
    }
    return ret;
}

void Socket::closeSocket(int fd)
{
    close(fd);
}