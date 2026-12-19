// SPDX-License-Identifier: MIT
#ifndef _SOCKET_H__
#define _SOCKET_H__

#include "transport/io/Address.h"
#include <stdint.h>
#ifndef _WIN32
#include <sys/socket.h>
#else
#include <WinSock2.h>
#endif

#include <sys/types.h> /* See NOTES */

class Socket {
public:
    Socket();
    virtual ~Socket();
    static int createUdpSocket();
    static int createTcpSocket();
    static void closeSocket(int fd);
    static bool bind(int socket, const Address& address, bool reuse = false);
    static bool bind2(int socket, const Address& address);
    static int udpConnect(const Address& address, const int port);
    static int recvFrom(int socket, Address& address, char* buffer);
    static int recvFrom(int socket, Address& address, char* buffer, const uint32_t size);
    static int recvMsg(int socket, Address& address, char* buffer, uint64_t* receivedTimeUs);
    static int recvMsg(int socket, Address& address, char* buffer, const uint32_t size, uint64_t* receivedTimeUs);
    static int sendTo(int socket, const Address& address, char* buffer, uint32_t len);
};

#endif  //_SOCKET_H__