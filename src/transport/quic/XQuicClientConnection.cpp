// SPDX-License-Identifier: MIT
#include "transport/quic/XQuicClientConnection.h"
#include "transport/TransportLog.h"
#include "transport/quic/XQuicClient.h"
#include "transport/quic/XQuicConnectionStats.h"
#include <arpa/inet.h>
#include <cstring>
#include <unistd.h>

// Helper function to convert sockaddr to string
static std::string sockaddrToStr(const struct sockaddr* addr, socklen_t len)
{
    char buf[INET6_ADDRSTRLEN] = {};
    uint16_t port = 0;
    if (addr->sa_family == AF_INET) {
        const auto* s = reinterpret_cast<const struct sockaddr_in*>(addr);
        inet_ntop(AF_INET, &s->sin_addr, buf, sizeof(buf));
        port = ntohs(s->sin_port);
    }
    else if (addr->sa_family == AF_INET6) {
        const auto* s = reinterpret_cast<const struct sockaddr_in6*>(addr);
        inet_ntop(AF_INET6, &s->sin6_addr, buf, sizeof(buf));
        port = ntohs(s->sin6_port);
    }
    return std::string(buf) + ":" + std::to_string(port);
}

XQuicClientConnection::XQuicClientConnection(XQuicClientImpl* client,
                                             xqc_engine_t* engine,
                                             const xqc_cid_t* cid,
                                             xqc_connection_t* conn,
                                             uint64_t connId,
                                             moq::Version version)
    : Connection(connId, version), client_(client), engine_(engine), conn_(conn)
{
    if (cid) {
        memcpy(&cid_, cid, sizeof(xqc_cid_t));
    }
}

XQuicClientConnection::~XQuicClientConnection() {}

QuicStreamImpl* XQuicClientConnection::doCreateStreamShell(MCStreamType stype)
{
    if (!conn_ || closed_.load(std::memory_order_acquire)) {
        return nullptr;
    }
    return new QuicStreamImpl(this, stype);
}

bool XQuicClientConnection::doActivateStream(Stream* shell)
{
    if (!conn_ || closed_.load(std::memory_order_acquire)) {
        return false;
    }
    return static_cast<QuicStreamImpl*>(shell)->init(conn_);
}

void XQuicClientConnection::doCloseStream(Stream* stream)
{
    if (!stream) {
        return;
    }
    // Close the underlying xqc_stream; StreamCloseNotify handles deletion.
    static_cast<QuicStreamImpl*>(stream)->closeXqc();
}

void XQuicClientConnection::close()
{
    if (conn_ && !closed_.load(std::memory_order_acquire) && engine_) {
        closed_.store(true, std::memory_order_release);
        xqc_conn_close(engine_, &cid_);
    }
}

std::string XQuicClientConnection::getCidString()
{
    unsigned char* id = xqc_dcid_str(engine_, &cid_);
    return std::string((char*)id);
}

DatagramId XQuicClientConnection::sendDatagram(const uint8_t* data, size_t size)
{
    if (!conn_ || closed_.load(std::memory_order_acquire)) {
        return (DatagramId)-1;
    }

    uint64_t dgramId = 0;
    xqc_int_t ret = xqc_datagram_send(conn_, (void*)data, size, &dgramId, XQC_DATA_QOS_HIGHEST);
    if (ret < 0) {
        return (DatagramId)-1;
    }
    return dgramId;
}

size_t XQuicClientConnection::getDatagramMss()
{
    if (!conn_) {
        return 0;
    }
    return xqc_datagram_get_mss(conn_);
}

ConnStats XQuicClientConnection::getConnStats()
{
    ConnStats s;
    if (!engine_ || !conn_) {
        return s;
    }

    s = xquic_conn_stats::build(engine_, &cid_);

    struct sockaddr_storage addr;
    socklen_t addrLen = sizeof(addr);
    if (xqc_conn_get_peer_addr(conn_, reinterpret_cast<struct sockaddr*>(&addr), addrLen, &addrLen) == 0) {
        s.remoteAddr = sockaddrToStr(reinterpret_cast<struct sockaddr*>(&addr), addrLen);
    }
    addrLen = sizeof(addr);
    if (xqc_conn_get_local_addr(conn_, reinterpret_cast<struct sockaddr*>(&addr), addrLen, &addrLen) == 0) {
        s.localAddr = sockaddrToStr(reinterpret_cast<struct sockaddr*>(&addr), addrLen);
    }

    return s;
}
