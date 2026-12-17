// SPDX-License-Identifier: MIT
#ifndef XQUIC_CONNECTION_H_
#define XQUIC_CONNECTION_H_

#include "transport/Connection.h"
#include "transport/quic/QuicStream.h"
#include "transport/quic/XQuicConnectionStats.h"
#include <arpa/inet.h>
#include <atomic>
#include <mutex>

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

class XquicServerImpl;

class XQuicConnection : public Connection {
public:
    XQuicConnection(XquicServerImpl* impl, xqc_engine_t* engine, const xqc_cid_t* id, xqc_connection_t* conn, uint64_t connId, moq::Version version)
        : Connection(connId, version), server_(impl), engine_(engine), cid_(*id), conn_(conn)
    {
    }
    virtual ~XQuicConnection() {}

    void setClosed()
    {
        closed_.store(true, std::memory_order_release);
    }

    QuicStreamImpl* doCreateStreamShell(MCStreamType stype) override
    {
        return new QuicStreamImpl(this, stype);
    }

    bool doActivateStream(Stream* shell) override
    {
        return static_cast<QuicStreamImpl*>(shell)->init(conn_);
    }

    void doCloseStream(Stream* stream) override
    {
        if (!stream)
            return;
        // Close the underlying xqc_stream; StreamCloseNotify handles deletion.
        static_cast<QuicStreamImpl*>(stream)->closeXqc();
    }

    // Incoming stream creation, used by xquic callbacks without going through OpenStream.
    QuicStreamImpl* openStream(const MCStreamType stype, xqc_stream_t* st)
    {
        QuicStreamImpl* stream = new QuicStreamImpl(this, stype, st);
        stream->setStreamId(allocateStreamId());
        registerStream(stream);
        return stream;
    }

    virtual bool canCreateNewOutgoingStream(MCStreamType t) override
    {
        return true;
    }
    QuicEngineType engineType() override
    {
        return StreamEngineTypeXquic;
    }
    QuicConnType transType() override
    {
        return QuicConnTypeQuicRaw;
    }
    std::string transTypeName() override
    {
        return "QuicConnTypeRaw";
    }
    virtual void setObserver(TransportConnectionObserver* obs) override
    {
        obs_ = obs;
    }
    TransportConnectionObserver* getObserver() override
    {
        return obs_;
    }

    // Explicitly close the underlying QUIC connection. xqc_conn_close must run on the Reactor thread,
    // so calls from other threads are posted for asynchronous execution there.
    void close() override
    {
        closeWithError(0);
    }
    void closeWithError(uint16_t code) override
    {
        if (closed_.load(std::memory_order_acquire)) {
            return;
        }
        if (getReactor() && !getReactor()->isOnReactorThread()) {
            runInReactor([this, code]() { doCloseConn(code); });
            return;
        }
        doCloseConn(code);
    }
    bool isClosed() override
    {
        return closed_.load(std::memory_order_acquire);
    }

private:
    // Actual close logic; the caller must ensure execution on the Reactor thread.
    // closed_.exchange prevents duplicate closes when conn_close_notify and explicit Close race.
    void doCloseConn(uint16_t code)
    {
        if (closed_.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        if (code && conn_)
            xqc_conn_close_with_error(conn_, code);
        else if (engine_) {
            xqc_conn_close(engine_, &cid_);
        }
    }

public:
    XquicServerImpl* getServer() const
    {
        return server_;
    }
    std::string getCidString() override
    {
        unsigned char* id = xqc_dcid_str(engine_, &cid_);
        return std::string((char*)id);
    }

    DatagramId sendDatagram(const uint8_t* data, size_t size) override
    {
        uint64_t dgramId = 0;
        xqc_int_t ret = xqc_datagram_send(conn_, (void*)data, size, &dgramId, XQC_DATA_QOS_HIGHEST);
        if (ret < 0) {
            return (DatagramId)-1;
        }
        return dgramId;
    }

    size_t getDatagramMss() override
    {
        return xqc_datagram_get_mss(conn_);
    }

    xqc_connection_t* getXqcConn() const
    {
        return conn_;
    }

    xqc_engine_t* getEngine() const
    {
        return engine_;
    }
    const xqc_cid_t* getCid() const
    {
        return &cid_;
    }

    void onBidiStreamCreated(xqc_h3_stream_t* stream) {}
    void onBidiStreamClosed(xqc_h3_stream_t* stream) {}

    int onBidiStreamRead(uint64_t id, xqc_stream_t* stream, void* data, size_t dataLen, bool fin)
    {
        return 0;
    }

    void onUniStreamCreated(xqc_h3_stream_t* stream) {}

    void onUniStreamClosed(xqc_h3_stream_t* stream) {}

    int onUniStreamRead(uint64_t id, xqc_stream_t* stream, void* data, size_t dataLen, bool fin)
    {
        return 0;
    }
    ConnStats getConnStats() override
    {
        ConnStats s = xquic_conn_stats::build(engine_, &cid_);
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

private:
    XquicServerImpl* server_ = nullptr;
    TransportConnectionObserver* obs_ = nullptr;
    xqc_engine_t* engine_;
    xqc_cid_t cid_;
    std::mutex mtx_;
    xqc_connection_t* conn_;
    std::atomic<bool> closed_{false};
};

#endif  // XQUIC_CONNECTION_H_
