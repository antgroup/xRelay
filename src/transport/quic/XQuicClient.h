// SPDX-License-Identifier: MIT
#include "transport/TransportLog.h"
#include "transport/io/Address.h"
#include "transport/io/Socket.h"
#include "transport/quic/QuicClient.h"
#include "transport/quic/QuicStream.h"
#include "transport/quic/XQuicClientConnection.h"
#include "transport/reactor/QueueTask.h"
#include "transport/reactor/Reactor.h"
#include "xquic/xquic.h"
#include "xquic/xquic_typedef.h"
#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cstring>
#include <fcntl.h>
#include <mutex>
#include <netdb.h>
#include <unistd.h>
#include <unordered_map>

#define QCLIENT_DEBUG 1

class XQuicClientImpl : public QuicClient, public ReactorObserver {
public:
#define XQC_CLIENT_CALLBACK(method, ...) return static_cast<XQuicClientImpl*>(userData)->method(__VA_ARGS__)

    XQuicClientImpl(const QuicClientConfig& config) : config_(config) {}

    virtual ~XQuicClientImpl()
    {
        stop();
    }

    bool start(Reactor* r) override
    {
        TRANSPORT_LOG_INFO("[QuicClient] Start begin");

        reactor_ = r;
        if (!reactor_) {
            TRANSPORT_LOG_ERROR("[QuicClient] reactor is null");
            return false;
        }

        // Create a UDP socket.
        fd_ = Socket::createUdpSocket();
        if (fd_ < 0) {
            TRANSPORT_LOG_ERROR("[QuicClient] create UDP socket failed");
            return false;
        }

        // Bind locally and let the operating system assign a port.
        localAddr_ = Address("0.0.0.0", 0, fd_);  // Port 0 requests an OS-assigned port.
        if (!Socket::bind(fd_, localAddr_)) {
            TRANSPORT_LOG_ERROR("[QuicClient] bind socket failed");
            close(fd_);
            fd_ = -1;
            return false;
        }
        // Get the actual bound port.
        localAddr_.resetPort(fd_);
        TRANSPORT_LOG_INFO("[QuicClient] local bound to %s:%d", localAddr_.getIp().c_str(), localAddr_.getPort());

        // Set nonblocking mode.
        int flags = fcntl(fd_, F_GETFL, 0);
        if (flags == -1 || fcntl(fd_, F_SETFL, flags | O_NONBLOCK) == -1) {
            TRANSPORT_LOG_ERROR("[QuicClient] set non-blocking failed");
            close(fd_);
            fd_ = -1;
            return false;
        }

        // Initialize SSL configuration.
        xqc_engine_ssl_config_t engineSSLConfig;
        memset(&engineSSLConfig, 0, sizeof(engineSSLConfig));
        engineSSLConfig.ciphers = const_cast<char*>(XQC_TLS_CIPHERS);
        engineSSLConfig.groups = const_cast<char*>(XQC_TLS_GROUPS);

        // Set engine callbacks.
        xqc_engine_callback_t callback;
        memset(&callback, 0, sizeof(callback));
        callback.set_event_timer = setEventTimer;
        callback.log_callbacks.xqc_log_write_err = writeLog;
        callback.log_callbacks.xqc_log_write_stat = writeLog;
        callback.log_callbacks.xqc_qlog_event_write = writeEvent;

        // Set transport callbacks.
        memset(&tcbs_, 0, sizeof(tcbs_));
        tcbs_.write_socket = writeSocket;
        tcbs_.save_token = saveToken;
        tcbs_.save_session_cb = saveSessionCb;
        tcbs_.save_tp_cb = saveTpCb;

        // Load and modify the default configuration.
        xqc_config_t quicConfig;
        if (xqc_engine_get_default_config(&quicConfig, XQC_ENGINE_CLIENT) < 0) {
            TRANSPORT_LOG_ERROR("[QuicClient] get default config failed");
            return false;
        }
        quicConfig.cfg_log_level = (xqc_log_level_t)config_.logLevel;
        quicConfig.cfg_qlog_importance = EVENT_IMPORTANCE_SELECTED;
        quicConfig.cid_len = 12;

        // Create the client engine.
        engine_ = xqc_engine_create(XQC_ENGINE_CLIENT, &quicConfig, &engineSSLConfig, &callback, &tcbs_, this);
        if (engine_ == nullptr) {
            TRANSPORT_LOG_ERROR("[QuicClient] create engine failed");
            return false;
        }

        // Register ALPN callbacks.
        memset(&appCbs_, 0, sizeof(appCbs_));
        appCbs_.conn_cbs.conn_create_notify = connCreateNotify;
        appCbs_.conn_cbs.conn_close_notify = connCloseNotify;
        appCbs_.conn_cbs.conn_handshake_finished = handshakeFinished;
        appCbs_.stream_cbs.stream_create_notify = streamCreateNotify;
        appCbs_.stream_cbs.stream_close_notify = streamCloseNotify;
        appCbs_.stream_cbs.stream_read_notify = streamReadNotify;
        appCbs_.stream_cbs.stream_write_notify = streamWriteNotify;
        appCbs_.stream_cbs.stream_closing_notify = streamClosingNotify;
        appCbs_.dgram_cbs.datagram_read_notify = datagramReadNotify;
        appCbs_.dgram_cbs.datagram_write_notify = datagramWriteNotify;
        appCbs_.dgram_cbs.datagram_lost_notify = datagramLostNotify;
        appCbs_.dgram_cbs.datagram_acked_notify = datagramAckedNotify;
        appCbs_.dgram_cbs.datagram_mss_updated_notify = datagramMssUpdatedNotify;

        if (xqc_engine_register_alpn(engine_, kMoqProtocol.alpn, std::strlen(kMoqProtocol.alpn), &appCbs_, nullptr) != XQC_OK)
            return false;

        // Register socket readability with the Reactor.
        if (!reactor_->addReadable(fd_, this, this)) {
            TRANSPORT_LOG_ERROR("[QuicClient] add readable to reactor failed");
            return false;
        }

        TRANSPORT_LOG_INFO("[QuicClient] Start success, fd: %d", fd_);
        return true;
    }

    uint64_t connect(const QuicClientConnConfig& connCfg) override
    {
        if (!engine_) {
            TRANSPORT_LOG_ERROR("[QuicClient] engine not initialized");
            if (config_.obs) {
                config_.obs->onError("engine not initialized", connCfg.connId);
            }
            return 0;
        }

        // Parse the server address.
        struct sockaddr_storage peerAddr;
        socklen_t peerAddrLen = sizeof(peerAddr);
        if (!resolveAddress(connCfg.serverAddr, connCfg.serverPort, &peerAddr, &peerAddrLen)) {
            TRANSPORT_LOG_ERROR("[QuicClient] resolve address failed: %s:%d", connCfg.serverAddr.c_str(), connCfg.serverPort);
            if (config_.obs) {
                config_.obs->onError("resolve address failed", connCfg.connId);
            }
            return 0;
        }

        // Allocate connId: prefer the application-supplied ID; otherwise use a counter.
        uint64_t connId = 0;
        if (connCfg.connId > 0) {
            connId = connCfg.connId;
        }
        else {
            connId = connIdIndex_++;
            if (connId == 0) {
                connId = connIdIndex_++;  // Skip 0.
            }
        }

        // Store pending connection information.
        PendingConn pending{connId, connCfg.userData};

        // Store it temporarily first, since xqc_connect may invoke callbacks before returning.
        {
            std::lock_guard<std::mutex> lk(pendingMtx_);
            preConnectPending_ = pending;
        }

        // Set SSL configuration.
        xqc_conn_ssl_config_t sslConfig;
        memset(&sslConfig, 0, sizeof(sslConfig));
        if (connCfg.token && connCfg.tokenLen > 0) {
            sslConfig.session_ticket_data = const_cast<char*>(reinterpret_cast<const char*>(connCfg.token));
            sslConfig.session_ticket_len = connCfg.tokenLen;
        }

        // Determine the server hostname for SNI.
        const char* serverHost = connCfg.serverHost.empty() ? connCfg.serverAddr.c_str() : connCfg.serverHost.c_str();

        // Get the default connection settings.
        xqc_conn_settings_t connSettings = xqc_conn_get_conn_settings_template(XQC_CONN_SETTINGS_DEFAULT);
        connSettings.max_datagram_frame_size = 65535;
        // Initiate the connection.
        const xqc_cid_t* cid = xqc_connect(engine_, &connSettings, connCfg.token, connCfg.tokenLen, serverHost,
                                           0,  // no_crypto_flag
                                           &sslConfig, (struct sockaddr*)&peerAddr, peerAddrLen, connCfg.alpn.c_str(), this);

        if (cid) {
            std::lock_guard<std::mutex> lk(pendingMtx_);
            // Check whether the callback already handled it; callbacks may run before xqc_connect returns.
            std::string cidStr = cidToStringFromCid(cid);
            if (preConnectPending_.connId) {
                pendingConns_[cidStr] = std::move(preConnectPending_);
            }
            // Clear temporary storage.
            preConnectPending_ = PendingConn();
            TRANSPORT_LOG_INFO("[QuicClient] connecting to %s:%d, connId: %lu", connCfg.serverAddr.c_str(), connCfg.serverPort, connId);
        }
        else {
            // Clear temporary storage.
            std::lock_guard<std::mutex> lk(pendingMtx_);
            const bool needsError = preConnectPending_.connId != 0;
            preConnectPending_ = PendingConn();
            TRANSPORT_LOG_ERROR("[QuicClient] xqc_connect failed");
            if (needsError && config_.obs) {
                config_.obs->onError("connect failed", connId);
            }
            return 0;
        }

        return connId;
    }

    void closeConnection(uint64_t connId) override
    {
        if (reactor_ && !reactor_->isOnReactorThread()) {
            auto* task = QueueTask::create([this, connId]() { closeConnection(connId); });
            if (reactor_->pushQueue(task) == 0) {
                return;
            }
            delete task;
            // PushQueue failed, fall through to direct close
        }

        std::lock_guard<std::mutex> lk(connMtx_);
        auto it = connections_.find(connId);
        if (it != connections_.end()) {
            XQuicClientConnection* conn = it->second;
            if (conn && conn->getXqcConn()) {
                xqc_conn_close(engine_, &conn->getXqcCid());
            }
        }
    }

    size_t getConnectionCount() override
    {
        std::lock_guard<std::mutex> lk(connMtx_);
        return connections_.size();
    }

    void stop() override
    {
        running_ = false;

        // Remove from the Reactor.
        if (reactor_) {
            reactor_->cancelTimerOnce(this);
            if (fd_ >= 0) {
                reactor_->delReadable(fd_, this, this);
            }
        }

        // Close the socket.
        if (fd_ >= 0) {
            close(fd_);
            fd_ = -1;
        }

        // Destroy the engine.
        if (engine_) {
            xqc_engine_destroy(engine_);
            engine_ = nullptr;
        }
        reactor_ = nullptr;

        TRANSPORT_LOG_INFO("[QuicClient] Stopped");
    }

    void setLogLevel(int level) override
    {
        config_.logLevel = level;
        if (engine_) {
            xqc_engine_set_log_level(engine_, (xqc_log_level_t)level);
        }
        TRANSPORT_LOG_INFO("[QuicClient] SetLogLevel xqc=%d", level);
    }

    // ReactorObserver implementation
    bool onTimeout(int id) override
    {
        return true;
    }

    bool onReadable(int fd, void* arg) override
    {
        char recvBuff[1500] = {0};
        struct sockaddr_storage peerAddr;
        socklen_t addrLen = sizeof(peerAddr);

        int len = recvfrom(fd, recvBuff, sizeof(recvBuff), 0, (struct sockaddr*)&peerAddr, &addrLen);
        if (len < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                TRANSPORT_LOG_ERROR("[QuicClient] recvfrom error: %s", strerror(errno));
            }
        }
        else if (len > 0) {
            uint64_t recvTime = Util::timeMicro();

            // Get the local address, which the client may need.
            struct sockaddr_storage localAddr;
            socklen_t localAddrLen = sizeof(localAddr);
            getsockname(fd, (struct sockaddr*)&localAddr, &localAddrLen);

            xqc_int_t ret = xqc_engine_packet_process(engine_, (const unsigned char*)recvBuff, len, (struct sockaddr*)&localAddr, localAddrLen,
                                                      (struct sockaddr*)&peerAddr, addrLen, (xqc_usec_t)recvTime, this);

            if (ret != XQC_OK) {
                TRANSPORT_LOG_DEBUG("[QuicClient] packet process error: %d", ret);
            }

            xqc_engine_finish_recv(engine_);
        }
        return true;
    }

    bool onWritable(int fd, void* arg) override
    {
        return true;
    }

    bool onQueueData(void* data, void* arg) override
    {
        return true;
    }

    bool onTimerOnce(uint64_t wakeTimeUs, void* userData) override
    {
        if (engine_) {
            xqc_engine_main_logic(engine_);
        }
        return true;
    }

    // ========== XQuic callback handling ==========

    int onConnCreate(xqc_connection_t* conn, const xqc_cid_t* cid)
    {
        TRANSPORT_LOG_DEBUG("[QuicClient] OnConnCreate");

        std::string cidStr = cidToStringFromCid(cid);

        // Find the pending connection.
        PendingConn pending;
        uint64_t connId = 0;
        {
            std::lock_guard<std::mutex> lk(pendingMtx_);
            auto it = pendingConns_.find(cidStr);
            if (it != pendingConns_.end()) {
                pending = it->second;
                connId = pending.connId;
                pendingConns_.erase(it);
            }
            else if (preConnectPending_.connId != 0) {
                // The callback ran before xqc_connect returned; use the temporary pending information.
                pending = preConnectPending_;
                connId = pending.connId;
                preConnectPending_ = PendingConn();
                TRANSPORT_LOG_DEBUG("[QuicClient] using pre-connect pending, connId: %lu", connId);
            }
            else {
                // No pending connection was found; this may be unexpected.
                TRANSPORT_LOG_WARN("[QuicClient] pending conn not found, cidStr: %s", cidStr.c_str());
                return -1;
            }
        }

        // Create the connection object.
        XQuicClientConnection* mc = new XQuicClientConnection(this, engine_, cid, conn, connId, kMoqProtocol.version);
        mc->setReactor(reactor_);

        // Set application data.
        mc->setUserData(pending.userData);

        xqc_conn_set_alp_user_data(conn, mc);
        xqc_datagram_set_user_data(conn, mc);

        // Add to the connection map.
        {
            std::lock_guard<std::mutex> lk(connMtx_);
            connections_[connId] = mc;
        }

        // In client mode, defer onConnectionCreate until the handshake completes,
        // so the application knows that the connection is fully established.

        return 0;
    }

    void onConnClose(XQuicClientConnection* mc)
    {
        TRANSPORT_LOG_DEBUG("[QuicClient] OnConnClose");

        if (!mc) {
            return;
        }

        uint64_t connId = mc->getConnId();

        {
            std::lock_guard<std::mutex> lk(connMtx_);
            connections_.erase(connId);
        }

        mc->onClosed();
        mc->markAllStreamsClosedFromCallback();
        if (config_.obs) {
            config_.obs->onConnectionDestroy(mc);
        }
        mc->runInReactor([mc]() { delete mc; });
    }

    void onHandshakeFinished(XQuicClientConnection* mc)
    {
        TRANSPORT_LOG_DEBUG("[QuicClient] OnHandshakeFinished");

        // Invoke onConnectionCreate to notify the application that the connection is established.
        if (config_.obs) {
            config_.obs->onConnectionCreate(mc);
        }
    }

    ssize_t onWriteSocket(const unsigned char* buf, size_t size, const struct sockaddr* peerAddr, socklen_t peerAddrLen, void* userData)
    {
        ssize_t res = sendto(fd_, buf, size, 0, peerAddr, peerAddrLen);
        if (res < 0) {
            TRANSPORT_LOG_ERROR("[QuicClient] sendto error: %s, fd: %d", strerror(errno), fd_);
            if (errno == EAGAIN) {
                return XQC_SOCKET_EAGAIN;
            }
        }
        return res;
    }

    // ========== Static callbacks ==========

    static void setEventTimer(xqc_usec_t wakeAfter, void* userData)
    {
        XQuicClientImpl* impl = static_cast<XQuicClientImpl*>(userData);
        impl->onSetEventTimer(wakeAfter);
    }

    static int connCreateNotify(xqc_connection_t* conn, const xqc_cid_t* cid, void* connUserData, void* connProtoData)
    {
        XQuicClientImpl* impl = static_cast<XQuicClientImpl*>(connUserData);
        return impl->onConnCreate(conn, cid);
    }

    static int connCloseNotify(xqc_connection_t*, const xqc_cid_t*, void* connUserData, void* connProtoData)
    {
        auto* impl = static_cast<XQuicClientImpl*>(connUserData);
        impl->onConnClose(static_cast<XQuicClientConnection*>(connProtoData));
        return XQC_OK;
    }

    static void handshakeFinished(xqc_connection_t*, void* connUserData, void* connProtoData)
    {
        if (auto* conn = static_cast<XQuicClientConnection*>(connProtoData)) {
            static_cast<XQuicClientImpl*>(connUserData)->onHandshakeFinished(conn);
        }
    }

    static ssize_t writeSocket(const unsigned char* buf, size_t size, const struct sockaddr* peerAddr, socklen_t peerAddrlen, void* userData)
    {
        auto* client = static_cast<XQuicClientImpl*>(userData);
        return client->onWriteSocket(buf, size, peerAddr, peerAddrlen, userData);
    }

    static void saveToken(const unsigned char* data, unsigned dataLen, void* userData)
    {
        // The client can save the token for 0-RTT.
    }

    static void saveSessionCb(const char* data, size_t dataLen, void* userData)
    {
        // The client can save the session ticket for 0-RTT.
    }

    static void saveTpCb(const char* data, size_t dataLen, void* userData)
    {
        // The client can save transport parameters.
    }

    static void writeLog(xqc_log_level_t lvl, const void* buf, size_t count, void* userData)
    {
        std::string logMsg(static_cast<const char*>(buf), count);
        if (lvl > 5) {
            TRANSPORT_LOG_DEBUG("%s", logMsg.c_str());
        }
        else {
            TRANSPORT_LOG_INFO("%s", logMsg.c_str());
        }
    }

    static void writeEvent(qlog_event_importance_t imp, const void* buf, size_t size, void* userData)
    {
        std::string logMsg(static_cast<const char*>(buf), size);
        TRANSPORT_LOG_DEBUG("%s", logMsg.c_str());
    }

    static int streamCreateNotify(xqc_stream_t* stream, void* strmUserData)
    {
        if (strmUserData == NULL) {
            auto* mc = static_cast<XQuicClientConnection*>(xqc_get_conn_alp_user_data_by_stream(stream));
            MCStreamType type = xqc_stream_get_direction(stream) == XQC_STREAM_BIDI ? MCBidiStream : MCUniStream;
            QuicStreamImpl* st = new QuicStreamImpl(mc, type, stream);
            st->setStreamId(mc->allocateStreamId());
            mc->registerStream(st);
            if (mc->getObserver()) {
                mc->getObserver()->onStreamCreate(mc, st->getStreamId());
            }
            xqc_stream_set_user_data(stream, st);
        }
        return 0;
    }

    static int streamCloseNotify(xqc_stream_t* stream, void* strmUserData)
    {
        QuicStreamImpl* st = (QuicStreamImpl*)strmUserData;
        if (!st)
            return 0;
        st->markClosedFromCallback();
        Connection* conn = st->getConn();
        StreamCloseStats stats;
        stats.streamId = st->getStreamId();
        stats.lifetimeUs = st->getLifetimeUs();
        stats.closeDurationUs = st->getCloseDurationUs();
        TransportConnectionObserver* obs = conn->getObserver();
        if (obs) {
            obs->onStreamClose(conn, stats.streamId, stats);
        }
        conn->unregisterStream(st);
        delete st;
        return 0;
    }

    static xqc_int_t streamReadNotify(xqc_stream_t* stream, void* strmUserData)
    {
        QuicStreamImpl* st = (QuicStreamImpl*)strmUserData;
        unsigned char buff[4096] = {0};
        ssize_t read = 0;
        uint8_t fin = 0;

        do {
            read = xqc_stream_recv(stream, buff, sizeof(buff), &fin);
            if (read == -XQC_EAGAIN) {
                break;
            }
            else if (read < 0) {
                TRANSPORT_LOG_ERROR("[QuicClient] stream recv error: %zd", read);
                return 0;
            }
            st->onData(buff, static_cast<size_t>(read), (bool)fin);
        } while (read > 0 && !fin);

        return 0;
    }

    static xqc_int_t streamWriteNotify(xqc_stream_t* stream, void* strmUserData)
    {
        QuicStreamImpl* st = (QuicStreamImpl*)strmUserData;
        if (st) {
            st->flushPendingWrites();
        }
        return 0;
    }

    static void streamClosingNotify(xqc_stream_t* stream, xqc_int_t errCode, void* strmUserData)
    {
        QuicStreamImpl* st = (QuicStreamImpl*)strmUserData;
        if (!st)
            return;
        st->markClosedFromCallback();
    }

    static void datagramReadNotify(xqc_connection_t*, void* userData, const void* data, size_t dataLen, uint64_t unixTs)
    {
        auto* mc = static_cast<XQuicClientConnection*>(userData);
        if (auto* obs = mc ? mc->getObserver() : nullptr) {
            obs->onDatagramRead(mc, static_cast<const uint8_t*>(data), dataLen, unixTs);
        }
    }

    static void datagramWriteNotify(xqc_connection_t*, void* userData)
    {
        auto* mc = static_cast<XQuicClientConnection*>(userData);
        if (auto* obs = mc ? mc->getObserver() : nullptr) {
            obs->onDatagramWrite(mc);
        }
    }

    static xqc_int_t datagramLostNotify(xqc_connection_t*, uint64_t dgramId, void* userData)
    {
        auto* mc = static_cast<XQuicClientConnection*>(userData);
        if (auto* obs = mc ? mc->getObserver() : nullptr) {
            obs->onDatagramLost(mc, dgramId);
        }
        return 0;
    }

    static void datagramAckedNotify(xqc_connection_t*, uint64_t dgramId, void* userData)
    {
        auto* mc = static_cast<XQuicClientConnection*>(userData);
        if (auto* obs = mc ? mc->getObserver() : nullptr) {
            obs->onDatagramAcked(mc, dgramId);
        }
    }

    static void datagramMssUpdatedNotify(xqc_connection_t* conn, size_t mss, void* userData)
    {
        // MSS update notification.
    }

private:
    void onSetEventTimer(xqc_usec_t wakeAfter)
    {
        if (reactor_) {
            reactor_->setTimerOnce(wakeAfter, this, this);
        }
    }

    bool resolveAddress(const std::string& addr, int port, struct sockaddr_storage* outAddr, socklen_t* outLen)
    {
        struct addrinfo hints, *result = nullptr;
        memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_DGRAM;

        std::string portStr = std::to_string(port);
        int ret = getaddrinfo(addr.c_str(), portStr.c_str(), &hints, &result);
        if (ret != 0) {
            TRANSPORT_LOG_ERROR("[QuicClient] getaddrinfo failed: %s", gai_strerror(ret));
            return false;
        }

        memcpy(outAddr, result->ai_addr, result->ai_addrlen);
        *outLen = result->ai_addrlen;
        freeaddrinfo(result);
        return true;
    }

    std::string cidToStringFromCid(const xqc_cid_t* cid)
    {
        unsigned char* id = xqc_dcid_str(engine_, cid);
        return std::string((char*)id);
    }

    // Pending connection information.
    struct PendingConn
    {
        uint64_t connId = 0;
        void* userData = nullptr;
    };

    Reactor* reactor_ = nullptr;
    QuicClientConfig config_;
    xqc_engine_t* engine_ = nullptr;
    int fd_ = -1;
    Address localAddr_;  // Locally bound address.
    std::atomic<bool> running_{true};
    uint64_t connIdIndex_{1};

    xqc_transport_callbacks_t tcbs_;
    xqc_app_proto_callbacks_t appCbs_;

    std::mutex connMtx_;
    std::unordered_map<uint64_t, XQuicClientConnection*> connections_;

    std::mutex pendingMtx_;
    std::unordered_map<std::string, PendingConn> pendingConns_;
    PendingConn preConnectPending_;  // Temporary pending state for callbacks that run before connection initiation returns.
};
