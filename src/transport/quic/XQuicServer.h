// SPDX-License-Identifier: MIT
#include "openssl/bio.h"
#include "transport/TransportLog.h"
#include "transport/io/Address.h"
#include "transport/io/Socket.h"
#include "transport/io/UdpServer.h"
#include "transport/quic/QuicServer.h"
#include "transport/quic/QuicStream.h"
#include "transport/quic/QuicUdpBatch.h"
#include "transport/quic/ShardCid.h"
#include "transport/quic/XQuicConnection.h"
#include "transport/quic/XQuicWtConnection.h"
#include "transport/reactor/Reactor.h"
#include "xqc_webtransport.h"
#include "xquic/xquic.h"
#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <memory>
#include <openssl/pem.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string_view>
#include <sys/ioctl.h>
#include <thread>
#include <time.h>
#include <unistd.h>
#include <unordered_map>

class XquicServerImpl : public QuicServer, public ReactorObserver {
    static constexpr size_t kStreamReadSize = 32 * 1024;
    static constexpr size_t kReceiveBatchBytes = 32 * 1024;

public:
#define XQC_CALLBACK(method, ...) return static_cast<XquicServerImpl*>(userData)->method(__VA_ARGS__)
    XquicServerImpl(const QuicServerConfig& config) : config_(config) {}
    XquicServerImpl() {}
    virtual ~XquicServerImpl()
    {
        stop();
    }
    bool start(Reactor* r) override
    {
        reactor_ = r;
        TRANSPORT_LOG_INFO("[QuicServer] CreateQuicEngine begin");
        xqc_engine_ssl_config_t engineSSLConfig;
        memset(&engineSSLConfig, 0, sizeof(engineSSLConfig));
        engineSSLConfig.ciphers = const_cast<char*>(XQC_TLS_CIPHERS);
        engineSSLConfig.groups = const_cast<char*>(XQC_TLS_GROUPS);
        engineSSLConfig.cert_file = config_.certFile.data();
        engineSSLConfig.private_key_file = config_.certKeyFile.data();
        if (config_.hasSharedTicketKey) {
            engineSSLConfig.session_ticket_key_data = reinterpret_cast<char*>(config_.sessionTicketKey.data());
            engineSSLConfig.session_ticket_key_len = config_.sessionTicketKey.size();
        }
        xqc_engine_callback_t callback = {
            .set_event_timer = setEventTimer,
            .log_callbacks =
                {
                    .xqc_log_write_err = writeLog,
                    .xqc_log_write_stat = writeLog,
                    .xqc_qlog_event_write = writeEvent,
                },
        };

        {
            std::lock_guard<std::mutex> lk(certMtx_);
            if (!readFileToString(config_.certFile, dynamicCert_) || !readFileToString(config_.certKeyFile, dynamicCertKey_)) {
                TRANSPORT_LOG_ERROR("[QuicServer] load cert failed");
                return false;
            }
        }

        // XQUIC enables server socket writes after the accept callback succeeds.
        callback.cid_generate_cb = [](const xqc_cid_t*, uint8_t* bytes, size_t size, void* ctx) -> ssize_t {
            auto* server = static_cast<XquicServerImpl*>(ctx);
            return ShardCid::EncodePrefix(bytes, size, server->config_.shardIndex) ? ShardCid::kPrefixLen : 0;
        };
        tcbs_.server_accept = [](xqc_engine_t*, xqc_connection_t*, const xqc_cid_t*, void*) { return XQC_OK; };
        tcbs_.write_socket = writeSocket;
        tcbs_.write_socket_ex = writeSocketEx;
        tcbs_.write_mmsg_ex = writeMmsgEx;
        tcbs_.save_token = saveToken;
        tcbs_.save_session_cb = saveSessionCb;
        tcbs_.save_tp_cb = saveTpCb;
        tcbs_.conn_cert_cb = xqcConnCertCb;

        xqc_config_t quicConfig;
        if (xqc_engine_get_default_config(&quicConfig, XQC_ENGINE_SERVER) < 0) {
            return false;
        }
        quicConfig.conns_hash_bucket_size = 16384;
        quicConfig.cid_len = ShardCid::kCidLen;
        quicConfig.cid_negotiate = 1;
        quicConfig.sendmmsg_on = 1;
        quicConfig.cfg_log_level = (xqc_log_level_t)config_.logLevel;
        quicConfig.cfg_qlog_importance = EVENT_IMPORTANCE_SELECTED;
        /* create server engine */
        quicConfig.cfg_log_level_name = 0;
        quicConfig.cfg_log_timestamp = 0;
        // Pass the context so engine and transport callbacks can access it.
        engine_ = xqc_engine_create(XQC_ENGINE_SERVER, &quicConfig, &engineSSLConfig, &callback, &tcbs_, this);
        if (engine_ == NULL) {
            TRANSPORT_LOG_ERROR("[QuicServer] error create engine");
            return false;
        }

        TRANSPORT_LOG_INFO("[QuicServer] CreateQuicEngine end");
        int ret = 0;
        xqc_conn_settings_t connSettings;
        memset(&connSettings, 0, sizeof(connSettings));

        connSettings.pacing_on = 1;
        connSettings.init_idle_time_out = 60000;
        connSettings.max_datagram_frame_size = 65535;

        // Use fixed transport settings for FEC encoding and decoding.
        connSettings.enable_encode_fec = 1;  // Server acts as an encoder.
        connSettings.enable_decode_fec = 1;  // Server acts as a decoder.
        connSettings.fec_params.fec_encoder_schemes[0] = XQC_PACKET_MASK_CODE;
        connSettings.fec_params.fec_encoder_schemes_num = 1;
        connSettings.fec_params.fec_decoder_schemes[0] = XQC_PACKET_MASK_CODE;
        connSettings.fec_params.fec_decoder_schemes_num = 1;
        connSettings.fec_params.fec_max_symbol_num_per_block = 3;  // At most three source symbols per block.
        connSettings.fec_params.fec_mp_mode = XQC_FEC_MP_USE_STB;
        connSettings.fec_conn_queue_rpr_timeout = 0;
        // Use the backup scheduler recommended for FEC to improve repair-packet scheduling.
        connSettings.scheduler_callback = xqc_backup_fec_scheduler_cb;

        // Keep the baseline static redundancy and default CUBIC congestion control.
        connSettings.fec_params.fec_code_rate = 0.1f;

        xqc_server_set_conn_settings(engine_, &connSettings);

        if (!initWebTransport()) {
            return false;
        }

        appCbs_.conn_cbs.conn_create_notify = xqcConnCreateNotify;
        appCbs_.conn_cbs.conn_close_notify = xqcConnCloseNotify;
        appCbs_.conn_cbs.conn_handshake_finished = xqcHandshakeFinished;
        appCbs_.stream_cbs.stream_create_notify = xqcStreamCreateNotify;
        appCbs_.stream_cbs.stream_close_notify = xqcStreamCloseNotify;
        appCbs_.stream_cbs.stream_read_notify = xqcStreamReadNotify;
        appCbs_.stream_cbs.stream_write_notify = xqcStreamWriteNotify;
        appCbs_.stream_cbs.stream_closing_notify = xqcStreamClosingNotify;
        appCbs_.dgram_cbs.datagram_read_notify = xqcDatagramReadNotify;
        appCbs_.dgram_cbs.datagram_write_notify = xqcDatagramWriteNotify;
        appCbs_.dgram_cbs.datagram_lost_notify = xqcDatagramLostNotify;
        appCbs_.dgram_cbs.datagram_acked_notify = xqcDatagramAckedNotify;
        appCbs_.dgram_cbs.datagram_mss_updated_notify = xqcDatagramMssUpdatedNotify;
        if (xqc_engine_register_alpn(engine_, config_.quicProName.c_str(), config_.quicProName.length(), &appCbs_, nullptr) != XQC_OK)
            return false;

        fd_ = config_.sharedUdpFd;
        if (fd_ < 0)
            return false;
        listenAddress_ = Address(config_.addr, config_.port, fd_);
        return true;
    }
    virtual bool updateCert(const std::string& cert, const std::string& key) override
    {
        {
            std::lock_guard<std::mutex> lk(certMtx_);
            dynamicCert_ = cert;
            dynamicCertKey_ = key;
            X509_free(parsedCert_);
            EVP_PKEY_free(parsedKey_);
            parsedCert_ = nullptr;
            parsedKey_ = nullptr;
        }
        std::ofstream ofsCert(config_.certFile, std::ios::binary);
        if (!ofsCert) {
            TRANSPORT_LOG_ERROR("[QuicServer] UpdateCert: failed to open cert file=%s, errno=%d, error=%s", config_.certFile.c_str(), errno,
                                strerror(errno));
            return false;
        }
        std::ofstream ofsKey(config_.certKeyFile, std::ios::binary);
        if (!ofsKey) {
            TRANSPORT_LOG_ERROR("[QuicServer] UpdateCert: failed to open key file=%s, errno=%d, error=%s", config_.certKeyFile.c_str(), errno,
                                strerror(errno));
            return false;
        }
        ofsCert.write(cert.data(), static_cast<std::streamsize>(cert.size()));
        if (!ofsCert.good()) {
            TRANSPORT_LOG_ERROR("[QuicServer] UpdateCert: failed to write cert file=%s, cert_size=%zu, errno=%d, error=%s", config_.certFile.c_str(),
                                cert.size(), errno, strerror(errno));
            return false;
        }
        ofsKey.write(key.data(), static_cast<std::streamsize>(key.size()));
        if (!ofsKey.good()) {
            TRANSPORT_LOG_ERROR("[QuicServer] UpdateCert: failed to write key file=%s, key_size=%zu, errno=%d, error=%s", config_.certKeyFile.c_str(),
                                key.size(), errno, strerror(errno));
            return false;
        }
        return true;
    }

    bool loop() override
    {
        // H3-backed stream writes need an explicit owner-thread engine turn.
        if (engine_)
            xqc_engine_main_logic(engine_);
        return true;
    }
    void stop() override
    {
        // Transport joins the Reactor before destroying transport resources.
        if (reactor_) {
            reactor_->cancelTimerOnce(this);
            nextWakeUs_ = 0;
        }
        if (engine_) {
            xqc_engine_destroy(engine_);
            engine_ = nullptr;
        }
        if (fd_ >= 0) {
            // Shared socket belongs to Transport and outlives every engine.
            fd_ = -1;
        }
        X509_free(parsedCert_);
        EVP_PKEY_free(parsedKey_);
        parsedCert_ = nullptr;
        parsedKey_ = nullptr;
        reactor_ = nullptr;
    }

    void setLogLevel(int level) override
    {
        config_.logLevel = level;
        if (engine_) {
            xqc_engine_set_log_level(engine_, (xqc_log_level_t)level);
        }
        TRANSPORT_LOG_INFO("[QuicServer] SetLogLevel xqc=%d", level);
    }

    ssize_t onWriteSocket(const unsigned char* buf, size_t size, const struct sockaddr* peerAddr, socklen_t peerAddrlen)
    {
        int res = sendto(fd_, buf, size, 0, peerAddr, peerAddrlen);
        if (res < 0) {
            printf("OnWriteSocket err %d %s, fd: %d\n", res, strerror(errno), fd_);
            if (errno == EAGAIN) {
                res = XQC_SOCKET_EAGAIN;
            }
        }
        return res;
    }

    ssize_t onWriteSocketEx(uint64_t pathId, const unsigned char* buf, size_t size, const struct sockaddr* peerAddr, socklen_t peerAddrlen)
    {
        return onWriteSocket(buf, size, peerAddr, peerAddrlen);
    }

    ssize_t onWriteMmsg(const iovec* packets, unsigned int count, const sockaddr* peerAddr, socklen_t peerAddrlen)
    {
        if (!count || count > XQC_MAX_SEND_MSG_ONCE)
            return XQC_SOCKET_ERROR;

        QuicUdpBatch batch(packets, count, peerAddr, peerAddrlen);
        int sent;
        do {
            sent = sendmmsg(fd_, batch.messages, batch.length, 0);
        } while (sent < 0 && errno == EINTR);
        if (sent < 0)
            return errno == EAGAIN || errno == EWOULDBLOCK ? XQC_SOCKET_EAGAIN : XQC_SOCKET_ERROR;
        return batch.sentPackets(sent);
    }

    void onWriteLog(xqc_log_level_t lvl, const void* buf, size_t count)
    {
        switch (lvl) {
            case XQC_LOG_ERROR:
            case XQC_LOG_FATAL:
                TRANSPORT_LOG_ERROR("%s", buf);
                break;
            case XQC_LOG_WARN:
                TRANSPORT_LOG_WARN("%s", buf);
                break;
            case XQC_LOG_STATS:
            case XQC_LOG_INFO:
            case XQC_LOG_REPORT:
                TRANSPORT_LOG_INFO("%s", buf);
                break;
            case XQC_LOG_DEBUG:
                TRANSPORT_LOG_DEBUG("%s", buf);
                break;
            default:
                break;
        }
    }

    void onWriteEvent(qlog_event_importance_t imp, const void* buf, size_t size)
    {
        TRANSPORT_LOG_INFO("%s", buf);
    }

    void onSaveToken(const unsigned char* data, unsigned dataLen)
    {
        // Token persistence logic.
    }

    void onSaveTpCb(const char* data, size_t dataLen)
    {
        // Transport parameter persistence logic.
    }

    void onSaveSessionCb(const char* data, size_t dataLen)
    {
        // Session persistence logic.
    }

    void onSetEventTimer(xqc_usec_t wakeAfter)
    {
        // Cache exactly the deadline armed in timerfd, even if preempted before settime.
        timespec now{};
        clock_gettime(CLOCK_MONOTONIC, &now);
        const uint64_t nowUs = now.tv_sec * 1000000ULL + (now.tv_nsec + 999) / 1000;
        const uint64_t delayUs = std::max<xqc_usec_t>(Reactor::kMinWakeTimeUs, wakeAfter);
        const uint64_t dueUs = nowUs + std::min(delayUs, UINT64_MAX - nowUs);
        if (nextWakeUs_ && nextWakeUs_ <= dueUs)
            return;
        if (reactor_->setTimerOnce(delayUs, this, this, dueUs))
            nextWakeUs_ = dueUs;
    }
    ////////implemtation of reactor obs
    bool onTimeout(int id)
    {
        return true;
    }
    void processPackets(const std::vector<UdpPacket>& packets) override
    {
        if (!engine_)
            return;
        sockaddr local = listenAddress_.getSockAddr();
        // Consecutive receive tasks share one datagram byte budget. Never split a datagram.
        for (const auto& packet : packets) {
            if (pendingReceiveBytes_ + packet.bytes.size() > kReceiveBatchBytes)
                finishReceive();
            xqc_engine_packet_process(engine_, packet.bytes.data(), packet.bytes.size(), &local, sizeof(local),
                                      reinterpret_cast<const sockaddr*>(&packet.peer), sizeof(packet.peer), packet.received, this);
            pendingReceiveBytes_ += packet.bytes.size();
        }
    }
    void finishReceive() override
    {
        if (!pendingReceiveBytes_)
            return;
        pendingReceiveBytes_ = 0;
        xqc_engine_finish_recv(engine_);
    }
    bool onReadable(int, void*) override
    {
        return true;
    }
    bool onWritable(int fd, void* arg)
    {
        return true;
    }
    bool onQueueData(void* data, void* arg)
    {
        return true;
    }

    bool onTimerOnce(uint64_t wakeTimeUs, void* userData)
    {
        nextWakeUs_ = 0;
        if (!engine_)
            return true;
        xqc_engine_main_logic(engine_);
        return true;
    }

    uint64_t allocateConnectionId()
    {
        return config_.acquireConnId ? config_.acquireConnId() : ++connIdIndex_;
    }

    void destroyConnection(Connection* conn)
    {
        conn->markAllStreamsClosedFromCallback();
        config_.obs->onConnectionDestroy(conn);
        conn->runInReactor([conn]() { delete conn; });
    }

    bool initWebTransport()
    {
        xqc_h3_callbacks_t h3{};
        xqc_webtransport_session_callbacks_t session{};
        session.webtransport_will_create_session_notify = [](xqc_wt_session_t*, xqc_http_headers_t* offer, xqc_http_headers_t* response, void*) {
            const char* protocols[] = {kMoqProtocol.alpn};
            const char* selected = nullptr;
            if (xqc_wt_select_application_protocol(offer, protocols, std::size(protocols), &selected) != 1)
                return 0;
            // xquic consumes these borrowed headers synchronously after the callback.
            static char status[] = ":status", ok[] = "200", key[] = "wt-protocol";
            thread_local std::string value;
            value = std::string("\"") + selected + '"';
            thread_local xqc_http_header_t fields[2];
            fields[0] = {{status, sizeof(status) - 1}, {ok, sizeof(ok) - 1}};
            fields[1] = {{key, sizeof(key) - 1}, {value.data(), value.size()}};
            response->headers = fields;
            response->count = 2;
            return 1;
        };
        session.webtransport_session_create_notify = wtSessionCreated;
        session.webtransport_session_close_notify = wtSessionClosed;

        xqc_webtransport_stream_callbacks_t stream{};
        stream.wt_unistream_create_notify = wtStreamCreated<xqc_wt_unistream_t, MCUniStream, xqc_wt_unistream_id>;
        stream.wt_unistream_read_notify = wtStreamRead<xqc_wt_unistream_t, xqc_wt_unistream_get_recv_fin>;
        stream.wt_unistream_write_notify = wtStreamWrite<xqc_wt_unistream_t>;
        stream.wt_unistream_close_notify = wtStreamClosed<xqc_wt_unistream_t>;
        stream.wt_bidistream_create_notify = wtStreamCreated<xqc_wt_bidistream_t, MCBidiStream, xqc_wt_bidistream_id>;
        stream.wt_bidistream_read_notify = wtStreamRead<xqc_wt_bidistream_t, xqc_wt_bidistream_get_recv_fin>;
        stream.wt_bidistream_write_notify = wtStreamWrite<xqc_wt_bidistream_t>;
        stream.wt_bidistream_close_notify = wtStreamClosed<xqc_wt_bidistream_t>;

        xqc_webtransport_dgram_callbacks_t datagram{};
        datagram.dgram_read_notify = [](xqc_wt_session_t* session, const void* data, size_t len, void* userData, uint64_t timestamp) {
            xqcDatagramReadNotify(nullptr, wtConnection(session, userData), data, len, timestamp);
        };
        datagram.dgram_write_notify = [](xqc_wt_session_t* session, void* userData) {
            xqcDatagramWriteNotify(nullptr, wtConnection(session, userData));
        };
        datagram.dgram_lost_notify = [](xqc_wt_session_t* session, uint64_t id, void* userData) {
            return xqcDatagramLostNotify(nullptr, id, wtConnection(session, userData));
        };
        datagram.dgram_acked_notify = [](xqc_wt_session_t* session, uint64_t id, void* userData) {
            xqcDatagramAckedNotify(nullptr, id, wtConnection(session, userData));
        };
        datagram.dgram_mss_updated_notify = [](xqc_wt_session_t* session, size_t mss, void* userData) {
            if (auto* conn = wtConnection(session, userData)) {
                conn->setDatagramMss(mss);
            }
        };

        if (xqc_h3_ctx_init(engine_, &h3) != XQC_OK || xqc_wt_ctx_init(engine_, &datagram, &session, &stream) != XQC_OK) {
            TRANSPORT_LOG_ERROR("[QuicServer] Failed to initialize WebTransport");
            return false;
        }
        return true;
    }

    xqc_int_t getCert(const char* sni, void** chain, void** crt, void** key)
    {
        std::lock_guard<std::mutex> lk(certMtx_);
        TRANSPORT_LOG_INFO("[QuicServer] getCert called, sni=%s, cert_size=%zu, key_size=%zu", sni ? sni : "NULL", dynamicCert_.size(),
                           dynamicCertKey_.size());

        // Initialize chain to NULL explicitly
        *chain = nullptr;
        *crt = nullptr;
        *key = nullptr;
        if (parsedCert_ && parsedKey_) {
            *crt = parsedCert_;
            *key = parsedKey_;
            return XQC_OK;
        }

        BIO* bio1 = BIO_new_mem_buf(dynamicCert_.data(), (int)dynamicCert_.size());
        if (!bio1) {
            TRANSPORT_LOG_ERROR("[QuicServer] getCert: BIO_new_mem_buf for cert failed");
            return XQC_ERROR;
        }
        X509* cert = PEM_read_bio_X509(bio1, nullptr, nullptr, nullptr);
        BIO_free(bio1);
        if (!cert) {
            TRANSPORT_LOG_ERROR("[QuicServer] getCert: PEM_read_bio_X509 failed");
            return XQC_ERROR;
        }

        BIO* bio2 = BIO_new_mem_buf(dynamicCertKey_.data(), (int)dynamicCertKey_.size());
        if (!bio2) {
            TRANSPORT_LOG_ERROR("[QuicServer] getCert: BIO_new_mem_buf for key failed");
            X509_free(cert);
            return XQC_ERROR;
        }
        EVP_PKEY* certkey = PEM_read_bio_PrivateKey(bio2, nullptr, nullptr, nullptr);
        BIO_free(bio2);
        if (!certkey) {
            TRANSPORT_LOG_ERROR("[QuicServer] getCert: PEM_read_bio_PrivateKey failed");
            X509_free(cert);
            return XQC_ERROR;
        }
        // SSL_use_certificate/PrivateKey retain their own references. The
        // certificate callback borrows these server-owned parsed objects.
        parsedCert_ = cert;
        parsedKey_ = certkey;
        *crt = parsedCert_;
        *key = parsedKey_;

        TRANSPORT_LOG_INFO("[QuicServer] getCert: cert=%p, key=%p, chain=%p", cert, certkey, *chain);
        return XQC_OK;
    }

    static void setEventTimer(xqc_usec_t wakeAfter, void* userData)
    {
        XQC_CALLBACK(onSetEventTimer, wakeAfter);
    }

    static ssize_t writeSocket(const unsigned char* buf, size_t size, const struct sockaddr* peerAddr, socklen_t peerAddrlen, void* userData)
    {
        XQC_CALLBACK(onWriteSocket, buf, size, peerAddr, peerAddrlen);
    }

    static ssize_t
    writeSocketEx(uint64_t pathId, const unsigned char* buf, size_t size, const struct sockaddr* peerAddr, socklen_t peerAddrlen, void* userData)
    {
        XQC_CALLBACK(onWriteSocketEx, pathId, buf, size, peerAddr, peerAddrlen);
    }

    static ssize_t writeMmsgEx(uint64_t, const iovec* packets, unsigned int count, const sockaddr* peerAddr, socklen_t peerAddrlen, void* userData)
    {
        XQC_CALLBACK(onWriteMmsg, packets, count, peerAddr, peerAddrlen);
    }

    static void writeLog(xqc_log_level_t lvl, const void* buf, size_t count, void* userData)
    {
        XQC_CALLBACK(onWriteLog, lvl, buf, count);
    }

    static void writeEvent(qlog_event_importance_t imp, const void* buf, size_t size, void* userData)
    {
        XQC_CALLBACK(onWriteEvent, imp, buf, size);
    }

    static void saveToken(const unsigned char* data, unsigned dataLen, void* userData)
    {
        // XQC_CALLBACK(OnSaveToken, data, data_len);
    }

    static void saveTpCb(const char* data, size_t dataLen, void* userData)
    {
        // XQC_CALLBACK(OnSaveTpCb, data, data_len);
    }

    static void saveSessionCb(const char* data, size_t dataLen, void* userData)
    {
        // XQC_CALLBACK(OnSaveSessionCb, data, data_len);
    }

    static XQuicWtConnection* wtConnection(xqc_wt_session_t* session, void* userData)
    {
        auto* server = static_cast<XquicServerImpl*>(userData);
        auto it = server->wtSessions_.find(session);
        return it == server->wtSessions_.end() ? nullptr : it->second;
    }

    static int wtSessionCreated(xqc_wt_session_t* session, xqc_http_headers_t*, const xqc_cid_t* cid, void* userData)
    {
        const char* selected = xqc_wt_session_get_application_protocol(session);
        if (!selected || std::string_view(selected) != kMoqProtocol.alpn)
            return -1;
        auto* server = static_cast<XquicServerImpl*>(userData);
        const auto id = server->allocateConnectionId();
        if (!id)
            return -1;
        auto* conn = new XQuicWtConnection(server->engine_, cid, session, id, kMoqProtocol.version);
        conn->setReactor(server->reactor_);
        server->wtSessions_.emplace(session, conn);
        server->config_.obs->onConnectionCreate(conn);
        return XQC_OK;
    }

    static int wtSessionClosed(xqc_wt_session_t* session, xqc_http_headers_t*, const xqc_cid_t*, void* userData)
    {
        auto* server = static_cast<XquicServerImpl*>(userData);
        if (auto* conn = wtConnection(session, userData)) {
            server->wtSessions_.erase(session);
            conn->setClosed();
            server->destroyConnection(conn);
        }
        return XQC_OK;
    }

    template <typename Stream, MCStreamType type, auto streamId>
    static int wtStreamCreated(Stream* handle, xqc_wt_session_t* session, void* userData)
    {
        auto* conn = wtConnection(session, userData);
        if (!conn) {
            return -XQC_ESTATE;
        }
        // Server-initiated streams are registered by doActivateStream.
        if ((streamId(handle) & 1) == 0) {
            conn->addPeerStream(type, handle);
        }
        return XQC_OK;
    }

    template <typename Stream, auto recvFin>
    static int wtStreamRead(Stream* handle, xqc_wt_session_t* session, void* data, size_t len, void* userData)
    {
        auto* conn = wtConnection(session, userData);
        if (auto* stream = conn ? conn->findWtStream(handle) : nullptr) {
            stream->onData(static_cast<const uint8_t*>(data), len, recvFin(handle));
        }
        return XQC_OK;
    }

    template <typename Stream>
    static int wtStreamWrite(Stream* handle, xqc_wt_session_t* session, void* userData)
    {
        auto* conn = wtConnection(session, userData);
        if (auto* stream = conn ? conn->findWtStream(handle) : nullptr) {
            stream->flushPendingWrites();
        }
        return XQC_OK;
    }

    template <typename Stream>
    static int wtStreamClosed(Stream* handle, xqc_wt_session_t* session, void* userData)
    {
        auto* conn = wtConnection(session, userData);
        closeStreamFromCallback(conn ? conn->removeWtStream(handle) : nullptr);
        return XQC_OK;
    }

    static int xqcConnCreateNotify(xqc_connection_t* conn, const xqc_cid_t* cid, void* connUserData, void*)
    {
        auto* server = static_cast<XquicServerImpl*>(connUserData);
        const auto id = server->allocateConnectionId();
        if (!id)
            return -1;
        auto* mc = new XQuicConnection(server, server->engine_, cid, conn, id, kMoqProtocol.version);
        mc->setReactor(server->reactor_);
        xqc_conn_set_alp_user_data(conn, mc);
        xqc_datagram_set_user_data(conn, static_cast<Connection*>(mc));
        server->config_.obs->onConnectionCreate(mc);
        return XQC_OK;
    }

    static int xqcConnCloseNotify(xqc_connection_t*, const xqc_cid_t*, void* connUserData, void* connProtoData)
    {
        if (auto* conn = static_cast<XQuicConnection*>(connProtoData)) {
            conn->setClosed();
            static_cast<XquicServerImpl*>(connUserData)->destroyConnection(conn);
        }
        return XQC_OK;
    }

    static void xqcHandshakeFinished(xqc_connection_t* conn, void* connUserData, void* connProtoData) {}
    static xqc_int_t xqcStreamCreateNotify(xqc_stream_t* stream, void* strmUserData)
    {
        if (strmUserData == NULL) {
            auto* mc = static_cast<XQuicConnection*>(xqc_get_conn_alp_user_data_by_stream(stream));
            MCStreamType type = MCInvlidValue;
            type = xqc_stream_get_direction(stream) == XQC_STREAM_BIDI ? MCBidiStream : MCUniStream;
            QuicStreamImpl* st = mc->openStream(type, stream);
            mc->getObserver()->onStreamCreate(mc, st->getStreamId());
        }
        return 0;
    }
    static xqc_int_t xqcStreamWriteNotify(xqc_stream_t* stream, void* strmUserData)
    {
        QuicStreamImpl* st = (QuicStreamImpl*)strmUserData;
        if (st) {
            st->flushPendingWrites();
        }
        return 0;
    }
    static xqc_int_t xqcStreamReadNotify(xqc_stream_t* stream, void* strmUserData)
    {
        QuicStreamImpl* st = (QuicStreamImpl*)strmUserData;
        unsigned char buff[kStreamReadSize] = {0};
        ssize_t read = 0;
        uint8_t fin = 0;
        do {
            read = xqc_stream_recv(stream, buff, sizeof(buff), &fin);
            if (read == -XQC_EAGAIN) {
                break;
            }
            else if (read < 0) {
                printf("xqc_stream_recv error %zd\n", read);
                break;
            }
            st->onData((const uint8_t*)buff, read, (bool)fin);
        } while (read > 0 && !fin);
        return XQC_OK;
    }

    static xqc_int_t xqcStreamCloseNotify(xqc_stream_t*, void* strmUserData)
    {
        closeStreamFromCallback(static_cast<QuicStreamImpl*>(strmUserData));
        return XQC_OK;
    }

    static void closeStreamFromCallback(QuicStreamImpl* stream)
    {
        if (!stream) {
            return;
        }
        stream->markClosedFromCallback();
        auto* conn = stream->getConn();
        StreamCloseStats stats{stream->getStreamId(), stream->getLifetimeUs(), stream->getCloseDurationUs()};
        if (auto* obs = conn->getObserver()) {
            obs->onStreamClose(conn, stats.streamId, stats);
        }
        conn->unregisterStream(stream);
        delete stream;
    }

    static void xqcStreamClosingNotify(xqc_stream_t* stream, xqc_int_t errCode, void* strmUserData)
    {
        // QuicStreamImpl* st = (QuicStreamImpl*)strm_user_data;
        // if (!st) return;
        // Connection* conn = st->GetConn();
        // StreamCloseStats stats;
        // stats.streamId = st->GetStreamId();
        // stats.lifetimeUs = st->GetLifetimeUs();
        // stats.closeDurationUs = st->GetCloseDurationUs();
        // TransportConnectionObserver* obs = conn->GetObserver();
        // if (obs) {
        //     obs->onStreamClose(conn, stats.streamId, stats);
        // }
        // conn->UnregisterStream(st);
        // delete st;
    }

    static void xqcDatagramReadNotify(xqc_connection_t*, void* userData, const void* data, size_t dataLen, uint64_t unixTs)
    {
        auto* mc = static_cast<Connection*>(userData);
        if (auto* obs = mc ? mc->getObserver() : nullptr) {
            obs->onDatagramRead(mc, static_cast<const uint8_t*>(data), dataLen, unixTs);
        }
    }

    static void xqcDatagramWriteNotify(xqc_connection_t*, void* userData)
    {
        auto* mc = static_cast<Connection*>(userData);
        if (auto* obs = mc ? mc->getObserver() : nullptr) {
            obs->onDatagramWrite(mc);
        }
    }

    static xqc_int_t xqcDatagramLostNotify(xqc_connection_t*, uint64_t dgramId, void* userData)
    {
        auto* mc = static_cast<Connection*>(userData);
        if (auto* obs = mc ? mc->getObserver() : nullptr) {
            obs->onDatagramLost(mc, dgramId);
        }
        return 0;
    }

    static void xqcDatagramAckedNotify(xqc_connection_t*, uint64_t dgramId, void* userData)
    {
        auto* mc = static_cast<Connection*>(userData);
        if (auto* obs = mc ? mc->getObserver() : nullptr) {
            obs->onDatagramAcked(mc, dgramId);
        }
    }

    static void xqcDatagramMssUpdatedNotify(xqc_connection_t*, size_t, void*) {}

    static xqc_int_t xqcConnCertCb(const char* sni, void** chain, void** crt, void** key, void* userData)
    {
        XQC_CALLBACK(getCert, sni, chain, crt, key);
    }

    static bool readFileToString(const std::string& path, std::string& out)
    {
        std::ifstream ifs(path, std::ios::binary);
        if (!ifs)
            return false;

        ifs.seekg(0, std::ios::end);
        std::streamsize size = ifs.tellg();
        if (size < 0)
            return false;
        ifs.seekg(0, std::ios::beg);

        out.resize(static_cast<size_t>(size));
        if (size > 0 && !ifs.read(&out[0], size))
            return false;
        return true;
    }

private:
    Reactor* reactor_ = nullptr;
    X509* parsedCert_ = nullptr;
    EVP_PKEY* parsedKey_ = nullptr;
    QuicServerConfig config_;
    xqc_engine_t* engine_ = nullptr;
    size_t pendingReceiveBytes_ = 0;
    uint64_t nextWakeUs_ = 0;
    std::atomic<bool> running_{false};
    int fd_ = 0;
    Address listenAddress_;
    std::unordered_map<xqc_wt_session_t*, XQuicWtConnection*> wtSessions_;
    xqc_app_proto_callbacks_t appCbs_ = {0};
    xqc_transport_callbacks_t tcbs_ = {0};
    uint64_t connIdIndex_ = 0;
    std::mutex certMtx_;
    std::string dynamicCert_;
    std::string dynamicCertKey_;
};
