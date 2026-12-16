// SPDX-License-Identifier: MIT
#pragma once
#include "transport/TransportTypes.h"
#include <array>
#include <atomic>
#include <string>
#include <sys/socket.h>

class Connection;
class Reactor;

/**
 * @brief Server event observer (callback interface).
 *
 * Implemented by the application to receive connection creation and destruction notifications.
 *
 * Threading and timing:
 * - Callbacks may run on the network thread or the Server::Loop() thread, depending on the engine.
 * - Avoid long blocking operations in callbacks; dispatch to an application thread if needed.
 *
 * Lifetime:
 * - The underlying implementation owns conn passed to onConnectionCreate() and manages its lifetime.
 *   The application may retain a pointer, but must treat it as invalid after onConnectionDestroy().
 */
class QuicServerObserver {
public:
    virtual ~QuicServerObserver() = default;

    /**
     * @brief Called when a new connection is accepted and becomes available.
     *
     * @param conn Newly created connection.
     *
     * Contract:
     * - The server has accepted the connection; further dispatch/initialization, such as setting TransportConnectionObserver, may proceed.
     * - For ALPN-based dispatch, some implementations invoke this callback before the handshake completes.
     *   If the application requires the negotiated ALPN/protocol type, use Connection::TransType() or
     *   the connection-established event, if provided by the implementation.
     */
    virtual void onConnectionCreate(Connection* conn) = 0;

    /**
     * @brief Called before a connection is destroyed.
     *
     * @param conn Connection about to be destroyed.
     *
     * Contract:
     * - Possible causes include peer close, errors, server Stop(), and timeout.
     * - Do not use conn after this callback; release the application's connection resources here.
     */
    virtual void onConnectionDestroy(Connection* conn) = 0;
};

/**
 * @brief Abstract QUIC server interface.
 *
 * Goals:
 * - Provide a common server API for QUIC engines such as xquic, msquic, and quiche.
 * - Support both of the following through the same application logic:
 *   - Custom raw QUIC application protocols with a custom ALPN, such as cfg.quicProName.
 *   - HTTP/3-based protocols such as WebTransport, typically using h3 ALPN + CONNECT.
 *
 * Suggested usage:
 * 1) Call Create(cfg) to create an instance.
 * 2) Call Start() to initialize and start listening.
 * 3) Drive events by repeatedly calling Loop(), or through internal threads, depending on the implementation.
 * 4) Call Stop() to stop the server and release resources.
 */
class QuicServer {
public:
    /**
     * @brief Server configuration.
     */
    struct QuicServerConfig
    {
        /**
         * @brief Underlying QUIC engine type, defined by QuicEngineType.
         *
         * For example, StreamEngineTypeXquic selects xquic as the underlying implementation.
         */
        QuicEngineType type = StreamEngineTypeXquic;

        /**
         * @brief Listen port.
         */
        int port = 0;

        /**
         * @brief Listen address as IPv4/IPv6 text; defaults to "0.0.0.0".
         *
         * Notes:
         * - An IPv6 address such as "::" requires IPv6 support in the socket and operating system.
         * - Simultaneous IPv4/IPv6 support, such as dual-stack behavior, is implementation-defined.
         */
        std::string addr = "0.0.0.0";

        /**
         * @brief Path to the server's TLS certificate file.
         *
         * QUIC/TLS generally requires a valid certificate; tests may use a self-signed certificate.
         */
        std::string certFile;

        /**
         * @brief Path to the TLS private key file matching certFile.
         */
        std::string certKeyFile;

        /**
         * @brief ALPN/protocol name for dispatching a custom raw QUIC application protocol.
         *
         * Example: "moqt-22".
         *
         * Notes:
         * - ALPN identifies the application protocol negotiated during the TLS handshake.
         * - If the server supports both H3/WT and raw QUIC, use a distinct non-"h3*" name for the custom protocol.
         */
        std::string quicProName = kMoqAlpn;

        /**
         * @brief Server event observer; the application manages its lifetime.
         *
         * Requirements:
         * - Set before Start().
         * - Remain valid throughout the server lifetime until callbacks cease after Stop().
         */
        QuicServerObserver* obs = nullptr;  // Managed by the application.

        /**
         * @brief xquic log level.
         *
         * Notes:
         *  XQC_LOG_ERROR   = 2,
         *  XQC_LOG_WARN    = 3,
         *  XQC_LOG_STATS   = 4,
         *  XQC_LOG_INFO    = 5,
         *  XQC_LOG_DEBUG   = 6,
         */
        int logLevel = 5;

        std::function<uint64_t()> acquireConnId;
        unsigned shardIndex = 0;
        std::array<uint8_t, 48> sessionTicketKey{};
        bool hasSharedTicketKey = false;
        int sharedUdpFd = -1;
    };

    virtual ~QuicServer() = default;

    /**
     * @brief Start the server: initialize the engine, load certificates, create a socket, and listen.
     *
     * @return true on success; false on failure (see logs or implementation-specific error reporting).
     *
     * Contract:
     * - Loop() requires a successful Start().
     */
    virtual bool start(Reactor* r) = 0;

    /**
     * @brief Run one iteration of event processing and network I/O.
     *
     * @return true while running normally; false on an unrecoverable error or stop, as defined by the implementation.
     *
     * Notes:
     * - Externally driven implementations require repeated Loop() calls, such as while(running) Loop().
     * - Implementations with internal threads may provide Loop() only for compatibility or as a no-op.
     */
    virtual bool loop() = 0;
    virtual void processPacket(const uint8_t* data, size_t size, const sockaddr* peer, socklen_t peerLen, uint64_t receiveTime) = 0;

    /**
     * @brief Stop the server: stop listening and release resources.
     *
     * Contract:
     * - No QuicServerObserver callbacks should occur after Stop().
     * - Stop() may be called repeatedly; idempotence is defined by the implementation.
     */
    virtual void stop() = 0;
    virtual bool updateCert(const std::string& cert, const std::string& key) = 0;

    /**
     * @brief Set the xquic engine log level at runtime.
     *
     * @param level Mapped xquic log level (2=ERROR through 6=DEBUG; see xqc_log_level_t).
     *
     * Unlike Transport::SetLogLevel, this takes a native xquic level that Transport
     * has already mapped before forwarding it.
     */
    virtual void setLogLevel(int level) = 0;

    /**
     * @brief Factory: create a server for the engine selected by cfg.type.
     *
     * @param cfg Server configuration.
     * @return Instance pointer on success; nullptr on failure, as defined by the implementation.
     *
     * Note:
     * - The caller must release the object, for example with delete or an implementation-provided Destroy(), if available.
     */
    static QuicServer* create(const QuicServerConfig& cfg);
};
