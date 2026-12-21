// SPDX-License-Identifier: MIT
#pragma once
#include "transport/TransportTypes.h"
#include <atomic>
#include <cstdint>
#include <string>

class Connection;
class Reactor;

/**
 * @brief QuicClient event observer (callback interface).
 *
 * Implemented by the application to receive connection creation/destruction notifications and errors.
 *
 * Threading and timing:
 * - Callbacks run on the Reactor event-loop thread.
 * - Avoid long blocking operations in callbacks.
 */
class QuicClientObserver {
public:
    virtual ~QuicClientObserver() = default;

    /**
     * @brief Called when a new connection is established.
     *
     * @param conn Newly created connection.
     *
     * Contract:
     * - The handshake is complete or nearing completion, and data can be sent and received.
     * - QuicClient owns conn; the application may retain a pointer for later operations,
     *   but must treat it as invalid after onConnectionDestroy().
     */
    virtual void onConnectionCreate(Connection* conn) = 0;

    /**
     * @brief Called before a connection is destroyed.
     *
     * @param conn Connection about to be destroyed.
     *
     * Contract:
     * - Possible causes include peer close, errors, explicit close, and timeout.
     * - Do not use conn after this callback; release the application's connection resources here.
     */
    virtual void onConnectionDestroy(Connection* conn) = 0;

    /**
     * @brief Connection error callback.
     *
     * @param error Error description.
     * @param connId Connection identifier, correlated with the value returned by Connect().
     *
     * Contract:
     * - Called when connection establishment fails or an error occurs while connecting.
     * - connId identifies the previously submitted connection request.
     */
    virtual void onError(const std::string& error, uint64_t connId) = 0;
};

/**
 * @brief Per-connection configuration for clients with multiple connections.
 *
 * Passed to each Connect() call to specify the server and protocol parameters.
 */
struct QuicClientConnConfig
{
    /**
     * @brief Server address as IPv4/IPv6 text.
     */
    std::string serverAddr;

    /**
     * @brief Server port.
     */
    int serverPort = 0;

    /**
     * @brief Optional SNI hostname; defaults to serverAddr.
     *
     * Used for the TLS handshake's SNI extension, typically matching the certificate's domain name.
     */
    std::string serverHost;

    /**
     * @brief ALPN protocol name.
     *
     * Defaults to the MoQT ALPN.
     */
    std::string alpn = kMoqProtocol.alpn;

    /**
     * @brief Application data passed through to the connection.
     */
    void* userData = nullptr;

    /**
     * @brief Optional 0-RTT token data.
     */
    const unsigned char* token = nullptr;

    /**
     * @brief Token data length.
     */
    unsigned tokenLen = 0;

    /**
     * @brief Optional preallocated connection ID; 0 uses the internal counter.
     *
     * Supplied by Transport to keep connId allocation consistent.
     * A nonzero value is used directly, bypassing the internal fetch_add.
     */
    uint64_t connId = 0;
};

/**
 * @brief Abstract QUIC client interface.
 *
 * Goals:
 * - Provide a common client API for different QUIC engines.
 * - Initiate and manage multiple connections.
 * - Share the Reactor event loop with QuicServer.
 *
 * Suggested usage:
 * 1) Call Create(cfg) to create an instance.
 * 2) Call Start(reactor) to initialize and register with the Reactor.
 * 3) Call Connect(connCfg) to initiate a server connection.
 * 4) Receive connection state through QuicClientObserver callbacks.
 * 5) Call Stop() to stop the client and release resources.
 */
class QuicClient {
public:
    /**
     * @brief Client configuration.
     */
    struct QuicClientConfig
    {
        /**
         * @brief Underlying QUIC engine type, defined by QuicEngineType.
         */
        QuicEngineType type = StreamEngineTypeXquic;

        /**
         * @brief xquic log level.
         *
         * XQC_LOG_ERROR=2, XQC_LOG_WARN=3, XQC_LOG_STATS=4,
         * XQC_LOG_INFO=5, XQC_LOG_DEBUG=6
         */
        int logLevel = 5;

        /**
         * @brief Client event observer; the application manages its lifetime.
         */
        QuicClientObserver* obs = nullptr;
    };

    virtual ~QuicClient() = default;

    /**
     * @brief Start the client: initialize the engine, create a socket, and register with the Reactor.
     *
     * @param r Reactor instance shared with QuicServer.
     * @return true on success; false on failure.
     *
     * Contract:
     * - Connect() requires a successful Start().
     * - The caller manages the Reactor's lifetime.
     */
    virtual bool start(Reactor* r) = 0;

    /**
     * @brief Initiate a connection to the specified server.
     *
     * @param connCfg Connection configuration.
     * @return Connection ID for later identification, or 0 on immediate failure.
     *
     * Contract:
     * - Connection results are reported through QuicClientObserver callbacks.
     * - Success triggers onConnectionCreate(); failure triggers onError().
     * - The returned connId identifies the corresponding callback events.
     */
    virtual uint64_t connect(const QuicClientConnConfig& connCfg) = 0;

    /**
     * @brief Close the specified connection.
     *
     * @param connId Connection ID.
     *
     * Contract:
     * - Begin connection shutdown; onConnectionDestroy() is called eventually.
     * - No operation if the connection does not exist.
     */
    virtual void closeConnection(uint64_t connId) = 0;

    /**
     * @brief Get the number of active connections.
     */
    virtual size_t getConnectionCount() = 0;

    /**
     * @brief Stop the client: close all connections and release resources.
     *
     * Contract:
     * - No QuicClientObserver callbacks should occur after Stop().
     * - Stop() may be called repeatedly; the implementation guarantees idempotence.
     */
    virtual void stop() = 0;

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
     * @brief Factory: create a client for the engine selected by cfg.type.
     *
     * @param cfg Client configuration.
     * @return Instance pointer on success; nullptr on failure.
     *
     * Note:
     * - The caller must release the returned object.
     */
    static QuicClient* create(const QuicClientConfig& cfg);
};
