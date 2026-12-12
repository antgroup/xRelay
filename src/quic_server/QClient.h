// SPDX-License-Identifier: MIT
#pragma once
#include "QServerDef.h"
#include <atomic>
#include <cstdint>
#include <string>

class MConnection;
class Reactor;

/**
 * @brief QClient event observer (callback interface).
 *
 * Implemented by the application to receive connection creation/destruction notifications and errors.
 *
 * Threading and timing:
 * - Callbacks run on the Reactor event-loop thread.
 * - Avoid long blocking operations in callbacks.
 */
class QClientObserver {
public:
    virtual ~QClientObserver() = default;

    /**
     * @brief Called when a new connection is established.
     *
     * @param conn Newly created connection.
     *
     * Contract:
     * - The handshake is complete or nearing completion, and data can be sent and received.
     * - QClient owns conn; the application may retain a pointer for later operations,
     *   but must treat it as invalid after onConnectionDestroy().
     */
    virtual void onConnectionCreate(MConnection* conn) = 0;

    /**
     * @brief Called before a connection is destroyed.
     *
     * @param conn Connection about to be destroyed.
     *
     * Contract:
     * - Possible causes include peer close, errors, explicit close, and timeout.
     * - Do not use conn after this callback; release the application's connection resources here.
     */
    virtual void onConnectionDestroy(MConnection* conn) = 0;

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
struct QClientConnConfig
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
     * Examples: "moqt-22", "h3".
     */
    std::string alpn = kMoqAlpn;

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
     * Supplied by QService to keep connId allocation consistent.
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
 * - Share the Reactor event loop with QServer.
 *
 * Suggested usage:
 * 1) Call Create(cfg) to create an instance.
 * 2) Call Start(reactor) to initialize and register with the Reactor.
 * 3) Call Connect(connCfg) to initiate a server connection.
 * 4) Receive connection state through QClientObserver callbacks.
 * 5) Call Stop() to stop the client and release resources.
 */
class QClient {
public:
    /**
     * @brief Client configuration.
     */
    struct QClientConfig
    {
        /**
         * @brief Underlying QUIC engine type, defined by QuicEngineType.
         */
        QuicEngineType type = MStreamEngineTypeXquic;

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
        QClientObserver* obs = nullptr;
    };

    virtual ~QClient() = default;

    /**
     * @brief Start the client: initialize the engine, create a socket, and register with the Reactor.
     *
     * @param r Reactor instance shared with QServer.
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
     * - Connection results are reported through QClientObserver callbacks.
     * - Success triggers onConnectionCreate(); failure triggers onError().
     * - The returned connId identifies the corresponding callback events.
     */
    virtual uint64_t connect(const QClientConnConfig& connCfg) = 0;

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
     * - No QClientObserver callbacks should occur after Stop().
     * - Stop() may be called repeatedly; the implementation guarantees idempotence.
     */
    virtual void stop() = 0;

    /**
     * @brief Set the xquic engine log level at runtime.
     *
     * @param level Mapped xquic log level (2=ERROR through 6=DEBUG; see xqc_log_level_t).
     *
     * Unlike QService::SetLogLevel, this takes a native xquic level that QService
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
    static QClient* create(const QClientConfig& cfg);
};
