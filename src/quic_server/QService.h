// SPDX-License-Identifier: MIT
#pragma once
#include "MConnection.h"
#include "MoqWire.h"
#include "QServerDef.h"
#include "websocket/WebSocketConfig.h"
#include <cstdint>
#include <map>
#include <string>

enum class ConnectionType { Quic, WebTransport, WebSocket };
class Reactor;

/**
 * @brief Unified QService event observer interface.
 *
 * Handles both server (incoming connection) and client (outgoing connection) events.
 */
class QServiceObserver {
public:
    virtual ~QServiceObserver() = default;
    // Zero selects raw byte callbacks. Relay supplies its per-session stream limit.
    virtual size_t moqStreamLimit() const
    {
        return 0;
    }
    virtual void onMoqMessage(uint64_t conn, StreamId stream, const moq::Message& message, size_t wireSize) {}
    virtual void onClientSetup(uint64_t conn, StreamId stream, const ClientSetup&, bool beforeSetup) {}
    virtual void onServerSetup(uint64_t conn, StreamId stream, const ServerSetup&, bool beforeSetup) {}
    virtual void onPublishNamespace(uint64_t conn, StreamId stream, const PublishNamespace&, bool beforeSetup) {}
    virtual void onPublishNamespaceDone(uint64_t conn, StreamId stream, const PublishNamespaceDone&, bool beforeSetup) {}
    virtual void onPublish(uint64_t conn, StreamId stream, const Publish&, bool beforeSetup) {}
    virtual void onPublishOk(uint64_t conn, StreamId stream, const PublishOk&, bool beforeSetup) {}
    virtual void onPublishDone(uint64_t conn, StreamId stream, const PublishDone&, bool beforeSetup) {}
    virtual void onSubscribe(uint64_t conn, StreamId stream, const Subscribe&, bool beforeSetup) {}
    virtual void onSubscribeUpdate(uint64_t conn, StreamId stream, const SubscribeUpdate&, bool beforeSetup) {}
    virtual void onSubscribeNamespace(uint64_t conn, StreamId stream, const SubscribeNamespace&, bool beforeSetup) {}
    virtual void onSubscribeOk(uint64_t conn, StreamId stream, const SubscribeOk&, bool beforeSetup) {}
    virtual void onFetch(uint64_t conn, StreamId stream, const Fetch&, bool beforeSetup) {}
    virtual void onFetchOk(uint64_t conn, StreamId stream, const FetchOk&, bool beforeSetup) {}
    virtual void onFetchCancel(uint64_t conn, StreamId stream, const FetchCancel&, bool beforeSetup) {}
    virtual void onSubscribeNamespaceOk(uint64_t conn, StreamId stream, const SubscribeNamespaceOk&, bool beforeSetup) {}
    virtual void onUnSubscribe(uint64_t conn, StreamId stream, const UnSubscribe&, bool beforeSetup) {}
    virtual void onUnSubscribeNamespace(uint64_t conn, StreamId stream, const UnSubscribeNamespace&, bool beforeSetup) {}
    virtual void onGoAway(uint64_t conn, StreamId stream, const GoAway&, bool beforeSetup) {}
    virtual void onMaxRequestId(uint64_t conn, StreamId stream, const MaxRequestId&, bool beforeSetup) {}
    virtual void onRequestsBlocked(uint64_t conn, StreamId stream, const RequestsBlocked&, bool beforeSetup) {}
    virtual void onRequestError(uint64_t conn, StreamId stream, const RequestError&, bool beforeSetup, MoqMsgType) {}
    virtual void onSubgroupBegin(uint64_t conn,
                                 StreamId stream,
                                 const SubgroupHeader& subgroup,
                                 const SubgroupOptions& options,
                                 uint64_t publication,
                                 bool beforeSetup)
    {
    }
    virtual void onObjectHeader(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool beforeSetup)
    {
    }
    virtual void onObjectStatus(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool beforeSetup)
    {
    }
    virtual void onObjectPayload(uint64_t conn,
                                 StreamId stream,
                                 const SubgroupHeader& subgroup,
                                 const SubgroupObjectHeader& object,
                                 const uint8_t* data,
                                 size_t size,
                                 bool complete,
                                 bool fin,
                                 bool beforeSetup)
    {
    }
    virtual void onEndOfStream(uint64_t conn, StreamId stream, const SubgroupHeader& subgroup, bool beforeSetup) {}
    virtual void onFetchStreamBegin(uint64_t conn, StreamId stream, uint64_t request, bool beforeSetup) {}
    virtual void onFetchObjectHeader(uint64_t conn, StreamId stream, uint64_t request, const FetchObjectHeader& object, bool beforeSetup) {}
    virtual void onFetchObjectStatus(uint64_t conn, StreamId stream, uint64_t request, const FetchObjectHeader& object, bool beforeSetup) {}
    virtual void onFetchObjectPayload(uint64_t conn,
                                      StreamId stream,
                                      uint64_t request,
                                      const FetchObjectHeader& object,
                                      const uint8_t* data,
                                      size_t size,
                                      bool complete,
                                      bool fin,
                                      bool beforeSetup)
    {
    }
    virtual void onFetchStreamEnd(uint64_t conn, StreamId stream, uint64_t request, bool beforeSetup) {}
    // Posted after an admitted FETCH write fails or its terminal write is accepted by the transport.
    virtual void onFetchSendResult(uint64_t conn, uint64_t request, bool success) {}
    virtual void onFetchStreamInterrupted(uint64_t conn, StreamId stream, uint64_t request) {}
    virtual void
    onObjectDatagram(uint64_t, const DatagramObjectHeader&, const uint8_t*, size_t, std::optional<uint64_t> publication, bool beforeSetup)
    {
    }
    virtual void onProtocolViolation(uint64_t, StreamId, bool beforeSetup, const char* reason, uint16_t closeCode) {}

    /**
     * @brief Connection creation callback.
     *
     * Called after either a successful server accept or a successful client connect.
     *
     * @param connId Identifier of the new connection.
     * @param type Transport type of the connection.
     */
    virtual void onConnectionCreate(uint64_t connId, ConnectionType type) = 0;

    /**
     * @brief Connection destruction callback.
     *
     * @param connId Identifier of the destroyed connection; no underlying connection pointer is exposed.
     */
    virtual void onConnectionDestroy(uint64_t connId) = 0;

    /**
     * @brief Connection error callback, used only for failed outgoing client connections.
     *
     * @param error Error description.
     * @param connId Connection identifier, correlated with the value returned by connect().
     */
    virtual void onError(const std::string& error, uint64_t connId) {}
    virtual void onStreamCreate(uint64_t connId, StreamId streamId, MCStreamType type, CreateDir direction, bool beforeSetup = false) {}
    virtual void onStreamOpenFailed(uint64_t connId, StreamId streamId, MCStreamType type) {}
    virtual void onStreamClose(uint64_t connId, StreamId streamId, const StreamCloseStats& stats) {}
    virtual void onStreamData(uint64_t connId, StreamId streamId, const uint8_t* data, size_t len, bool end, bool beforeSetup = false) {}
    virtual void onDatagramRead(uint64_t connId, const uint8_t* data, size_t len, uint64_t unixTs, bool beforeSetup = false) {}
    virtual void onMaxStreamsUpdate(uint64_t connId, MCStreamType type, uint64_t maxStreams) {}

};

/**
 * @brief Client connection configuration.
 *
 * Passed to each connect() call to specify the server and protocol parameters.
 */
struct QServiceConnConfig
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
};

/**
 * @brief QService configuration.
 */
struct QServiceConfig
{
    int quicThreads = 0;
    WebSocketConfig websocket;
    /**
     * @brief Underlying QUIC engine type.
     */
    QuicEngineType type = MStreamEngineTypeXquic;

    /**
     * @brief Server listen port.
     *
     * Set to 0 to disable the QUIC listener; websocket configuration controls WS/WSS listeners independently.
     */
    int listenPort = 0;

    /**
     * @brief Server listen address.
     */
    std::string listenAddr = "127.0.0.1";

    /**
     * @brief Path to the server's TLS certificate file.
     */
    std::string certFile;

    /**
     * @brief Path to the server's TLS private key file.
     */
    std::string certKeyFile;

    /**
     * @brief ALPN name of the custom application protocol.
     */
    std::string quicProName = kMoqAlpn;

    /**
     * @brief xquic log level.
     *
     * Stores the mapped native xquic level (6=DEBUG through 2=ERROR).
     * During startup, setLogLevel(appLevel) accepts application levels 1-5 and stores the logleveMap result.
     */
    void setLogLevel(int level)
    {
        if (logleveMap.find(level) != logleveMap.end())
            logLevel = logleveMap[level];
    }
    std::map<int, int> logleveMap = {
        {1, 6}, {2, 5}, {3, 4}, {4, 3}, {5, 2},
    };
    int logLevel = 5;

    /**
     * @brief Event observer; the application manages its lifetime.
     */
    QServiceObserver* obs = nullptr;
};

/**
 * @brief Unified QUIC service interface.
 *
 * Combines server and client functionality:
 * - Server: listen on a port and accept connections.
 * - Client: initiate outgoing connections.
 * - Manage the Reactor event loop internally.
 * - Provide unified observer callbacks.
 *
 * Suggested usage:
 * 1) Call create(cfg) to create an instance.
 * 2) Call start() to initialize and start the service.
 * 3) Call connect(connCfg) when an outgoing connection is needed.
 * 4) Receive connection state through QServiceObserver callbacks.
 * 5) Call stop() to stop the service and release resources.
 */
class QService {
public:
    virtual ~QService() = default;

    /**
     * @brief Start the service.
     *
     * @return true on success; false on failure.
     *
     * Create and start the Reactor thread internally.
     * Also start the server listener when listenPort > 0.
     * Initialize the client transport at startup; connect() initiates individual connections.
     */
    virtual bool start() = 0;

    /**
     * @brief Initiate a connection to a server.
     *
     * @param connCfg Connection configuration.
     * @return Connection ID for later identification, or 0 on immediate failure.
     *
     * Connection results are reported through QServiceObserver callbacks.
     */
    virtual uint64_t connect(const QServiceConnConfig& connCfg) = 0;

    /**
     * @brief Close the specified connection.
     *
     * @param connId Connection ID.
     *
     * Supports both server and client connections.
     */
    virtual void closeConnection(uint64_t connId, uint16_t closeCode = 1000) = 0;
    virtual bool isConnectionClosed(uint64_t connId) = 0;
    virtual void setSessionReady(uint64_t connId) = 0;
    virtual void bindInboundAlias(uint64_t connId, uint64_t alias, uint64_t publication) = 0;
    virtual void unbindInboundAlias(uint64_t connId, uint64_t alias, uint64_t publication) = 0;
    virtual void scanIdleStreams(uint64_t connId) = 0;
    virtual ssize_t relaySubgroupBegin(uint64_t conn, const SubgroupHeader& subgroup) = 0;
    virtual ssize_t relayObjectHeader(uint64_t conn, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) = 0;
    virtual ssize_t relayObjectStatus(uint64_t conn, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) = 0;
    virtual ssize_t relayObjectPayload(uint64_t conn, const SubgroupHeader& subgroup, const uint8_t* data, size_t size, bool fin) = 0;
    virtual ssize_t relayEndOfStream(uint64_t conn, const SubgroupHeader& subgroup) = 0;
    virtual ssize_t relayDatagram(uint64_t conn, const DatagramObjectHeader& header, const uint8_t* payload, size_t size) = 0;
    virtual ssize_t relayFetchStreamBegin(uint64_t conn, uint64_t requestId) = 0;
    virtual ssize_t relayFetchObjectHeader(uint64_t conn, uint64_t requestId, const FetchObjectHeader& object) = 0;
    virtual ssize_t relayFetchObjectPayload(uint64_t conn, uint64_t requestId, const uint8_t* data, size_t size, bool fin) = 0;
    virtual ssize_t relayFetchStreamEnd(uint64_t conn, uint64_t requestId) = 0;
    virtual void relayFetchAbort(uint64_t conn, uint64_t requestId) = 0;
    virtual std::optional<uint64_t> subgroupCount(uint64_t id, uint64_t alias) = 0;
    virtual void releaseSubgroups(uint64_t id, uint64_t alias) = 0;
    virtual ssize_t sendStream(uint64_t connId, StreamId streamId, const uint8_t* data, size_t size, bool end) = 0;
    // Return a reserved ID once admitted. The transport opens it in queue order.
    virtual StreamId openStream(uint64_t connId, MCStreamType type) = 0;
    virtual void closeStream(uint64_t connId, StreamId streamId) = 0;
    virtual DatagramId sendDataGram(uint64_t connId, const uint8_t* data, size_t size) = 0;
    virtual bool canCreateNewOutgoingStream(uint64_t connId, MCStreamType type) = 0;

    /**
     * @brief Get the number of active server and client connections.
     */
    virtual size_t getConnectionCount() = 0;
    // Read on the connection owner and deliver the snapshot on the application Reactor.
    virtual bool getConnStats(uint64_t connId, std::function<void(ConnStats)> callback) = 0;

    /**
     * Run on the application Reactor. Cross-thread work is subject to the application queue budget.
     */
    virtual bool runInReactor(std::function<void()> task) = 0;
    virtual bool isOnApplicationThread() const = 0;

    /**
     * @brief Update the server certificate.
     *
     * @param cert Certificate contents.
     * @param key Private key contents.
     * @return The update result on the application Reactor, or queue admission from another thread.
     */
    virtual bool updateCert(const std::string& cert, const std::string& key) = 0;

    /**
     * @brief Stop the service: close all connections and release resources.
     */
    virtual void stop() = 0;

    /**
     * @brief Change the server and client xquic engine log levels at runtime.
     *
     * @param level Application level 1-5 (1=debug through 5=error), matching QServiceConfig::logleveMap
     *              and logXquicLevel in etc/relay.cfg. Internally, logleveMap converts it to
     *              the native xquic level (6=DEBUG through 2=ERROR) before forwarding it to QServer/QClient.
     *
     * For out-of-range input (outside 1-5), use the current config_.logLevel to prevent misuse.
     */
    virtual void setLogLevel(int level) = 0;

    /**
     * @brief Factory: create an instance for the engine selected by cfg.type.
     *
     * @param cfg Configuration.
     * @return Instance pointer on success; nullptr on failure.
     *
     * Note: the caller must release the returned object.
     */
    static QService* create(const QServiceConfig& cfg);
};
