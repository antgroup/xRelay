// SPDX-License-Identifier: MIT
#pragma once
#include "protocol/MediaCallback.h"
#include "protocol/MoqCodec.h"
#include "transport/Stream.h"
#include "transport/TransportTypes.h"
#include "transport/reactor/Reactor.h"
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <sys/types.h>
#include <tuple>
#include <unordered_map>
#include <vector>

class Connection;

struct ConnStats
{
    uint64_t srttUs = 0;
    uint64_t minRttUs = 0;
    uint32_t lostCount = 0;
    uint32_t sendCount = 0;
    uint32_t recvCount = 0;
    uint64_t quicInflightBytes = 0;
    bool fecEnabled = false;
    uint32_t fecSendPackets = 0;
    uint32_t fecRecoverPackets = 0;
    std::string remoteAddr;
    std::string localAddr;
};

typedef uint64_t DatagramId;

/**
 * @brief Stream statistics collected at close.
 */
struct StreamCloseStats
{
    StreamId streamId = 0;
    uint64_t lifetimeUs = 0;       // Total lifetime from creation to close, in microseconds.
    uint64_t closeDurationUs = 0;  // Time from sending FIN/calling CloseXqc to the xquic close callback, in microseconds.
};

class QuicStreamObserver {
public:
    QuicStreamObserver() {}
    virtual ~QuicStreamObserver() {}
    virtual void onData(Connection* conn, StreamId streamId, const uint8_t* data, size_t len, bool end) = 0;
};

class TransportConnectionObserver {
public:
    virtual ~TransportConnectionObserver() = default;

    virtual void onStreamCreate(Connection* conn, StreamId streamId) {}
    virtual void onError(Connection* conn, ConnectionError e) {}
    virtual void onStreamClose(Connection* conn, StreamId streamId, const StreamCloseStats& stats) {}
    virtual void onDatagramRead(Connection* conn, const uint8_t* data, size_t len, uint64_t unixTs) {}
    virtual void onDatagramWrite(Connection* conn) {}
    virtual void onDatagramLost(Connection* conn, DatagramId dgramId) {}
    virtual void onDatagramAcked(Connection* conn, DatagramId dgramId) {}
    virtual void onMaxStreamsUpdate(Connection* conn, MCStreamType type, uint64_t maxStreams) {}
};

class MoqMediaStream;
// Capture the setup state when the transport receives the bytes, before queueing.
struct MediaStreamContext
{
    StreamId id;
    bool beforeSetup;
};

// Stream and media events have the same payload on both sides of the application queue.
class MoqDataObserver {
public:
    virtual ~MoqDataObserver() = default;
    virtual void onStreamData(uint64_t connId, StreamId streamId, const uint8_t* data, size_t len, bool end, bool beforeSetup = false) {}
    virtual void onProtocolViolation(uint64_t, StreamId, bool beforeSetup, const char* reason, uint16_t closeCode) {}

    virtual void onSubgroupBegin(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupOptions& options, uint64_t publicationId) {}
    virtual void onObjectBegin(MediaStreamContext stream,
                               const SubgroupHeader& subgroup,
                               const SubgroupObjectHeader& object,
                               const SharedPayload& payload,
                               bool complete,
                               bool fin)
    {
    }
    virtual void onObjectStatus(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) {}
    virtual void onObjectPayload(MediaStreamContext stream,
                                 const SubgroupHeader& subgroup,
                                 const SubgroupObjectHeader& object,
                                 const SharedPayload& payload,
                                 bool complete,
                                 bool fin)
    {
    }
    virtual void onEndOfStream(MediaStreamContext stream, const SubgroupHeader& subgroup) {}
    virtual void onObjectDatagram(const DatagramObjectHeader&, const uint8_t*, size_t, std::optional<uint64_t> publicationId, bool beforeSetup) {}

    virtual void onFetchStreamBegin(MediaStreamContext stream, uint64_t request) {}
    virtual void onFetchObjectHeader(MediaStreamContext stream, uint64_t request, const FetchObjectHeader& object) {}
    virtual void onFetchObjectPayload(MediaStreamContext stream,
                                      uint64_t request,
                                      const FetchObjectHeader& object,
                                      const uint8_t* data,
                                      size_t size,
                                      bool complete,
                                      bool fin)
    {
    }
    virtual void onFetchStreamEnd(MediaStreamContext stream, uint64_t request) {}
    virtual void onFetchStreamInterrupted(StreamId stream, uint64_t request) {}
};

// Connection delivers decoded input synchronously on the transport owner.
class MoqIngressObserver : public MoqDataObserver {
public:
    virtual void onMoqMessage(StreamId stream, moq::Message&& message, size_t wireSize) = 0;
};

/**
 * @brief Abstract QUIC connection interface.
 *
 * Stream management model (similar to Transport connection management):
 * - OpenStream() creates a stream asynchronously and returns an application StreamId.
 * - Actual creation runs on the Reactor thread and is reported through onStreamCreate.
 * - SendStream/CloseStream/SetStreamObserver identify streams by StreamId.
 *
 * Thread safety:
 * - All stream operations (OpenStream/CloseStream/SendStream/SetStreamObserver)
 *   automatically post to the Reactor thread when called from another thread.
 * - Calls from the Reactor thread execute directly to avoid queue overhead.
 */
class Connection : private MediaCallback {
public:
    Connection(uint64_t connId, moq::Version version);
    moq::Version version() const
    {
        return codec_.version();
    }
    virtual ~Connection();
    virtual void close() = 0;
    virtual void closeWithError(uint16_t)
    {
        close();
    }
    virtual bool isClosed() = 0;

    virtual void setObserver(TransportConnectionObserver* obs) = 0;
    virtual TransportConnectionObserver* getObserver() = 0;
    void setIngressObserver(MoqIngressObserver* observer)
    {
        ingressObserver_ = observer;
    }
    // Called by the owner-side observer when it cannot enqueue a decoded event.
    void rejectIngress()
    {
        ingressAccepted_ = false;
    }

    /**
     * @brief Open an outgoing stream on this connection.
     *
     * @param stype Desired stream type.
     * @return Application stream ID, or 0 on failure.
     *
     * Create and register a QuicStreamImpl shell, then post activation to the Reactor thread.
     * Return StreamId synchronously; report successful activation through onStreamCreate.
     */
    StreamId openStream(const MCStreamType stype);
    bool openStreamWithId(StreamId streamId, MCStreamType type, std::optional<moq::Type> requestType = std::nullopt);
    /**
     * @brief Close a stream by its application stream ID.
     *
     * Calls from outside the Reactor thread are posted for asynchronous execution.
     */
    void closeStream(StreamId streamId, uint64_t reason = 0);
    /**
     * @brief Register a stream with the connection.
     */
    void registerStream(Stream* stream);

    /**
     * @brief Unregister a stream from the connection.
     */
    void unregisterStream(Stream* stream);
    void markAllStreamsClosedFromCallback();
    /**
     * @brief Set the stream's data observer.
     *
     * Calls from outside the Reactor thread are posted for asynchronous execution.
     */
    void setStreamObserver(StreamId streamId, QuicStreamObserver* observer);
    /**
     * @brief Allocate an application stream ID.
     */
    StreamId allocateStreamId()
    {
        StreamId sid = nextStreamId_.fetch_add(1);
        if (sid == 0) {
            sid = nextStreamId_.fetch_add(1);
        }
        return sid;
    }
    MCStreamType getStreamType(StreamId streamId);
    CreateDir getStreamCreateDir(StreamId streamId);
    virtual bool canCreateNewOutgoingStream(MCStreamType t) = 0;

    bool ingressStreamCreate(StreamId id, MCStreamType type, CreateDir direction, size_t streamLimit);
    bool ingressStreamClose(StreamId id, std::function<bool()> notifyClose = {});
    void scanIdleStreams(std::chrono::steady_clock::time_point now);
    void bindInboundAlias(uint64_t alias, uint64_t publicationId);
    void unbindInboundAlias(uint64_t alias, uint64_t publicationId);
    void setFetchDescending(uint64_t request, bool enabled)
    {
        if (enabled)
            descendingFetches_.insert(request);
        else
            descendingFetches_.erase(request);
    }
    bool ingressData(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool beforeSetup);
    bool ingressDatagram(const uint8_t* bytes, size_t size, bool beforeSetup);

    // ---- Stream operations (identified by StreamId) ----
    /**
     * @brief Send data on the specified stream.
     *
     * Calls from outside the Reactor thread copy the data and post it for asynchronous execution,
     * returning len if queued successfully, or -1 if enqueueing fails.
     * Calls on the Reactor thread execute synchronously and return the actual send result.
     */
    ssize_t sendStream(StreamId streamId, const uint8_t* data, size_t len, bool end);

    void expireSubgroup(const SubgroupHeader& subgroup);
    uint64_t subscriptionStreamCount(uint64_t alias) const;
    void releaseSubgroups(uint64_t alias);
    ssize_t relaySubgroupBegin(SubgroupHeader header);
    ssize_t relayObjectBegin(const SubgroupHeader& subgroup, SubgroupObjectHeader object, const SharedPayload& payload, bool fin);
    ssize_t relayObjectStatus(const SubgroupHeader& subgroup, SubgroupObjectHeader object);
    ssize_t relayObjectPayload(const SubgroupHeader& subgroup, const SharedPayload& payload, bool fin);
    ssize_t relayEndOfStream(const SubgroupHeader& subgroup);

    ssize_t relayFetchStreamBegin(uint64_t requestId, GroupOrder order, std::optional<uint64_t> fillAlias = std::nullopt);
    ssize_t relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& object);
    ssize_t relayFetchObjectPayload(uint64_t requestId, const uint8_t* data, size_t size, bool fin);
    ssize_t relayFetchStreamEnd(uint64_t requestId);
    void relayFetchAbort(uint64_t requestId, uint64_t reason = 0);

    virtual DatagramId sendDatagram(const uint8_t* data, size_t size) = 0;
    virtual size_t getDatagramMss() = 0;
    ssize_t relayDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size);

    virtual QuicEngineType engineType() = 0;
    virtual QuicConnType transType() = 0;
    virtual std::string transTypeName() = 0;
    virtual std::string getCidString() = 0;
    virtual uint64_t getConnId()
    {
        return id_;
    }

    void setConnId(uint64_t connId)
    {
        id_ = connId;
    }

    virtual ConnStats getConnStats()
    {
        return {};
    }
    void setUserData(void* data)
    {
        userData_ = data;
    }

    void* getUserData() const
    {
        return userData_;
    }

    /**
     * @brief Set the Reactor used to dispatch asynchronous operations across threads.
     *
     * Must be set before the first OpenStream call.
     */
    void setReactor(Reactor* reactor)
    {
        reactor_ = reactor;
    }

    Reactor* getReactor() const
    {
        return reactor_;
    }
    /**
     * @brief Post a task to the Reactor thread.
     *
     * @param task Task to execute.
     * @return true if queued; false if no Reactor is set or submission fails.
     *
     * Always use the Reactor's cross-thread queue, even when called on the Reactor thread.
     */
    bool runInReactor(std::function<void()> task);
    // Reactor-thread check; derived from the registered stream queues on enqueue only.
    bool canBufferStreamBytes(size_t bytes);

protected:
    virtual Stream* doCreateStreamShell(MCStreamType stype) = 0;
    virtual bool doActivateStream(Stream* shell) = 0;
    virtual void doCloseStream(Stream* stream) = 0;

    Stream* findStream(StreamId streamId);

private:
    struct NativeIngress;
    static constexpr size_t kRecvStreamIdleMaxCount = 300;
    static constexpr auto kRecvStreamIdleTimeout = std::chrono::seconds(30);
    static constexpr size_t kMaxWaitingSubgroups = 8;
    static constexpr auto kAliasWait = std::chrono::milliseconds(250);
    struct InboundStream
    {
        std::unique_ptr<MoqMediaStream> parser;
        std::optional<uint64_t> publicationId;
        std::chrono::steady_clock::time_point lastActive = std::chrono::steady_clock::now();
        std::chrono::steady_clock::time_point aliasDeadline{};
        std::optional<std::function<bool()>> deferredClose;
        bool beforeSetup = false;
    };

    bool ingressViolation(StreamId id, bool before, const char* reason, uint16_t code);
    bool routeStreamData(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before);
    bool ingressMedia(StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before);
    bool canStartSubgroup(const SubgroupHeader& subgroup) const override;
    bool ownsInboundSubgroup(const SubgroupHeader& header) const;
    void expireWaitingSubgroups(std::chrono::steady_clock::time_point now);
    void discardWaitingSubgroup(StreamId id);

    void onSubgroupBegin(const SubgroupHeader& subgroup, const SubgroupOptions& options) override;
    void onObjectBegin(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, const uint8_t* data, size_t size, bool complete, bool fin)
        override;
    void onObjectStatus(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override;
    void onObjectPayload(const SubgroupHeader& subgroup,
                         const SubgroupObjectHeader& object,
                         const uint8_t* data,
                         size_t size,
                         bool complete,
                         bool fin) override;
    void onEndOfStream(const SubgroupHeader& subgroup) override;
    void onFetchStreamBegin(uint64_t request, uint64_t streamId) override;
    void onFetchObjectHeader(uint64_t request, uint64_t streamId, const FetchObjectHeader& object) override;
    void onFetchObjectPayload(uint64_t request,
                              uint64_t streamId,
                              const FetchObjectHeader& object,
                              const uint8_t* data,
                              size_t size,
                              bool complete,
                              bool fin) override;
    void onFetchStreamEnd(uint64_t request, uint64_t streamId) override;

    ssize_t relaySubgroupObject(const SubgroupHeader& subgroup, SubgroupObjectHeader& object, bool fin, const SharedPayload& initial = {});

    // Execute CloseStream on the Reactor thread.
    void closeStreamOnReactor(StreamId streamId, uint64_t reason = 0);
    // Execute SendStream on the Reactor thread.
    ssize_t sendStreamOnReactor(Stream* stream, const StreamData& data, bool end);
    // Execute SetStreamObserver on the Reactor thread.
    void setObserverOnReactor(StreamId streamId, QuicStreamObserver* observer);

    uint64_t id_;
    moq::Codec codec_;
    void* userData_ = nullptr;
    Reactor* reactor_ = nullptr;

    MoqIngressObserver* ingressObserver_ = nullptr;
    bool ingressAccepted_ = true;
    bool ingressDead_ = false;
    std::unique_ptr<NativeIngress> ingress_;
    // MoqMediaStream invokes its callbacks synchronously on the transport owner.
    MediaStreamContext activeMedia_{};
    std::unordered_map<StreamId, InboundStream> incomingMedia_;
    std::set<uint64_t> descendingFetches_;
    std::set<StreamId> waitingSubgroups_;
    std::unordered_map<uint64_t, uint64_t> inboundAliases_;

    struct FetchSendStream
    {
        StreamId id;  // 0 records an accepted payload FIN until the stream-end event.
        GroupOrder order;
        moq::FetchHistory previous;
    };
    std::map<uint64_t, FetchSendStream> fetchSendStreams_;
    std::map<SubgroupKey, StreamId> subgroups_;
    std::map<uint64_t, uint64_t> subscriptionStreamCounts_;

    // Shared with queued tasks so releasing a discarded task never touches a
    // destroyed connection. Charge metadata as well as payload (including FIN).
    std::shared_ptr<std::atomic<size_t>> queuedSendBytes_ = std::make_shared<std::atomic<size_t>>(0);
    std::atomic<uint64_t> nextStreamId_{1};
    std::mutex streamMtx_;
    std::unordered_map<StreamId, Stream*> streams_;
};
