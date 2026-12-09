// SPDX-License-Identifier: MIT
#ifndef XQUIC_CLIENT_CONNECTION_H_
#define XQUIC_CLIENT_CONNECTION_H_

#include "../MConnection.h"
#include "../QuicStream.h"
#include <arpa/inet.h>
#include <mutex>

// Forward declaration
class XQuicClientImpl;

/**
 * @brief XQuic client connection implementation.
 *
 * Implements MConnection and wraps xqc_connection_t,
 * providing stream operations and datagram transmission/reception.
 */
class XQuicClientConnection : public MConnection {
public:
    XQuicClientConnection(XQuicClientImpl* client, xqc_engine_t* engine, const xqc_cid_t* cid, xqc_connection_t* conn, uint64_t connId);

    virtual ~XQuicClientConnection();

    // MConnection implementation
    QuicStreamImpl* doCreateStreamShell(MCStreamType stype) override;
    bool doActivateStream(MStream* shell) override;
    void doCloseStream(MStream* stream) override;

    virtual void setObserver(MConnectionObserver* obs) override
    {
        obs_ = obs;
    }

    virtual MConnectionObserver* getObserver() override
    {
        return obs_;
    }

    virtual void close() override;

    virtual bool isClosed() override
    {
        return closed_.load(std::memory_order_acquire);
    }

    virtual QuicEngineType engineType() override
    {
        return MStreamEngineTypeXquic;
    }

    virtual QuicConnType transType() override
    {
        return QuicConnTypeQuicRaw;
    }

    virtual std::string transTypeName() override
    {
        return "QuicConnTypeRaw";
    }

    virtual std::string getCidString() override;

    virtual DatagramId sendDataGram(const uint8_t* data, size_t size) override;

    virtual size_t getDatagramMss() override;

    virtual ConnStats getConnStats() override;

    virtual bool canCreateNewOutgoingStream(MCStreamType t) override
    {
        return true;  // Clients allow stream creation by default.
    }

    // XQuic-specific methods
    XQuicClientImpl* getClient() const
    {
        return client_;
    }

    xqc_connection_t* getXqcConn() const
    {
        return conn_;
    }

    const xqc_cid_t& getXqcCid() const
    {
        return cid_;
    }

    xqc_engine_t* getEngine() const
    {
        return engine_;
    }
    const xqc_cid_t* getCid() const
    {
        return &cid_;
    }

    void onStreamCreated(StreamId streamId)
    {
        if (obs_) {
            obs_->onStreamCreate(this, streamId);
        }
    }

    void onClosed()
    {
        closed_ = true;
    }

private:
    XQuicClientImpl* client_ = nullptr;
    xqc_engine_t* engine_ = nullptr;
    xqc_cid_t cid_;
    xqc_connection_t* conn_ = nullptr;
    MConnectionObserver* obs_ = nullptr;
    std::atomic<bool> closed_{false};
    std::mutex mtx_;
};

#endif  // XQUIC_CLIENT_CONNECTION_H_
