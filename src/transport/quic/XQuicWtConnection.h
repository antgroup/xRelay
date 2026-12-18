// SPDX-License-Identifier: MIT
#ifndef XQUIC_WT_CONNECTION_H_
#define XQUIC_WT_CONNECTION_H_

#include "transport/Connection.h"
#include "transport/quic/QuicStream.h"
#include "xquic/xquic.h"
#include <atomic>
#include <unordered_map>

class XQuicWtConnection : public Connection {
public:
    XQuicWtConnection(xqc_engine_t* engine, const xqc_cid_t* id, xqc_wt_session_t* session, uint64_t connId, moq::Version version)
        : Connection(connId, version), engine_(engine), cid_(*id), session_(session)
    {
    }

    QuicStreamImpl* doCreateStreamShell(MCStreamType type) override
    {
        return new QuicStreamImpl(this, type);
    }

    bool doActivateStream(Stream* shell) override
    {
        auto* stream = static_cast<QuicStreamImpl*>(shell);
        if (shell->getStreamType() == MCBidiStream) {
            return bindStream(stream, xqc_wt_session_create_bidi_stream(session_, nullptr, nullptr));
        }
        return bindStream(stream, xqc_wt_session_create_uni_stream(session_, nullptr, nullptr));
    }

    void doCloseStream(Stream* stream) override
    {
        static_cast<QuicStreamImpl*>(stream)->closeXqc();
    }

    template <typename Stream>
    void addPeerStream(MCStreamType type, Stream* handle)
    {
        auto* stream = new QuicStreamImpl(this, type);
        stream->markPeerCreated();
        stream->setStreamId(allocateStreamId());
        bindStream(stream, handle);
        registerStream(stream);
        if (obs_) {
            obs_->onStreamCreate(this, stream->getStreamId());
        }
    }

    QuicStreamImpl* findWtStream(const void* handle) const
    {
        auto stream = wtStreams_.find(handle);
        return stream == wtStreams_.end() ? nullptr : stream->second;
    }

    QuicStreamImpl* removeWtStream(const void* handle)
    {
        auto stream = wtStreams_.find(handle);
        if (stream == wtStreams_.end()) {
            return nullptr;
        }
        auto* result = stream->second;
        wtStreams_.erase(stream);
        return result;
    }

    bool canCreateNewOutgoingStream(MCStreamType) override
    {
        return !isClosed();
    }
    QuicEngineType engineType() override
    {
        return StreamEngineTypeXquic;
    }
    QuicConnType transType() override
    {
        return QuicConnTypeWt;
    }
    std::string transTypeName() override
    {
        return "QuicConnTypeWt";
    }
    void setObserver(TransportConnectionObserver* obs) override
    {
        obs_ = obs;
    }
    TransportConnectionObserver* getObserver() override
    {
        return obs_;
    }

    void close() override
    {
        closeWithError(0);
    }
    void closeWithError(uint16_t code) override
    {
        if (isClosed()) {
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

    void setClosed()
    {
        closed_.store(true, std::memory_order_release);
        session_ = nullptr;
    }

    std::string getCidString() override
    {
        return reinterpret_cast<const char*>(xqc_dcid_str(engine_, &cid_));
    }

    DatagramId sendDatagram(const uint8_t* data, size_t size) override
    {
        uint64_t id = 0;
        if (isClosed() || xqc_wt_session_datagram_send(session_, data, size, &id) < 0) {
            return static_cast<DatagramId>(-1);
        }
        return id;
    }

    size_t getDatagramMss() override
    {
        return datagramMss_;
    }
    void setDatagramMss(size_t mss)
    {
        datagramMss_ = mss;
    }

private:
    // Native stream callbacks run on the Reactor. The native handle is opaque,
    // so incoming streams must be associated with their Relay stream here.
    template <typename Stream>
    bool bindStream(QuicStreamImpl* stream, Stream* handle)
    {
        if (!handle) {
            return false;
        }
        stream->setWebTransportStream(handle);
        wtStreams_.emplace(handle, stream);
        return true;
    }

    void doCloseConn(uint16_t code)
    {
        if (!closed_.exchange(true, std::memory_order_acq_rel)) {
            xqc_wt_session_close_with_error(session_, code, nullptr, 0);
        }
    }

    TransportConnectionObserver* obs_ = nullptr;
    xqc_engine_t* engine_;
    xqc_cid_t cid_;
    xqc_wt_session_t* session_;
    size_t datagramMss_ = 0;
    std::unordered_map<const void*, QuicStreamImpl*> wtStreams_;
    std::atomic<bool> closed_{false};
};

#endif  // XQUIC_WT_CONNECTION_H_
