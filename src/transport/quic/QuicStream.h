// SPDX-License-Identifier: MIT
#ifndef _QUICSTREAM_HPP_
#define _QUICSTREAM_HPP_

#include "sys/types.h"
#include "transport/Connection.h"
#include "transport/TransportLog.h"
#include "xquic/xqc_webtransport.h"
#include "xquic/xquic.h"
#include <atomic>
#include <chrono>
#include <deque>
#include <optional>
#include <utility>
#include <vector>

class QuicStreamImpl : public Stream {
public:
    // Shell constructor: initialize basic fields without creating an xqc_stream.
    // Leave pending set to true until activation on the Reactor thread.
    QuicStreamImpl(Connection* mconn, MCStreamType t)
        : type_(t), conn_(mconn), createDir_(CreateDir::Positive), pending_(true), createdAt_(std::chrono::steady_clock::now())
    {
    }

    // Outgoing stream: call xqc_stream_create_with_direction immediately.
    QuicStreamImpl(Connection* mconn, MCStreamType t, xqc_connection_t* conn) : type_(t), createdAt_(std::chrono::steady_clock::now())
    {
        xqc_stream_direction_t dir = t == MCBidiStream ? XQC_STREAM_BIDI : XQC_STREAM_UNI;
        conn_ = mconn;
        stream_ = xqc_stream_create_with_direction(conn, dir, this);
        createDir_ = CreateDir::Positive;
    }

    // Incoming stream: wrap an existing xqc_stream_t.
    QuicStreamImpl(Connection* mconn, MCStreamType t, xqc_stream_t* st) : type_(t), createdAt_(std::chrono::steady_clock::now())
    {
        type_ = t;
        stream_ = st;
        conn_ = mconn;
        xqc_stream_set_user_data(stream_, this);
        createDir_ = CreateDir::Passive;
    }

    void setWebTransportStream(xqc_wt_unistream_t* stream)
    {
        wtUniStream_ = stream;
    }
    void setWebTransportStream(xqc_wt_bidistream_t* stream)
    {
        wtBidiStream_ = stream;
    }

    void markPeerCreated()
    {
        createDir_ = CreateDir::Passive;
        pending_ = false;
    }

    // Activate the shell on the Reactor thread by creating an xqc_stream.
    bool init(xqc_connection_t* conn)
    {
        xqc_stream_direction_t dir = type_ == MCBidiStream ? XQC_STREAM_BIDI : XQC_STREAM_UNI;
        stream_ = xqc_stream_create_with_direction(conn, dir, this);
        return stream_ != nullptr;
    }

    ~QuicStreamImpl() override
    {
        // CloseXqc() or StreamCloseNotify handles xqc_stream_close;
        // the destructor must not call it, to avoid StreamCloseNotify accessing freed memory.
    }

    /**
     * @brief Close the underlying xqc_stream and trigger StreamCloseNotify.
     *
     * StreamCloseNotify handles QuicStreamImpl cleanup and deallocation.
     * Do not delete QuicStreamImpl directly: xqc_stream_close during destruction
     * may trigger a synchronous callback and cause a use-after-free.
     */
    void closeXqc()
    {
        // An unactivated shell has no transport object and therefore no close
        // callback to release it. Callers have already unregistered the shell.
        if (pending_ && !valid()) {
            delete this;
            return;
        }
        markCloseInitiated();
        closed_.store(true, std::memory_order_release);
        if (auto* stream = std::exchange(wtBidiStream_, nullptr)) {
            xqc_wt_bidistream_stop_sending(stream, resetCode_);
            xqc_wt_bidistream_reset(stream, resetCode_);
        }
        else if (auto* stream = std::exchange(wtUniStream_, nullptr)) {
            if (createDir_ == CreateDir::Passive) {
                xqc_wt_unistream_stop_sending(stream, 0);
            }
            else {
                xqc_wt_unistream_reset(stream, resetCode_);
            }
        }
        else if (auto* stream = std::exchange(stream_, nullptr)) {
            if (resetCode_)
                xqc_stream_reset(stream, resetCode_);
            // reset() only closes the send direction. Also stop reads on a request stream.
            if (!resetCode_ || getStreamType() == MCBidiStream)
                xqc_stream_close(stream);
        }
    }

    // The transport is releasing the handle. Block any subsequent writes.
    void markClosedFromCallback() override
    {
        closed_.store(true, std::memory_order_release);
        stream_ = nullptr;
        wtUniStream_ = nullptr;
        wtBidiStream_ = nullptr;
    }

    bool isClosed() const
    {
        return closed_.load(std::memory_order_acquire);
    }
    ssize_t send(const uint8_t* data, size_t len, bool end) override
    {
        if (closed_.load(std::memory_order_acquire)) {
            return -XQC_CLOSING;
        }
        if (localFin_)
            return end && !len ? 1 : -XQC_CLOSING;
        const auto sent = pending_ ? (enqueuePendingSend(data, len, end) ? acceptedReturn(len) : -XQC_ENOBUF) : writeOrQueue(data, len, end);
        if (end && sent > 0) {
            localFin_ = true;
            markCloseInitiated();
        }
        return sent;
    }

    MCStreamType getStreamType() override
    {
        return type_;
    }

    /**
     * @brief Set the data observer.
     *
     * If the stream is pending, retain the observer temporarily
     * and apply it to the stream when MarkActive() is called.
     */
    void setObserver(QuicStreamObserver* observer) override
    {
        if (pending_) {
            pendingObserver_ = observer;
            return;
        }
        obs_ = observer;
    }

    QuicStreamObserver* getObserver()
    {
        return obs_;
    }

    Connection* getConn() const
    {
        return conn_;
    }

    void onData(const uint8_t* data, size_t len, bool end)
    {
        if (end) {
            markCloseInitiated();
        }

        if (obs_) {
            obs_->onData(conn_, streamId_, data, len, end);
        }
    }

    bool valid() const
    {
        return stream_ || wtUniStream_ || wtBidiStream_;
    }

    bool isPending() const override
    {
        return pending_;
    }

    /**
     * @brief Transition the stream from pending to active.
     *
     * Called on the Reactor thread after OpenStream successfully creates the xqc_stream.
     * Flush all buffered send data and apply the pending observer.
     * Call only on the Reactor thread.
     */
    bool markActive() override
    {
        pending_ = false;

        // Apply the pending observer first so data callbacks can be received.
        if (pendingObserver_) {
            obs_ = pendingObserver_;
            pendingObserver_ = nullptr;
        }

        // Remove each item before handing it to the blocked queue so the
        // connection budget does not count it twice.
        while (!pendingSends_.empty()) {
            auto item = std::move(pendingSends_.front());
            pendingSends_.pop_front();
            pendingBytes_ -= item.data.size();
            if (writeOrQueue(item.data.data(), item.data.size(), item.end) < 0) {
                return false;
            }
        }
        return true;
    }

    size_t bufferedBytes() const override
    {
        return pendingBytes_ + pendingWriteBytes();
    }

    CreateDir getCreateDirection() override
    {
        return createDir_;
    }

    /**
     * @brief Record the start of closing when FIN is sent or CloseXqc is called.
     */
    void markCloseInitiated()
    {
        if (closeStartedAt_ == std::chrono::steady_clock::time_point{}) {
            closeStartedAt_ = std::chrono::steady_clock::now();
        }
    }

    /**
     * @brief Get elapsed time since closing began, in microseconds.
     *
     * Called from StreamCloseNotify; returns the microseconds from closeStartedAt_ to now.
     * Return 0 if closeStartedAt_ is unset, as when the peer initiates closing.
     */
    uint64_t getCloseDurationUs() const
    {
        if (closeStartedAt_ == std::chrono::steady_clock::time_point{}) {
            return 0;
        }
        auto now = std::chrono::steady_clock::now();
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now - closeStartedAt_).count());
    }

    /**
     * @brief Get the stream's lifetime so far, in microseconds.
     */
    uint64_t getLifetimeUs() const
    {
        auto now = std::chrono::steady_clock::now();
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now - createdAt_).count());
    }

private:
    // Send data buffered while pending.
    struct PendingSendItem
    {
        std::vector<uint8_t> data;
        bool end;
    };

    bool enqueuePendingSend(const uint8_t* data, size_t len, bool end)
    {
        if (len > kMaxPendingSendBytes - pendingBytes_ || pendingSends_.size() >= kMaxQueuedItems || (conn_ && !conn_->canBufferStreamBytes(len))) {
            return false;
        }
        PendingSendItem item;
        if (len > 0 && data != nullptr) {
            item.data.assign(data, data + len);
        }
        item.end = end;
        pendingBytes_ += item.data.size();
        pendingSends_.push_back(std::move(item));
        return true;
    }

    static ssize_t acceptedReturn(size_t len)
    {
        return static_cast<ssize_t>(len > 0 ? len : 1);
    }

    QuicStreamObserver* obs_ = nullptr;
    MCStreamType type_;
    xqc_stream_t* stream_ = nullptr;
    xqc_wt_unistream_t* wtUniStream_ = nullptr;
    xqc_wt_bidistream_t* wtBidiStream_ = nullptr;
    Connection* conn_ = nullptr;
    CreateDir createDir_ = CreateDir::Invalid;

    // Pending state (accessed only on the Reactor thread).
    bool pending_ = false;
    bool localFin_ = false;
    static constexpr size_t kMaxPendingSendBytes = 4 * 1024 * 1024;
    static constexpr size_t kMaxQueuedItems = 1024;
    std::deque<PendingSendItem> pendingSends_;
    size_t pendingBytes_ = 0;
    QuicStreamObserver* pendingObserver_ = nullptr;

    // Blocked write queue: buffers data when xqc_stream_send returns EAGAIN.
    // All accessed only on the Reactor thread (same as write_notify).
    struct BlockedWrite
    {
        std::vector<uint8_t> data;
        bool fin;
    };
    std::deque<BlockedWrite> blockedWrites_;
    bool writeBlocked_ = false;
    static constexpr size_t kMaxBlockedWriteBytes = 4 * 1024 * 1024;

    bool enqueueBlockedWrite(const uint8_t* data, size_t len, bool fin)
    {
        if (len > kMaxBlockedWriteBytes - pendingWriteBytes() || blockedWrites_.size() >= kMaxQueuedItems ||
            (conn_ && !conn_->canBufferStreamBytes(len))) {
            TRANSPORT_LOG_WARN("[STREAM][BLOCKED_DROP] streamId=%lu queuedBytes=%zu len=%zu cap=%zu", (unsigned long)streamId_, pendingWriteBytes(),
                               len, kMaxBlockedWriteBytes);
            return false;
        }
        BlockedWrite item;
        if (len > 0 && data != nullptr) {
            item.data.assign(data, data + len);
        }
        item.fin = fin;
        blockedWrites_.push_back(std::move(item));
        return true;
    }

    // Lifecycle statistics
    std::chrono::steady_clock::time_point createdAt_;
    std::chrono::steady_clock::time_point closeStartedAt_;  // Time when FIN was sent or CloseXqc was called.

    // Set before releasing the transport handle to reject subsequent writes.
    std::atomic<bool> closed_{false};

    ssize_t writeTransport(const uint8_t* data, size_t len, int fin)
    {
        if (wtUniStream_) {
            return xqc_wt_unistream_send(wtUniStream_, data, len, fin);
        }
        if (wtBidiStream_) {
            return xqc_wt_bidistream_send(wtBidiStream_, data, len, fin);
        }
        return xqc_stream_send(stream_, const_cast<uint8_t*>(data), len, fin);
    }

public:
    ssize_t writeOrQueue(const uint8_t* data, size_t len, int fin)
    {
        if (closed_.load(std::memory_order_acquire) || !valid()) {
            return -XQC_CLOSING;
        }

        // If stream is already write-blocked from a prior EAGAIN,
        // new data can only be enqueued — writing now would fail.
        if (writeBlocked_) {
            if (!enqueueBlockedWrite(data, len, fin)) {
                return -XQC_ENOBUF;
            }
            TRANSPORT_LOG_INFO("[STREAM][BLOCKED_ENQUEUE] streamId=%lu queuedBytes=%zu items=%zu len=%zu", (unsigned long)streamId_,
                               pendingWriteBytes(), blockedWrites_.size(), len);
            return acceptedReturn(len);
        }

        if (len == 0) {
            ssize_t ret = writeTransport(nullptr, 0, fin);
            if (ret < 0 && ret == -XQC_EAGAIN) {
                if (!enqueueBlockedWrite(nullptr, 0, fin)) {
                    return -XQC_ENOBUF;
                }
                writeBlocked_ = true;
                return acceptedReturn(0);
            }
            return ret < 0 ? ret : acceptedReturn(0);
        }

        size_t offset = 0;
        ssize_t ret = 0;
        while (offset < len) {
            ret = writeTransport(data + offset, len - offset, fin);
            if (ret < 0) {
                if (ret == -XQC_EAGAIN) {
                    // Buffer the unsent tail; stream_write_notify will flush later.
                    if (offset < len && !enqueueBlockedWrite(data + offset, len - offset, fin)) {
                        return -XQC_ENOBUF;
                    }
                    writeBlocked_ = true;
                    TRANSPORT_LOG_INFO("[STREAM][EAGAIN] streamId=%lu written=%zu/%zu queuedBytes=%zu items=%zu", (unsigned long)streamId_, offset,
                                       len, pendingWriteBytes(), blockedWrites_.size());
                    return acceptedReturn(len);  // data accepted (buffered)
                }
                else {
                    return ret;
                }
            }
            else {
                if (ret == 0) {
                    if (offset < len && !enqueueBlockedWrite(data + offset, len - offset, fin)) {
                        return -XQC_ENOBUF;
                    }
                    writeBlocked_ = true;
                    return acceptedReturn(len);
                }
                offset += ret;
            }
        }
        return acceptedReturn(len);
    }

    bool flushPendingWrites()
    {
        if (!writeBlocked_ || closed_.load(std::memory_order_acquire)) {
            return true;
        }
        size_t flushedBytes = 0;
        size_t origItems = blockedWrites_.size();
        while (!blockedWrites_.empty()) {
            auto& front = blockedWrites_.front();
            if (front.data.empty()) {
                ssize_t ret = writeTransport(nullptr, 0, front.fin ? 1 : 0);
                if (ret < 0) {
                    if (ret == -XQC_EAGAIN) {
                        return false;
                    }
                    TRANSPORT_LOG_WARN("[STREAM][FLUSH_ERR] streamId=%lu ret=%zd", (unsigned long)streamId_, ret);
                    conn_->closeStream(streamId_);
                    return false;
                }
                blockedWrites_.pop_front();
                continue;
            }
            size_t offset = 0;
            while (offset < front.data.size()) {
                ssize_t ret = writeTransport(front.data.data() + offset, front.data.size() - offset, front.fin ? 1 : 0);
                if (ret < 0) {
                    if (ret == -XQC_EAGAIN) {
                        if (offset > 0) {
                            front.data.erase(front.data.begin(), front.data.begin() + offset);
                        }
                        TRANSPORT_LOG_INFO("[STREAM][FLUSH_PARTIAL] streamId=%lu flushed=%zu remainingItems=%zu remainingBytes=%zu",
                                           (unsigned long)streamId_, flushedBytes, blockedWrites_.size(), pendingWriteBytes());
                        return false;  // still blocked
                    }
                    TRANSPORT_LOG_WARN("[STREAM][FLUSH_ERR] streamId=%lu ret=%zd", (unsigned long)streamId_, ret);
                    conn_->closeStream(streamId_);
                    return false;
                }
                if (ret == 0) {
                    if (offset > 0) {
                        front.data.erase(front.data.begin(), front.data.begin() + offset);
                    }
                    TRANSPORT_LOG_INFO("[STREAM][FLUSH_PARTIAL] streamId=%lu flushed=%zu remainingItems=%zu remainingBytes=%zu",
                                       (unsigned long)streamId_, flushedBytes, blockedWrites_.size(), pendingWriteBytes());
                    return false;
                }
                offset += ret;
                flushedBytes += ret;
            }
            blockedWrites_.pop_front();
        }
        writeBlocked_ = false;
        TRANSPORT_LOG_INFO("[STREAM][FLUSH_DONE] streamId=%lu flushed=%zu items=%zu->0", (unsigned long)streamId_, flushedBytes, origItems);
        return true;
    }

    size_t pendingWriteBytes() const
    {
        size_t total = 0;
        for (const auto& bw : blockedWrites_) {
            total += bw.data.size();
        }
        return total;
    }
};

#endif  //_QUICSTREAM_HPP_
