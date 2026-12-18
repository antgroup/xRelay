// SPDX-License-Identifier: MIT
#pragma once
#include "transport/TransportTypes.h"
#include <chrono>
#include <cstddef>
#include <optional>
#include <sys/types.h>
#include <tuple>

namespace moq {
enum class Type : uint64_t;
}

using StreamId = uint64_t;
using SubgroupKey = std::tuple<uint64_t, uint64_t, uint64_t>;
enum class CreateDir { Passive, Positive, Invalid };
class QuicStreamObserver;

// Borrowed bytes are valid for the synchronous call. A shared fragment can
// be retained by a blocked stream without copying its contents.
struct StreamData
{
    StreamData(const uint8_t* bytes, size_t len) : data(bytes), size(len) {}
    explicit StreamData(const SharedPayload& fragment)
        : data(fragment ? fragment->data() : nullptr), size(fragment ? fragment->size() : 0), payload(fragment)
    {
    }

    const uint8_t* data;
    size_t size;
    SharedPayload payload;
};

// The connection tracks stream identity and MoQ send state. Each transport
// supplies the stream implementation and owns its underlying handle.
class Stream {
public:
    virtual ~Stream() = default;
    StreamId getStreamId() const
    {
        return streamId_;
    }
    void setStreamId(StreamId id)
    {
        streamId_ = id;
    }

    virtual MCStreamType getStreamType() = 0;
    virtual CreateDir getCreateDirection() = 0;
    virtual bool isPending() const = 0;
    virtual bool markActive() = 0;
    virtual ssize_t send(const StreamData& data, bool fin) = 0;
    virtual size_t bufferedBytes() const = 0;
    virtual void setObserver(QuicStreamObserver*) {}
    virtual void markClosedFromCallback() {}

    std::chrono::steady_clock::time_point objectDeadline_ = std::chrono::steady_clock::time_point::max();
    uint64_t resetCode_ = 0;
    std::optional<moq::Type> requestType_;
    std::optional<SubgroupKey> subgroupKey_;
    std::optional<uint64_t> fetchSendRequestId_;
    std::optional<uint64_t> lastObjectId_;

protected:
    StreamId streamId_ = 0;
};
