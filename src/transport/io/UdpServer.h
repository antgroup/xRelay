// SPDX-License-Identifier: MIT
#pragma once

#include "transport/reactor/Reactor.h"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <netinet/in.h>
#include <sys/socket.h>
#include <vector>

struct UdpPacket
{
    std::vector<uint8_t> bytes;
    sockaddr_in peer;
    uint64_t received;
};

class UdpServer final : private ReactorObserver {
public:
    // One ordered batch per destination shard in a recvmmsg call.
    using Deliver = std::function<void(unsigned, std::vector<UdpPacket>)>;

    ~UdpServer() override;
    bool init(const std::string& addr, int port);
    int fd() const
    {
        return fd_;
    }
    bool start(unsigned shardCount, Deliver deliver);
    // The engines continue to use the shared socket until they stop.
    void stopReceiving();

private:
    bool onReadable(int fd, void*) override;
    bool onTimeout(int) override
    {
        return true;
    }
    bool onQueueData(void*, void*) override
    {
        return true;
    }
    bool onTimerOnce(uint64_t, void*) override
    {
        return true;
    }
    void enqueue(int slot);

    static constexpr int kBatchSize = 32;
    // Keep the whole IPv4 UDP datagram, including coalesced QUIC packets.
    static constexpr size_t kMaxDatagramSize = 65507;
    uint8_t buffers_[kBatchSize][kMaxDatagramSize];
    sockaddr_in peers_[kBatchSize]{};
    iovec vectors_[kBatchSize]{};
    mmsghdr messages_[kBatchSize]{};
    int fd_ = -1;
    std::unique_ptr<Reactor> reactor_;
    std::atomic<bool> receiving_{false};
    unsigned shardCount_ = 0;
    std::vector<std::vector<UdpPacket>> batches_;
    std::vector<unsigned> activeShards_;
    Deliver deliver_;
};
