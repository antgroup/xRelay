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

class UdpServer final : private ReactorObserver {
public:
    // Runs on the UDP reactor and transfers the packet to the destination shard.
    using Deliver = std::function<void(unsigned, std::vector<uint8_t>, const sockaddr_in&, uint64_t)>;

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
    void dispatch(int slot);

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
    Deliver deliver_;
};
