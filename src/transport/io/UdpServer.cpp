// SPDX-License-Identifier: MIT
#include "transport/io/UdpServer.h"
#include "transport/io/Socket.h"
#include "transport/quic/ShardCid.h"
#include "util/Util.h"

#include <cerrno>
#include <cstdio>
#include <unistd.h>
#include <utility>
#include <xquic/xquic.h>

namespace {
uint32_t hashPeer(const sockaddr_in& peer)
{
    uint32_t hash = 2166136261u;
    const auto* address = reinterpret_cast<const uint8_t*>(&peer.sin_addr.s_addr);
    const auto* port = reinterpret_cast<const uint8_t*>(&peer.sin_port);
    for (size_t i = 0; i < sizeof(peer.sin_addr.s_addr); ++i)
        hash = (hash ^ address[i]) * 16777619u;
    for (size_t i = 0; i < sizeof(peer.sin_port); ++i)
        hash = (hash ^ port[i]) * 16777619u;
    return hash;
}
}  // namespace

UdpServer::~UdpServer()
{
    stopReceiving();
    if (fd_ >= 0)
        ::close(fd_);
}

bool UdpServer::init(const std::string& addr, int port)
{
    fd_ = Socket::createUdpSocket();
    if (fd_ < 0)
        return false;

    // Linux doubles the requested size for socket accounting, yielding 416 KiB per direction.
    constexpr int kBufferRequest = 208 * 1024;
    if (::setsockopt(fd_, SOL_SOCKET, SO_RCVBUF, &kBufferRequest, sizeof(kBufferRequest)) < 0)
        std::perror("setsockopt SO_RCVBUF");
    if (::setsockopt(fd_, SOL_SOCKET, SO_SNDBUF, &kBufferRequest, sizeof(kBufferRequest)) < 0)
        std::perror("setsockopt SO_SNDBUF");
    return Socket::bind(fd_, Address(addr, port, fd_));
}

bool UdpServer::start(unsigned shardCount, Deliver deliver)
{
    if (fd_ < 0 || shardCount == 0 || shardCount > ShardCid::kMaxShardCount || !deliver)
        return false;
    shardCount_ = shardCount;
    batches_.resize(shardCount);
    deliver_ = std::move(deliver);
    reactor_.reset(Reactor::create());
    if (!reactor_ || !reactor_->addReadable(fd_, this, nullptr))
        return false;

    receiving_ = true;
    if (reactor_->start("udp-io"))
        return true;
    receiving_ = false;
    return false;
}

void UdpServer::stopReceiving()
{
    receiving_ = false;
    if (reactor_) {
        reactor_->stop();
        reactor_.reset();
    }
}

bool UdpServer::onReadable(int fd, void*)
{
    while (receiving_) {
        for (int i = 0; i < kBatchSize; ++i) {
            vectors_[i] = {buffers_[i], sizeof(buffers_[i])};
            auto& header = messages_[i].msg_hdr;
            header.msg_name = &peers_[i];
            header.msg_namelen = sizeof(peers_[i]);
            header.msg_iov = &vectors_[i];
            header.msg_iovlen = 1;
            header.msg_flags = 0;
        }
        const int count = ::recvmmsg(fd, messages_, kBatchSize, MSG_DONTWAIT, nullptr);
        if (count < 0 && errno == EINTR)
            continue;
        if (count <= 0)
            break;
        for (int i = 0; i < count; ++i)
            enqueue(i);
        for (auto shard : activeShards_)
            deliver_(shard, std::exchange(batches_[shard], {}));
        activeShards_.clear();
        if (count < kBatchSize)
            break;
    }
    return true;
}

void UdpServer::enqueue(int slot)
{
    const auto& message = messages_[slot];
    if (message.msg_len == 0 || (message.msg_hdr.msg_flags & MSG_TRUNC))
        return;
    const auto* buffer = buffers_[slot];
    xqc_cid_t dcid{}, scid{};
    if (xqc_packet_parse_cid(&dcid, &scid, ShardCid::kCidLen, buffer, message.msg_len) != XQC_OK)
        return;

    const auto& peer = peers_[slot];
    int shard;
    if (!ShardCid::DecodeShard(dcid.cid_buf, dcid.cid_len, ShardCid::kCidLen, shardCount_, shard))
        shard = hashPeer(peer) % shardCount_;
    auto& batch = batches_[shard];
    if (batch.empty())
        activeShards_.push_back(shard);
    batch.push_back({std::vector<uint8_t>(buffer, buffer + message.msg_len), peer, Util::timeMicro()});
}
