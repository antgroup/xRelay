// SPDX-License-Identifier: MIT
// One native QUIC publisher, N subscribers. All timestamps share the same steady clock.
#include "MoqTestClient.h"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <thread>
#include <unistd.h>

namespace {
using namespace moq_test;
constexpr int kFps = 100;
constexpr int kMaxDuration = 120;
constexpr size_t kVideo = 1;
constexpr uint64_t kSecond = 1000000;

struct Run
{
    int port, subscribers, bitrate, duration;
    std::string name = "bench_" + std::to_string(getpid());
    std::array<size_t, 3> sizes{};
    std::array<std::vector<uint8_t>, 3> payload;
    std::atomic<uint64_t> sentAt[kFps * kMaxDuration]{};
    std::atomic<uint64_t> start{0};
    std::atomic<int> ready{0}, complete{0};
    std::atomic<bool> stop{false};

    void prepare()
    {
        // Each tick carries exactly bitrate * 1,250 bytes across the three tracks.
        sizes = {80, static_cast<size_t>(bitrate) * 1250 - 80 - 256, 256};
        for (size_t t = 0; t < sizes.size(); ++t) {
            payload[t].resize(sizes[t] + 255);
            for (size_t i = 0; i < payload[t].size(); ++i)
                payload[t][i] = static_cast<uint8_t>(t * 71 + i);
        }
    }
    const uint8_t* pattern(size_t track, uint64_t seq) const
    {
        return payload[track].data() + seq % 256;
    }
    uint64_t frames() const
    {
        return duration * kFps;
    }
};

struct Stats
{
    std::array<uint64_t, kMaxDuration + 4> bytes{};
    std::vector<uint32_t> latency;
    uint64_t last = 0;
};

bool allReady(const std::array<bool, 3>& flags)
{
    return std::all_of(flags.begin(), flags.end(), [](bool v) { return v; });
}

struct Peer : MoqTestClient
{
    struct Media
    {
        moq::SubgroupDecoder decoder{kCodec};
        SubgroupOptions options{};
        size_t track = 3;
        bool pending = false;
    };
    Run& run;
    Stats* stats;
    std::map<Stream*, Media> media;
    std::array<bool, 3> finished{};
    bool requested = false;
    bool subscribed = false;
    uint64_t lastTick = 0;

    Peer(Run& run, Stats* receiver) : MoqTestClient(!receiver, false, kMaxReadSize), run(run), stats(receiver) {}

    void drive()
    {
        tick();
        if (setup && !requested) {
            requested = true;
            request(run.name, "cap");
        }
    }

    void receiveMedia(Stream* stream, bool fin) override
    {
        if (!stats)
            return fail("unexpected media at publisher");
        const auto arrival = nowUs();
        auto& b = stream->incoming;
        auto& state = media[stream];
        auto& track = state.track;
        size_t off = 0;
        ErrorCode error = ErrorCode::NO_ERROR;
        if (track == aliases.size()) {
            uint64_t type = 0;
            const auto size = moq::readVi64(b.data(), b.size(), type);
            if (!size || !moq::isValidSubgroupType(type))
                return fail("invalid subgroup type");
            state.options = moq::getSubgroupOptions(static_cast<StreamType>(type));
            SubgroupHeader h{};
            const int n = state.decoder.parseSubgroupHeader(b.data() + size, b.size() - size, h, state.options, error);
            if (n <= 0) {
                if (fin || error != ErrorCode::PARSE_UNDERFLOW)
                    fail("incomplete subgroup");
                return;
            }
            off = size + n;
            track = std::find(aliases.begin(), aliases.end(), h.trackAlias.value) - aliases.begin();
            if (track == aliases.size() || off > b.size())
                return fail("invalid subgroup");
        }
        if (finished[track])
            return fail("media after FIN");
        const auto length = run.sizes[track];
        auto& seq = received[track];
        while (off < b.size()) {
            if (!state.pending) {
                SubgroupObjectHeader h{};
                const int n = state.decoder.parseSubgroupObjectHeader(b.data() + off, b.size() - off, h, state.options, error);
                if (n <= 0) {
                    if (error != ErrorCode::PARSE_UNDERFLOW)
                        return fail("invalid object header");
                    break;
                }
                if (static_cast<size_t>(n) > b.size() - off || seq >= run.frames() || h.objectId != seq || h.payloadLength != length)
                    return fail("object length or sequence");
                off += n;
                state.pending = true;
            }
            if (length > b.size() - off)
                break;
            if (std::memcmp(b.data() + off, run.pattern(track, seq), length))
                return fail("payload mismatch");
            const uint64_t start = run.start.load();
            if (!start || arrival < start)
                return fail("unexpected media time");
            const auto second = (arrival - start) / kSecond;
            if (second >= stats->bytes.size())
                return fail("receiver timeout");
            stats->bytes[second] += length;
            stats->last = arrival;
            if (track == kVideo) {
                const auto written = run.sentAt[seq].load(std::memory_order_acquire);
                if (!written || arrival < written)
                    return fail("invalid video timestamp");
                stats->latency.push_back(arrival - written);
            }
            ++seq;
            off += length;
            state.pending = false;
        }
        b.erase(b.begin(), b.begin() + off);
        if (fin) {
            if (state.pending || !b.empty() || seq != run.frames())
                return fail("early FIN");
            finished[track] = true;
            if (allReady(finished))
                ++run.complete;
        }
    }
};

void pin(int cpu, const std::string& name)
{
    if (cpu >= 0) {
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(cpu, &set);
        if (pthread_setaffinity_np(pthread_self(), sizeof(set), &set))
            return fail("CPU affinity");
    }
    pthread_setname_np(pthread_self(), name.c_str());
}

void receive(Run& run, int index, int cpu, int count, Stats& stats)
{
    pin(cpu, "rx" + std::to_string(index));
    stats.latency.reserve(count * run.frames());
    std::vector<std::unique_ptr<Peer>> peers;
    std::vector<pollfd> sockets;
    auto next = nowUs() + index * 173;
    while (!failed && !run.stop) {
        const auto before = nowUs();
        if (peers.size() < static_cast<size_t>(count) && before >= next) {
            auto client = std::make_unique<Peer>(run, &stats);
            if (!client->start("127.0.0.1", run.port))
                return fail("subscriber start");
            sockets.push_back({client->fd, POLLIN, 0});
            peers.push_back(std::move(client));
            next = before + 5000;
        }
        if (poll(sockets.data(), sockets.size(), 1) < 0 && errno != EINTR)
            return fail("poll");
        const auto now = nowUs();
        for (size_t i = 0; i < peers.size() && !failed; ++i) {
            auto& peer = *peers[i];
            if (!sockets[i].revents && now - peer.lastTick < 1500)
                continue;
            peer.drive();
            peer.lastTick = now;
            if (!peer.subscribed && allReady(peer.ready)) {
                peer.subscribed = true;
                ++run.ready;
            }
        }
    }
}

void drivePublisher(Peer& pub, uint64_t waitUs)
{
    pollfd pfd{pub.fd, POLLIN, 0};
    timespec timeout{0, static_cast<long>(waitUs * 1000)};
    if (ppoll(&pfd, 1, &timeout, nullptr) < 0 && errno != EINTR)
        return fail("publisher poll");
    pub.drive();
}

void publish(Peer& pub, uint64_t begin)
{
    auto& run = pub.run;
    std::array<Stream*, 3> media{};
    std::array<SubgroupHeader, 3> headers{};
    while (!failed && nowUs() + 1000 < begin)
        drivePublisher(pub, 700);
    for (size_t t = 0; t < media.size() && !failed; ++t) {
        media[t] = pub.openStream(false);
        headers[t] = {static_cast<uint64_t>(moq::getSubgroupStreamType(SubgroupIDFormat::Present, false, false)), TrackAlias(t + 1), 0, 0, 128};
        uint8_t bytes[128];
        const int n = kCodec.encodeSubgroupHeader(bytes, sizeof(bytes), headers[t]);
        if (n <= 0)
            return fail("encode subgroup");
        media[t]->outgoing.insert(media[t]->outgoing.end(), bytes, bytes + n);
    }
    for (uint64_t seq = 0; seq < run.frames() && !failed; ++seq) {
        const auto deadline = begin + seq * (kSecond / kFps);
        while (!failed) {
            auto now = nowUs();
            if (now >= deadline)
                break;
            drivePublisher(pub, std::min<uint64_t>(deadline - now, 750));
        }
        for (size_t t = 0; t < media.size() && !failed; ++t) {
            auto* stream = media[t];
            SubgroupObjectHeader object{};
            object.payloadLength = run.sizes[t];
            uint8_t bytes[128];
            const int n = kCodec.encodeObjectHeader(bytes, sizeof(bytes), headers[t], object);
            if (n <= 0)
                return fail("encode object");
            auto& b = stream->outgoing;
            if (stream->written == b.size()) {
                b.clear();
                stream->written = 0;
            }
            b.insert(b.end(), bytes, bytes + n);
            const auto* p = run.pattern(t, seq);
            b.insert(b.end(), p, p + run.sizes[t]);
            stream->finish = seq + 1 == run.frames();
            if (t == kVideo)
                run.sentAt[seq].store(nowUs(), std::memory_order_release);
            if (Peer::flush(stream) < 0)
                return fail("media write");
        }
    }
}

bool report(const Run& run, const std::vector<Stats>& stats)
{
    Stats total;
    for (const auto& worker : stats) {
        for (size_t i = 0; i < total.bytes.size(); ++i)
            total.bytes[i] += worker.bytes[i];
        total.last = std::max(total.last, worker.last);
        total.latency.insert(total.latency.end(), worker.latency.begin(), worker.latency.end());
    }
    uint64_t bytes = 0;
    for (int i = 0; i < run.duration + 4; ++i) {
        bytes += total.bytes[i];
        std::printf("SEC %d %llu\n", i, (unsigned long long)total.bytes[i]);
    }
    auto& lags = total.latency;
    const bool ok = !failed && run.complete == run.subscribers && lags.size() == run.subscribers * run.frames() &&
                    bytes == uint64_t(run.subscribers) * run.duration * run.bitrate * 125000;
    uint32_t p99 = 0;
    if (!lags.empty()) {
        auto rank = lags.begin() + (lags.size() * 99 - 1) / 100;
        std::nth_element(lags.begin(), rank, lags.end());
        p99 = *rank;
    }
    std::printf("RESULT ok=%d ready=%d complete=%d bytes=%llu frames=%zu p99=%u last_us=%llu\n", int(ok), run.ready.load(), run.complete.load(),
                (unsigned long long)bytes, lags.size(), p99, (unsigned long long)(total.last ? total.last - run.start.load() : 0));
    return ok;
}

int number(const char* text, int low, int high)
{
    int value = 0;
    auto end = text + std::strlen(text);
    auto res = std::from_chars(text, end, value);
    if (res.ec != std::errc{} || res.ptr != end || value < low || value > high) {
        std::fprintf(stderr, "Invalid argument: %s (expected %d..%d)\n", text, low, high);
        std::exit(2);
    }
    return value;
}
}  // namespace

int main(int argc, char** argv)
{
    if (argc < 7) {
        std::fprintf(stderr, "Usage: benchmark_client PORT SUBSCRIBERS MBPS SECONDS PUBLISHER_CPU RX_CPU... (-1 for unpinned)\n");
        return 2;
    }
    Run run;
    run.port = number(argv[1], 1, 65535);
    run.subscribers = number(argv[2], 1, 4096);
    run.bitrate = number(argv[3], 1, 100);
    run.duration = number(argv[4], 4, kMaxDuration);
    run.prepare();
    const int workers = argc - 6;
    if (workers > run.subscribers)
        return 2;
    pin(number(argv[5], -1, CPU_SETSIZE - 1), "publisher");
    std::vector<int> cpus;
    for (int i = 0; i < workers; ++i)
        cpus.push_back(number(argv[6 + i], -1, CPU_SETSIZE - 1));
    Peer pub(run, nullptr);
    const auto start = nowUs();
    if (!pub.start("127.0.0.1", run.port))
        return 1;
    while (!failed && !allReady(pub.ready) && nowUs() < start + 5 * kSecond)
        drivePublisher(pub, 200);
    if (failed || !allReady(pub.ready))
        return 1;
    std::vector<Stats> stats(workers);
    std::vector<std::thread> pool;
    for (int i = 0; i < workers; ++i)
        pool.emplace_back(receive, std::ref(run), i, cpus[i], (run.subscribers + workers - 1 - i) / workers, std::ref(stats[i]));
    while (!failed && (run.ready < run.subscribers || !allReady(pub.forwarding)) && nowUs() < start + 18 * kSecond)
        drivePublisher(pub, 1000);
    if (!failed && (run.ready != run.subscribers || !allReady(pub.forwarding)))
        fail("subscription timeout");
    if (!failed) {
        const auto begin = nowUs() + 400000;
        run.start = begin;
        std::printf("READY %d %llu %llu\n", run.ready.load(), (unsigned long long)begin, (unsigned long long)(begin - start));
        std::fflush(stdout);
        publish(pub, begin);
        while (!failed && run.complete < run.subscribers && nowUs() < begin + (run.duration + 3) * kSecond)
            drivePublisher(pub, 700);
        if (run.complete != run.subscribers)
            fail("delivery timeout");
        // Keep all connections alive while the runner takes its last sample.
        auto until = nowUs() + 250000;
        while (!failed && nowUs() < until)
            drivePublisher(pub, 1000);
    }
    run.stop = true;
    for (auto& thread : pool)
        thread.join();
    return report(run, stats) ? 0 : 1;
}
