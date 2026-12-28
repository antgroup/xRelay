// SPDX-License-Identifier: MIT
// Public-xquic MoQ draft-22 end-to-end test. Payloads are synthetic, not encoded media.
#include "MoqTestClient.h"
#include <algorithm>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <poll.h>
#include <unistd.h>

namespace {
using namespace moq_test;
constexpr std::array<size_t, 3> kSizes{80, 1000, 256};

struct Client : MoqTestClient
{
    std::map<uint64_t, std::vector<uint64_t>> objects;

    // Exercise stream fragmentation even on lossless loopback links.
    explicit Client(bool pub, bool wt) : MoqTestClient(pub, wt, 31) {}
    void receiveMedia(Stream* stream, bool fin) override
    {
        if (!fin)
            return;
        const auto& bytes = stream->incoming;
        if (fetching) {
            completedFetches.push_back(bytes);
            return;
        }
        uint64_t type = 0;
        int offset = 0;
        int typeSize = moq::readVi64(bytes.data() + offset, bytes.size() - offset, type);
        if (!typeSize) {
            fail("empty media stream");
            return;
        }
        offset += typeSize;
        if (!moq::isValidSubgroupType(type)) {
            fail("unexpected media stream type");
            return;
        }
        moq::SubgroupDecoder mediaParser(kCodec);
        auto options = moq::getSubgroupOptions(static_cast<StreamType>(type));
        ErrorCode code = ErrorCode::NO_ERROR;
        SubgroupHeader header{};
        int count = mediaParser.parseSubgroupHeader(bytes.data() + offset, bytes.size() - offset, header, options, code);
        if (count <= 0 || code != ErrorCode::NO_ERROR) {
            fail("subgroup header");
            return;
        }
        offset += count;
        size_t track = 0;
        while (track < 3 && aliases[track] != header.trackAlias.value)
            ++track;
        if (track == 3) {
            fail("unknown track alias");
            return;
        }
        while (static_cast<size_t>(offset) < bytes.size()) {
            SubgroupObjectHeader object{};
            count = mediaParser.parseSubgroupObjectHeader(bytes.data() + offset, bytes.size() - offset, object, options, code);
            if (count <= 0 || code != ErrorCode::NO_ERROR) {
                fail("object header");
                return;
            }
            offset += count;
            if (lifecycle) {
                if (options.subgroupIdFormat != SubgroupIDFormat::Present || object.payloadLength != 1 ||
                    static_cast<size_t>(offset) >= bytes.size() || bytes[offset++] != object.objectId) {
                    fail("subgroup identity or payload");
                    return;
                }
                objects[header.subgroupId].push_back(object.objectId);
                continue;
            }
            if (object.payloadLength != kSizes[track] || offset + object.payloadLength > bytes.size() || object.objectId != received[track]) {
                fail("object length or sequence");
                return;
            }
            for (size_t i = 0; i < object.payloadLength; ++i)
                if (bytes[offset + i] != static_cast<uint8_t>(track * 71 + received[track] + i)) {
                    fail("payload integrity");
                    return;
                }
            offset += object.payloadLength;
            ++received[track];
        }
    }
};
template <class Predicate>
bool waitFor(std::initializer_list<Client*> clients, const char* event, Predicate ready)
{
    const auto deadline = nowUs() + 3000000;
    while (!failed && !ready() && nowUs() < deadline) {
        for (auto* client : clients)
            client->tick();
        poll(nullptr, 0, 1);
    }
    if (!failed && !ready())
        fail(event);
    return !failed;
}

bool checkFetchCancel(const char* address, int port, const std::string& ns)
{
    Client pub(true, false), sub(false, false);
    pub.fetching = sub.fetching = true;
    auto wait = [&](const char* event, auto ready) { return waitFor({&pub, &sub}, event, ready); };
    if (!pub.start(address, port) || !sub.start(address, port) || !wait("FETCH setup", [&] { return pub.setup && sub.setup; }))
        return false;
    pub.request(ns, "fetch", 0, 1);
    if (!wait("FETCH publisher ready", [&] { return pub.ready[0]; }))
        return false;
    auto request = [&](uint64_t id) {
        moq::LocationFilter filter{moq::LocationFilter::Kind::AbsoluteRange, {1, 0}, {1, 9}};
        moq::Fetch message{id, {TrackNamespace({ns}), "fetch_audio"}};
        message.locationFilters.push_back(filter);
        sub.startRequest(id, {moq::Type::FETCH, message});
    };
    auto accept = [&](uint64_t id) { pub.sendFrame(pub.requests.at(id), {moq::Type::FETCH_OK, moq::FetchOk{0, {1, 1}, {}}}, true); };
    auto frame = [](uint64_t id, uint8_t byte) {
        std::vector<uint8_t> bytes(10);
        bytes[0] = 5;
        bytes.resize(1 + moq::writeVi64(bytes.data() + 1, 9, id));
        bytes.insert(bytes.end(), {0x1c, 1, 0, 128, 2, byte, byte});
        return bytes;
    };
    request(0);
    if (!wait("first upstream FETCH", [&] { return pub.fetchRequests.size() == 1; }))
        return false;
    auto oldId = pub.fetchRequests.front();
    accept(oldId);
    auto* old = pub.openStream(false);
    old->outgoing = frame(oldId, 11);
    old->outgoing.pop_back();
    Client::flush(old);
    auto partial = frame(0, 11);
    partial.pop_back();
    if (!wait("partial downstream FETCH object", [&] {
            return sub.fetchOks == std::vector<uint64_t>{0} &&
                   std::any_of(sub.streams.begin(), sub.streams.end(), [&](const auto& s) { return !s->control && s->incoming == partial; });
        }))
        return false;
    for (const auto& stream : sub.streams)
        if (!stream->control && stream->incoming == partial)
            sub.cancelledFetch = stream.get();
    if (xqc_stream_close(sub.requests.at(0)->handle) < 0)
        return false;
    request(2);
    if (!wait("upstream cancellation and next FETCH",
              [&] { return pub.fetchCancels == std::vector<uint64_t>{oldId} && pub.fetchRequests.size() == 2; }))
        return false;
    auto newId = pub.fetchRequests.back();
    if (newId == oldId)
        return false;
    old->outgoing.push_back(11);
    old->finish = true;
    Client::flush(old);
    accept(newId);
    auto* current = pub.openStream(false);
    current->outgoing = frame(newId, 37);
    current->finish = true;
    Client::flush(current);
    return wait("cancelled stream reset and second FETCH completion",
                [&] { return sub.fetchReset && sub.fetchOks.size() == 2 && !sub.completedFetches.empty(); }) &&
           sub.fetchOks.back() == 2 && sub.completedFetches == std::vector<std::vector<uint8_t>>{frame(2, 37)};
}
bool checkLifecycle(const char* address, int port, const std::string& ns)
{
    Client publisher(true, false), early(false, false), late(false, false);
    early.lifecycle = late.lifecycle = true;
    if (!publisher.start(address, port) || !early.start(address, port) || !late.start(address, port))
        return false;
    auto wait = [&](const char* event, auto ready) { return waitFor({&publisher, &early, &late}, event, ready); };
    if (!wait("lifecycle setup", [&] { return publisher.setup && early.setup && late.setup; }))
        return false;
    publisher.request(ns, "lifecycle", 0, 1);
    if (!wait("publisher ready", [&] { return publisher.ready[0]; }))
        return false;
    early.request(ns, "lifecycle", 0, 1);
    if (!wait("early subscriber ready", [&] { return early.ready[0] && publisher.forwarding[0]; }))
        return false;

    SubgroupHeader header{static_cast<uint64_t>(moq::getSubgroupStreamType(SubgroupIDFormat::FirstObject, false, false)), TrackAlias(1), 0, 0, 128};
    uint8_t buf[128];
    auto open = [&] {
        auto* stream = publisher.openStream(false);
        int n = kCodec.encodeSubgroupHeader(buf, sizeof(buf), header);
        if (n <= 0)
            fail("subgroup encode");
        else
            stream->outgoing.assign(buf, buf + n);
        return stream;
    };
    auto send = [&](Stream* stream, uint64_t delta, uint8_t payload, bool fin) {
        SubgroupObjectHeader object{};
        object.objectIdDelta = delta;
        object.payloadLength = 1;
        int n = kCodec.encodeObjectHeader(buf, sizeof(buf), header, object);
        if (n <= 0) {
            fail("object encode");
            return;
        }
        stream->outgoing.insert(stream->outgoing.end(), buf, buf + n);
        stream->outgoing.push_back(payload);
        stream->finish = fin;
        Client::flush(stream);
    };
    auto first = open();
    send(first, 11, 11, false);
    auto hasBytes = [](const Client& c, size_t n) {
        return std::any_of(c.streams.begin(), c.streams.end(), [n](const auto& s) { return !s->control && s->incoming.size() >= n; });
    };
    // Wait for the complete first forwarded object before admitting the late subscriber.
    SubgroupHeader explicitHeader = header;
    explicitHeader.type = static_cast<uint64_t>(moq::getSubgroupStreamType(SubgroupIDFormat::Present, false, false));
    explicitHeader.trackAlias = TrackAlias(early.aliases[0]);
    explicitHeader.subgroupId = 11;
    size_t prefix = kCodec.encodeSubgroupHeader(buf, sizeof(buf), explicitHeader);
    if (!wait("first forwarded object", [&] { return hasBytes(early, prefix + 3); }))
        return false;
    late.request(ns, "lifecycle", 0, 1);
    if (!wait("late subscriber ready", [&] { return late.ready[0]; }))
        return false;
    send(first, 21, 33, false);
    publisher.sendFrame(publisher.requests.at(0),
                        {moq::Type::PUBLISH_DONE, moq::PublishDone{static_cast<uint64_t>(PublishDoneStatusCode::TRACK_ENDED), 2, ""}}, true);
    // The first subgroup remains open while a separate request completes.
    publisher.request(ns, "barrier", 1, 2);
    if (!wait("DONE processing barrier", [&] { return publisher.ready[1]; }) || !early.done.empty() || !late.done.empty())
        return false;
    auto second = open();
    send(second, 48, 48, true);
    if (!wait("downstream DONE", [&] { return !early.done.empty() && !late.done.empty(); }))
        return false;
    send(first, 3, 37, true);
    if (!wait("completed subgroups", [&] { return early.objects.size() == 2 && late.objects.size() == 2; }))
        return false;
    for (const Client* client : {&early, &late}) {
        if (client->done.size() != 1 || client->done.front().requestId != 0 || client->done.front().streamCount != 2 ||
            client->done.front().statusCode != PublishDoneStatusCode::TRACK_ENDED)
            return false;
    }
    const decltype(early.objects) earlyExpected{{11, {11, 33, 37}}, {48, {48}}};
    const decltype(late.objects) lateExpected{{11, {33, 37}}, {48, {48}}};
    return early.objects == earlyExpected && late.objects == lateExpected;
}
bool checkResumption(const char* address, int port, const std::string& savePrefix)
{
    Client first(false, false);
    if (!first.start(address, port))
        return false;
    const auto deadline = nowUs() + 5000000;
    while (!failed && (!first.setup || first.saved.session.empty() || first.saved.parameters.empty()) && nowUs() < deadline) {
        first.tick();
        poll(nullptr, 0, 1);
    }
    if (failed || !first.setup || first.serverShard < 0 || first.saved.session.empty() || first.saved.parameters.empty())
        return false;
    if (!savePrefix.empty()) {
        auto save = [](const std::string& path, const std::vector<char>& data) {
            std::ofstream file(path, std::ios::binary);
            file.write(data.data(), data.size());
            file.close();
            return file.good();
        };
        return save(savePrefix + ".session", first.saved.session) && save(savePrefix + ".params", first.saved.parameters);
    }
    for (int attempt = 0; attempt < 32; ++attempt) {
        Client next(false, false);
        if (!next.start(address, port, &first.saved))
            return false;
        const auto end = nowUs() + 3000000;
        while (!failed && !next.setup && nowUs() < end) {
            next.tick();
            poll(nullptr, 0, 1);
        }
        if (failed || !next.setup || next.serverShard < 0)
            return false;
        if (next.serverShard != first.serverShard) {
            const auto flag = xqc_conn_get_stats(next.engine, &next.clientCid).early_data_flag;
            std::printf("0-RTT SETUP: ticket shard=%d resumed shard=%d accepted=%d\n", first.serverShard, next.serverShard, flag == XQC_0RTT_ACCEPT);
            return flag == XQC_0RTT_ACCEPT;
        }
    }
    return false;
}
bool checkRestart(const char* address, int port, const std::string& prefix)
{
    auto read = [](const std::string& path) {
        std::ifstream file(path, std::ios::binary);
        return std::vector<char>(std::istreambuf_iterator<char>(file), {});
    };
    Client::Ticket ticket{read(prefix + ".session"), read(prefix + ".params")};
    Client client(true, false);
    if (ticket.session.empty() || ticket.parameters.empty() || !client.start(address, port, &ticket))
        return false;
    const auto end = nowUs() + 5000000;
    bool requested = false;
    while (!failed && !client.ready[0] && nowUs() < end) {
        client.tick();
        if (client.setup && !requested) {
            client.request("restart", std::to_string(getpid()), 0, 1);
            requested = true;
        }
        poll(nullptr, 0, 1);
    }
    return !failed && client.ready[0] && xqc_conn_get_stats(client.engine, &client.clientCid).early_data_flag == XQC_0RTT_REJECT;
}
}  // namespace

int main(int argc, char** argv)
{
    const char* address = "127.0.0.1";
    int port = 8800, duration = 10;
    bool webTransport = false, resume = false, lifecycle = false, fetchCancel = false;
    std::string nameSpace = "public_smoke_" + std::to_string(getpid()), base = "smoke";
    std::string saveTicket, oldTicket;
    int option;
    while ((option = getopt(argc, argv, "flrws:o:a:p:d:n:t:")) != -1) {
        switch (option) {
            case 'a':
                address = optarg;
                break;
            case 'p':
                port = atoi(optarg);
                break;
            case 'd':
                duration = atoi(optarg);
                break;
            case 'n':
                nameSpace = optarg;
                break;
            case 't':
                base = optarg;
                break;
            case 'f':
                fetchCancel = true;
                break;
            case 's':
                saveTicket = optarg;
                break;
            case 'o':
                oldTicket = optarg;
                break;
            case 'l':
                lifecycle = true;
                break;
            case 'r':
                resume = true;
                break;
            case 'w':
                webTransport = true;
                break;
            default:
                return 2;
        }
    }
    if (port < 1 || port > 65535 || duration < 1 || duration > 300)
        return 2;
    if (fetchCancel)
        return checkFetchCancel(address, port, nameSpace) ? 0 : 1;
    if (lifecycle)
        return checkLifecycle(address, port, nameSpace) ? 0 : 1;
    if (!oldTicket.empty())
        return checkRestart(address, port, oldTicket) ? 0 : 1;
    if (resume || !saveTicket.empty())
        return !webTransport && checkResumption(address, port, saveTicket) ? 0 : 1;
    Client publisher(true, webTransport), subscriber(false, webTransport);
    if (!publisher.start(address, port) || !subscriber.start(address, port)) {
        std::fprintf(stderr, "client initialization failed\n");
        return 1;
    }
    uint64_t start = nowUs(), sendStart = 0, nextSend = 0, sent = 0;
    bool published = false, subscribed = false, finished = false;
    std::array<Stream*, 3> media{};
    std::array<SubgroupHeader, 3> headers{};
    while (!failed && nowUs() - start < static_cast<uint64_t>(duration + 15) * 1000000) {
        publisher.tick();
        subscriber.tick();
        if (publisher.setup && !published) {
            publisher.request(nameSpace, base);
            published = true;
        }
        if (subscriber.setup && std::all_of(publisher.ready.begin(), publisher.ready.end(), [](bool value) { return value; }) && !subscribed) {
            subscriber.request(nameSpace, base);
            subscribed = true;
        }
        if (!sendStart && std::all_of(publisher.forwarding.begin(), publisher.forwarding.end(), [](bool value) { return value; }) &&
            std::all_of(subscriber.ready.begin(), subscriber.ready.end(), [](bool value) { return value; })) {
            sendStart = nextSend = nowUs();
            for (size_t track = 0; track < 3; ++track) {
                media[track] = publisher.openStream(false);
                headers[track] = {static_cast<uint64_t>(moq::getSubgroupStreamType(SubgroupIDFormat::Present, false, false)), TrackAlias(track + 1),
                                  0, 0, 128};
                uint8_t buffer[128];
                int length = kCodec.encodeSubgroupHeader(buffer, sizeof(buffer), headers[track]);
                media[track]->outgoing.insert(media[track]->outgoing.end(), buffer, buffer + length);
            }
        }
        if (sendStart && !finished && nowUs() >= nextSend) {
            finished = nowUs() - sendStart >= static_cast<uint64_t>(duration) * 1000000;
            for (size_t track = 0; track < 3; ++track) {
                SubgroupObjectHeader object{};
                object.objectIdDelta = 0;
                object.payloadLength = kSizes[track];
                uint8_t buffer[128];
                int length = kCodec.encodeObjectHeader(buffer, sizeof(buffer), headers[track], object);
                auto& output = media[track]->outgoing;
                output.insert(output.end(), buffer, buffer + length);
                for (size_t i = 0; i < kSizes[track]; ++i)
                    output.push_back(static_cast<uint8_t>(track * 71 + sent + i));
                media[track]->finish = finished;
                Client::flush(media[track]);
            }
            ++sent;
            nextSend += 50000;
        }
        if (finished && std::all_of(subscriber.received.begin(), subscriber.received.end(), [sent](uint64_t count) { return count == sent; }))
            break;
        poll(nullptr, 0, 1);
    }
    bool pass = !failed && finished;
    for (size_t track = 0; track < 3; ++track) {
        std::printf("%s sent=%llu received=%llu bytes=%llu\n", kNames[track], (unsigned long long)sent,
                    (unsigned long long)subscriber.received[track], (unsigned long long)(subscriber.received[track] * kSizes[track]));
        pass = pass && sent > 0 && subscriber.received[track] == sent;
    }
    if (pass && webTransport) {
        publisher.sendWtDatagram();
        const uint64_t datagramDeadline = nowUs() + 3000000;
        while (!failed && !subscriber.datagramReceived && nowUs() < datagramDeadline) {
            publisher.tick();
            subscriber.tick();
            poll(nullptr, 0, 1);
        }
        if (!subscriber.datagramReceived)
            fail("WT datagram delivery");
        else
            std::puts("WebTransport datagram payload verified");

        publisher.closeWtSession();
        subscriber.closeWtSession();
        const uint64_t closeDeadline = nowUs() + 3000000;
        while (!failed && (publisher.wtSession || subscriber.wtSession) && nowUs() < closeDeadline) {
            publisher.tick();
            subscriber.tick();
            poll(nullptr, 0, 1);
        }
        if (publisher.wtSession || subscriber.wtSession)
            fail("WT session close callback");
        pass = !failed;
    }
    std::printf("SELF_CHECK: %s\n", pass ? "PASS" : "FAIL");
    std::fflush(stdout);
    return pass ? 0 : 1;
}
