// SPDX-License-Identifier: MIT
// Integration-test transport adapter. MoQ encoding remains in
// WebSocketMoqClient.js; only opaque bytes cross this process over a framed pipe.
// stdin:  u32be length + WebSocketCodec envelope; EOF requests connection close.
// stdout: the same framing; one zero-length record means QUIC handshake complete.
// These envelopes are local IPC only. Network traffic is native QUIC (moqt-22).
#include "transport/Transport.h"
#include "transport/reactor/Reactor.h"
#include "transport/websocket/WebSocketCodec.h"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <future>
#include <memory>
#include <poll.h>
#include <unistd.h>
#include <unordered_map>

namespace {
using WebSocketCodec::Envelope;
using WebSocketCodec::Error;
using WebSocketCodec::Type;
std::atomic<bool> running{true};
std::atomic<bool> failed{false};

void stopSignal(int)
{
    running.store(false);
}

void fail(const char* message)
{
    std::fprintf(stderr, "NativeMoqClient: %s\n", message);
    failed.store(true);
    running.store(false);
}

bool readExact(uint8_t* data, size_t size, bool allowEmptyEof = false)
{
    const size_t expected = size;
    while (size && running.load()) {
        pollfd input{STDIN_FILENO, POLLIN, 0};
        int ready = poll(&input, 1, 100);
        if (ready < 0 && errno == EINTR)
            continue;
        if (ready < 0) {
            fail("stdin poll failed");
            return false;
        }
        if (!ready)
            continue;
        const ssize_t count = read(STDIN_FILENO, data, size);
        if (count < 0 && errno == EINTR)
            continue;
        if (count <= 0) {
            if (count < 0 || !allowEmptyEof || size != expected)
                fail("truncated IPC record or stdin read failure");
            return false;
        }
        data += count;
        size -= static_cast<size_t>(count);
    }
    return size == 0;
}

class NativeClient final : public TransportObserver, public ConnectionObserver, public std::enable_shared_from_this<NativeClient> {
public:
    explicit NativeClient(int output) : output_(output) {}

    Transport* service = nullptr;

    std::weak_ptr<ConnectionObserver> onConnectionCreate(uint64_t connection, ConnectionType, moq::Version version) override
    {
        if (version != moq::Version::Draft22) {
            fail("expected MoQT draft-22");
            return {};
        }
        connection_ = connection;
        service->setSessionReady(connection_);
        writeRecord({});
        return weak_from_this();
    }

    void onConnectionDestroy(uint64_t) override
    {
        connection_ = 0;
        streams_.clear();
        nativeIds_.clear();
        running.store(false);
    }

    void onError(const std::string&, uint64_t) override
    {
        fail("QUIC connection failed");
    }

    void onStreamCreate(uint64_t, uint64_t nativeId, MCStreamType type, CreateDir direction, bool) override
    {
        if (direction != CreateDir::Passive)
            return;
        if (nativeIds_.count(nativeId) || streams_.size() >= 256) {
            fail("native stream identity or capacity violation");
            return;
        }
        auto& next = nextPeerId_[type == MCUniStream];
        const uint64_t ipcId = next;
        next += 4;
        streams_.emplace(ipcId, Stream{nativeId, type == MCUniStream, false, false, false});
        nativeIds_.emplace(nativeId, ipcId);
        emit({Type::Stream, ipcId});
    }

    void onStreamData(uint64_t, uint64_t nativeId, const uint8_t* data, size_t size, bool fin, bool) override
    {
        auto mapping = nativeIds_.find(nativeId);
        if (mapping == nativeIds_.end()) {
            fail("received bytes for an unknown native stream");
            return;
        }
        auto& stream = streams_.at(mapping->second);
        const uint64_t ipcId = mapping->second;
        const size_t capacity = WebSocketCodec::kStreamChunkBytes - 1 - WebSocketCodec::varintSize(ipcId);
        size_t offset = 0;
        while (offset < size || (fin && offset == 0)) {
            const size_t count = std::min(capacity, size - offset);
            const bool last = offset + count == size;
            emit({fin && last ? Type::StreamFin : Type::Stream, ipcId, 0, count ? data + offset : nullptr, count});
            offset += count;
            if (last)
                break;
        }
        if (fin)
            stream.receivedFin = true;
    }

    void onStreamClose(uint64_t, uint64_t nativeId, const StreamCloseStats&) override
    {
        auto mapping = nativeIds_.find(nativeId);
        if (mapping == nativeIds_.end())
            return;
        const uint64_t ipcId = mapping->second;
        const auto& stream = streams_.at(ipcId);
        const bool complete = stream.uni ? (stream.local ? stream.sentFin : stream.receivedFin) : stream.sentFin && stream.receivedFin;
        if (!complete)
            emit({Type::Reset, ipcId, 0});  // The existing callback does not expose the QUIC reset code.
        streams_.erase(ipcId);
        nativeIds_.erase(mapping);
    }

    void onDatagramRead(uint64_t, const uint8_t* data, size_t size, uint64_t, bool) override
    {
        emit({Type::Datagram, 0, 0, data, size});
    }

    void process(const std::vector<uint8_t>& bytes)
    {
        if (!connection_ || service->isConnectionClosed(connection_)) {
            fail("command before QUIC handshake or after connection close");
            return;
        }
        Envelope envelope;
        if (WebSocketCodec::decode(bytes.data(), bytes.size(), envelope) != Error::None) {
            fail("invalid IPC envelope");
            return;
        }
        if (envelope.type == Type::Ping) {
            envelope.type = Type::Pong;
            emit(envelope);
            return;
        }
        if (envelope.type == Type::Pong)
            return;
        if (envelope.type == Type::Datagram) {
            if (service->sendDatagram(connection_, envelope.payload, envelope.payloadSize) == static_cast<DatagramId>(-1))
                fail("native QUIC datagram send rejected");
            return;
        }
        if (WebSocketCodec::isStream(envelope.type) && !streams_.count(envelope.streamId)) {
            const bool uni = (envelope.streamId & 2) != 0;
            if ((envelope.streamId & 1) || envelope.streamId < nextLocalId_[uni] || streams_.size() >= 256) {
                fail("invalid IPC STREAM sequence or stream limit");
                return;
            }
            // Use the connection's existing allocator for both directions.
            const StreamId nativeId = service->openStream(connection_, uni ? MCUniStream : MCBidiStream);
            if (!nativeId || nativeIds_.count(nativeId)) {
                fail("native QUIC stream creation failed");
                return;
            }
            nextLocalId_[uni] = envelope.streamId + 4;
            streams_.emplace(envelope.streamId, Stream{nativeId, uni, true, false, false});
            nativeIds_.emplace(nativeId, envelope.streamId);
        }
        auto stream = streams_.find(envelope.streamId);
        if (stream == streams_.end()) {
            // A RESET may follow local FIN after the native callback collected it.
            if (envelope.type != Type::Reset)
                fail("command for an inactive IPC stream");
            return;
        }
        if (envelope.type == Type::Reset) {
            service->closeStream(connection_, stream->second.nativeId);
            return;
        }
        if (stream->second.sentFin || (stream->second.uni && !stream->second.local)) {
            fail("invalid native stream send direction");
            return;
        }
        const bool fin = envelope.type == Type::StreamFin;
        const uint64_t nativeId = stream->second.nativeId;
        // An empty STREAM creates the IPC identity but contributes no QUIC bytes.
        if (!envelope.payloadSize && !fin)
            return;
        if (fin)
            stream->second.sentFin = true;
        size_t offset = 0;
        do {
            const size_t count = std::min(WebSocketCodec::kStreamChunkBytes, envelope.payloadSize - offset);
            const bool last = offset + count == envelope.payloadSize;
            const ssize_t result = service->sendStream(connection_, nativeId, count ? envelope.payload + offset : nullptr, count, fin && last);
            if (result < 0 || (count && result == 0)) {
                fail("native QUIC stream send rejected");
                return;
            }
            offset += count;
        } while (offset < envelope.payloadSize);
    }

    void close()
    {
        if (connection_)
            service->closeConnection(connection_);
    }

private:
    struct Stream
    {
        uint64_t nativeId;
        bool uni, local, sentFin, receivedFin;
    };

    void emit(const Envelope& envelope)
    {
        std::vector<uint8_t> bytes;
        if (WebSocketCodec::encode(envelope, bytes) != Error::None) {
            fail("native callback cannot be represented by IPC envelope");
            return;
        }
        writeRecord(bytes);
    }

    void writeRecord(const std::vector<uint8_t>& bytes)
    {
        const uint32_t size = static_cast<uint32_t>(bytes.size());
        std::vector<uint8_t> record{static_cast<uint8_t>(size >> 24), static_cast<uint8_t>(size >> 16), static_cast<uint8_t>(size >> 8),
                                    static_cast<uint8_t>(size)};
        record.insert(record.end(), bytes.begin(), bytes.end());
        size_t offset = 0;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (offset < record.size() && std::chrono::steady_clock::now() < deadline) {
            pollfd output{output_, POLLOUT, 0};
            if (poll(&output, 1, 100) < 0 && errno != EINTR)
                break;
            const ssize_t count = write(output_, record.data() + offset, record.size() - offset);
            if (count > 0)
                offset += static_cast<size_t>(count);
            else if (count < 0 && errno != EINTR && errno != EAGAIN)
                break;
        }
        if (offset != record.size())
            fail("IPC output closed or backpressured for five seconds");
    }

    const int output_;
    uint64_t connection_ = 0;  // Read and changed only on the Transport callback reactor.
    uint64_t nextLocalId_[2] = {0, 2}, nextPeerId_[2] = {1, 3};
    std::unordered_map<uint64_t, Stream> streams_;
    std::unordered_map<uint64_t, uint64_t> nativeIds_;
};

bool invoke(Transport& client, std::function<void()> operation)
{
    auto done = std::make_shared<std::promise<void>>();
    auto result = done->get_future();
    if (!client.runInReactor([done, operation = std::move(operation)] {
            operation();
            done->set_value();
        })) {
        return false;
    }
    // At most one command is outstanding; no additional IPC payload queue.
    return result.wait_for(std::chrono::seconds(6)) == std::future_status::ready;
}
}  // namespace

int main(int argc, char** argv)
{
    if (argc < 3 || argc > 4) {
        std::fprintf(stderr, "Usage: NativeMoqClient <host> <UDP-port> [SNI]\n");
        return 2;
    }
    char* end = nullptr;
    const long port = std::strtol(argv[2], &end, 10);
    if (!end || *end || port < 1 || port > 65535)
        return 2;
    // Preserve a binary pipe while routing any dependency printf to diagnostics.
    const int output = dup(STDOUT_FILENO);
    if (output < 0 || dup2(STDERR_FILENO, STDOUT_FILENO) < 0 || fcntl(output, F_SETFL, fcntl(output, F_GETFL, 0) | O_NONBLOCK) < 0)
        return 2;
    std::signal(SIGPIPE, SIG_IGN);
    std::signal(SIGINT, stopSignal);
    std::signal(SIGTERM, stopSignal);
    auto observer = std::make_shared<NativeClient>(output);
    TransportConfig config;
    config.obs = observer.get();
    config.logLevel = 2;
    std::unique_ptr<Transport> client(Transport::create(config));
    observer->service = client.get();
    if (!client || !client->start()) {
        fail("Transport startup failed");
        return 1;
    }
    TransportConnConfig connection;
    connection.serverAddr = argv[1];
    connection.serverPort = static_cast<int>(port);
    if (argc == 4)
        connection.serverHost = argv[3];
    connection.alpn = "moqt-22";
    if (!invoke(*client, [&] {
            if (!client->connect(connection))
                fail("QUIC Connect rejected");
        }))
        fail("QUIC Connect dispatch failed");
    while (running.load()) {
        uint8_t header[4];
        if (!readExact(header, sizeof(header), true))
            break;
        const uint32_t size = (uint32_t(header[0]) << 24) | (uint32_t(header[1]) << 16) | (uint32_t(header[2]) << 8) | header[3];
        if (!size || size > WebSocketCodec::kDefaultMaxMessageBytes) {
            fail("IPC length exceeds test message limit");
            break;
        }
        std::vector<uint8_t> bytes(size);
        if (!readExact(bytes.data(), bytes.size()))
            break;
        if (!invoke(*client, [&observer, bytes = std::move(bytes)] { observer->process(bytes); })) {
            fail("native command dispatch failed");
            break;
        }
    }
    invoke(*client, [&] { observer->close(); });
    client->stop();
    close(output);
    return failed.load() ? 1 : 0;
}
