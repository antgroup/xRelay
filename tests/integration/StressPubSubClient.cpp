// SPDX-License-Identifier: MIT
// Public-xquic MoQ draft-14 end-to-end test. Payloads are synthetic, not encoded media.
#include "MoqMessage.h"
#include "MoqUtil.h"
#include "QuicUtil.h"
#include <algorithm>
#include <arpa/inet.h>
#include <array>
#include <cstdio>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <memory>
#include <poll.h>
#include <unordered_map>
#include <vector>
#include <xquic/xqc_webtransport.h>
#include <xquic/xquic.h>

namespace {
constexpr uint64_t kVersion = 0xff00000e;
constexpr std::array<size_t, 3> kSizes{80, 1000, 256};
constexpr std::array<const char*, 3> kNames{"audio", "video", "data"};
constexpr std::array<uint8_t, 8> kDatagramPayload{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef};
uint64_t nowUs()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}
bool failed = false;
void fail(const char* reason)
{
    std::fprintf(stderr, "FAIL: %s\n", reason);
    failed = true;
}
struct Client;
struct Stream
{
    Client* client;
    xqc_stream_t* handle = nullptr;
    xqc_wt_bidistream_t* wtBidi = nullptr;
    xqc_wt_unistream_t* wtUni = nullptr;
    bool control = false;
    bool finish = false;
    size_t written = 0;
    std::vector<uint8_t> outgoing, incoming;
};
struct Client
{
    struct Ticket
    {
        std::vector<char> session, parameters;
    };
    Ticket saved;
    xqc_cid_t clientCid{};
    int serverShard = -1;
    bool publisher;
    bool webTransport;
    int fd = -1;
    xqc_engine_t* engine = nullptr;
    xqc_connection_t* connection = nullptr;
    xqc_wt_session_t* wtSession = nullptr;
    std::unordered_map<xqc_wt_unistream_t*, Stream*> wtIncoming;
    Stream* control = nullptr;
    std::vector<std::unique_ptr<Stream>> streams;
    MoqMsgWriter writer;
    MoqMsgParser parser;
    bool setup = false;
    bool stopping = false;
    bool lifecycle = false;
    bool fetching = false;
    Stream* cancelledFetch = nullptr;
    bool fetchReset = false;
    std::vector<uint64_t> fetchRequests, fetchCancels, fetchOks;
    std::vector<std::vector<uint8_t>> completedFetches;
    std::vector<PublishDone> done;
    std::map<uint64_t, std::vector<uint64_t>> objects;
    bool datagramReceived = false;
    std::array<bool, 3> ready{};
    std::array<uint64_t, 3> aliases{}, received{};
    explicit Client(bool pub, bool wt) : publisher(pub), webTransport(wt)
    {
        writer.setVersion(kVersion);
        parser.setVersion(kVersion);
    }
    ~Client()
    {
        stopping = true;
        if (engine)
            xqc_engine_destroy(engine);
        if (fd >= 0)
            close(fd);
    }
    Stream* makeStream(bool isControl)
    {
        auto stream = std::make_unique<Stream>();
        stream->client = this;
        stream->control = isControl;
        Stream* result = stream.get();
        streams.push_back(std::move(stream));
        return result;
    }
    Stream* openStream(bool isControl)
    {
        Stream* stream = makeStream(isControl);
        if (!webTransport) {
            stream->handle = xqc_stream_create_with_direction(connection, isControl ? XQC_STREAM_BIDI : XQC_STREAM_UNI, stream);
        }
        else if (isControl) {
            stream->wtBidi = xqc_wt_session_create_bidi_stream(wtSession, stream, nullptr);
        }
        else {
            stream->wtUni = xqc_wt_session_create_uni_stream(wtSession, stream, nullptr);
        }
        if (!stream->handle && !stream->wtBidi && !stream->wtUni)
            fail("stream creation");
        return stream;
    }

    static int flush(Stream* stream)
    {
        while (stream && stream->written < stream->outgoing.size()) {
            auto* data = stream->outgoing.data() + stream->written;
            auto remaining = stream->outgoing.size() - stream->written;
            ssize_t count;
            if (stream->wtBidi) {
                count = xqc_wt_bidistream_send(stream->wtBidi, data, remaining, stream->finish);
            }
            else if (stream->wtUni) {
                count = xqc_wt_unistream_send(stream->wtUni, data, remaining, stream->finish);
            }
            else if (stream->handle) {
                count = xqc_stream_send(stream->handle, data, remaining, stream->finish);
            }
            else {
                return -1;
            }
            if (count == -XQC_EAGAIN)
                return 0;
            if (count <= 0) {
                fail("stream send");
                return -1;
            }
            stream->written += count;
        }
        return 0;
    }

    void sendControl(const uint8_t* bytes, int length, ErrorCode code)
    {
        if (length <= 0 || code != ErrorCode::NO_ERROR) {
            fail("control encode");
            return;
        }
        control->outgoing.insert(control->outgoing.end(), bytes, bytes + length);
        flush(control);
    }
    void receiveControl(Stream* stream)
    {
        auto& bytes = stream->incoming;
        while (!bytes.empty()) {
            uint64_t type = 0, length = 0;
            int prefix = QuicUtil::readVint(bytes.data(), bytes.data() + bytes.size(), &type);
            if (!prefix || bytes.size() < static_cast<size_t>(prefix + 2))
                return;
            prefix += QuicUtil::readVarintLength(bytes.data() + prefix, &length);
            if (bytes.size() < prefix + length)
                return;
            const uint8_t* payload = bytes.data() + prefix;
            ErrorCode code = ErrorCode::NO_ERROR;
            int parsed = 0;
            if (type == static_cast<uint64_t>(MoqMsgType::SERVER_SETUP)) {
                if (setup)
                    fail("duplicate SERVER_SETUP");
                ServerSetup reply;
                parsed = parser.parseServerSetup(payload, length, reply, code);
                setup = reply.selectedVersion == kVersion;
                if (!setup)
                    fail("negotiated version");
            }
            else if (fetching && publisher && type == static_cast<uint64_t>(MoqMsgType::FETCH)) {
                Fetch message{};
                parsed = parser.parseFetch(payload, length, message, code);
                fetchRequests.push_back(message.requestId);
            }
            else if (fetching && publisher && type == static_cast<uint64_t>(MoqMsgType::FETCH_CANCEL)) {
                FetchCancel message{};
                parsed = parser.parseFetchCancel(payload, length, message, code);
                fetchCancels.push_back(message.requestId);
            }
            else if (fetching && !publisher && type == static_cast<uint64_t>(MoqMsgType::FETCH_OK)) {
                FetchOk message{};
                parsed = parser.parseFetchOk(payload, length, message, code);
                fetchOks.push_back(message.requestId);
            }
            else if (lifecycle && type == static_cast<uint64_t>(MoqMsgType::PUBLISH_DONE)) {
                PublishDone message{};
                parsed = parser.parsePublishDone(payload, length, message, code);
                done.push_back(message);
            }
            else if (type == static_cast<uint64_t>(MoqMsgType::PUBLISH_OK) && publisher) {
                PublishOk reply{};
                parsed = parser.parsePublishOk(payload, length, reply, code);
                if (reply.requestId % 2 || reply.requestId / 2 >= 3)
                    fail("publish request ID");
                else
                    ready[reply.requestId / 2] = true;
            }
            else if (type == static_cast<uint64_t>(MoqMsgType::SUBSCRIBE_OK) && !publisher) {
                SubscribeOk reply{};
                parsed = parser.parseSubscribeOk(payload, length, reply, code);
                if (reply.requestId % 2 || reply.requestId / 2 >= 3)
                    fail("subscribe request ID");
                else {
                    ready[reply.requestId / 2] = true;
                    aliases[reply.requestId / 2] = reply.trackAlias.value;
                }
            }
            else {
                fail("unexpected control response");
                return;
            }
            if (parsed != static_cast<int>(length) || code != ErrorCode::NO_ERROR)
                fail("control parse");
            bytes.erase(bytes.begin(), bytes.begin() + prefix + length);
        }
    }
    void receiveMedia(Stream* stream)
    {
        const auto& bytes = stream->incoming;
        if (fetching) {
            completedFetches.push_back(bytes);
            return;
        }
        uint64_t type = 0;
        int offset = 0;
        int typeSize = QuicUtil::readVint(bytes.data() + offset, bytes.data() + bytes.size(), &type);
        if (!typeSize) {
            fail("empty media stream");
            return;
        }
        offset += typeSize;
        if (!MoqUtil::isValidSubgroupType(kVersion, type)) {
            fail("unexpected media stream type");
            return;
        }
        MoqMsgParser mediaParser;
        mediaParser.setVersion(kVersion);
        auto options = MoqUtil::getSubgroupOptions(kVersion, static_cast<StreamType>(type));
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
                objects[header.subGroupId].push_back(object.objectId);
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
    static int streamCreated(xqc_stream_t* handle, void* user)
    {
        if (user)
            return 0;
        auto* client = static_cast<Client*>(xqc_get_conn_user_data_by_stream(handle));
        Stream* stream = client->makeStream(false);
        stream->handle = handle;
        xqc_stream_set_user_data(handle, stream);
        return 0;
    }
    static int streamClosed(xqc_stream_t*, void* user)
    {
        if (user)
            static_cast<Stream*>(user)->handle = nullptr;
        return 0;
    }
    static int streamWrite(xqc_stream_t*, void* user)
    {
        return flush(static_cast<Stream*>(user));
    }
    static int streamRead(xqc_stream_t* handle, void* user)
    {
        auto* stream = static_cast<Stream*>(user);
        // Exercise stream fragmentation even on lossless loopback links.
        uint8_t buffer[31], fin = 0;
        if (!stream) {
            fail("missing stream context");
            return -1;
        }
        do {
            ssize_t count = xqc_stream_recv(handle, buffer, sizeof(buffer), &fin);
            if (count == -XQC_EAGAIN)
                break;
            if (count == -XQC_ESTREAM_RESET && stream == stream->client->cancelledFetch) {
                stream->client->fetchReset = true;
                break;
            }
            if (count < 0) {
                fail("stream receive");
                return -1;
            }
            stream->incoming.insert(stream->incoming.end(), buffer, buffer + count);
            if (stream->incoming.size() > 16 * 1024 * 1024) {
                fail("receive bound");
                return -1;
            }
            if (stream->control)
                stream->client->receiveControl(stream);
            else if (fin)
                stream->client->receiveMedia(stream);
        } while (!fin);
        return 0;
    }
    static ssize_t writeSocket(const unsigned char* data, size_t size, const sockaddr* peer, socklen_t length, void* user)
    {
        ssize_t result = sendto(static_cast<Client*>(user)->fd, data, size, 0, peer, length);
        return result < 0 ? (errno == EAGAIN ? XQC_SOCKET_EAGAIN : XQC_SOCKET_ERROR) : result;
    }
    static int connCreate(xqc_connection_t* conn, const xqc_cid_t*, void* user, void*)
    {
        static_cast<Client*>(user)->connection = conn;
        return 0;
    }
    static int connClose(xqc_connection_t*, const xqc_cid_t*, void* user, void*)
    {
        if (!static_cast<Client*>(user)->stopping)
            fail("connection closed before test completion");
        return 0;
    }
    static void handshake(xqc_connection_t*, void* user, void*)
    {
        auto* client = static_cast<Client*>(user);
        if (client->control)
            return;
        client->control = client->openStream(true);
        ClientSetup setup;
        setup.supportedVersions = {kVersion};
        uint8_t buffer[256];
        ErrorCode code = ErrorCode::NO_ERROR;
        int length = client->writer.writeClientSetup(buffer, sizeof(buffer), setup, code);
        client->sendControl(buffer, length, code);
    }
    static void wtHandshake(xqc_h3_conn_t* h3, void* user)
    {
        auto* client = static_cast<Client*>(user);
        client->wtSession = xqc_wt_client_open_session(h3, "localhost", "/moq", "https://localhost", nullptr);
        if (!client->wtSession)
            fail("WT CONNECT creation");
    }

    static int wtSessionCreated(xqc_wt_session_t* session, xqc_http_headers_t*, const xqc_cid_t*, void* user)
    {
        auto* client = static_cast<Client*>(user);
        if (xqc_wt_session_get_response_status(session) != 200) {
            fail("WT CONNECT rejected");
            return -1;
        }
        handshake(nullptr, client, nullptr);
        return XQC_OK;
    }

    static int wtSessionClosed(xqc_wt_session_t*, xqc_http_headers_t*, const xqc_cid_t*, void* user)
    {
        auto* client = static_cast<Client*>(user);
        client->wtSession = nullptr;
        if (!client->stopping)
            fail("WT session closed before test completion");
        return XQC_OK;
    }

    static int wtUniCreated(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* user)
    {
        // A server-initiated stream has an odd ID and uses HTTP/3 user data.
        if (xqc_wt_unistream_id(handle) & 1) {
            auto* client = static_cast<Client*>(user);
            client->wtIncoming.emplace(handle, client->makeStream(false));
        }
        return XQC_OK;
    }

    static int wtUniClosed(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* user)
    {
        if (xqc_wt_unistream_id(handle) & 1) {
            static_cast<Client*>(user)->wtIncoming.erase(handle);
        }
        else {
            static_cast<Stream*>(user)->wtUni = nullptr;
        }
        return XQC_OK;
    }

    static int wtUniRead(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* data, size_t length, void* user)
    {
        auto* client = static_cast<Client*>(user);
        auto entry = client->wtIncoming.find(handle);
        if (entry == client->wtIncoming.end()) {
            fail("missing WT stream context");
            return -1;
        }
        auto* stream = entry->second;
        const auto* bytes = static_cast<const uint8_t*>(data);
        if (length) {
            stream->incoming.insert(stream->incoming.end(), bytes, bytes + length);
        }
        if (stream->incoming.size() > 16 * 1024 * 1024) {
            fail("WT receive bound");
            return -1;
        }
        if (xqc_wt_unistream_get_recv_fin(handle)) {
            client->receiveMedia(stream);
        }
        return XQC_OK;
    }

    static int wtBidiRead(xqc_wt_bidistream_t*, xqc_wt_session_t*, void* data, size_t length, void* user)
    {
        auto* stream = static_cast<Stream*>(user);
        const auto* bytes = static_cast<const uint8_t*>(data);
        if (length) {
            stream->incoming.insert(stream->incoming.end(), bytes, bytes + length);
        }
        stream->client->receiveControl(stream);
        return XQC_OK;
    }

    static void wtDatagramRead(xqc_wt_session_t*, const void* data, size_t length, void* user, uint64_t)
    {
        auto* client = static_cast<Client*>(user);
        auto* bytes = static_cast<const uint8_t*>(data);
        uint64_t type = 0;
        const int prefix = length ? QuicUtil::readVint(bytes, bytes + length, &type) : 0;
        if (prefix <= 0) {
            fail("WT datagram type");
            return;
        }
        DatagramObjectHeader header{};
        ErrorCode error = ErrorCode::NO_ERROR;
        const int size = client->parser.parseDatagramObjectHeader(bytes + prefix, length - prefix, static_cast<DatagramType>(type), header, error);
        if (client->publisher || size <= 0 || static_cast<size_t>(size) > length - prefix || error != ErrorCode::NO_ERROR ||
            header.trackAlias.value != client->aliases[2] || header.groupId != 1 || header.objectId != 0 ||
            !std::equal(bytes + prefix + size, bytes + length, kDatagramPayload.begin(), kDatagramPayload.end())) {
            fail("WT datagram identity or payload");
            return;
        }
        client->datagramReceived = true;
    }

    void sendWtDatagram()
    {
        DatagramObjectHeader header{};
        header.trackAlias = TrackAlias(3);
        header.groupId = 1;
        header.length = kDatagramPayload.size();
        uint8_t bytes[64];
        const int length = writer.writeDatagramObject(bytes, sizeof(bytes), header, kDatagramPayload.data(), kDatagramPayload.size());
        if (length <= 0 || xqc_wt_session_datagram_send(wtSession, bytes, length, nullptr) < 0) {
            fail("WT datagram send");
        }
    }

    bool initWebTransport()
    {
        xqc_h3_callbacks_t h3{};
        xqc_webtransport_session_callbacks_t session{};
        session.webtransport_conn_handshake_finished_notify = wtHandshake;
        session.webtransport_session_create_notify = wtSessionCreated;
        session.webtransport_session_close_notify = wtSessionClosed;

        xqc_webtransport_stream_callbacks_t stream{};
        stream.wt_unistream_create_notify = wtUniCreated;
        stream.wt_unistream_close_notify = wtUniClosed;
        stream.wt_unistream_read_notify = wtUniRead;
        stream.wt_unistream_write_notify = [](xqc_wt_unistream_t*, xqc_wt_session_t*, void* user) { return flush(static_cast<Stream*>(user)); };
        stream.wt_bidistream_create_notify = [](xqc_wt_bidistream_t* handle, xqc_wt_session_t*, void*) {
            return (xqc_wt_bidistream_id(handle) & 1) ? -XQC_EPARAM : XQC_OK;
        };
        stream.wt_bidistream_read_notify = wtBidiRead;
        stream.wt_bidistream_write_notify = [](xqc_wt_bidistream_t*, xqc_wt_session_t*, void* user) { return flush(static_cast<Stream*>(user)); };
        stream.wt_bidistream_close_notify = [](xqc_wt_bidistream_t* handle, xqc_wt_session_t*, void* user) {
            if ((xqc_wt_bidistream_id(handle) & 1) == 0) {
                static_cast<Stream*>(user)->wtBidi = nullptr;
            }
            return XQC_OK;
        };
        xqc_webtransport_dgram_callbacks_t datagram{};
        datagram.dgram_read_notify = wtDatagramRead;
        return xqc_h3_ctx_init(engine, &h3) == XQC_OK && xqc_wt_ctx_init(engine, &datagram, &session, &stream) == XQC_OK;
    }

    void closeWtSession()
    {
        stopping = true;
        if (!wtSession || xqc_wt_session_close_with_error(wtSession, 0, nullptr, 0) < 0) {
            fail("WT session close");
        }
    }

    bool start(const char* address, int port, Ticket* resume = nullptr)
    {
        fd = socket(AF_INET, SOCK_DGRAM, 0);
        if (fd < 0)
            return false;
        fcntl(fd, F_SETFL, O_NONBLOCK);
        sockaddr_in local{};
        local.sin_family = AF_INET;
        if (bind(fd, reinterpret_cast<sockaddr*>(&local), sizeof(local)))
            return false;
        xqc_config_t config;
        xqc_engine_get_default_config(&config, XQC_ENGINE_CLIENT);
        config.cfg_log_level = XQC_LOG_ERROR;
        xqc_engine_callback_t callbacks{};
        callbacks.set_event_timer = [](xqc_usec_t, void*) {};
        callbacks.monotonic_ts = nowUs;
        callbacks.log_callbacks.xqc_log_write_err = [](xqc_log_level_t level, const void* text, size_t size, void* user) {
            if (!static_cast<Client*>(user)->stopping && (level == XQC_LOG_ERROR || level == XQC_LOG_FATAL)) {
                std::fwrite(text, 1, size, stderr);
                std::fputc('\n', stderr);
            }
        };
        xqc_transport_callbacks_t transport{};
        transport.write_socket = writeSocket;
        transport.save_token = [](const unsigned char*, uint32_t, void*) {};
        transport.save_session_cb = [](const char* data, size_t size, void* user) {
            static_cast<Client*>(user)->saved.session.assign(data, data + size);
        };
        transport.save_tp_cb = [](const char* data, size_t size, void* user) {
            static_cast<Client*>(user)->saved.parameters.assign(data, data + size);
        };
        xqc_engine_ssl_config_t tls{};
        engine = xqc_engine_create(XQC_ENGINE_CLIENT, &config, &tls, &callbacks, &transport, this);
        if (!engine)
            return false;
        xqc_app_proto_callbacks_t app{};
        app.conn_cbs.conn_create_notify = connCreate;
        app.conn_cbs.conn_close_notify = connClose;
        app.conn_cbs.conn_handshake_finished = handshake;
        app.stream_cbs.stream_create_notify = streamCreated;
        app.stream_cbs.stream_close_notify = streamClosed;
        app.stream_cbs.stream_read_notify = streamRead;
        app.stream_cbs.stream_write_notify = streamWrite;
        if (xqc_engine_register_alpn(engine, "moq-00", 6, &app, nullptr))
            return false;
        if (webTransport && !initWebTransport())
            return false;
        sockaddr_in peer{};
        peer.sin_family = AF_INET;
        peer.sin_port = htons(port);
        if (inet_pton(AF_INET, address, &peer.sin_addr) != 1)
            return false;
        auto settings = xqc_conn_get_conn_settings_template(XQC_CONN_SETTINGS_DEFAULT);
        xqc_conn_ssl_config_t ssl{};
        auto* addressPtr = reinterpret_cast<sockaddr*>(&peer);
        if (webTransport) {
            return xqc_webtransport_connect(engine, &settings, nullptr, 0, "localhost", 0, &ssl, addressPtr, sizeof(peer), this) != nullptr;
        }
        if (resume) {
            ssl.session_ticket_data = resume->session.data();
            ssl.session_ticket_len = resume->session.size();
            ssl.transport_parameter_data = resume->parameters.data();
            ssl.transport_parameter_data_len = resume->parameters.size();
        }
        const auto* cid = xqc_connect(engine, &settings, nullptr, 0, "localhost", 0, &ssl, addressPtr, sizeof(peer), "moq-00", this);
        if (!cid)
            return false;
        clientCid = *cid;
        if (resume) {
            if (!connection || !xqc_conn_is_ready_to_send_early_data(connection))
                return false;
            handshake(connection, this, nullptr);  // Send MoQ SETUP in the first flight.
        }
        return true;
    }

    void tick()
    {
        uint8_t buffer[65536];
        sockaddr_storage peer{}, local{};
        socklen_t localLen = sizeof(local);
        getsockname(fd, reinterpret_cast<sockaddr*>(&local), &localLen);
        for (;;) {
            socklen_t peerLen = sizeof(peer);
            ssize_t length = recvfrom(fd, buffer, sizeof(buffer), 0, reinterpret_cast<sockaddr*>(&peer), &peerLen);
            if (length < 0) {
                if (errno != EAGAIN && errno != EWOULDBLOCK)
                    fail("UDP receive");
                break;
            }
            if (serverShard < 0 && length > 0 && (buffer[0] & 0x80)) {
                xqc_cid_t dcid{}, scid{};
                if (!xqc_packet_parse_cid(&dcid, &scid, 12, buffer, length) && scid.cid_len == 12 && scid.cid_buf[1] == 0xa5)
                    serverShard = scid.cid_buf[0] & 0xf;
            }
            if (xqc_engine_packet_process(engine, buffer, length, reinterpret_cast<sockaddr*>(&local), localLen, reinterpret_cast<sockaddr*>(&peer),
                                          peerLen, nowUs(), this) < 0)
                fail("QUIC packet processing");
        }
        xqc_engine_finish_recv(engine);
        xqc_engine_main_logic(engine);
    }
    void request(const std::string& nameSpace, const std::string& base, size_t first = 0, size_t end = 3)
    {
        for (size_t track = first; track < end; ++track) {
            FullTrackName name{TrackNamespace({nameSpace}), base + "_" + kNames[track]};
            uint8_t buffer[2048];
            ErrorCode code = ErrorCode::NO_ERROR;
            int length;
            if (publisher) {
                Publish message;
                message.requestId = track * 2;
                message.fullTrackName = name;
                message.trackAlias = TrackAlias(track + 1);
                length = writer.writePublish(buffer, sizeof(buffer), message, code);
            }
            else {
                Subscribe message{};
                message.requestId = track * 2;
                message.fullTrackName = name;
                message.groupOrder = GroupOrder::OldestFirst;
                message.locType = LocationType::LargestObject;
                length = writer.writeSubscribe(buffer, sizeof(buffer), message, code);
            }
            sendControl(buffer, length, code);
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
    uint8_t buf[256];
    ErrorCode code = ErrorCode::NO_ERROR;
    auto request = [&](uint64_t id) {
        Fetch fetch{};
        fetch.requestId = id;
        fetch.standalone = FetchStandalone{{TrackNamespace({ns}), "fetch_audio"}, {1, 0}, {1, 9}};
        int size = sub.writer.writeFetch(buf, sizeof(buf), fetch, code);
        sub.sendControl(buf, size, code);
    };
    auto accept = [&](uint64_t id) {
        FetchOk ok{};
        ok.requestId = id;
        ok.endLocation = {1, 1};
        int size = pub.writer.writeFetchOk(buf, sizeof(buf), ok, code);
        pub.sendControl(buf, size, code);
    };
    auto frame = [&](uint64_t id, uint8_t byte) {
        int prefix = pub.writer.writeFetchHeader(buf, sizeof(buf), id);
        FetchObjectHeader header{};
        header.groupId = 1;
        header.payloadLength = 2;
        int size = pub.writer.writeFetchObjectHeader(buf + prefix, sizeof(buf) - prefix, header);
        std::vector<uint8_t> bytes(buf, buf + prefix + size);
        bytes.insert(bytes.end(), {byte, byte});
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
    int size = sub.writer.writeFetchCancel(buf, sizeof(buf), FetchCancel{0}, code);
    sub.sendControl(buf, size, code);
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
    if (!wait("early subscriber ready", [&] { return early.ready[0]; }))
        return false;

    SubgroupHeader header{static_cast<uint64_t>(MoqUtil::getSubgroupStreamType(kVersion, SubgroupIDFormat::FirstObject, false, false)), TrackAlias(1),
                          0, 0, 128};
    uint8_t buf[128];
    auto open = [&] {
        auto* stream = publisher.openStream(false);
        int n = publisher.writer.writeSubgroupHeader(buf, sizeof(buf), header);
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
        int n = publisher.writer.writeSubgroupObjectHeader(buf, sizeof(buf), header, object);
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
    explicitHeader.type = static_cast<uint64_t>(MoqUtil::getSubgroupStreamType(kVersion, SubgroupIDFormat::Present, false, false));
    explicitHeader.trackAlias = TrackAlias(early.aliases[0]);
    explicitHeader.subGroupId = 11;
    size_t prefix = publisher.writer.writeSubgroupHeader(buf, sizeof(buf), explicitHeader);
    if (!wait("first forwarded object", [&] { return hasBytes(early, prefix + 3); }))
        return false;
    late.request(ns, "lifecycle", 0, 1);
    if (!wait("late subscriber ready", [&] { return late.ready[0]; }))
        return false;
    send(first, 21, 33, false);
    PublishDone done{};
    done.requestId = 0;
    done.streamCount = 2;
    done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
    ErrorCode code = ErrorCode::NO_ERROR;
    int n = publisher.writer.writePublishDone(buf, sizeof(buf), done, code);
    publisher.sendControl(buf, n, code);
    // A reply on the same control stream proves the Relay processed DONE.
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
            client->done.front().statusCode != done.statusCode)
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
        if (!sendStart && std::all_of(subscriber.ready.begin(), subscriber.ready.end(), [](bool value) { return value; })) {
            sendStart = nextSend = nowUs();
            for (size_t track = 0; track < 3; ++track) {
                media[track] = publisher.openStream(false);
                headers[track] = {static_cast<uint64_t>(MoqUtil::getSubgroupStreamType(kVersion, SubgroupIDFormat::Present, false, false)),
                                  TrackAlias(track + 1), 0, 0, 128};
                uint8_t buffer[128];
                int length = publisher.writer.writeSubgroupHeader(buffer, sizeof(buffer), headers[track]);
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
                int length = publisher.writer.writeSubgroupObjectHeader(buffer, sizeof(buffer), headers[track], object);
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
