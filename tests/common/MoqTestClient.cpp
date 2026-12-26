// SPDX-License-Identifier: MIT
#include "MoqTestClient.h"
#include <algorithm>
#include <arpa/inet.h>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <unistd.h>

namespace moq_test {
constexpr std::array<uint8_t, 8> kDatagramPayload{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef};
uint64_t nowUs()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

std::atomic<bool> failed{false};
void fail(const char* reason)
{
    if (!failed.exchange(true))
        std::fprintf(stderr, "FAIL: %s\n", reason);
}

MoqTestClient::MoqTestClient(bool pub, bool wt, size_t chunkSize) : publisher(pub), webTransport(wt), readSize(chunkSize)
{
    if (!readSize || readSize > kMaxReadSize)
        fail("invalid stream read size");
}

MoqTestClient::~MoqTestClient()
{
    stopping = true;
    if (engine)
        xqc_engine_destroy(engine);
    if (fd >= 0)
        close(fd);
}

Stream* MoqTestClient::makeStream(bool isControl)
{
    auto stream = std::make_unique<Stream>();
    stream->client = this;
    stream->control = isControl;
    Stream* result = stream.get();
    streams.push_back(std::move(stream));
    return result;
}

Stream* MoqTestClient::openStream(bool isControl)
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

int MoqTestClient::flush(Stream* stream)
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

void MoqTestClient::sendFrame(Stream* stream, const moq::Message& message, bool fin)
{
    uint8_t bytes[8192];
    auto n = kCodec.encodeMessage(bytes, sizeof(bytes), message);
    if (!n || !stream) {
        fail("control encode");
        return;
    }
    stream->outgoing.insert(stream->outgoing.end(), bytes, bytes + n);
    stream->finish = fin;
    if (flush(stream) < 0)
        fail("control write");
}

void MoqTestClient::startRequest(uint64_t id, const moq::Message& message)
{
    auto* stream = openStream(true);
    stream->requestId = id;
    requests[id] = stream;
    sendFrame(stream, message);
}

void MoqTestClient::receiveControl(Stream* stream)
{
    auto& bytes = stream->incoming;
    using Type = moq::Type;
    while (!bytes.empty()) {
        moq::Message frame;
        size_t n = 0;
        const auto code = kCodec.decodeMessage(bytes.data(), bytes.size(), frame, n);
        if (code == ErrorCode::PARSE_UNDERFLOW)
            return;
        if (code != ErrorCode::NO_ERROR || !n) {
            fail("control parse");
            return;
        }
        if (frame.type == Type::SETUP && !setup && !stream->requestId) {
            setup = true;
        }
        else if (fetching && publisher && frame.type == Type::FETCH) {
            const auto id = std::get<moq::Fetch>(frame.body).requestId;
            stream->requestId = id;
            requests[id] = stream;
            fetchRequests.push_back(id);
        }
        else if (!stream->requestId) {
            fail("missing request stream");
        }
        else if (publisher && frame.type == Type::REQUEST_UPDATE) {
            const auto& params = std::get<moq::Update>(frame.body).parameters;
            const auto track = *stream->requestId / 2;
            if (track >= ready.size() || !ready[track] || params.size() != 1 || params.front().type != moq::ParameterType::FORWARD) {
                fail("unexpected publisher update");
                return;
            }
            forwarding[track] = std::get<uint64_t>(params.front().value) != 0;
            sendFrame(stream, {Type::REQUEST_OK, moq::RequestOk{}});
        }
        else if (fetching && !publisher && frame.type == Type::FETCH_OK) {
            fetchOks.push_back(*stream->requestId);
        }
        else if (lifecycle && frame.type == Type::PUBLISH_DONE) {
            const auto& wire = std::get<moq::PublishDone>(frame.body);
            done.push_back({*stream->requestId, wire.streamCount, static_cast<PublishDoneStatusCode>(wire.status)});
        }
        else if ((publisher && frame.type == Type::REQUEST_OK) || (!publisher && frame.type == Type::SUBSCRIBE_OK)) {
            const auto track = *stream->requestId / 2;
            if (track >= ready.size() || ready[track]) {
                fail("unexpected request ID");
                return;
            }
            ready[track] = true;
            if (!publisher)
                aliases[track] = std::get<moq::SubscribeOk>(frame.body).trackAlias.value;
        }
        else
            fail("unexpected control response");
        bytes.erase(bytes.begin(), bytes.begin() + n);
    }
}

void MoqTestClient::receive(Stream* stream, bool fin)
{
    if (!stream->control && !stream->media && !stream->incoming.empty()) {
        uint64_t type;
        if (!moq::readVi64(stream->incoming.data(), stream->incoming.size(), type)) {
            if (fin)
                fail("truncated stream type");
            return;
        }
        stream->control = type == static_cast<uint64_t>(moq::Type::SETUP);
        stream->media = !stream->control;
    }
    if (stream->control)
        receiveControl(stream);
    else if (stream->media || fin)
        receiveMedia(stream, fin);
}

int MoqTestClient::streamCreated(xqc_stream_t* handle, void* user)
{
    if (user)
        return 0;
    auto* client = static_cast<MoqTestClient*>(xqc_get_conn_user_data_by_stream(handle));
    Stream* stream = client->makeStream(xqc_stream_get_direction(handle) == XQC_STREAM_BIDI);
    stream->handle = handle;
    xqc_stream_set_user_data(handle, stream);
    return 0;
}

int MoqTestClient::streamClosed(xqc_stream_t*, void* user)
{
    if (user) {
        auto* s = static_cast<Stream*>(user);
        if (s->requestId && s->client->fetching && s->client->publisher && (*s->requestId & 1))
            s->client->fetchCancels.push_back(*s->requestId);
        s->handle = nullptr;
    }
    return 0;
}

int MoqTestClient::streamWrite(xqc_stream_t*, void* user)
{
    return flush(static_cast<Stream*>(user));
}

int MoqTestClient::streamRead(xqc_stream_t* handle, void* user)
{
    auto* stream = static_cast<Stream*>(user);
    uint8_t buffer[kMaxReadSize], fin = 0;
    if (!stream) {
        fail("missing stream context");
        return -1;
    }
    do {
        ssize_t count = xqc_stream_recv(handle, buffer, stream->client->readSize, &fin);
        if (count == -XQC_EAGAIN)
            break;
        if (count == -XQC_ESTREAM_RESET && stream == stream->client->cancelledFetch) {
            stream->client->fetchReset = true;
            break;
        }
        if (count == -XQC_ESTREAM_RESET && stream->client->fetching && stream->requestId)
            break;
        if (count < 0) {
            fail("stream receive");
            return -1;
        }
        stream->incoming.insert(stream->incoming.end(), buffer, buffer + count);
        if (stream->incoming.size() > 16 * 1024 * 1024) {
            fail("receive bound");
            return -1;
        }
        stream->client->receive(stream, fin);
    } while (!fin);
    return 0;
}

ssize_t MoqTestClient::writeSocket(const unsigned char* data, size_t size, const sockaddr* peer, socklen_t length, void* user)
{
    ssize_t result = sendto(static_cast<MoqTestClient*>(user)->fd, data, size, 0, peer, length);
    return result < 0 ? (errno == EAGAIN ? XQC_SOCKET_EAGAIN : XQC_SOCKET_ERROR) : result;
}

int MoqTestClient::connCreate(xqc_connection_t* conn, const xqc_cid_t*, void* user, void*)
{
    static_cast<MoqTestClient*>(user)->connection = conn;
    return 0;
}

int MoqTestClient::connClose(xqc_connection_t*, const xqc_cid_t*, void* user, void*)
{
    if (!static_cast<MoqTestClient*>(user)->stopping)
        fail("connection closed before test completion");
    return 0;
}

void MoqTestClient::handshake(xqc_connection_t*, void* user, void*)
{
    auto* client = static_cast<MoqTestClient*>(user);
    if (client->control)
        return;
    client->control = client->openStream(false);
    client->sendFrame(client->control, {moq::Type::SETUP, moq::Setup{}});
}

void MoqTestClient::wtHandshake(xqc_h3_conn_t* h3, void* user)
{
    auto* client = static_cast<MoqTestClient*>(user);
    // The response must select the supported offer even when it comes second.
    const char* protocols[] = {"moqt-unsupported", kMoqProtocol.alpn};
    client->wtSession =
        xqc_wt_client_open_session_with_headers(h3, "localhost", "/moq", "https://localhost", protocols, std::size(protocols), nullptr);
    if (!client->wtSession)
        fail("WT CONNECT creation");
}

int MoqTestClient::wtSessionCreated(xqc_wt_session_t* session, xqc_http_headers_t*, const xqc_cid_t*, void* user)
{
    auto* client = static_cast<MoqTestClient*>(user);
    const auto* protocol = xqc_wt_session_get_application_protocol(session);
    if (xqc_wt_session_get_response_status(session) != 200 || !protocol || std::string(protocol) != kMoqProtocol.alpn) {
        fail("WT CONNECT rejected");
        return -1;
    }
    handshake(nullptr, client, nullptr);
    return XQC_OK;
}

int MoqTestClient::wtSessionClosed(xqc_wt_session_t*, xqc_http_headers_t*, const xqc_cid_t*, void* user)
{
    auto* client = static_cast<MoqTestClient*>(user);
    client->wtSession = nullptr;
    if (!client->stopping)
        fail("WT session closed before test completion");
    return XQC_OK;
}

int MoqTestClient::wtUniCreated(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* user)
{
    // A server-initiated stream has an odd ID and uses HTTP/3 user data.
    if (xqc_wt_unistream_id(handle) & 1) {
        auto* client = static_cast<MoqTestClient*>(user);
        client->wtIncoming.emplace(handle, client->makeStream(false));
    }
    return XQC_OK;
}

int MoqTestClient::wtUniClosed(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* user)
{
    if (xqc_wt_unistream_id(handle) & 1) {
        static_cast<MoqTestClient*>(user)->wtIncoming.erase(handle);
    }
    else {
        static_cast<Stream*>(user)->wtUni = nullptr;
    }
    return XQC_OK;
}

int MoqTestClient::wtUniRead(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* data, size_t length, void* user)
{
    auto* client = static_cast<MoqTestClient*>(user);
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
    client->receive(stream, xqc_wt_unistream_get_recv_fin(handle));
    return XQC_OK;
}

int MoqTestClient::wtBidiRead(xqc_wt_bidistream_t*, xqc_wt_session_t*, void* data, size_t length, void* user)
{
    auto* stream = static_cast<Stream*>(user);
    const auto* bytes = static_cast<const uint8_t*>(data);
    if (length) {
        stream->incoming.insert(stream->incoming.end(), bytes, bytes + length);
    }
    stream->client->receiveControl(stream);
    return XQC_OK;
}

void MoqTestClient::wtDatagramRead(xqc_wt_session_t*, const void* data, size_t length, void* user, uint64_t)
{
    auto* client = static_cast<MoqTestClient*>(user);
    auto* bytes = static_cast<const uint8_t*>(data);
    DatagramObjectHeader header{};
    const auto size = kCodec.decodeDatagram(bytes, length, header);
    if (client->publisher || !size || size > length || header.trackAlias.value != client->aliases[2] || header.groupId != 1 || header.objectId != 0 ||
        !std::equal(bytes + size, bytes + length, kDatagramPayload.begin(), kDatagramPayload.end())) {
        fail("WT datagram identity or payload");
        return;
    }
    client->datagramReceived = true;
}

void MoqTestClient::sendWtDatagram()
{
    DatagramObjectHeader header{};
    header.trackAlias = TrackAlias(3);
    header.groupId = 1;
    header.length = kDatagramPayload.size();
    uint8_t bytes[64];
    const int length = kCodec.encodeDatagram(bytes, sizeof(bytes), header, kDatagramPayload.data(), kDatagramPayload.size());
    if (length <= 0 || xqc_wt_session_datagram_send(wtSession, bytes, length, nullptr) < 0) {
        fail("WT datagram send");
    }
}

bool MoqTestClient::initWebTransport()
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

void MoqTestClient::closeWtSession()
{
    stopping = true;
    if (!wtSession || xqc_wt_session_close_with_error(wtSession, 0, nullptr, 0) < 0) {
        fail("WT session close");
    }
}

bool MoqTestClient::start(const char* address, int port, Ticket* resume)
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
        if (!static_cast<MoqTestClient*>(user)->stopping && (level == XQC_LOG_ERROR || level == XQC_LOG_FATAL)) {
            std::fwrite(text, 1, size, stderr);
            std::fputc('\n', stderr);
        }
    };
    xqc_transport_callbacks_t transport{};
    transport.write_socket = writeSocket;
    transport.save_token = [](const unsigned char*, uint32_t, void*) {};
    transport.save_session_cb = [](const char* data, size_t size, void* user) {
        static_cast<MoqTestClient*>(user)->saved.session.assign(data, data + size);
    };
    transport.save_tp_cb = [](const char* data, size_t size, void* user) {
        static_cast<MoqTestClient*>(user)->saved.parameters.assign(data, data + size);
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
    if (xqc_engine_register_alpn(engine, kMoqProtocol.alpn, std::strlen(kMoqProtocol.alpn), &app, nullptr))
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
    const auto* cid = xqc_connect(engine, &settings, nullptr, 0, "localhost", 0, &ssl, addressPtr, sizeof(peer), kMoqProtocol.alpn, this);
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

void MoqTestClient::tick()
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

void MoqTestClient::request(const std::string& nameSpace, const std::string& base, size_t first, size_t end)
{
    for (size_t track = first; track < end; ++track) {
        FullTrackName name{TrackNamespace({nameSpace}), base + "_" + kNames[track]};
        const auto id = track * 2;
        if (publisher) {
            moq::Publish message;
            message.requestId = id;
            message.fullTrackName = name;
            message.trackAlias = TrackAlias(track + 1);
            startRequest(id, {moq::Type::PUBLISH, message});
        }
        else
            startRequest(id, {moq::Type::SUBSCRIBE, moq::Subscribe{id, name}});
    }
}

}  // namespace moq_test
