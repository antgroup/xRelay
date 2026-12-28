// SPDX-License-Identifier: MIT
#pragma once

#include "protocol/MoqCodec.h"
#include "transport/TransportTypes.h"
#include <array>
#include <atomic>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>
#include <xquic/xqc_webtransport.h>
#include <xquic/xquic.h>

namespace moq_test {
inline constexpr moq::Codec kCodec{moq::Version::Draft22};
inline constexpr std::array<const char*, 3> kNames{"audio", "video", "data"};
uint64_t nowUs();
extern std::atomic<bool> failed;
void fail(const char* reason);

struct MoqTestClient;
struct Stream
{
    MoqTestClient* client;
    xqc_stream_t* handle = nullptr;
    xqc_wt_bidistream_t* wtBidi = nullptr;
    xqc_wt_unistream_t* wtUni = nullptr;
    bool control = false;
    bool media = false;
    std::optional<uint64_t> requestId;
    bool finish = false;
    size_t written = 0;
    std::vector<uint8_t> outgoing, incoming;
};
struct MoqTestClient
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
    const size_t readSize;
    int fd = -1;
    xqc_engine_t* engine = nullptr;
    xqc_connection_t* connection = nullptr;
    xqc_wt_session_t* wtSession = nullptr;
    std::unordered_map<xqc_wt_unistream_t*, Stream*> wtIncoming;
    Stream* control = nullptr;
    std::vector<std::unique_ptr<Stream>> streams;
    std::map<uint64_t, Stream*> requests;
    bool setup = false;
    bool stopping = false;
    bool lifecycle = false;
    bool fetching = false;
    Stream* cancelledFetch = nullptr;
    bool fetchReset = false;
    std::vector<uint64_t> fetchRequests, fetchCancels, fetchOks;
    std::vector<std::vector<uint8_t>> completedFetches;
    struct Done
    {
        uint64_t requestId;
        uint64_t streamCount;
        PublishDoneStatusCode statusCode;
    };
    std::vector<Done> done;
    bool datagramReceived = false;
    std::array<bool, 3> ready{};
    std::array<bool, 3> forwarding{};
    std::array<uint64_t, 3> aliases{}, received{};
    static constexpr size_t kMaxReadSize = 16 * 1024;
    explicit MoqTestClient(bool pub, bool wt, size_t chunkSize);
    MoqTestClient(const MoqTestClient&) = delete;
    MoqTestClient& operator=(const MoqTestClient&) = delete;
    virtual ~MoqTestClient();
    Stream* openStream(bool isControl);
    static int flush(Stream* stream);
    void sendFrame(Stream* stream, const moq::Message& message, bool fin = false);
    void startRequest(uint64_t id, const moq::Message& message);
    void sendWtDatagram();
    void closeWtSession();
    bool start(const char* address, int port, Ticket* resume = nullptr);
    void tick();
    void request(const std::string& nameSpace, const std::string& base, size_t first = 0, size_t end = 3);

private:
    virtual void receiveMedia(Stream* stream, bool fin) = 0;
    Stream* makeStream(bool isControl);
    void receiveControl(Stream* stream);
    void receive(Stream* stream, bool fin);
    static int streamCreated(xqc_stream_t* handle, void* user);
    static int streamClosed(xqc_stream_t*, void* user);
    static int streamWrite(xqc_stream_t*, void* user);
    static int streamRead(xqc_stream_t* handle, void* user);
    static ssize_t writeSocket(const unsigned char* data, size_t size, const sockaddr* peer, socklen_t length, void* user);
    static int connCreate(xqc_connection_t* conn, const xqc_cid_t*, void* user, void*);
    static int connClose(xqc_connection_t*, const xqc_cid_t*, void* user, void*);
    static void handshake(xqc_connection_t*, void* user, void*);
    static void wtHandshake(xqc_h3_conn_t* h3, void* user);
    static int wtSessionCreated(xqc_wt_session_t* session, xqc_http_headers_t*, const xqc_cid_t*, void* user);
    static int wtSessionClosed(xqc_wt_session_t*, xqc_http_headers_t*, const xqc_cid_t*, void* user);
    static int wtUniCreated(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* user);
    static int wtUniClosed(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* user);
    static int wtUniRead(xqc_wt_unistream_t* handle, xqc_wt_session_t*, void* data, size_t length, void* user);
    static int wtBidiRead(xqc_wt_bidistream_t*, xqc_wt_session_t*, void* data, size_t length, void* user);
    static void wtDatagramRead(xqc_wt_session_t*, const void* data, size_t length, void* user, uint64_t);
    bool initWebTransport();
};
}  // namespace moq_test
