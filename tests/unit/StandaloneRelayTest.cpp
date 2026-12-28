// SPDX-License-Identifier: MIT
#include "protocol/MoqStream.h"
#include "relay/Relay.h"
#include "relay/RelayTypes.h"
#include "relay/biz/BizCodec.h"
#include "relay/biz/QuicVarint.h"
#include "transport/quic/QuicStream.h"
#include <gtest/gtest.h>

#include <algorithm>
#include <future>
#include <set>

namespace {
constexpr moq::Codec kCodec{moq::Version::Draft22};
class PendingTestStream : public QuicStreamImpl {
public:
    using QuicStreamImpl::QuicStreamImpl;
    bool markActive() override
    {
        return true;
    }
};

class ScriptedStream : public QuicStreamImpl {
public:
    explicit ScriptedStream(Connection* connection) : QuicStreamImpl(connection, MCUniStream)
    {
        stream_ = reinterpret_cast<xqc_stream_t*>(this);
    }

    ssize_t writeTransport(const uint8_t* data, size_t size, int fin) override
    {
        ++calls;
        const ssize_t ret = results.empty() ? static_cast<ssize_t>(size) : results.front();
        if (!results.empty())
            results.pop_front();
        if (ret > 0)
            written.insert(written.end(), data, data + ret);
        if (fin && ret == static_cast<ssize_t>(size))
            ++fins;
        return ret;
    }

    std::deque<ssize_t> results;
    std::vector<uint8_t> written;
    int calls = 0;
    int fins = 0;
};

class StandaloneTestConnection : public Connection {
public:
    explicit StandaloneTestConnection(uint64_t id, QuicConnType type = QuicConnTypeWt)
        : Connection(id, moq::Version::Draft22), type_(type), stream_(this, MCBidiStream), responseStream_(this, MCUniStream)
    {
        stream_.setStreamId(1);
        registerStream(&stream_);
        responseStream_.setStreamId(5);
        registerStream(&responseStream_);
        nextStreamId_ = 5;
    }
    ~StandaloneTestConnection() override
    {
        unregisterStream(&stream_);
        unregisterStream(&responseStream_);
    }
    void setObserver(TransportConnectionObserver* observer) override
    {
        observer_ = observer;
    }
    TransportConnectionObserver* getObserver() override
    {
        return observer_;
    }
    void close() override
    {
        closed_ = true;
    }
    bool closeAfterNextCheck = false;
    bool isClosed() override
    {
        // Simulate the transport closing immediately after registration's initial connection check.
        const bool closed = closed_;
        if (closeAfterNextCheck) {
            closeAfterNextCheck = false;
            close();
        }
        return closed;
    }
    QuicEngineType engineType() override
    {
        return StreamEngineTypeXquic;
    }
    QuicConnType transType() override
    {
        return type_;
    }
    std::string transTypeName() override
    {
        return "test";
    }
    std::string getCidString() override
    {
        return "standalone-test";
    }
    DatagramId sendDatagram(const uint8_t* data, size_t size) override
    {
        lastDatagram.assign(data, data + size);
        return 1;
    }
    size_t getDatagramMss() override
    {
        return 1200;
    }
    bool canCreateNewOutgoingStream(MCStreamType) override
    {
        return false;
    }
    size_t closedResponseStreams = 0;
    std::vector<uint8_t> lastDatagram;

protected:
    QuicStreamImpl* doCreateStreamShell(MCStreamType type) override
    {
        if (type != MCUniStream || responseOpened_)
            return nullptr;
        responseOpened_ = true;
        unregisterStream(&responseStream_);
        return &responseStream_;
    }
    bool doActivateStream(Stream*) override
    {
        return true;
    }
    void doCloseStream(Stream* stream) override
    {
        if (stream == &responseStream_) {
            responseOpened_ = true;
            ++closedResponseStreams;
        }
    }

private:
    QuicConnType type_;
    QuicStreamImpl stream_;
    PendingTestStream responseStream_;
    bool responseOpened_ = false;
    TransportConnectionObserver* observer_ = nullptr;
    bool closed_ = false;
};

class StandaloneTestService : public Transport {
public:
    // Standalone tests run both ends of the application queue on the test thread.
    struct Ingress : MoqIngressObserver
    {
        std::weak_ptr<ConnectionObserver> target;
        void onMoqMessage(StreamId stream, moq::Message&& message, size_t) override
        {
            if (auto observer = target.lock())
                observer->onMoqMessage(stream, message);
        }
        void onStreamData(uint64_t id, StreamId stream, const uint8_t* data, size_t size, bool fin, bool before) override
        {
            if (auto observer = target.lock())
                observer->onStreamData(id, stream, data, size, fin, before);
        }
        void onObjectBegin(MediaStreamContext stream,
                           const SubgroupHeader& subgroup,
                           const SubgroupObjectHeader& object,
                           const SharedPayload& payload,
                           bool complete,
                           bool fin) override
        {
            if (auto observer = target.lock())
                observer->onObjectBegin(stream, subgroup, object, payload, complete, fin);
        }
        void onObjectStatus(MediaStreamContext stream, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override
        {
            if (auto observer = target.lock())
                observer->onObjectStatus(stream, subgroup, object);
        }
        void onObjectPayload(MediaStreamContext stream,
                             const SubgroupHeader& subgroup,
                             const SubgroupObjectHeader& object,
                             const SharedPayload& payload,
                             bool complete,
                             bool fin) override
        {
            if (auto observer = target.lock())
                observer->onObjectPayload(stream, subgroup, object, payload, complete, fin);
        }
        void onFetchStreamBegin(MediaStreamContext stream, uint64_t request) override
        {
            if (auto observer = target.lock())
                observer->onFetchStreamBegin(stream, request);
        }
        void onFetchObjectHeader(MediaStreamContext stream, uint64_t request, const FetchObjectHeader& object) override
        {
            if (auto observer = target.lock())
                observer->onFetchObjectHeader(stream, request, object);
        }
        void onFetchObjectPayload(MediaStreamContext stream,
                                  uint64_t request,
                                  const FetchObjectHeader& object,
                                  const uint8_t* data,
                                  size_t size,
                                  bool complete,
                                  bool fin) override
        {
            if (auto observer = target.lock())
                observer->onFetchObjectPayload(stream, request, object, data, size, complete, fin);
        }
        void onFetchStreamEnd(MediaStreamContext stream, uint64_t request) override
        {
            if (auto observer = target.lock())
                observer->onFetchStreamEnd(stream, request);
        }
        void onFetchStreamInterrupted(StreamId stream, uint64_t request) override
        {
            if (auto observer = target.lock())
                observer->onFetchStreamInterrupted(stream, request);
        }
        void onProtocolViolation(uint64_t id, StreamId stream, bool before, const char* reason, uint16_t code) override
        {
            if (auto observer = target.lock())
                observer->onProtocolViolation(id, stream, before, reason, code);
        }
        void onSubgroupBegin(MediaStreamContext stream, const SubgroupHeader& header, const SubgroupOptions& options, uint64_t publication) override
        {
            if (auto observer = target.lock())
                observer->onSubgroupBegin(stream, header, options, publication);
        }
        void onEndOfStream(MediaStreamContext stream, const SubgroupHeader& header) override
        {
            if (auto observer = target.lock())
                observer->onEndOfStream(stream, header);
        }
        void onObjectDatagram(const DatagramObjectHeader& header,
                              const uint8_t* data,
                              size_t size,
                              std::optional<uint64_t> publication,
                              bool before) override
        {
            if (auto observer = target.lock())
                observer->onObjectDatagram(header, data, size, publication, before);
        }
    };
    std::map<uint64_t, Ingress> ingress;
    struct StreamWrite
    {
        uint64_t connectionId;
        StreamId streamId;
        std::vector<uint8_t> bytes;
        bool fin = false;
    };
    std::vector<StreamWrite> writes;
    std::set<std::pair<uint64_t, StreamId>> bizStreams;
    std::set<std::pair<uint64_t, StreamId>> bizResets;
    std::optional<std::pair<uint64_t, StreamId>> rejectedBizWrite;
    std::unordered_map<uint64_t, Connection*> connections;
    std::atomic<bool> rejectNextApplicationTask{false};
    bool start() override
    {
        return true;
    }
    void stop() override {}
    uint64_t connect(const TransportConnConfig&) override
    {
        return 0;
    }
    void closeConnection(uint64_t id, uint16_t = 1000) override
    {
        if (connections.count(id))
            connections.at(id)->close();
    }
    size_t connectionQueries = 0;
    bool isConnectionClosed(uint64_t id) override
    {
        ++connectionQueries;
        return !connections.count(id) || connections.at(id)->isClosed();
    }
    void setSessionReady(uint64_t) override {}
    void expireSubgroup(uint64_t id, const SubgroupHeader& subgroup) override
    {
        connections.at(id)->expireSubgroup(subgroup);
    }
    void setFetchDescending(uint64_t id, uint64_t request, bool enabled) override
    {
        connections.at(id)->setFetchDescending(request, enabled);
    }
    void bindInboundAlias(uint64_t id, uint64_t alias, uint64_t publication) override
    {
        connections.at(id)->bindInboundAlias(alias, publication);
    }
    void unbindInboundAlias(uint64_t id, uint64_t alias, uint64_t publication) override
    {
        connections.at(id)->unbindInboundAlias(alias, publication);
    }
    void scanIdleStreams(uint64_t id) override
    {
        connections.at(id)->scanIdleStreams(std::chrono::steady_clock::now());
    }
    ssize_t relaySubgroupBegin(uint64_t id, const SubgroupHeader& subgroup) override
    {
        return connections.at(id)->relaySubgroupBegin(subgroup);
    }
    ssize_t
    relayObjectBegin(uint64_t id, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, const SharedPayload& payload, bool fin) override
    {
        return connections.at(id)->relayObjectBegin(subgroup, object, payload, fin);
    }
    ssize_t relayObjectStatus(uint64_t id, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override
    {
        return connections.at(id)->relayObjectStatus(subgroup, object);
    }
    ssize_t relayObjectPayload(uint64_t id, const SubgroupHeader& subgroup, const SharedPayload& payload, bool fin) override
    {
        return connections.at(id)->relayObjectPayload(subgroup, payload, fin);
    }
    ssize_t relayEndOfStream(uint64_t id, const SubgroupHeader& subgroup) override
    {
        return connections.at(id)->relayEndOfStream(subgroup);
    }
    ssize_t relayDatagram(uint64_t id, const DatagramObjectHeader& header, const uint8_t* data, size_t size) override
    {
        return connections.at(id)->relayDatagram(header, data, size);
    }
    ssize_t relayFetchStreamBegin(uint64_t id, uint64_t requestId, GroupOrder order, std::optional<uint64_t> fillAlias) override
    {
        return connections.at(id)->relayFetchStreamBegin(requestId, order, fillAlias);
    }
    ssize_t relayFetchObjectHeader(uint64_t id, uint64_t requestId, const FetchObjectHeader& object) override
    {
        return connections.at(id)->relayFetchObjectHeader(requestId, object);
    }
    ssize_t relayFetchObjectPayload(uint64_t id, uint64_t requestId, const uint8_t* data, size_t size, bool fin) override
    {
        return connections.at(id)->relayFetchObjectPayload(requestId, data, size, fin);
    }
    ssize_t relayFetchStreamEnd(uint64_t id, uint64_t requestId) override
    {
        return connections.at(id)->relayFetchStreamEnd(requestId);
    }
    void relayFetchAbort(uint64_t id, uint64_t requestId, uint64_t reason) override
    {
        if (connections.count(id))
            connections.at(id)->relayFetchAbort(requestId, reason);
    }
    std::optional<uint64_t> subscriptionStreamCount(uint64_t id, uint64_t alias) override
    {
        return connections.at(id)->subscriptionStreamCount(alias);
    }
    void releaseSubgroups(uint64_t id, uint64_t alias) override
    {
        connections.at(id)->releaseSubgroups(alias);
    }
    ssize_t sendStream(uint64_t id, StreamId sid, const uint8_t* data, size_t size, bool end) override
    {
        const auto stream = std::make_pair(id, sid);
        if (bizStreams.count(stream)) {
            if (rejectedBizWrite == stream) {
                rejectedBizWrite.reset();
                return -1;
            }
            StreamWrite write{id, sid, {}, end};
            if (size)
                write.bytes.assign(data, data + size);
            writes.push_back(std::move(write));
            return size ? size : 1;
        }
        const auto sent = isConnectionClosed(id) ? -1 : connections.at(id)->sendStream(sid, data, size, end);
        if (sent > 0 && size > 0)
            writes.push_back({id, sid, std::vector<uint8_t>(data, data + size)});
        return sent;
    }
    StreamId nextRequest = 1000;
    std::set<uint64_t> sentSetup;
    StreamId openStream(uint64_t id, MCStreamType type, std::optional<moq::Type> requestType) override
    {
        if (isConnectionClosed(id))
            return 0;
        EXPECT_EQ(type == MCBidiStream, requestType.has_value());
        if (type == MCBidiStream || sentSetup.insert(id).second) {
            const auto stream = nextRequest++;
            bizStreams.emplace(id, stream);
            return stream;
        }
        return connections.at(id)->openStream(type);
    }
    std::map<std::pair<uint64_t, StreamId>, uint64_t> resetReasons;
    void closeStream(uint64_t id, StreamId sid, uint64_t reason = 0) override
    {
        resetReasons[{id, sid}] = reason;
        if (bizStreams.count({id, sid})) {
            bizResets.emplace(id, sid);
        }
        else if (connections.count(id)) {
            connections.at(id)->closeStream(sid, reason);
        }
    }
    DatagramId sendDatagram(uint64_t id, const uint8_t* data, size_t size) override
    {
        return isConnectionClosed(id) ? static_cast<DatagramId>(-1) : connections.at(id)->sendDatagram(data, size);
    }
    bool canCreateNewOutgoingStream(uint64_t id, MCStreamType type) override
    {
        return !isConnectionClosed(id) && connections.at(id)->canCreateNewOutgoingStream(type);
    }
    size_t getConnectionCount() override
    {
        return connections.size();
    }
    bool getConnStats(uint64_t id, std::function<void(ConnStats)> callback) override
    {
        if (!callback || isConnectionClosed(id))
            return false;
        callback(connections.at(id)->getConnStats());
        return true;
    }
    bool runInReactor(std::function<void()> task) override
    {
        if (rejectNextApplicationTask.exchange(false))
            return false;
        task();
        return true;
    }
    bool isOnApplicationThread() const override
    {
        return true;
    }
    bool updateCert(const std::string&, const std::string&) override
    {
        return true;
    }
    void setLogLevel(int) override {}
};

class StandaloneRelayTest : public testing::Test {
protected:
    StandaloneTestService service_;
    BizCodec writer_;
    void SetUp() override
    {
        Logger::instance().init(spdlog::level::off, "_standalone_test", "/tmp");
        RelayConfig config("");
        relay_ = std::make_shared<Relay>(config);
        relay_->setTransport(&service_);
        name_.trackNamespace = TrackNamespace({"tenant", "app", "room", "publisher"});
        name_.trackName = "video";
    }
    void TearDown() override
    {
        relay_->timerWorker_->stop();
        relay_->disconnectAllSessions();
        relay_.reset();
    }
    std::shared_ptr<Session> connect(bool setup = true, QuicConnType type = QuicConnTypeWt)
    {
        const uint64_t id = connections_.size() + 101;
        connections_.push_back(std::make_unique<StandaloneTestConnection>(id, type));
        service_.connections[id] = connections_.back().get();
        connections_.back()->setIngressObserver(&service_.ingress[id]);
        service_.ingress[id].target = relay_->onConnectionCreate(
            id, type == QuicConnTypeWebSocket ? ConnectionType::WebSocket : ConnectionType::WebTransport, connections_.back()->version());
        auto session = relay_->sessionsByConnId_.at(id);
        auto& conn = *connections_.back();
        EXPECT_TRUE(conn.ingressStreamCreate(1, MCBidiStream, CreateDir::Passive, 400));
        EXPECT_TRUE(conn.ingressStreamCreate(2, MCUniStream, CreateDir::Passive, 400));
        if (setup)
            completeSetup(session);
        service_.writes.clear();
        return session;
    }
    std::shared_ptr<Session> connectNative()
    {
        const uint64_t id = connections_.size() + 101;
        connections_.push_back(std::make_unique<StandaloneTestConnection>(id, QuicConnTypeQuicRaw));
        auto& conn = *connections_.back();
        service_.connections[id] = &conn;
        conn.setIngressObserver(&service_.ingress[id]);
        service_.bizStreams.emplace(id, 5);
        service_.ingress[id].target = relay_->onConnectionCreate(id, ConnectionType::Quic, conn.version());
        auto session = relay_->sessionsByConnId_.at(id);
        EXPECT_TRUE(conn.ingressStreamCreate(2, MCUniStream, CreateDir::Passive, 8));
        const uint8_t setup[] = {0xaf, 0, 0, 0};
        EXPECT_TRUE(conn.ingressData(2, setup, sizeof(setup), false, true));
        EXPECT_EQ(conn.version(), session->codec_.version());
        EXPECT_TRUE(session->isSetupOk());
        return session;
    }

    void nativeRequest(const std::shared_ptr<Session>& session, StreamId stream, const moq::Message& message)
    {
        const auto id = session->connId();
        service_.bizStreams.emplace(id, stream);
        ASSERT_TRUE(service_.connections.at(id)->ingressStreamCreate(stream, MCBidiStream, CreateDir::Passive, 8));
        uint8_t bytes[256];
        const auto n = kCodec.encodeMessage(bytes, sizeof(bytes), message);
        ASSERT_GT(n, 0u);
        receive(session, stream, bytes, n, false, false);
    }

    MoqRequestStream::Result processRequestMessage(MoqRequestStream& stream, const moq::Message& message)
    {
        uint8_t bytes[256];
        const auto n = kCodec.encodeMessage(bytes, sizeof(bytes), message);
        EXPECT_GT(n, 0u);
        size_t delivered = 0;
        const auto result = stream.process(bytes, n, false, [&](moq::Message&& decoded, size_t wireSize) {
            EXPECT_EQ(decoded.type, message.type);
            EXPECT_EQ(wireSize, n);
            ++delivered;
            return true;
        });
        EXPECT_EQ(delivered, result == MoqRequestStream::Result::Ok ? 1u : 0u);
        return result;
    }

    void updateRequest(const std::shared_ptr<Session>& session, StreamId stream, uint64_t id, moq::Parameters parameters)
    {
        uint8_t bytes[256];
        const auto n = kCodec.encodeMessage(bytes, sizeof(bytes), {moq::Type::REQUEST_UPDATE, moq::Update{id, std::move(parameters)}});
        ASSERT_GT(n, 0u);
        receive(session, stream, bytes, n, false, false);
    }

    void receive(const std::shared_ptr<Session>& session, StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before)
    {
        auto* conn = service_.connections.at(session->connId());
        ASSERT_TRUE(conn->ingressData(id, bytes, size, fin, before));
    }
    void setupIngress(Connection& conn)
    {
        const uint8_t setup[] = {0xaf, 0, 0, 0};
        ASSERT_TRUE(conn.ingressStreamCreate(2, MCUniStream, CreateDir::Passive, 400));
        ASSERT_TRUE(conn.ingressData(2, setup, sizeof(setup), false, true));
    }
    void completeSetup(const std::shared_ptr<Session>& session, moq::Setup setup = {})
    {
        uint8_t bytes[128];
        auto size = kCodec.encodeMessage(bytes, sizeof(bytes), {moq::Type::SETUP, setup});
        ASSERT_GT(size, 0u);
        receive(session, 2, bytes, size, false, true);
    }

    std::shared_ptr<Session> connectBiz()
    {
        auto session = connect(false);
        completeSetup(session, moq::Setup{{{PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION}}});
        return session;
    }
    void openBiz(const std::shared_ptr<Session>& session, StreamId streamId, const FullTrackName& name)
    {
        service_.bizStreams.emplace(session->connId(), streamId);
        session->onStreamCreate(session->connId(), streamId, MCBidiStream, CreateDir::Passive, false);
        uint8_t bytes[1024];
        ErrorCode error = ErrorCode::NO_ERROR;
        const auto size = writer_.writeBizOpen(bytes, sizeof(bytes), name, error);
        ASSERT_GT(size, 2);
        session->onStreamData(session->connId(), streamId, bytes, 2, false, false);
        session->onStreamData(session->connId(), streamId, bytes + 2, size - 2, false, false);
    }
    void sendBiz(const std::shared_ptr<Session>& session, StreamId streamId, const std::string& to)
    {
        const uint8_t payload[] = {0, 1, 2, 255};
        uint8_t bytes[1024];
        ErrorCode error = ErrorCode::NO_ERROR;
        const auto size = writer_.writeBizData(bytes, sizeof(bytes), "spoof", to, payload, sizeof(payload), error);
        ASSERT_GT(size, 0);
        session->onStreamData(session->connId(), streamId, bytes, size, false, false);
    }
    void closeBiz(const std::shared_ptr<Session>& session, StreamId streamId, uint64_t finalCount)
    {
        uint8_t bytes[1024];
        ErrorCode error = ErrorCode::NO_ERROR;
        const auto size = writer_.writeBizClose(bytes, sizeof(bytes), BidiErrorCode::NO_ERROR, finalCount, "", error);
        ASSERT_GT(size, 0);
        session->onStreamData(session->connId(), streamId, bytes, size, true, false);
    }
    BizMessage parseBiz(const StandaloneTestService::StreamWrite& write)
    {
        auto* start = write.bytes.data();
        auto* end = start + write.bytes.size();
        uint64_t type = 0;
        uint64_t length = 0;
        const auto typeBytes = QuicVarint::readVint(start, end, &type);
        EXPECT_GT(typeBytes, 0);
        if (typeBytes <= 0)
            return {};
        start += typeBytes;
        const auto lengthBytes = QuicVarint::readVint(start, end, &length);
        EXPECT_GT(lengthBytes, 0);
        if (lengthBytes <= 0)
            return {};
        start += lengthBytes;
        EXPECT_EQ(static_cast<uint64_t>(end - start), length);
        BizCodec parser;
        BizMessage message;
        EXPECT_EQ(ErrorCode::NO_ERROR, parser.parseMessage(static_cast<BizMsgType>(type), start, end - start, message));
        return message;
    }
    void publish(const std::shared_ptr<Session>& session, uint64_t seqTimestamp = 0)
    {
        moq::Publish publish;
        publish.requestId = 2;
        publish.fullTrackName = name_;
        publish.trackAlias = TrackAlias(3);
        publish.forward = true;
        session->onPublish(publish, seqTimestamp);
    }
    struct Response
    {
        moq::Type type;
        StreamId stream;
        decltype(moq::Message::body) content;
    };
    std::vector<Response> outgoingSignals(const std::shared_ptr<Session>& session)
    {
        std::vector<Response> signals;
        for (const auto& write : service_.writes) {
            if (write.connectionId != session->connId() || write.bytes.empty())
                continue;
            moq::Message frame;
            size_t consumed = 0;
            EXPECT_EQ(kCodec.decodeMessage(write.bytes.data(), write.bytes.size(), frame, consumed), ErrorCode::NO_ERROR);
            EXPECT_EQ(consumed, write.bytes.size());
            signals.push_back({frame.type, write.streamId, std::move(frame.body)});
        }
        return signals;
    }
    void subscribeTrack(const std::shared_ptr<Session>& session, const moq::Subscribe& sub)
    {
        nativeRequest(session, 100 + sub.requestId, {moq::Type::SUBSCRIBE, sub});
    }
    moq::Subscribe subscription()
    {
        return {4, name_};
    }
    std::shared_ptr<Track> startFetch(const std::shared_ptr<Session>& subscriber)
    {
        moq::LocationFilter range{moq::LocationFilter::Kind::AbsoluteRange, {1, 0}, {1, 9}};
        moq::Fetch fetch{6, name_};
        fetch.locationFilters = {range};
        nativeRequest(subscriber, 106, {moq::Type::FETCH, fetch});
        return relay_->namespaceTree_.findTrack(name_);
    }
    FullTrackName name_;
    std::vector<std::unique_ptr<StandaloneTestConnection>> connections_;
    std::shared_ptr<Relay> relay_;
};

TEST_F(StandaloneRelayTest, DetachedSessionSkipsQueuedSignal)
{
    auto session = connect();
    relay_->onConnectionDestroy(session->connId());
    session->onMoqMessage(8, {moq::Type::SUBSCRIBE, moq::Subscribe{0, name_}});
    EXPECT_TRUE(session->requests_.streamsEmpty());
    EXPECT_TRUE(session->subTracks().empty());
    EXPECT_TRUE(service_.writes.empty());
}

TEST_F(StandaloneRelayTest, PublishOkPrecedesForwardUpdateForPendingSubscriber)
{
    auto upstream = connect();
    upstream->onPublishNamespace({2, name_.trackNamespace});
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    ASSERT_TRUE(upstream->requests_.findPending(1));

    auto publisher = connect();
    moq::Publish publication;
    publication.fullTrackName = name_;
    publication.forward = false;
    publication.priority = 7;
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, publication});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    EXPECT_EQ(publication.priority, track->publisher().priority);
    const auto signals = outgoingSignals(publisher);
    ASSERT_EQ(signals.size(), 2u);
    EXPECT_EQ(signals[0].type, moq::Type::REQUEST_OK);
    EXPECT_EQ(signals[1].type, moq::Type::REQUEST_UPDATE);
    EXPECT_EQ(signals[0].stream, 8u);
    EXPECT_EQ(signals[1].stream, 8u);
}

TEST_F(StandaloneRelayTest, SubscribeTracksOkPrecedesExistingTrack)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE_TRACKS, moq::NamespaceRequest{0, name_.trackNamespace, {}}});
    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(signals.size(), 2u);
    EXPECT_EQ(signals[0].type, moq::Type::REQUEST_OK);
    EXPECT_EQ(signals[0].stream, 8u);
    ASSERT_EQ(signals[1].type, moq::Type::PUBLISH);
    EXPECT_EQ(std::get<moq::Publish>(signals[1].content).fullTrackName, name_);
}

TEST_F(StandaloneRelayTest, WebSocketRejectsQueuedPreSetupMediaAfterReady)
{
    auto session = connect(true, QuicConnTypeWebSocket);
    ASSERT_TRUE(session->isSetupOk());
    session->onSubgroupBegin({6, true}, {}, {}, 1);
    EXPECT_EQ("websocket_before_setup", session->closeReasonCode());
    EXPECT_FALSE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, DisconnectDuringPublishRemovesRegisteredTrack)
{
    auto session = connect();
    connections_.back()->closeAfterNextCheck = true;
    publish(session);
    ASSERT_FALSE(session->hasConnection());
    ASSERT_TRUE(relay_->namespaceTree_.findTrack(name_));
    EXPECT_TRUE(session->pubByAlias_.empty());

    relay_->onConnectionDestroy(session->connId());
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
}

TEST_F(StandaloneRelayTest, DisconnectDuringPublishNamespaceRemovesPublisher)
{
    auto session = connect();
    PublishNamespace ns{};
    ns.requestId = 2;
    ns.trackNamespace = name_.trackNamespace;
    connections_.back()->closeAfterNextCheck = true;
    session->onPublishNamespace(ns);
    ASSERT_FALSE(session->hasConnection());
    EXPECT_EQ(session->pubNamespaces().count(ns.requestId), 1u);

    relay_->onConnectionDestroy(session->connId());
    EXPECT_FALSE(relay_->namespaceTree_.removeNamespacePublisher(ns.trackNamespace, session.get(), ns.requestId));
}

TEST_F(StandaloneRelayTest, DisconnectDuringSubscribeNamespaceRemovesSubscriber)
{
    auto session = connect();
    SubscribeNamespace ns{};
    ns.requestId = 4;
    ns.trackNamespacePrefix = name_.trackNamespace;
    connections_.back()->closeAfterNextCheck = true;
    session->onSubscribeNamespace(ns);
    ASSERT_FALSE(session->hasConnection());
    EXPECT_EQ(session->subNamespaces().count(ns.requestId), 1u);

    relay_->onConnectionDestroy(session->connId());
    EXPECT_FALSE(relay_->namespaceTree_.removeNamespaceSubscriber(ns.trackNamespacePrefix, session.get(), ns.requestId));
}

TEST_F(StandaloneRelayTest, SubgroupEventsStayOnTheirOriginalPublicationUntilFin)
{
    struct RecordingTrack : Track
    {
        void onSubgroupBegin(const SubgroupHeader&, const SubgroupOptions&) override
        {
            events.emplace_back("begin");
        }
        void onObjectBegin(const SubgroupHeader&, const SubgroupObjectHeader&, const SharedPayload& payload, bool, bool) override
        {
            events.emplace_back("header");
        }
        void onObjectPayload(const SubgroupHeader&, const SubgroupObjectHeader&, const SharedPayload&, bool, bool) override
        {
            events.emplace_back("payload");
        }
        void onObjectStatus(const SubgroupHeader&, const SubgroupObjectHeader&) override
        {
            events.emplace_back("status");
        }
        void onEndOfStream(const SubgroupHeader&) override
        {
            events.emplace_back("fin");
        }
        std::vector<std::string> events;
    };

    auto publisher = connect();
    auto original = std::make_shared<RecordingTrack>();
    const TrackAlias alias(3);
    publisher->bindTrackAlias(alias, 2, original);
    const auto publication = publisher->pubByAlias_.at(3).publicationId;
    SubgroupHeader group{};
    group.trackAlias = alias;
    const MediaStreamContext first{6, false}, second{10, false};

    publisher->onObjectBegin(first, group, {}, copyObjectPayload(nullptr, 0), false, false);
    publisher->onSubgroupBegin(first, group, {}, publication);
    publisher->onSubgroupBegin(first, group, {}, publication);
    publisher->onObjectBegin(first, group, {}, copyObjectPayload(nullptr, 0), false, false);
    const uint8_t byte = 42;
    publisher->onObjectPayload(first, group, {}, copyObjectPayload(&byte, 1), true, false);
    publisher->onObjectStatus(first, group, {});
    publisher->onEndOfStream(first, group);
    publisher->onObjectBegin(first, group, {}, copyObjectPayload(nullptr, 0), false, false);
    publisher->onEndOfStream(first, group);
    EXPECT_EQ(original->events, (std::vector<std::string>{"begin", "header", "payload", "status", "fin"}));
    EXPECT_EQ(publisher->pubByAlias_.at(3).startedStreamCount, 1u);
    EXPECT_EQ(0u, publisher->pubByAlias_.at(3).openStreamCount);
    EXPECT_EQ(Session::ReceivedMedia::State::Finished, publisher->mediaStreams_.at(first.id).state);

    publisher->onSubgroupBegin(second, group, {}, publication);
    auto replacement = std::make_shared<RecordingTrack>();
    publisher->bindTrackAlias(alias, 4, replacement);
    ASSERT_NE(publisher->pubByAlias_.at(3).publicationId, publication);
    publisher->onObjectBegin(second, group, {}, copyObjectPayload(nullptr, 0), false, false);
    publisher->onObjectPayload(second, group, {}, copyObjectPayload(&byte, 1), true, false);
    publisher->onObjectStatus(second, group, {});
    publisher->onEndOfStream(second, group);
    publisher->onStreamClose(publisher->connId(), second.id, {});
    EXPECT_TRUE(replacement->events.empty());
    EXPECT_EQ(original->events.size(), 6u);
}

TEST_F(StandaloneRelayTest, SelfFetchCompletesWithBothDirectionsOnOneSession)
{
    auto session = connect();
    publish(session);
    auto track = startFetch(session);
    ASSERT_TRUE(track);
    ASSERT_EQ(track->fetchers_.size(), 1u);
    ASSERT_EQ(session->fetchContexts().size(), 2u);
    const auto request = track->fetchers_.front().publisherRequestId.value();
    ASSERT_NE(request, 6u);
    EXPECT_FALSE(session->bindFetchTrack(request, name_, track, Session::FetchDirection::Send));
    EXPECT_EQ(session->fetchContexts().at(request).direction, Session::FetchDirection::Receive);

    session->onFetchOk(request, {0, {1, 9}, {}});
    session->onFetchStreamBegin({9, false}, request);
    session->onFetchStreamEnd({9, false}, request);
    EXPECT_EQ(Session::ReceivedMedia::State::Finished, session->mediaStreams_.at(9).state);
    session->onStreamClose(session->connId(), 9, {});
    EXPECT_EQ(0u, session->pubByAlias_.at(3).openStreamCount);
    ASSERT_EQ(track->fetchers_.size(), 1u);
    ASSERT_TRUE(track->fetchers_.front().publisherStreamEnded);
    session->onFetchSendResult(6, true);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(session->fetchContexts().empty());
}

TEST_F(StandaloneRelayTest, FetchCancelAndInterruptionOnlyAffectTheirOwnDirection)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(track->fetchers_.size(), 1u);
    const auto request = track->fetchers_.front().publisherRequestId.value();
    publisher->onFetchOk(request, {0, {1, 9}, {}});

    publisher->onFetchCancel({request});
    subscriber->onFetchStreamInterrupted(9, 6);
    EXPECT_EQ(publisher->fetchContexts().count(request), 1u);
    EXPECT_EQ(subscriber->fetchContexts().count(6), 1u);
    publisher->onFetchStreamBegin({9, false}, request);
    ASSERT_EQ(track->fetchers_.size(), 1u);
    ASSERT_TRUE(track->fetchers_.front().fetcherStreamStarted);

    publisher->onFetchStreamInterrupted(9, request);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
}

TEST_F(StandaloneRelayTest, FetchInterruptionBeforeOkRetiresPendingRequest)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(track->fetchers_.size(), 1u);
    const auto request = track->fetchers_.front().publisherRequestId.value();
    ASSERT_TRUE(publisher->requests_.findPending(request));
    publisher->onFetchStreamInterrupted(9, request);
    EXPECT_FALSE(publisher->requests_.findPending(request));
    EXPECT_TRUE(publisher->fetchContexts().empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_TRUE(track->fetchers_.empty());
    publisher->onFetchOk(request, {0, {1, 9}, {}});
    EXPECT_TRUE(track->fetchers_.empty());
}

TEST_F(StandaloneRelayTest, FetchResponseAndSendCompletionFollowTheirConnectionBindings)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    // Force equal session-local IDs so the direction cannot be inferred from the number.
    publisher->requests_.nextId_ = 6;
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(track->fetchers_.size(), 1u);
    ASSERT_EQ(track->fetchers_.front().publisherRequestId, 6u);

    subscriber->onFetchStreamBegin({9, false}, 6);
    EXPECT_FALSE(track->fetchers_.front().fetcherStreamStarted);

    publisher->onFetchStreamBegin({9, false}, 6);
    ASSERT_TRUE(track->fetchers_.front().fetcherStreamStarted);
    publisher->onFetchStreamEnd({9, false}, 6);
    ASSERT_TRUE(track->fetchers_.front().publisherStreamEnded);
    publisher->onFetchSendResult(6, true);
    EXPECT_FALSE(track->fetchers_.front().fetcherSendComplete);
    subscriber->onFetchSendResult(6, true);
    EXPECT_TRUE(track->fetchers_.front().fetcherSendComplete);
}

TEST_F(StandaloneRelayTest, DisconnectClearsMultipleFetchesOnOneTrackOnlyForDepartingSession)
{
    auto publisher = connect();
    publish(publisher);
    auto departing = connect();
    auto remaining = connect();
    auto track = startFetch(departing);
    ASSERT_TRUE(track);
    nativeRequest(departing, 108, {moq::Type::FETCH, moq::Fetch{8, name_}});
    startFetch(remaining);
    ASSERT_EQ(track->fetchers_.size(), 3u);
    ASSERT_EQ(publisher->fetchContexts().size(), 3u);
    service_.writes.clear();

    relay_->onConnectionDestroy(departing->connId());
    EXPECT_TRUE(departing->fetchContexts().empty());
    ASSERT_EQ(track->fetchers_.size(), 1u);
    EXPECT_EQ(track->fetchers_.front().fetcherSession, remaining.get());
    EXPECT_EQ(publisher->fetchContexts().size(), 1u);
    EXPECT_EQ(remaining->fetchContexts().size(), 1u);
    EXPECT_FALSE(publisher->requests_.streamId(1));
    EXPECT_FALSE(publisher->requests_.streamId(3));
    EXPECT_TRUE(publisher->requests_.streamId(5));
    publisher->onFetchOk(track->fetchers_.front().publisherRequestId.value(), {0, {1, 9}, {}});
    EXPECT_EQ(track->fetchers_.front().state, TrackFetcherState::Accepted);
}

TEST_F(StandaloneRelayTest, FetchIgnoresUnrelatedOkUntilFetchOk)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(track->fetchers_.size(), 1u);
    const auto id = track->fetchers_.front().publisherRequestId.value();

    publisher->onSubscribeOk(id, {});
    publisher->onPublishOk(id, {});
    ASSERT_TRUE(publisher->requests_.findPending(id));
    EXPECT_EQ(track->fetchers_.front().state, TrackFetcherState::WaitingFetchOk);

    publisher->onFetchOk(id, {0, {1, 9}, {}});
    ASSERT_EQ(track->fetchers_.size(), 1u);
    EXPECT_EQ(track->fetchers_.front().state, TrackFetcherState::Accepted);
    EXPECT_FALSE(publisher->requests_.findPending(id));
    EXPECT_EQ(0u, publisher->requests_.pendingCount());
}

TEST_F(StandaloneRelayTest, FetchStillTimesOutAfterUnrelatedOk)
{
    auto publisher = connect();
    publish(publisher);
    std::function<void()> expire;
    publisher->requestScheduler_ = [&](auto, auto callback) {
        expire = std::move(callback);
        return true;
    };
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(track->fetchers_.size(), 1u);
    const auto id = track->fetchers_.front().publisherRequestId.value();
    ASSERT_TRUE(expire);

    publisher->onSubscribeOk(id, {});
    service_.writes.clear();
    expire();
    expire();
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(signals.size(), 1u);
    ASSERT_EQ(signals.front().type, moq::Type::REQUEST_ERROR);
    EXPECT_EQ(signals.front().stream, 106u);
    EXPECT_EQ(std::get<moq::RequestError>(signals.front().content).code, moq::RequestErrorCode::TIMEOUT);
}

TEST_F(StandaloneRelayTest, TimeoutRetriesWhenApplicationQueueRejectsItsTask)
{
    auto session = connect();
    auto executed = std::make_shared<std::promise<void>>();
    auto completion = executed->get_future();
    service_.rejectNextApplicationTask = true;
    ASSERT_TRUE(session->requestExecutor_([executed] { executed->set_value(); }));
    EXPECT_EQ(completion.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    EXPECT_TRUE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, WebSocketRejectsBusinessStreamBeforeSetup)
{
    auto session = connect(false, QuicConnTypeWebSocket);
    const uint8_t open[] = {0x40, 0x60};
    receive(session, 1, open, sizeof(open), false, true);
    EXPECT_EQ("websocket_before_setup", session->closeReasonCode());
    EXPECT_FALSE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, WebSocketRejectsQueuedPreSetupDataAfterReady)
{
    auto session = connect(false, QuicConnTypeWebSocket);
    completeSetup(session);
    ASSERT_TRUE(session->isSetupOk());
    const uint8_t data = 0;
    receive(session, 1, &data, 1, false, true);
    EXPECT_EQ("websocket_before_setup", session->closeReasonCode());
    EXPECT_FALSE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, WebSocketRejectsSetupWithPipelinedSignalBytes)
{
    auto session = connect(false, QuicConnTypeWebSocket);
    const uint8_t data[] = {0xaf, 0, 0, 0, 0};
    receive(session, 2, data, sizeof(data), false, true);
    EXPECT_EQ("websocket_before_setup", session->closeReasonCode());
    EXPECT_FALSE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, SetupNeedsNoTicketAndIgnoresUntrustedToken)
{
    auto session = connect();
    ASSERT_TRUE(session->isSetupOk());
    auto another = connect(false);
    completeSetup(another, moq::Setup{{{PARAM_KEY_AUTH_TOKEN, std::string{3, 0, 'a'}}}});
    EXPECT_TRUE(another->isSetupOk());
}

TEST_F(StandaloneRelayTest, TokenAliasesAreLocalAndSurviveRejectedRequests)
{
    using P = moq::ParameterType;
    auto session = connect(false);
    completeSetup(session, moq::Setup{{{PARAM_KEY_AUTH_TOKEN, std::string{1, 7, 0, 'a'}}}});
    ASSERT_TRUE(session->isSetupOk());
    auto status = [&](StreamId stream, uint64_t id, moq::Parameters parameters) {
        service_.writes.clear();
        nativeRequest(session, stream, {moq::Type::TRACK_STATUS, moq::TrackRequest{id, name_, std::move(parameters)}});
        const auto replies = outgoingSignals(session);
        ASSERT_EQ(1u, replies.size());
        EXPECT_EQ(moq::RequestErrorCode::DOES_NOT_EXIST, std::get<moq::RequestError>(replies.front().content).code);
    };
    status(8, 0, {{P::AUTHORIZATION_TOKEN, std::string{2, 7}}, {P::AUTHORIZATION_TOKEN, std::string{1, 8, 0, 'b'}}});
    status(12, 2, {{P::AUTHORIZATION_TOKEN, std::string{2, 8}}, {P::AUTHORIZATION_TOKEN, std::string{0, 7}}});
    auto other = connect();
    nativeRequest(other, 8, {moq::Type::TRACK_STATUS, moq::TrackRequest{0, name_, {{P::AUTHORIZATION_TOKEN, std::string{2, 8}}}}});
    EXPECT_EQ("invalid_auth_token", other->closeReasonCode());
    EXPECT_TRUE(session->hasConnection());
    nativeRequest(session, 16, {moq::Type::TRACK_STATUS, moq::TrackRequest{4, name_, {{P::AUTHORIZATION_TOKEN, std::string{2, 7}}}}});
    EXPECT_EQ("invalid_auth_token", session->closeReasonCode());
}

TEST_F(StandaloneRelayTest, ConnectionLimitRejectsAndReleasesCapacity)
{
    relay_->config_.maxConnections_ = 1;
    auto first = connect();
    StandaloneTestConnection rejected(999);
    service_.connections[rejected.getConnId()] = &rejected;
    relay_->onConnectionCreate(rejected.getConnId(), ConnectionType::Quic, rejected.version());
    EXPECT_TRUE(rejected.isClosed());
    EXPECT_EQ(relay_->sessionsByConnId_.size(), 1u);
    relay_->onConnectionDestroy(connections_.front()->getConnId());
    auto next = connect();
    EXPECT_TRUE(next->isSetupOk());
    relay_->onConnectionDestroy(rejected.getConnId());
}

TEST_F(StandaloneRelayTest, PublicationLimitRejectsBeforeCreatingTrack)
{
    relay_->config_.maxSessionResources_ = 1;
    auto session = connect();
    publish(session);
    ASSERT_EQ(session->pubTracks().size(), 1u);
    moq::Publish extra;
    extra.requestId = 4;
    extra.trackAlias = TrackAlias(5);
    extra.fullTrackName = name_;
    extra.fullTrackName.trackName = "excess";
    session->onPublish(extra);
    EXPECT_FALSE(session->isSetupOk());
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(extra.fullTrackName));
    EXPECT_EQ(session->pubTracks().size(), 1u);
}

TEST_F(StandaloneRelayTest, PublicationCapacityIsReusableAfterPublishDone)
{
    relay_->config_.maxSessionResources_ = 1;
    auto session = connect();
    for (uint64_t id : {2u, 4u, 6u}) {
        moq::Publish pub;
        pub.requestId = id;
        pub.trackAlias = TrackAlias(id + 1);
        pub.fullTrackName = name_;
        pub.forward = true;
        session->onPublish(pub);
        ASSERT_TRUE(session->isSetupOk());
        ASSERT_EQ(session->pubTracks().size(), 1u);
        PublishDone done;
        done.requestId = id;
        done.statusCode = PublishDoneStatusCode::GOING_AWAY;
        session->onPublishDone(done);
        EXPECT_TRUE(session->pubTracks().empty());
        EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
    }
}

TEST_F(StandaloneRelayTest, SubscriptionCapacityIsReusableAfterUnsubscribe)
{
    auto publisher = connect();
    publish(publisher);
    relay_->config_.maxSessionResources_ = 1;
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    ASSERT_EQ(subscriber->subTracks().size(), 1u);
    UnSubscribe unsubscribe;
    unsubscribe.requestId = 4;
    subscriber->onUnsubscribe(unsubscribe);
    ASSERT_TRUE(subscriber->subTracks().empty());
    auto again = subscription();
    again.requestId = 6;
    subscribeTrack(subscriber, again);
    EXPECT_TRUE(subscriber->isSetupOk());
    EXPECT_EQ(subscriber->subTracks().size(), 1u);
    again.requestId = 8;
    again.fullTrackName.trackName = "other";
    subscribeTrack(subscriber, again);
    EXPECT_FALSE(subscriber->isSetupOk());
    EXPECT_EQ(subscriber->subTracks().size(), 1u);
}

TEST_F(StandaloneRelayTest, PendingStreamsShareConnectionBufferLimit)
{
    StandaloneTestConnection connection(999);
    std::vector<std::unique_ptr<QuicStreamImpl>> streams;
    const std::vector<uint8_t> payload(1024 * 1024, 7);
    for (size_t i = 0; i < 4; ++i) {
        auto stream = std::make_unique<QuicStreamImpl>(&connection, MCUniStream);
        stream->setStreamId(100 + i);
        connection.registerStream(stream.get());
        for (size_t chunk = 0; chunk < 4; ++chunk)
            ASSERT_GT(stream->send({payload.data(), payload.size()}, false), 0);
        streams.push_back(std::move(stream));
    }
    QuicStreamImpl extra(&connection, MCUniStream);
    extra.setStreamId(200);
    connection.registerStream(&extra);
    EXPECT_EQ(extra.send({payload.data(), payload.size()}, false), -XQC_ENOBUF);
    connection.unregisterStream(streams.back().get());
    streams.pop_back();
    EXPECT_GT(extra.send({payload.data(), payload.size()}, false), 0);
    connection.unregisterStream(&extra);
    for (const auto& stream : streams)
        connection.unregisterStream(stream.get());
}

TEST_F(StandaloneRelayTest, EmptyPendingWritesHaveAnItemLimit)
{
    StandaloneTestConnection connection(999);
    QuicStreamImpl stream(&connection, MCUniStream);
    for (size_t i = 0; i < 1024; ++i)
        ASSERT_GT(stream.send({nullptr, 0}, false), 0);
    EXPECT_EQ(stream.send({nullptr, 0}, false), -XQC_ENOBUF);
    EXPECT_EQ(stream.pendingSends_.size(), 1024u);
}

TEST_F(StandaloneRelayTest, EmptyBlockedWritesHaveAnItemLimit)
{
    StandaloneTestConnection connection(999);
    ScriptedStream stream(&connection);
    ASSERT_TRUE(stream.markActive());
    stream.results = {-XQC_EAGAIN};
    for (size_t i = 0; i < 1024; ++i)
        ASSERT_GT(stream.send({nullptr, 0}, false), 0);
    EXPECT_EQ(-XQC_ENOBUF, stream.send({nullptr, 0}, false));
    EXPECT_EQ(stream.pendingSends_.size(), 1024u);
}

TEST_F(StandaloneRelayTest, FirstFragmentCombinesOnlyWhenItFitsNativeBuffer)
{
    for (const auto type : {QuicConnTypeQuicRaw, QuicConnTypeWt}) {
        for (const size_t size : {1201u, 4093u, 4094u}) {
            StandaloneTestConnection connection(999, type);
            ScriptedStream stream(&connection);
            stream.setStreamId(9);
            connection.registerStream(&stream);
            ASSERT_TRUE(stream.markActive());
            SubgroupHeader group{};
            group.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
            group.trackAlias = TrackAlias(3);
            group.groupId = 1;
            group.subgroupId = 0;
            connection.subgroups_[SubgroupKey{3, 1, 0}] = 9;
            SubgroupObjectHeader object{};
            object.payloadLength = size;
            auto data = std::make_shared<const std::vector<uint8_t>>(size, 42);
            ASSERT_GT(connection.relayObjectBegin(group, object, data, true), 0);
            ASSERT_EQ(size + 3, stream.written.size());
            EXPECT_TRUE(std::equal(data->begin(), data->end(), stream.written.begin() + 3));
            EXPECT_EQ(type == QuicConnTypeQuicRaw && size + 3 <= 4096 ? 1 : 2, stream.calls);
            EXPECT_EQ(1, stream.fins);
            connection.unregisterStream(&stream);
        }
    }
}

TEST_F(StandaloneRelayTest, SharedPayloadResumesAtEachStreamsOwnOffset)
{
    StandaloneTestConnection connection(999);
    ScriptedStream first(&connection), second(&connection);
    auto fragment = std::make_shared<const std::vector<uint8_t>>(std::initializer_list<uint8_t>{1, 2, 3, 4, 5});
    std::weak_ptr<const std::vector<uint8_t>> lifetime = fragment;
    first.results = {2, -XQC_EAGAIN, 1, 0};
    second.results = {1, -XQC_EAGAIN};
    ASSERT_EQ(5, first.send(StreamData(fragment), false));
    ASSERT_TRUE(first.markActive());
    ASSERT_TRUE(second.markActive());
    ASSERT_EQ(5, second.send(StreamData(fragment), true));
    ASSERT_FALSE(first.pendingSends_.empty());
    ASSERT_FALSE(second.pendingSends_.empty());
    EXPECT_EQ(fragment.get(), first.pendingSends_.front().payload.get());
    EXPECT_EQ(fragment.get(), second.pendingSends_.front().payload.get());
    EXPECT_EQ(2u, first.pendingSends_.front().offset);
    EXPECT_EQ(1u, second.pendingSends_.front().offset);
    fragment.reset();
    uint8_t tail = 6;
    ASSERT_EQ(1, first.send({&tail, 1}, false));
    tail = 9;
    ASSERT_GT(first.send({nullptr, 0}, true), 0);
    EXPECT_FALSE(first.flushPendingWrites());
    EXPECT_EQ(6u, first.bufferedBytes());
    EXPECT_TRUE(second.flushPendingWrites());
    EXPECT_EQ((std::vector<uint8_t>{1, 2, 3, 4, 5}), second.written);
    EXPECT_EQ(1, second.fins);
    EXPECT_FALSE(lifetime.expired());
    first.results = {2, 1, -XQC_EAGAIN};
    EXPECT_FALSE(first.flushPendingWrites());
    EXPECT_TRUE(lifetime.expired());
    EXPECT_TRUE(first.flushPendingWrites());
    EXPECT_EQ((std::vector<uint8_t>{1, 2, 3, 4, 5, 6}), first.written);
    EXPECT_EQ(1, first.fins);
    EXPECT_EQ(0u, first.bufferedBytes());
}

TEST_F(StandaloneRelayTest, ActivationStopsOnFirstSendFailure)
{
    StandaloneTestConnection connection(999);
    QuicStreamImpl stream(&connection, MCUniStream);
    const uint8_t data = 7;
    ASSERT_GT(stream.send({&data, 1}, false), 0);
    ASSERT_GT(stream.send({&data, 1}, true), 0);
    EXPECT_FALSE(stream.markActive());  // No transport was attached.
    EXPECT_EQ(stream.pendingSends_.size(), 1u);
}

TEST_F(StandaloneRelayTest, ClosingUnactivatedShellDoesNotLeak)
{
    StandaloneTestConnection connection(999);
    for (size_t i = 0; i < 8; ++i) {
        auto* shell = new QuicStreamImpl(&connection, MCUniStream);
        shell->closeXqc();  // ASAN/LSAN verifies destruction without a transport callback.
    }
}

TEST_F(StandaloneRelayTest, IgnoresRetiredCascadeSetupParameters)
{
    auto session = connect(false);
    completeSetup(session,
                  moq::Setup{{{PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION}, {0xf1, std::string("relay-peer")}, {0xf3, std::string("relay-id")}}});
    EXPECT_TRUE(session->isSetupOk());
    EXPECT_TRUE(session->isBidiChannelEnabled());
    EXPECT_EQ(Session::SessionRole::SdkClient, session->remoteRole_);
}

TEST_F(StandaloneRelayTest, RejectsRepeatedSetup)
{
    auto session = connect();
    completeSetup(session);
    EXPECT_EQ("invalid_control_message", session->closeReasonCode());
}

TEST_F(StandaloneRelayTest, LocalPublishSubscribeUnsubscribeAndPublisherDisconnect)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(publisher.get(), track->publisher_.session);
    subscribeTrack(subscriber, subscription());
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_EQ(subscriber.get(), track->subscribers_[0].session);
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    ASSERT_EQ(moq::Type::SUBSCRIBE_OK, replies.front().type);
    EXPECT_EQ(std::get<moq::SubscribeOk>(replies.front().content).trackAlias, track->subscribers().front().downstreamAlias);
    EXPECT_EQ(RequestErrorCode::NO_ERROR, relay_->onUnsubscribe(subscriber.get(), name_, 4));
    EXPECT_TRUE(track->subscribers_.empty());
    relay_->onConnectionDestroy(connections_[0]->getConnId());
    EXPECT_EQ(nullptr, relay_->namespaceTree_.findTrackPublisher(name_));
}

TEST_F(StandaloneRelayTest, Draft22SetupAndPaddingRespectTransport)
{
    for (uint64_t type : {1, 5}) {
        auto wt = connect(false);
        completeSetup(wt, moq::Setup{{{type, std::string(type == 1 ? "/moq" : "example.org")}}});
        EXPECT_EQ(wt->closeReasonCode(), type == 1 ? "invalid_path" : "invalid_authority");
    }
    auto session = connectNative();
    uint8_t bytes[12]{};
    ASSERT_GT(moq::writeVi64(bytes, sizeof(bytes), 0x132b3e29), 0u);
    EXPECT_TRUE(connections_.back()->ingressDatagram(bytes, sizeof(bytes), false));
    EXPECT_TRUE(session->isSetupOk());
}

TEST_F(StandaloneRelayTest, SubscribeRejectsInvalidFiltersButClosesOnMalformedFill)
{
    auto session = connect();
    using Kind = moq::LocationFilter::Kind;
    moq::Subscribe sub{0, name_};
    sub.locationFilters = {{Kind::NextObject}, {Kind::None}};
    nativeRequest(session, 8, {moq::Type::SUBSCRIBE, sub});
    sub.requestId = 2;
    sub.locationFilters = {{Kind::AbsoluteRange, {1, 5}, {1, 3}}};
    nativeRequest(session, 12, {moq::Type::SUBSCRIBE, sub});
    sub.requestId = 4;
    sub.locationFilters.clear();
    sub.fillParameters = std::string{1, 0x26, 1, 0};
    nativeRequest(session, 16, {moq::Type::SUBSCRIBE, sub});
    const auto replies = outgoingSignals(session);
    ASSERT_EQ(3u, replies.size());
    for (const auto& reply : replies)
        EXPECT_EQ(moq::RequestErrorCode::INVALID_FILTER, std::get<moq::RequestError>(reply.content).code);
    ASSERT_TRUE(session->hasConnection());
    EXPECT_TRUE(session->subTracks().empty());

    sub.requestId = 6;
    sub.fillParameters = std::string{1};
    nativeRequest(session, 20, {moq::Type::SUBSCRIBE, sub});
    EXPECT_EQ("invalid_fill_parameters", session->closeReasonCode());
    EXPECT_FALSE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, InvalidFetchLocationsRejectOnlyTheRequest)
{
    auto session = connect();
    using Kind = moq::LocationFilter::Kind;
    moq::Fetch fetch{0, name_};
    fetch.locationFilters = {{Kind::RelativeStart, {1, 0}}, {Kind::NextObject}};
    nativeRequest(session, 8, {moq::Type::FETCH, fetch});
    fetch.requestId = 2;
    fetch.locationFilters = {{Kind::AbsoluteRange, {1, 5}, {1, 3}}};
    nativeRequest(session, 12, {moq::Type::FETCH, fetch});
    const auto replies = outgoingSignals(session);
    ASSERT_EQ(2u, replies.size());
    for (const auto& reply : replies)
        EXPECT_EQ(moq::RequestErrorCode::INVALID_FILTER, std::get<moq::RequestError>(reply.content).code);
    EXPECT_TRUE(session->hasConnection());
    EXPECT_TRUE(session->fetchContexts().empty());
}

TEST_F(StandaloneRelayTest, MandatoryPropertiesAndMalformedRangesRejectOnlyTheirRequest)
{
    auto session = connect();
    moq::Publish pub;
    pub.fullTrackName = name_;
    pub.properties = {{0x4000, uint64_t{42}}};
    nativeRequest(session, 8, {moq::Type::PUBLISH, pub});
    moq::Subscribe request{2, name_};
    request.parameters = {{moq::ParameterType::SUBGROUP_FILTER, std::string(1, 'x')}};
    nativeRequest(session, 12, {moq::Type::SUBSCRIBE, request});
    auto responses = outgoingSignals(session);
    ASSERT_EQ(responses.size(), 2u);
    EXPECT_EQ(std::get<moq::RequestError>(responses[0].content).code, moq::RequestErrorCode::UNSUPPORTED_EXTENSION);
    EXPECT_EQ(std::get<moq::RequestError>(responses[1].content).code, moq::RequestErrorCode::INVALID_FILTER);
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
    EXPECT_TRUE(session->isSetupOk());
}

TEST_F(StandaloneRelayTest, PublishSkippedUsesSubscriptionStreamAndRelativeName)
{
    auto publisher = connect();
    auto subscriber = connect();
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE_TRACKS, moq::NamespaceRequest{0, TrackNamespace({"tenant", "app"}), {}}});
    subscriber->requestScheduler_ = [](auto, auto) { return false; };
    publish(publisher);
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(2u, replies.size());
    ASSERT_EQ(moq::Type::PUBLISH_SKIPPED, replies.back().type);
    EXPECT_EQ(8u, replies.back().stream);
    EXPECT_EQ((FullTrackName{TrackNamespace({"room", "publisher"}), "video"}), std::get<FullTrackName>(replies.back().content));
}

TEST_F(StandaloneRelayTest, PublisherNotificationAdvancesOnlyTheCurrentWatermark)
{
    auto publisher = connect();
    moq::Publish pub;
    pub.fullTrackName = name_;
    pub.forward = false;
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
    for (uint64_t group : {7, 3}) {
        publisher->onMoqMessage(8,
                                {moq::Type::PUBLISH_STATE_NOTIFY, moq::Parameters{{moq::ParameterType::LARGEST_OBJECT, AbsoluteLocation{group, 2}}}});
    }
    auto status = relay_->trackStatus(name_);
    ASSERT_TRUE(status);
    ASSERT_TRUE(status->largest);
    EXPECT_EQ((AbsoluteLocation{7, 2}), *status->largest);
    EXPECT_EQ(1u, outgoingSignals(publisher).size());
}

TEST_F(StandaloneRelayTest, RendezvousExpiresOnlyItsOwnSubscription)
{
    auto waiting = connect();
    auto immediate = connect();
    std::function<void()> expire;
    waiting->requestScheduler_ = [&](auto delay, auto callback) {
        EXPECT_EQ(std::chrono::milliseconds(500), delay);
        expire = std::move(callback);
        return true;
    };
    moq::Subscribe request{0, name_};
    request.rendezvousTimeoutMs = 500;
    nativeRequest(waiting, 8, {moq::Type::SUBSCRIBE, request});
    ASSERT_TRUE(expire);
    subscribeTrack(immediate, subscription());
    const auto rejected = outgoingSignals(immediate);
    ASSERT_EQ(1u, rejected.size());
    EXPECT_EQ(moq::RequestErrorCode::DOES_NOT_EXIST, std::get<moq::RequestError>(rejected.front().content).code);
    EXPECT_TRUE(outgoingSignals(waiting).empty());
    expire();
    expire();
    const auto replies = outgoingSignals(waiting);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(moq::RequestErrorCode::TIMEOUT, std::get<moq::RequestError>(replies.front().content).code);
    EXPECT_TRUE(waiting->subTracks().empty());
    EXPECT_TRUE(relay_->pendingSubscriptions_.empty());
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
}

TEST_F(StandaloneRelayTest, LastRendezvousCancellationReleasesSharedUpstream)
{
    auto publisher = connect();
    auto first = connect();
    auto second = connect();
    publisher->onPublishNamespace(PublishNamespace{2, name_.trackNamespace});
    moq::Subscribe sub{0, name_};
    sub.rendezvousTimeoutMs = 1000;
    nativeRequest(first, 8, {moq::Type::SUBSCRIBE, sub});
    nativeRequest(second, 8, {moq::Type::SUBSCRIBE, sub});
    ASSERT_TRUE(publisher->requests_.findPending(1));
    first->endRequest(8);
    EXPECT_TRUE(publisher->requests_.findPending(1));
    second->endRequest(8);
    EXPECT_FALSE(publisher->requests_.findPending(1));
    EXPECT_TRUE(relay_->pendingSubscriptions_.empty());
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
    first->onRequestTimeout(0);
    second->onRequestTimeout(0);
    EXPECT_TRUE(outgoingSignals(first).empty());
    EXPECT_TRUE(outgoingSignals(second).empty());
}

TEST_F(StandaloneRelayTest, RendezvousAcceptsLatePublisherAndIgnoresStaleTimer)
{
    auto waiting = connect();
    auto publisher = connect();
    std::function<void()> expire;
    waiting->requestScheduler_ = [&](auto delay, auto callback) {
        EXPECT_EQ(std::chrono::seconds(10), delay);
        expire = std::move(callback);
        return true;
    };
    moq::Subscribe request{0, name_};
    request.rendezvousTimeoutMs = 60000;
    nativeRequest(waiting, 8, {moq::Type::SUBSCRIBE, request});
    ASSERT_TRUE(expire);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_FALSE(track->subscribers_.front().downstreamAlias);
    publish(publisher);
    ASSERT_TRUE(track->subscribers_.front().downstreamAlias);
    EXPECT_EQ(track->subscribers_.front().downstreamAlias, waiting->subTracks().at(0).downstreamAlias);
    expire();
    const auto replies = outgoingSignals(waiting);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(moq::Type::SUBSCRIBE_OK, replies.front().type);
    EXPECT_EQ(1u, waiting->subTracks().size());
    EXPECT_TRUE(relay_->pendingSubscriptions_.empty());
}

TEST_F(StandaloneRelayTest, RendezvousRetriesLateNamespaceAfterCandidateRejects)
{
    auto first = connect();
    auto second = connect();
    auto waiting = connect();
    PublishNamespace announcement{};
    announcement.requestId = 2;
    announcement.trackNamespace = name_.trackNamespace;
    first->onPublishNamespace(announcement);
    moq::Subscribe request{0, name_};
    request.rendezvousTimeoutMs = 5000;
    request.newGroup = 4;
    nativeRequest(waiting, 8, {moq::Type::SUBSCRIBE, request});
    ASSERT_TRUE(first->requests_.findPending(1));
    first->onRequestError({1, RequestErrorCode::TRACK_NOT_EXIST, "not here"});
    EXPECT_TRUE(outgoingSignals(waiting).empty());
    second->onPublishNamespace(announcement);
    const auto pending = second->requests_.findPending(1);
    ASSERT_TRUE(pending);
    EXPECT_EQ(4u, std::get<RequestManager::SubscribeContext>(*pending).subscribe.newGroup);
    second->onSubscribeOk(1, moq::SubscribeOk{TrackAlias(7)});
    const auto replies = outgoingSignals(waiting);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(moq::Type::SUBSCRIBE_OK, replies.front().type);
    EXPECT_TRUE(relay_->pendingSubscriptions_.empty());
}

TEST_F(StandaloneRelayTest, UpdateChangesOnlyOneFilterAndCompletesAnObjectInProgress)
{
    using P = moq::ParameterType;
    using Kind = moq::LocationFilter::Kind;
    auto publisher = connect();
    auto subscriber = connect();
    auto other = connect();
    publish(publisher);
    moq::LocationFilter range{Kind::AbsoluteRange, {4, 2}, {4, 3}};
    moq::Subscribe request{0, name_};
    request.locationFilters = {range};
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
    subscribeTrack(other, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(2u, track->subscribers_.size());
    const auto& sub = track->subscribers_[0];
    EXPECT_FALSE(sub.matchesLocation({4, 1}));
    EXPECT_TRUE(sub.matchesLocation({4, 2}));
    EXPECT_TRUE(sub.matchesLocation({4, 3}));
    EXPECT_FALSE(sub.matchesLocation({4, 4}));
    track->publisher_.updateLargest({4, 1});
    SubgroupHeader group{};
    group.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    group.trackAlias = TrackAlias(3);
    group.groupId = 4;
    track->onSubgroupBegin(group, {});
    SubgroupObjectHeader object{};
    object.objectId = 2;
    object.payloadLength = 2;
    const uint8_t payload[] = {7, 8};
    track->onObjectBegin(group, object, copyObjectPayload(payload, 1), false, false);
    service_.writes.clear();
    auto update = [&](uint64_t id, moq::Parameters parameters) {
        uint8_t bytes[128];
        auto n = kCodec.encodeMessage(bytes, sizeof(bytes), {moq::Type::REQUEST_UPDATE, moq::Update{id, std::move(parameters)}});
        ASSERT_GT(n, 0u);
        receive(subscriber, 8, bytes, n, false, false);
    };
    update(2, {{P::FORWARD, uint64_t{0}},
               {P::SUBSCRIBER_PRIORITY, uint64_t{12}},
               {P::LOCATION_FILTER, moq::LocationFilter{Kind::RelativeStart, {0, 0}, {}}}});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    ASSERT_EQ(moq::Type::REQUEST_OK, replies.front().type);
    EXPECT_TRUE(std::get<moq::RequestOk>(replies.front().content).largest);
    EXPECT_FALSE(sub.forward);
    EXPECT_EQ(12, sub.priority);
    EXPECT_FALSE(sub.matchesLocation({4, 3}));
    EXPECT_TRUE(sub.matchesLocation({5, 0}));
    EXPECT_TRUE(track->subscribers_[1].matchesLocation({4, 3}));
    track->onObjectPayload(group, object, copyObjectPayload(payload + 1, 1), true, false);
    const auto& writes = connections_[1]->responseStream_.pendingSends_;
    ASSERT_FALSE(writes.empty());
    EXPECT_EQ(std::vector<uint8_t>({8}), *writes.back().payload);
    update(4, {{P::FORWARD, uint64_t{1}}, {P::LOCATION_FILTER, moq::LocationFilter{Kind::GroupEnd, {2, 3}, {5, 0}}}});
    EXPECT_TRUE(sub.forward);
    EXPECT_EQ(12, sub.priority);
    EXPECT_FALSE(sub.matchesLocation({2, 2}));
    EXPECT_TRUE(sub.matchesLocation({5, 100}));
    EXPECT_FALSE(sub.matchesLocation({6, 0}));
    update(6, {{P::LOCATION_FILTER, moq::LocationFilter{Kind::AbsoluteStart, {10, 1}, {}}}});
    EXPECT_FALSE(sub.matchesLocation({10, 0}));
    EXPECT_TRUE(sub.matchesLocation({10, 1}));
    update(8, {{P::LOCATION_FILTER, moq::LocationFilter{}}});
    EXPECT_TRUE(sub.matchesLocation({0, 0}));
    service_.writes.clear();
    update(10, {{P::SUBGROUP_FILTER, std::string(1, 'x')}});
    const auto failed = outgoingSignals(subscriber);
    ASSERT_EQ(2u, failed.size());
    EXPECT_EQ(moq::RequestErrorCode::INVALID_FILTER, std::get<moq::RequestError>(failed[0].content).code);
    EXPECT_EQ(static_cast<uint64_t>(PublishDoneStatusCode::UPDATE_FAILED), std::get<moq::PublishDone>(failed[1].content).status);
    EXPECT_TRUE(subscriber->subTracks().empty());
    EXPECT_EQ(1u, track->subscribers_.size());
}

TEST_F(StandaloneRelayTest, PublisherUpdatesSkipLocalSettingsAndKeepExplicitZeroes)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    moq::Publish pub;
    pub.requestId = 2;
    pub.fullTrackName = name_;
    pub.properties = {{moq::kDynamicGroups, uint64_t{1}}};
    pub.forward = false;
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
    service_.writes.clear();

    SubscribeUpdate update;
    update.subscriptionRequestId = pub.requestId;
    update.filter = moq::LocationFilter{moq::LocationFilter::Kind::NextObject};
    update.timeouts.object = 100;
    EXPECT_FALSE(publisher->sendRequestUpdate(update));
    EXPECT_TRUE(outgoingSignals(publisher).empty());

    update.forward = false;
    ASSERT_TRUE(publisher->sendRequestUpdate(update));
    update.forward.reset();
    update.subscriberPriority = 0;
    ASSERT_TRUE(publisher->sendRequestUpdate(update));
    ASSERT_EQ(1u, outgoingSignals(publisher).size());

    const moq::Message ack{moq::Type::REQUEST_OK, moq::RequestOk{}};
    publisher->onMoqMessage(8, ack);
    update.subscriberPriority.reset();
    update.newGroup = 0;
    ASSERT_TRUE(publisher->sendRequestUpdate(update));
    ASSERT_EQ(2u, outgoingSignals(publisher).size());
    publisher->onMoqMessage(8, ack);
    publisher->onMoqMessage(8, ack);

    const auto messages = outgoingSignals(publisher);
    ASSERT_EQ(3u, messages.size());
    size_t index = 0;
    for (auto expected : {P::FORWARD, P::SUBSCRIBER_PRIORITY, P::NEW_GROUP_REQUEST}) {
        const auto& message = messages[index++];
        ASSERT_EQ(moq::Type::REQUEST_UPDATE, message.type);
        EXPECT_EQ(8u, message.stream);
        const auto& parameters = std::get<moq::Update>(message.content).parameters;
        ASSERT_EQ(1u, parameters.size());
        EXPECT_EQ(expected, parameters.front().type);
        EXPECT_EQ(0u, std::get<uint64_t>(parameters.front().value));
    }
    EXPECT_TRUE(publisher->hasConnection());
}

TEST_F(StandaloneRelayTest, NewGroupRequiresDynamicGroupsAndCoalescesUntilGroupAdvances)
{
    using P = moq::ParameterType;
    for (bool dynamic : {false, true}) {
        auto publisher = connect();
        auto subscriber = connect();
        moq::Publish pub;
        pub.fullTrackName = name_;
        pub.largest = AbsoluteLocation{3, 7};
        if (dynamic)
            pub.properties = {{moq::kDynamicGroups, uint64_t{1}}};
        nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
        publisher->onMoqMessage(8, {moq::Type::REQUEST_OK, moq::RequestOk{}});
        service_.writes.clear();
        moq::Subscribe initial{0, name_};
        initial.newGroup = 4;
        nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, initial});
        const auto initialUpdates = outgoingSignals(publisher);
        ASSERT_EQ(1u, initialUpdates.size());
        const auto& params = std::get<moq::Update>(initialUpdates.front().content).parameters;
        ASSERT_EQ(dynamic ? 2u : 1u, params.size());
        EXPECT_EQ(P::FORWARD, params.front().type);
        if (dynamic) {
            EXPECT_EQ(P::NEW_GROUP_REQUEST, params.back().type);
            EXPECT_EQ(4u, std::get<uint64_t>(params.back().value));
        }
        else {
            relay_->onConnectionDestroy(subscriber->connId());
            relay_->onConnectionDestroy(publisher->connId());
            continue;
        }
        auto request = [&](uint64_t id, uint64_t group) {
            subscriber->onMoqMessage(8, {moq::Type::REQUEST_UPDATE, moq::Update{id, {{P::NEW_GROUP_REQUEST, group}}}});
        };
        request(2, 4);
        request(4, 5);
        ASSERT_EQ(1u, outgoingSignals(publisher).size());
        publisher->onMoqMessage(8, {moq::Type::REQUEST_OK, moq::RequestOk{}});
        auto updates = outgoingSignals(publisher);
        ASSERT_EQ(2u, updates.size());
        EXPECT_EQ(5u, std::get<uint64_t>(std::get<moq::Update>(updates.back().content).parameters.at(0).value));
        publisher->onMoqMessage(8, {moq::Type::REQUEST_OK, moq::RequestOk{}});
        request(6, 5);
        request(8, 0);
        EXPECT_EQ(2u, outgoingSignals(publisher).size());
        publisher->onMoqMessage(8, {moq::Type::PUBLISH_STATE_NOTIFY, moq::Parameters{{P::LARGEST_OBJECT, AbsoluteLocation{5, 0}}}});
        request(10, 5);
        EXPECT_EQ(2u, outgoingSignals(publisher).size());
        request(12, 0);
        EXPECT_EQ(3u, outgoingSignals(publisher).size());
        request(14, 6);
        publisher->onMoqMessage(8, {moq::Type::REQUEST_OK, moq::RequestOk{{}, AbsoluteLocation{6, 0}, {}}});
        EXPECT_EQ(3u, outgoingSignals(publisher).size());
    }
}

TEST_F(StandaloneRelayTest, NextObjectFreezesLargestWhenAcceptingSubscription)
{
    auto publisher = connect();
    auto subscriber = connect();
    moq::Publish pub;
    pub.requestId = 0;
    pub.fullTrackName = name_;
    pub.trackAlias = TrackAlias(3);
    pub.largest = AbsoluteLocation{4, 7};
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
    moq::LocationFilter next;
    next.kind = moq::LocationFilter::Kind::NextObject;
    moq::Subscribe request{0, name_};
    request.locationFilters = {next};
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    SubgroupHeader group{};
    group.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    group.trackAlias = pub.trackAlias;
    group.groupId = 4;
    track->onSubgroupBegin(group, {});
    const auto& writes = connections_[1]->responseStream_.pendingSends_;
    auto send = [&](uint64_t id) {
        SubgroupObjectHeader object{};
        object.objectId = id;
        object.payloadLength = 1;
        const uint8_t byte = 1;
        track->onObjectBegin(group, object, copyObjectPayload(&byte, 1), true, false);
    };
    ASSERT_TRUE(track->subscribers_.front().startAfter.has_value());
    EXPECT_EQ((AbsoluteLocation{4, 7}), *track->subscribers_.front().startAfter);
    send(7);
    EXPECT_TRUE(writes.empty());
    send(8);
    ASSERT_FALSE(writes.empty());
    auto count = writes.size();
    group.subgroupId = 1;
    send(6);
    EXPECT_EQ(count, writes.size());
    group.subgroupId = 0;
    send(9);
    EXPECT_GT(writes.size(), count);
}

TEST_F(StandaloneRelayTest, UpstreamForwardFollowsActiveSubscribers)
{
    using T = moq::Type;
    using P = moq::ParameterType;
    auto publisher = connect();
    auto first = connect();
    auto second = connect();
    moq::Publish pub;
    pub.fullTrackName = name_;
    nativeRequest(publisher, 8, {T::PUBLISH, pub});
    auto expectForward = [&](uint64_t value) {
        const auto signals = outgoingSignals(publisher);
        ASSERT_FALSE(signals.empty());
        ASSERT_EQ(T::REQUEST_UPDATE, signals.back().type);
        EXPECT_EQ(8u, signals.back().stream);
        const auto& params = std::get<moq::Update>(signals.back().content).parameters;
        ASSERT_EQ(1u, params.size());
        EXPECT_EQ(P::FORWARD, params.front().type);
        EXPECT_EQ(value, std::get<uint64_t>(params.front().value));
        service_.writes.clear();
        publisher->onMoqMessage(8, {T::REQUEST_OK, moq::RequestOk{}});
    };

    ASSERT_EQ(2u, outgoingSignals(publisher).size());
    EXPECT_EQ(T::REQUEST_OK, outgoingSignals(publisher).front().type);
    expectForward(0);
    subscribeTrack(first, subscription());
    expectForward(1);
    subscribeTrack(second, subscription());
    first->onUnsubscribe({4});
    EXPECT_TRUE(outgoingSignals(publisher).empty());
    updateRequest(second, 104, 6, {{P::FORWARD, uint64_t{0}}});
    expectForward(0);
    updateRequest(second, 104, 8, {{P::FORWARD, uint64_t{1}}});
    expectForward(1);
    relay_->onConnectionDestroy(second->connId());
    ASSERT_EQ(1u, outgoingSignals(publisher).size());
    expectForward(0);
    subscribeTrack(first, {6, name_});
    expectForward(1);
    first->onUnsubscribe({6});
    ASSERT_EQ(1u, outgoingSignals(publisher).size());
    expectForward(0);
}

TEST_F(StandaloneRelayTest, InitialForwardOffResumesAtTheNextObject)
{
    auto publisher = connect();
    auto paused = connect();
    auto active = connect();
    moq::Publish publication{};
    publication.requestId = 2;
    publication.fullTrackName = name_;
    publication.trackAlias = TrackAlias(3);
    publication.forward = false;
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, publication});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);

    auto subscribe = subscription();
    subscribe.forward = false;
    subscribeTrack(paused, subscribe);
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_TRUE(track->subscribers().front().downstreamAlias);
    EXPECT_FALSE(track->publisher_.forward);

    subscribeTrack(active, subscription());
    EXPECT_TRUE(track->publisher_.forward);

    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    subgroup.trackAlias = publication.trackAlias;
    subgroup.groupId = 4;
    track->onSubgroupBegin(subgroup, {});
    const auto& pausedWrites = connections_[1]->responseStream_.pendingSends_;
    const uint8_t payload[] = {1, 2};
    SubgroupObjectHeader object{};
    object.payloadLength = sizeof(payload);
    track->onObjectBegin(subgroup, object, copyObjectPayload(payload, 1), false, false);
    EXPECT_TRUE(pausedWrites.empty());

    SubscribeUpdate resume{};
    resume.requestId = subscribe.requestId + 2;
    resume.subscriptionRequestId = subscribe.requestId;
    resume.forward = true;
    paused->onSubscribeUpdate(resume);

    track->onObjectPayload(subgroup, object, copyObjectPayload(payload + 1, 1), true, false);
    EXPECT_TRUE(pausedWrites.empty());
    ASSERT_FALSE(connections_[2]->responseStream_.pendingSends_.empty());
    EXPECT_EQ(std::vector<uint8_t>({2}), (*connections_[2]->responseStream_.pendingSends_.back().payload));

    SubgroupObjectHeader missing{};
    missing.objectId = 1;
    missing.objectStatus = ObjectStatus::OBJECT_NOT_EXIST;
    track->onObjectStatus(subgroup, missing);
    ASSERT_EQ(2u, pausedWrites.size());

    object.objectId = 2;
    track->onObjectBegin(subgroup, object, copyObjectPayload(payload, sizeof(payload)), true, false);
    ASSERT_EQ(4u, pausedWrites.size());
    EXPECT_EQ(std::vector<uint8_t>({1, 2}), *pausedWrites.back().payload);
}

TEST_F(StandaloneRelayTest, MissingLocalPublisherFailsWithoutLeavingPendingInterests)
{
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    EXPECT_TRUE(subscriber->subTracks().empty());
    EXPECT_EQ(nullptr, relay_->namespaceTree_.findTrack(name_));
    moq::Fetch fetch;
    fetch.requestId = 6;
    fetch.fullTrackName = name_;
    fetch.locationFilters.push_back({moq::LocationFilter::Kind::AbsoluteRange, {1, 0}, {1, 9}});
    relay_->onFetch(subscriber.get(), fetch, {});
    EXPECT_EQ(nullptr, relay_->namespaceTree_.findTrack(name_));
    EXPECT_TRUE(subscriber->fetchContexts().empty());
}

TEST_F(StandaloneRelayTest, PublishedNamespaceRoutesSubscribeToUpstreamPublisher)
{
    auto publisher = connect();
    PublishNamespace publishNamespace;
    publishNamespace.requestId = 2;
    publishNamespace.trackNamespace = TrackNamespace({"tenant", "app"});
    publisher->onPublishNamespace(publishNamespace);

    ASSERT_EQ(publisher.get(), relay_->namespaceTree_.findNamespacePublisher(name_.trackNamespace));
    ASSERT_EQ(1u, publisher->pubNamespaces().size());

    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_EQ(nullptr, track->publisher_.session);
    EXPECT_FALSE(track->subscribers().front().downstreamAlias);

    const auto pending = publisher->requests_.findPending(1);
    ASSERT_TRUE(pending);
    const auto* upstream = std::get_if<RequestManager::SubscribeContext>(pending);
    ASSERT_NE(nullptr, upstream);
    EXPECT_EQ(name_, upstream->subscribe.fullTrackName);

    publisher->onSubscribeOk(1, moq::SubscribeOk{TrackAlias(7)});

    ASSERT_EQ(publisher.get(), track->publisher_.session);
    EXPECT_TRUE(track->subscribers().front().downstreamAlias);

    relay_->onConnectionDestroy(connections_[0]->getConnId());
    EXPECT_EQ(nullptr, relay_->namespaceTree_.findNamespacePublisher(name_.trackNamespace));
}

TEST_F(StandaloneRelayTest, SubscribeKeepsDownstreamOptionsOnTheirOwnHop)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    publisher->onPublishNamespace({2, name_.trackNamespace});
    service_.writes.clear();
    auto sub = subscription();
    sub.priority = 9;
    sub.groupOrder = GroupOrder::NewestFirst;
    sub.newGroup = 7;
    sub.forward = false;
    sub.includeProperties = false;
    sub.rendezvousTimeoutMs = 250;
    sub.timeouts = {15, 25};
    sub.locationFilters = {{moq::LocationFilter::Kind::NextObject}};
    sub.fillParameters = std::string{0};
    sub.parameters = {{P::AUTHORIZATION_TOKEN, std::string{3, 0, 'a'}}, {P::OBJECTID_FILTER, std::string{0, 3}}};
    subscribeTrack(subscriber, sub);

    const auto requests = outgoingSignals(publisher);
    ASSERT_EQ(1u, requests.size());
    const auto& upstream = std::get<moq::Subscribe>(requests.front().content);
    EXPECT_NE(sub.requestId, upstream.requestId);
    EXPECT_EQ(sub.fullTrackName, upstream.fullTrackName);
    EXPECT_EQ(sub.priority, upstream.priority);
    EXPECT_EQ(sub.groupOrder, upstream.groupOrder);
    EXPECT_EQ(sub.newGroup, upstream.newGroup);
    EXPECT_TRUE(upstream.forward);
    EXPECT_TRUE(upstream.includeProperties);
    EXPECT_EQ(0u, upstream.rendezvousTimeoutMs);
    EXPECT_FALSE(upstream.timeouts.object);
    EXPECT_FALSE(upstream.timeouts.subgroup);
    EXPECT_TRUE(upstream.locationFilters.empty());
    EXPECT_FALSE(upstream.fillParameters);
    EXPECT_TRUE(upstream.parameters.empty());

    moq::SubscribeOk ok{TrackAlias(71), AbsoluteLocation{5, 2}, {{14, uint64_t{30}}}};
    publisher->onMoqMessage(requests.front().stream, {moq::Type::SUBSCRIBE_OK, ok});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(100 + sub.requestId, replies.front().stream);
    const auto& reply = std::get<moq::SubscribeOk>(replies.front().content);
    EXPECT_EQ(ok.largest, reply.largest);
    EXPECT_TRUE(reply.properties.empty());
    const auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    EXPECT_EQ(upstream.requestId, track->publisher_.requestId);
    ASSERT_EQ(1u, track->subscribers_.size());
    const auto& downstream = track->subscribers_.front();
    EXPECT_EQ(sub.requestId, downstream.requestId);
    EXPECT_EQ(reply.trackAlias, downstream.downstreamAlias);
    EXPECT_FALSE(downstream.forward);
    EXPECT_TRUE(downstream.rangeFilters);
    EXPECT_EQ(sub.timeouts.object, downstream.timeouts.object);
}

TEST_F(StandaloneRelayTest, MultipleNamespacePublishersReceiveUpstreamSubscribe)
{
    auto firstPublisher = connect();
    auto secondPublisher = connect();
    PublishNamespace first;
    first.requestId = 2;
    first.trackNamespace = TrackNamespace({"tenant"});
    firstPublisher->onPublishNamespace(first);
    PublishNamespace second = first;
    second.requestId = 4;
    second.trackNamespace = TrackNamespace({"tenant", "app"});
    secondPublisher->onPublishNamespace(second);

    const auto publishers = relay_->namespaceTree_.findNamespacePublishers(name_.trackNamespace);
    ASSERT_EQ(2u, publishers.size());
    EXPECT_NE(publishers.end(), std::find(publishers.begin(), publishers.end(), firstPublisher.get()));
    EXPECT_NE(publishers.end(), std::find(publishers.begin(), publishers.end(), secondPublisher.get()));
    EXPECT_EQ(secondPublisher.get(), relay_->namespaceTree_.findNamespacePublisher(name_.trackNamespace));

    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    EXPECT_TRUE(firstPublisher->requests_.findPending(1));
    EXPECT_TRUE(secondPublisher->requests_.findPending(1));
    EXPECT_EQ(1u, subscriber->subTracks().size());
}

TEST_F(StandaloneRelayTest, LateNamespaceResponseCannotReplaceSelectedPublisher)
{
    auto first = connect();
    auto second = connect();
    const PublishNamespace announcement{2, name_.trackNamespace};
    first->onPublishNamespace(announcement);
    second->onPublishNamespace(announcement);
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    moq::SubscribeOk ok{TrackAlias(9)};
    first->onSubscribeOk(1, ok);
    second->onSubscribeOk(1, ok);
    ASSERT_EQ(first.get(), relay_->namespaceTree_.findTrackPublisher(name_));
    EXPECT_TRUE(second->pubTracks().empty());
}

TEST_F(StandaloneRelayTest, ExactNamespacePublishersExcludePrefixesAndCanSucceedAfterOneRejects)
{
    auto prefixPublisher = connect();
    auto firstPublisher = connect();
    auto secondPublisher = connect();
    PublishNamespace announcement;
    announcement.requestId = 2;
    announcement.trackNamespace = TrackNamespace({"tenant", "app"});
    prefixPublisher->onPublishNamespace(announcement);
    announcement.trackNamespace = name_.trackNamespace;
    firstPublisher->onPublishNamespace(announcement);
    secondPublisher->onPublishNamespace(announcement);

    auto subscriber = connect();
    const moq::Subscribe subscribe = subscription();
    service_.writes.clear();
    subscribeTrack(subscriber, subscribe);
    EXPECT_FALSE(prefixPublisher->requests_.findPending(1));
    ASSERT_TRUE(firstPublisher->requests_.findPending(1));
    ASSERT_TRUE(secondPublisher->requests_.findPending(1));

    firstPublisher->onRequestError({1, RequestErrorCode::TRACK_NOT_EXIST, ""});
    EXPECT_TRUE(outgoingSignals(subscriber).empty());

    secondPublisher->onSubscribeOk(1, moq::SubscribeOk{TrackAlias(7)});
    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(1u, signals.size());
    ASSERT_EQ(moq::Type::SUBSCRIBE_OK, signals.front().type);
    EXPECT_EQ(100 + subscribe.requestId, signals.front().stream);
}

TEST_F(StandaloneRelayTest, PendingSubscriptionFailsOnceAfterAllUpstreamsFail)
{
    auto disconnectedPublisher = connect();
    auto timedOutPublisher = connect();
    PublishNamespace announcement;
    announcement.requestId = 2;
    announcement.trackNamespace = name_.trackNamespace;
    disconnectedPublisher->onPublishNamespace(announcement);
    timedOutPublisher->onPublishNamespace(announcement);

    std::function<void()> expire;
    timedOutPublisher->requestScheduler_ = [&](auto delay, auto callback) {
        EXPECT_EQ(std::chrono::seconds(10), delay);
        expire = std::move(callback);
        return true;
    };
    auto subscriber = connect();
    const moq::Subscribe subscribe = subscription();
    service_.writes.clear();
    subscribeTrack(subscriber, subscribe);
    ASSERT_TRUE(expire);
    ASSERT_TRUE(disconnectedPublisher->requests_.findPending(1));

    relay_->onConnectionDestroy(disconnectedPublisher->connId());
    EXPECT_FALSE(disconnectedPublisher->requests_.findPending(1));
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
    expire();
    expire();

    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(1u, signals.size());
    ASSERT_EQ(moq::Type::REQUEST_ERROR, signals.front().type);
    EXPECT_EQ(100 + subscribe.requestId, signals.front().stream);
    EXPECT_EQ(moq::RequestErrorCode::TIMEOUT, std::get<moq::RequestError>(signals.front().content).code);
    EXPECT_TRUE(subscriber->subTracks().empty());
    EXPECT_EQ(nullptr, relay_->namespaceTree_.findTrack(name_));
}

TEST_F(StandaloneRelayTest, PublishNamespaceDoneWithdrawsOnlySendingPublisher)
{
    auto firstPublisher = connect();
    auto secondPublisher = connect();
    PublishNamespace first;
    first.requestId = 2;
    first.trackNamespace = TrackNamespace({"tenant", "app"});
    firstPublisher->onPublishNamespace(first);
    PublishNamespace second = first;
    second.requestId = 4;
    secondPublisher->onPublishNamespace(second);
    ASSERT_EQ(2u, relay_->namespaceTree_.findNamespacePublishers(name_.trackNamespace).size());

    PublishNamespaceDone done;
    done.trackNamespace = first.trackNamespace;
    firstPublisher->onPublishNamespaceDone(done);

    const auto publishers = relay_->namespaceTree_.findNamespacePublishers(name_.trackNamespace);
    ASSERT_EQ(1u, publishers.size());
    EXPECT_EQ(secondPublisher.get(), publishers.front());
    EXPECT_TRUE(firstPublisher->pubNamespaces().empty());
    EXPECT_EQ(1u, secondPublisher->pubNamespaces().size());
}

TEST_F(StandaloneRelayTest, FailedSubscribeStartAllowsRetryOnTheSameTrack)
{
    auto publisher = connect();
    publisher->requestScheduler_ = [](auto, auto) { return false; };
    EXPECT_FALSE(publisher->sendSubscribe(subscription()));
    EXPECT_FALSE(publisher->requests_.pendingSubscribe(name_));
    EXPECT_TRUE(publisher->requests_.streamsEmpty());
    EXPECT_TRUE(outgoingSignals(publisher).empty());

    publisher->requestScheduler_ = [](auto, auto) { return true; };
    const auto rejected = std::make_pair(publisher->connId(), service_.nextRequest);
    service_.rejectedBizWrite = rejected;
    EXPECT_FALSE(publisher->sendSubscribe(subscription()));
    ASSERT_FALSE(service_.rejectedBizWrite);
    EXPECT_TRUE(service_.bizResets.count(rejected));
    EXPECT_FALSE(publisher->requests_.pendingSubscribe(name_));
    EXPECT_TRUE(publisher->requests_.streamsEmpty());

    ASSERT_TRUE(publisher->sendSubscribe(subscription()));
    ASSERT_TRUE(publisher->sendSubscribe(subscription()));
    const auto signals = outgoingSignals(publisher);
    ASSERT_EQ(1u, signals.size());
    ASSERT_EQ(moq::Type::SUBSCRIBE, signals.front().type);
    const auto id = std::get<moq::Subscribe>(signals.front().content).requestId;
    EXPECT_EQ(id, publisher->requests_.pendingSubscribe(name_));
    EXPECT_EQ(signals.front().stream, publisher->requests_.streamId(id));
}

TEST_F(StandaloneRelayTest, FailedUpstreamSubscribeReturnsErrorAndRemovesDownstreamState)
{
    auto publisher = connect();
    PublishNamespace publishNamespace;
    publishNamespace.requestId = 2;
    publishNamespace.trackNamespace = TrackNamespace({"tenant", "app"});
    publisher->onPublishNamespace(publishNamespace);
    service_.rejectedBizWrite = std::make_pair(publisher->connId(), service_.nextRequest + 1);

    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());

    EXPECT_TRUE(subscriber->subTracks().empty());
    EXPECT_EQ(nullptr, relay_->namespaceTree_.findTrack(name_));
    EXPECT_FALSE(publisher->requests_.findPending(1));
}

TEST_F(StandaloneRelayTest, NamespaceSubscriberReceivesLaterLocalPublisher)
{
    auto subscriber = connect();
    SubscribeNamespace ns;
    ns.requestId = 4;
    ns.trackNamespacePrefix = name_.trackNamespace;
    ns.forward = false;
    subscriber->onSubscribeNamespace(ns);
    ASSERT_EQ(1u, subscriber->subNamespaces().size());
    auto publisher = connect();
    service_.writes.clear();
    publish(publisher);
    const auto offers = outgoingSignals(subscriber);
    ASSERT_EQ(1u, offers.size());
    const auto& offer = std::get<moq::Publish>(offers.front().content);
    EXPECT_FALSE(offer.forward);
    subscriber->onMoqMessage(offers.front().stream, {moq::Type::REQUEST_OK, moq::PublishOk{0, {}, {}}});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    const auto& sub = track->subscribers_.front();
    EXPECT_EQ(subscriber.get(), sub.session);
    EXPECT_TRUE(sub.viaNamespace);
    EXPECT_EQ(ns.requestId, subscriber->subTracks().at(offer.requestId).subscribeTracksId);
    EXPECT_EQ(offer.trackAlias, sub.downstreamAlias);
    EXPECT_FALSE(sub.forward);
    EXPECT_EQ(GroupOrder::OldestFirst, sub.groupOrder);
}

TEST_F(StandaloneRelayTest, PublishAcknowledgementRejectsTrackPropertiesAndLargest)
{
    auto publisher = connect();
    publish(publisher);
    for (auto ok : {moq::PublishOk{{}, {}, {{14, uint64_t{1}}}}, moq::PublishOk{{}, AbsoluteLocation{1, 2}, {}}}) {
        auto subscriber = connect();
        service_.writes.clear();
        subscriber->onSubscribeNamespace({4, name_.trackNamespace});
        const auto offers = outgoingSignals(subscriber);
        ASSERT_FALSE(offers.empty());
        ASSERT_EQ(moq::Type::PUBLISH, offers.back().type);
        subscriber->onMoqMessage(offers.back().stream, {moq::Type::REQUEST_OK, ok});
        EXPECT_EQ("invalid_publish_ok", subscriber->closeReasonCode());
        EXPECT_FALSE(subscriber->hasConnection());
    }
}

TEST_F(StandaloneRelayTest, DatagramUsesEachSubscribersAdvertisedAlias)
{
    auto publisher = connect();
    auto direct = connect();
    auto viaNamespace = connect();
    viaNamespace->nextTrackAlias_ = 17;
    SubscribeNamespace ns{};
    ns.requestId = 6;
    ns.trackNamespacePrefix = name_.trackNamespace;
    viaNamespace->onSubscribeNamespace(ns);
    service_.writes.clear();
    publish(publisher);
    const auto offers = outgoingSignals(viaNamespace);
    ASSERT_EQ(1u, offers.size());
    const auto& offer = std::get<moq::Publish>(offers.front().content);
    viaNamespace->onPublishOk(offer.requestId, {});
    subscribeTrack(direct, subscription());
    const auto replies = outgoingSignals(direct);
    ASSERT_EQ(1u, replies.size());
    const auto alias = std::get<moq::SubscribeOk>(replies.front().content).trackAlias;
    ASSERT_EQ(0u, alias.value);
    ASSERT_EQ(17u, offer.trackAlias.value);

    DatagramObjectHeader header{};
    header.trackAlias = TrackAlias(3);
    header.length = 1;
    const uint8_t payload = 42;
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    const auto queries = service_.connectionQueries;
    track->onDatagram(header, &payload, 1);
    EXPECT_EQ(queries, service_.connectionQueries);
    const auto checkAlias = [&](size_t index, TrackAlias expected) {
        const auto& bytes = connections_.at(index)->lastDatagram;
        ASSERT_FALSE(bytes.empty());
        DatagramObjectHeader actual;
        ASSERT_GT(kCodec.decodeDatagram(bytes.data(), bytes.size(), actual), 0u);
        EXPECT_EQ(expected, actual.trackAlias);
    };
    checkAlias(1, alias);
    checkAlias(2, offer.trackAlias);
}

TEST_F(StandaloneRelayTest, LateNamespacePublishOkPreservesExplicitSubscription)
{
    auto subscriber = connect();
    SubscribeNamespace ns{};
    ns.requestId = 6;
    ns.trackNamespacePrefix = name_.trackNamespace;
    subscriber->onSubscribeNamespace(ns);
    auto publisher = connect();
    publish(publisher);
    const auto* offer = subscriber->requests_.pendingPublish(name_, ns.requestId);
    ASSERT_NE(nullptr, offer);
    const auto pending = offer->publish.requestId;
    subscribeTrack(subscriber, subscription());
    const auto alias = subscriber->subTracks().at(subscription().requestId).downstreamAlias;
    ASSERT_TRUE(alias);
    ASSERT_NE(nullptr, subscriber->requests_.pendingPublish(name_, ns.requestId));
    ASSERT_EQ(*alias, subscriber->requests_.pendingPublish(name_, ns.requestId)->publish.trackAlias);
    service_.writes.clear();
    subscriber->onPublishOk(pending, {});
    EXPECT_EQ(subscriber->subTracks().at(subscription().requestId).downstreamAlias, alias);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_EQ(track->subscribers_.front().downstreamAlias, alias);
    EXPECT_EQ(subscriber->subTracks().count(pending), 0u);
    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(signals.size(), 1u);
    ASSERT_EQ(signals.front().type, moq::Type::PUBLISH_DONE);
    EXPECT_EQ(std::get<moq::PublishDone>(signals.front().content).streamCount, 0u);
}

TEST_F(StandaloneRelayTest, LocalPublisherVersionAdvancesEvenIfTheClockLags)
{
    auto publisher = connect();
    auto replacement = connect();
    const uint64_t previous = relay::currentTimeMillis() + 60000;
    publish(publisher, previous);
    publish(replacement);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    EXPECT_EQ(replacement.get(), track->publisher().session);
    EXPECT_GT(track->publisher().seqTimestamp, previous);
}

TEST_F(StandaloneRelayTest, PublisherReplacementSupersedesPendingNamespaceOffer)
{
    using T = moq::Type;
    auto publisher = connect();
    auto replacement = connect();
    auto subscriber = connect();
    nativeRequest(subscriber, 8, {T::SUBSCRIBE_TRACKS, moq::NamespaceRequest{0, name_.trackNamespace, {}}});
    service_.writes.clear();
    publish(publisher, 100);
    relay_->namespaceTree_.publishExistingTracks(name_.trackNamespace, subscriber.get(), 0);
    const auto first = outgoingSignals(subscriber);
    ASSERT_EQ(1u, first.size());
    ASSERT_EQ(T::PUBLISH, first.front().type);
    const auto& old = std::get<moq::Publish>(first.front().content);
    const auto stream = first.front().stream;

    service_.writes.clear();
    publish(replacement, 101);
    const auto second = outgoingSignals(subscriber);
    ASSERT_EQ(1u, second.size());
    ASSERT_EQ(T::PUBLISH, second.front().type);
    const auto& next = std::get<moq::Publish>(second.front().content);
    EXPECT_EQ(name_, next.fullTrackName);
    EXPECT_NE(old.requestId, next.requestId);
    EXPECT_NE(stream, second.front().stream);
    EXPECT_TRUE(service_.resetReasons.count({subscriber->connId(), stream}));
    EXPECT_FALSE(subscriber->requests_.streamId(old.requestId));

    service_.writes.clear();
    subscriber->onMoqMessage(stream, {T::REQUEST_ERROR, moq::RequestError{}});
    subscriber->onRequestTimeout(old.requestId);
    subscriber->onStreamClose(subscriber->connId(), stream, {});
    subscriber->onMoqMessage(stream, {T::REQUEST_OK, moq::PublishOk{}});
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
    ASSERT_TRUE(subscriber->requests_.pendingPublish(name_, 0));
    EXPECT_EQ(next.requestId, subscriber->requests_.pendingPublish(name_, 0)->publish.requestId);
    subscriber->onMoqMessage(second.front().stream, {T::REQUEST_OK, moq::PublishOk{}});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(replacement.get(), track->publisher().session);
    ASSERT_EQ(1u, track->subscribers().size());
    EXPECT_EQ(next.requestId, track->subscribers().front().requestId);
    EXPECT_EQ(next.trackAlias, track->subscribers().front().downstreamAlias);
    EXPECT_TRUE(subscriber->hasConnection());
}

TEST_F(StandaloneRelayTest, LatePublishOkDoesNotReplayTracksOutsideCurrentPrefix)
{
    using T = moq::Type;
    auto publisher = connect();
    auto replacement = connect();
    auto audio = connect();
    auto cancelled = connect();
    auto moved = connect();
    for (const auto& session : {cancelled, moved})
        nativeRequest(session, 8, {T::SUBSCRIBE_TRACKS, moq::NamespaceRequest{0, name_.trackNamespace, {}}});
    publish(publisher, 100);
    const auto cancelledStream = cancelled->requests_.streamId(1).value();
    const auto movedStream = moved->requests_.streamId(1).value();
    cancelled->endRequest(8);
    updateRequest(moved, 8, 2, {{moq::ParameterType::TRACK_NAMESPACE_PREFIX, TrackNamespace({"elsewhere"})}});
    ASSERT_TRUE(cancelled->subNamespaces().empty());
    ASSERT_EQ(TrackNamespace({"elsewhere"}), moved->subNamespaces().at(0).fullTrackName.trackNamespace);

    service_.writes.clear();
    publish(replacement, 101);
    name_.trackName = "audio";
    publish(audio, 102);
    cancelled->onMoqMessage(cancelledStream, {T::REQUEST_OK, moq::PublishOk{}});
    moved->onMoqMessage(movedStream, {T::REQUEST_OK, moq::PublishOk{}});
    for (const auto& session : {cancelled, moved}) {
        const auto replies = outgoingSignals(session);
        ASSERT_EQ(1u, replies.size());
        EXPECT_EQ(T::PUBLISH_DONE, replies.front().type);
        EXPECT_TRUE(session->subTracks().empty());
        EXPECT_EQ(0u, session->requests_.pendingCount());
        EXPECT_TRUE(session->hasConnection());
    }
}

TEST_F(StandaloneRelayTest, TrackIdentifiesSubscribersBySessionAndRequest)
{
    auto subscriber = connect();
    Track track;
    auto first = subscription();
    auto second = first;
    second.requestId += 2;
    ASSERT_TRUE(track.addSubscriber(subscriber.get(), first, {}));
    ASSERT_TRUE(track.addSubscriber(subscriber.get(), second, {}));
    ASSERT_TRUE(track.addSubscriber(subscriber.get(), first, {}));
    ASSERT_EQ(2u, track.subscribers().size());
    SubscribeUpdate pause{};
    pause.forward = false;
    ASSERT_TRUE(track.updateSubscriber(subscriber.get(), second.requestId, pause));
    EXPECT_TRUE(track.subscribers()[0].forward);
    EXPECT_FALSE(track.subscribers()[1].forward);
    ASSERT_TRUE(track.removeSubscriber(subscriber.get(), first.requestId));
    ASSERT_EQ(1u, track.subscribers().size());
    EXPECT_EQ(second.requestId, track.subscribers().front().requestId);
    EXPECT_FALSE(track.removeSubscriber(subscriber.get(), first.requestId));
}

TEST_F(StandaloneRelayTest, Draft22RejectsDuplicateDirectSubscriptionWithoutReplacingIt)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, moq::Subscribe{0, name_}});
    nativeRequest(subscriber, 12, {moq::Type::SUBSCRIBE, moq::Subscribe{2, name_}});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(2u, replies.size());
    ASSERT_EQ(moq::Type::SUBSCRIBE_OK, replies[0].type);
    ASSERT_EQ(moq::Type::REQUEST_ERROR, replies[1].type);
    EXPECT_EQ(moq::RequestErrorCode::NOT_SUPPORTED, std::get<moq::RequestError>(replies[1].content).code);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers().size());
    EXPECT_EQ(0u, track->subscribers().front().requestId);
    EXPECT_FALSE(track->subscribers().front().viaNamespace);
    EXPECT_FALSE(subscriber->subTracks().at(0).subscribeTracksId);
}

TEST_F(StandaloneRelayTest, LateRemovalCannotDetachAnotherRequestOnTheSameSession)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    subscribeTrack(subscriber, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    service_.writes.clear();
    relay_->onUnsubscribe(subscriber.get(), name_, 0);
    relay_->onPublishDone(publisher.get(), name_, {0, PublishDoneStatusCode::TRACK_ENDED});
    EXPECT_EQ(publisher.get(), track->publisher().session);
    ASSERT_EQ(1u, track->subscribers().size());
    EXPECT_EQ(subscription().requestId, track->subscribers().front().requestId);
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
}

TEST_F(StandaloneRelayTest, PublisherReplacementEndsBothSubscriptionKindsAndAllowsResubscribe)
{
    auto publisher = connect();
    auto replacement = connect();
    auto directSubscriber = connect();
    auto namespaceSubscriber = connect();
    SubscribeNamespace ns;
    ns.requestId = 4;
    ns.trackNamespacePrefix = name_.trackNamespace;
    namespaceSubscriber->onSubscribeNamespace(ns);
    publish(publisher, 100);
    subscribeTrack(directSubscriber, subscription());
    const auto* offer = namespaceSubscriber->requests_.pendingPublish(name_, ns.requestId);
    ASSERT_NE(nullptr, offer);
    const auto oldId = offer->publish.requestId;
    namespaceSubscriber->onPublishOk(oldId, {});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(2u, track->subscribers_.size());

    service_.writes.clear();
    publish(replacement, 100);
    EXPECT_EQ(publisher.get(), track->publisher_.session);
    EXPECT_EQ(2u, track->subscribers_.size());
    EXPECT_TRUE(outgoingSignals(directSubscriber).empty());
    EXPECT_TRUE(outgoingSignals(namespaceSubscriber).empty());

    service_.writes.clear();
    publish(replacement, 101);
    ASSERT_EQ(replacement.get(), track->publisher_.session);
    const auto directSignals = outgoingSignals(directSubscriber);
    ASSERT_EQ(1u, directSignals.size());
    ASSERT_EQ(moq::Type::PUBLISH_DONE, directSignals[0].type);
    const auto& directDone = std::get<moq::PublishDone>(directSignals[0].content);
    EXPECT_EQ(static_cast<uint64_t>(PublishDoneStatusCode::TRACK_ENDED), directDone.status);
    EXPECT_EQ(104u, directSignals[0].stream);

    const auto namespaceSignals = outgoingSignals(namespaceSubscriber);
    ASSERT_EQ(2u, namespaceSignals.size());
    ASSERT_EQ(moq::Type::PUBLISH_DONE, namespaceSignals[0].type);
    const auto& namespaceDone = std::get<moq::PublishDone>(namespaceSignals[0].content);
    EXPECT_EQ(static_cast<uint64_t>(PublishDoneStatusCode::TRACK_ENDED), namespaceDone.status);
    EXPECT_NE(namespaceSignals[0].stream, namespaceSignals[1].stream);
    ASSERT_EQ(moq::Type::PUBLISH, namespaceSignals[1].type);
    const auto& newPublish = std::get<moq::Publish>(namespaceSignals[1].content);
    EXPECT_EQ(name_, newPublish.fullTrackName);
    EXPECT_NE(oldId, newPublish.requestId);

    EXPECT_TRUE(publisher->pubTracks().empty());
    EXPECT_EQ(1u, replacement->pubTracks().size());
    EXPECT_TRUE(track->subscribers_.empty());
    EXPECT_TRUE(directSubscriber->subTracks().empty());
    EXPECT_TRUE(namespaceSubscriber->subTracks().empty());
    EXPECT_EQ(1u, namespaceSubscriber->subNamespaces().size());

    service_.writes.clear();
    relay_->onConnectionDestroy(publisher->connId());
    EXPECT_EQ(replacement.get(), track->publisher_.session);
    EXPECT_TRUE(outgoingSignals(directSubscriber).empty());
    EXPECT_TRUE(outgoingSignals(namespaceSubscriber).empty());

    auto again = subscription();
    again.requestId = 6;
    subscribeTrack(directSubscriber, again);
    namespaceSubscriber->onPublishOk(newPublish.requestId, {});
    EXPECT_EQ(2u, track->subscribers_.size());
    EXPECT_EQ(1u, directSubscriber->subTracks().count(again.requestId));
    EXPECT_EQ(1u, namespaceSubscriber->subTracks().count(newPublish.requestId));
    EXPECT_TRUE(directSubscriber->hasConnection());
    EXPECT_TRUE(namespaceSubscriber->hasConnection());
}

TEST_F(StandaloneRelayTest, FetchKeepsLocalFiltersAndResolvesRelativeStartOnce)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    track->publisher_.updateLargest({9, 1});
    service_.writes.clear();
    subscriber->requestScheduler_ = [](auto, auto) { return true; };
    moq::Fetch request{6, name_};
    request.priority = 0;
    request.groupOrder = GroupOrder::NewestFirst;
    request.fillTimeout = 2500;
    request.includeProperties = false;
    request.locationFilters = {{moq::LocationFilter::Kind::RelativeStart, {1, 0}, {}}};
    request.parameters = {{P::AUTHORIZATION_TOKEN, std::string{3, 0, 'a'}}, {P::OBJECTID_FILTER, std::string{0, 3}}};
    nativeRequest(subscriber, 8, {moq::Type::FETCH, request});
    const auto requests = outgoingSignals(publisher);
    ASSERT_EQ(1u, requests.size());
    const auto& upstream = std::get<moq::Fetch>(requests.front().content);
    EXPECT_EQ(request.priority, upstream.priority);
    EXPECT_EQ(request.groupOrder, upstream.groupOrder);
    EXPECT_EQ(request.fillTimeout, upstream.fillTimeout);
    ASSERT_EQ(1u, upstream.locationFilters.size());
    EXPECT_EQ(moq::LocationFilter::Kind::RelativeStart, upstream.locationFilters.front().kind);
    EXPECT_TRUE(upstream.parameters.empty());
    EXPECT_TRUE(upstream.includeProperties);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_TRUE(track->fetchers_.front().filters);
    EXPECT_EQ((AbsoluteLocation{9, 0}), track->fetchers_.front().startLocation);

    track->publisher_.updateLargest({11, 1});
    publisher->onMoqMessage(requests.front().stream, {moq::Type::FETCH_OK, moq::FetchOk{1, {9, 2}, {{14, uint64_t{30}}}}});
    ASSERT_TRUE(publisher->hasConnection());
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(8u, replies.front().stream);
    const auto& ok = std::get<moq::FetchOk>(replies.front().content);
    EXPECT_EQ(1u, ok.endOfTrack);
    EXPECT_EQ((AbsoluteLocation{9, 2}), ok.endLocation);
    EXPECT_TRUE(ok.properties.empty());
}

TEST_F(StandaloneRelayTest, FetchRejectsEndBeforeRequestedStart)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    service_.writes.clear();
    ASSERT_TRUE(startFetch(subscriber));
    const auto requests = outgoingSignals(publisher);
    ASSERT_EQ(1u, requests.size());
    publisher->onMoqMessage(requests.front().stream, {moq::Type::FETCH_OK, moq::FetchOk{0, {0, 9}, {}}});
    EXPECT_EQ("invalid_fetch_end", publisher->closeReasonCode());
    EXPECT_FALSE(publisher->hasConnection());
}

TEST_F(StandaloneRelayTest, FetchRoutesToNamespaceWithoutCreatingLivePublication)
{
    auto prefix = connect();
    auto exact = connect();
    auto subscriber = connect();
    prefix->onPublishNamespace({2, TrackNamespace({"tenant", "app"})});
    exact->onPublishNamespace({2, name_.trackNamespace});
    service_.writes.clear();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    EXPECT_FALSE(track->publisher_.session);
    EXPECT_TRUE(outgoingSignals(prefix).empty());
    const auto requests = outgoingSignals(exact);
    ASSERT_EQ(1u, requests.size());
    ASSERT_EQ(moq::Type::FETCH, requests[0].type);
    const auto& fetch = std::get<moq::Fetch>(requests[0].content);
    EXPECT_EQ(name_, fetch.fullTrackName);
    EXPECT_EQ(1u, fetch.requestId);
    exact->onMoqMessage(requests[0].stream, {moq::Type::FETCH_OK, moq::FetchOk{0, {1, 9}, {}}});
    auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(moq::Type::FETCH_OK, replies[0].type);
    EXPECT_EQ(106u, replies[0].stream);
    exact->onFetchStreamBegin({10, false}, 1);
    exact->onFetchStreamEnd({10, false}, 1);
    subscriber->onFetchSendResult(6, true);
    EXPECT_TRUE(exact->fetchContexts().empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
    EXPECT_EQ(exact.get(), relay_->namespaceTree_.findNamespacePublisher(name_.trackNamespace));
}

TEST_F(StandaloneRelayTest, FetchUsesLongestPrefixWhenOnePublisherAnnouncesMultiplePrefixes)
{
    auto publisher = connect();
    auto other = connect();
    auto subscriber = connect();
    publisher->onPublishNamespace({2, TrackNamespace({"tenant"})});
    other->onPublishNamespace({2, TrackNamespace({"tenant", "app"})});
    publisher->onPublishNamespace({4, TrackNamespace({"tenant", "app", "room"})});
    service_.writes.clear();

    ASSERT_TRUE(startFetch(subscriber));
    EXPECT_TRUE(outgoingSignals(other).empty());
    const auto requests = outgoingSignals(publisher);
    ASSERT_EQ(1u, requests.size());
    ASSERT_EQ(moq::Type::FETCH, requests.front().type);
    EXPECT_EQ(name_, std::get<moq::Fetch>(requests.front().content).fullTrackName);
}

TEST_F(StandaloneRelayTest, NamespaceFetchTimeoutPrunesOnlyTheTemporaryTrack)
{
    auto publisher = connect();
    auto subscriber = connect();
    publisher->onPublishNamespace({2, name_.trackNamespace});
    std::function<void()> expire;
    subscriber->requestScheduler_ = [&](auto, auto task) {
        expire = std::move(task);
        return true;
    };
    moq::Fetch fetch{0, name_};
    fetch.fillTimeout = 20;
    nativeRequest(subscriber, 8, {moq::Type::FETCH, fetch});
    ASSERT_TRUE(expire);
    ASSERT_TRUE(relay_->namespaceTree_.findTrack(name_));
    expire();
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
    EXPECT_TRUE(publisher->fetchContexts().empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_EQ(publisher.get(), relay_->namespaceTree_.findNamespacePublisher(name_.trackNamespace));
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    ASSERT_EQ(moq::Type::REQUEST_ERROR, replies.front().type);
    EXPECT_EQ(moq::RequestErrorCode::TIMEOUT, std::get<moq::RequestError>(replies.front().content).code);
}

TEST_F(StandaloneRelayTest, NamespaceFetchKeepsIdenticalUpstreamIdsSeparate)
{
    auto prefix = connect();
    auto exact = connect();
    auto first = connect();
    auto second = connect();
    prefix->onPublishNamespace({2, TrackNamespace({"tenant"})});
    auto track = startFetch(first);
    ASSERT_TRUE(track);
    exact->onPublishNamespace({2, name_.trackNamespace});
    ASSERT_EQ(track, startFetch(second));
    ASSERT_EQ(2u, track->fetchers_.size());
    ASSERT_EQ(prefix.get(), track->fetchers_[0].publisherSession);
    ASSERT_EQ(exact.get(), track->fetchers_[1].publisherSession);
    ASSERT_EQ(1u, track->fetchers_[0].publisherRequestId);
    ASSERT_EQ(1u, track->fetchers_[1].publisherRequestId);
    exact->onFetchStreamBegin({10, false}, 1);
    EXPECT_FALSE(track->fetchers_[0].fetcherStreamStarted);
    EXPECT_TRUE(track->fetchers_[1].fetcherStreamStarted);
    prefix->onFetchStreamBegin({10, false}, 1);
    exact->onFetchStreamEnd({10, false}, 1);
    ASSERT_EQ(2u, track->fetchers_.size());
    EXPECT_FALSE(track->fetchers_[0].publisherStreamEnded);
    EXPECT_TRUE(track->fetchers_[1].publisherStreamEnded);
    first->onFetchCancel({6});
    EXPECT_TRUE(prefix->fetchContexts().empty());
    EXPECT_EQ(1u, exact->fetchContexts().size());
    second->onFetchCancel({6});
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
}

TEST_F(StandaloneRelayTest, FetchPriorityUpdateUsesBoundStreamAndCoalescesUntilAck)
{
    using P = moq::ParameterType;
    using T = moq::Type;
    auto publisher = connect();
    auto subscriber = connect();
    auto other = connect();
    publisher->onPublishNamespace({2, name_.trackNamespace});
    publish(other);
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    ASSERT_EQ(other.get(), track->fetchers_[0].publisherSession);
    const auto stream = other->requests_.streamId(1).value();
    const moq::Message ok{T::FETCH_OK, moq::FetchOk{0, {1, 9}, {}}};
    MoqRequestStream parser(kCodec, moq::Type::FETCH);
    ASSERT_EQ(processRequestMessage(parser, ok), MoqRequestStream::Result::Ok);
    other->onMoqMessage(stream, ok);
    service_.writes.clear();
    updateRequest(subscriber, 106, 8, {{P::SUBSCRIBER_PRIORITY, uint64_t{0}}});
    updateRequest(subscriber, 106, 10, {{P::SUBSCRIBER_PRIORITY, uint64_t{20}}});
    updateRequest(subscriber, 106, 12, {{P::SUBSCRIBER_PRIORITY, uint64_t{42}}});
    auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(3u, replies.size());
    for (const auto& reply : replies) {
        EXPECT_EQ(T::REQUEST_OK, reply.type);
        EXPECT_EQ(106u, reply.stream);
    }
    EXPECT_EQ(42u, track->fetchers_[0].fetch.priority);
    auto updates = outgoingSignals(other);
    ASSERT_EQ(1u, updates.size());
    const moq::Message ack{T::REQUEST_OK, moq::RequestOk{}};
    ASSERT_EQ(processRequestMessage(parser, ack), MoqRequestStream::Result::Ok);
    other->onMoqMessage(stream, ack);
    updates = outgoingSignals(other);
    ASSERT_EQ(2u, updates.size());
    for (size_t i = 0; i < updates.size(); ++i) {
        EXPECT_EQ(stream, updates[i].stream);
        ASSERT_EQ(T::REQUEST_UPDATE, updates[i].type);
        const auto& update = std::get<moq::Update>(updates[i].content);
        EXPECT_EQ(3 + i * 2, update.requestId);
        ASSERT_EQ(1u, update.parameters.size());
        EXPECT_EQ(P::SUBSCRIBER_PRIORITY, update.parameters[0].type);
        EXPECT_EQ(i == 0 ? 0u : 42u, std::get<uint64_t>(update.parameters[0].value));
    }
    other->onMoqMessage(stream, ack);
    EXPECT_EQ(stream, other->requests_.streamId(1));
    ASSERT_TRUE(other->requests_.matchFollowup(stream, T::REQUEST_OK));
    EXPECT_EQ(RequestManager::Followup::UnexpectedResponse, other->requests_.matchFollowup(stream, T::REQUEST_OK)->kind);
    EXPECT_TRUE(other->hasConnection());
    EXPECT_TRUE(outgoingSignals(publisher).empty());
}

TEST_F(StandaloneRelayTest, FetchPriorityBeforeFetchOkPreservesInitialError)
{
    auto publisher = connect();
    auto subscriber = connect();
    publisher->onPublishNamespace({2, name_.trackNamespace});
    ASSERT_TRUE(startFetch(subscriber));
    const auto stream = publisher->requests_.streamId(1).value();
    updateRequest(subscriber, 106, 8, {{moq::ParameterType::SUBSCRIBER_PRIORITY, uint64_t{17}}});
    ASSERT_FALSE(outgoingSignals(publisher).empty());
    ASSERT_EQ(moq::Type::REQUEST_UPDATE, outgoingSignals(publisher).back().type);
    service_.writes.clear();
    publisher->onMoqMessage(stream, {moq::Type::REQUEST_ERROR, moq::RequestError{moq::RequestErrorCode::INVALID_RANGE, 0, {}, std::nullopt}});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    ASSERT_EQ(moq::Type::REQUEST_ERROR, replies[0].type);
    EXPECT_EQ(moq::RequestErrorCode::INVALID_RANGE, std::get<moq::RequestError>(replies[0].content).code);
    EXPECT_FALSE(publisher->requests_.streamId(1));
    EXPECT_FALSE(publisher->requests_.requestId(stream));
    EXPECT_FALSE(relay_->namespaceTree_.findTrack(name_));
}

TEST_F(StandaloneRelayTest, NamespacePrefixUpdateReplaysNewSuffixAndStopsOldNotifications)
{
    using T = moq::Type;
    auto publisher = connect();
    auto subscriber = connect();
    const TrackNamespace previous({"old"});
    const TrackNamespace prefix({"tenant", "app"});
    publisher->onPublishNamespace({2, name_.trackNamespace});
    nativeRequest(subscriber, 8, {T::SUBSCRIBE_NAMESPACE, moq::NamespaceRequest{0, previous, {}}});
    service_.writes.clear();
    updateRequest(subscriber, 8, 2, {{moq::ParameterType::TRACK_NAMESPACE_PREFIX, prefix}});
    publisher->onPublishNamespace({4, previous});
    publisher->onPublishNamespace({6, TrackNamespace({"tenant", "app", "live"})});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(3u, replies.size());
    EXPECT_EQ(T::REQUEST_OK, replies[0].type);
    ASSERT_EQ(T::NAMESPACE, replies[1].type);
    ASSERT_EQ(T::NAMESPACE, replies[2].type);
    EXPECT_EQ(TrackNamespace({"room", "publisher"}), std::get<TrackNamespace>(replies[1].content));
    EXPECT_EQ(TrackNamespace({"live"}), std::get<TrackNamespace>(replies[2].content));
    for (const auto& reply : replies)
        EXPECT_EQ(8u, reply.stream);
    EXPECT_EQ(prefix, subscriber->subNamespaces().at(0).fullTrackName.trackNamespace);
    subscriber->endRequest(8);
    EXPECT_TRUE(subscriber->subNamespaces().empty());
}

TEST_F(StandaloneRelayTest, SubscribeTracksMovesPrefixAndAppliesForwardToNewOffers)
{
    using T = moq::Type;
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    const TrackNamespace prefix({"tenant"});
    nativeRequest(subscriber, 8, {T::SUBSCRIBE_TRACKS, moq::NamespaceRequest{0, TrackNamespace({"old"}), {}}});
    nativeRequest(subscriber, 12, {T::SUBSCRIBE_NAMESPACE, moq::NamespaceRequest{2, prefix, {}}});
    service_.writes.clear();
    updateRequest(subscriber, 8, 4, {{P::FORWARD, uint64_t{0}}, {P::TRACK_NAMESPACE_PREFIX, prefix}});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(2u, replies.size());
    EXPECT_EQ(T::REQUEST_OK, replies[0].type);
    ASSERT_EQ(T::PUBLISH, replies[1].type);
    const auto& offer = std::get<moq::Publish>(replies[1].content);
    EXPECT_EQ(name_, offer.fullTrackName);
    EXPECT_FALSE(offer.forward);
}

TEST_F(StandaloneRelayTest, DiscoveryRejectsExplicitFalseForwardOnUpdate)
{
    auto subscriber = connect();
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE_NAMESPACE, moq::NamespaceRequest{0, name_.trackNamespace, {}}});
    service_.writes.clear();
    updateRequest(subscriber, 8, 2, {{moq::ParameterType::FORWARD, uint64_t{0}}});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    ASSERT_EQ(moq::Type::REQUEST_ERROR, replies.front().type);
    EXPECT_EQ(moq::RequestErrorCode::NOT_SUPPORTED, std::get<moq::RequestError>(replies.front().content).code);
    EXPECT_TRUE(subscriber->subNamespaces().empty());
    EXPECT_TRUE(subscriber->hasConnection());
}

TEST_F(StandaloneRelayTest, OverlappingPrefixUpdateClosesOnlyTheUpdatedRequest)
{
    using T = moq::Type;
    for (auto type : {T::SUBSCRIBE_NAMESPACE, T::SUBSCRIBE_TRACKS}) {
        auto subscriber = connect();
        nativeRequest(subscriber, 8, {type, moq::NamespaceRequest{0, TrackNamespace({"old"}), {}}});
        nativeRequest(subscriber, 12, {type, moq::NamespaceRequest{2, TrackNamespace({"tenant"}), {}}});
        service_.writes.clear();
        updateRequest(subscriber, 8, 4, {{moq::ParameterType::TRACK_NAMESPACE_PREFIX, name_.trackNamespace}});
        const auto replies = outgoingSignals(subscriber);
        ASSERT_EQ(1u, replies.size());
        ASSERT_EQ(T::REQUEST_ERROR, replies[0].type);
        EXPECT_EQ(moq::RequestErrorCode::PREFIX_OVERLAP, std::get<moq::RequestError>(replies[0].content).code);
        EXPECT_FALSE(subscriber->subNamespaces().count(0));
        EXPECT_TRUE(subscriber->subNamespaces().count(2));
        EXPECT_TRUE(subscriber->hasConnection());
    }
}

TEST_F(StandaloneRelayTest, FetchUsesLocalPublisherAndDisconnectClearsIt)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    moq::Fetch fetch;
    fetch.requestId = 6;
    fetch.fullTrackName = name_;
    fetch.locationFilters.push_back({moq::LocationFilter::Kind::AbsoluteRange, {1, 0}, {1, 9}});
    relay_->onFetch(subscriber.get(), fetch, {});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_EQ(publisher.get(), track->fetchers_[0].publisherSession);
    EXPECT_EQ(subscriber.get(), track->fetchers_[0].fetcherSession);
    relay_->onConnectionDestroy(connections_[0]->getConnId());
    EXPECT_TRUE(track->fetchers_.empty());
}

TEST_F(StandaloneRelayTest, LocalRequestChecksFirstResponseBeforeDeliveringIt)
{
    using T = moq::Type;
    using Result = MoqRequestStream::Result;
    const moq::Message ok{T::REQUEST_OK, moq::RequestOk{}};
    const moq::Message fetchOk{T::FETCH_OK, moq::FetchOk{0, {1, 9}, {}}};
    MoqRequestStream fetch(kCodec, T::FETCH);
    EXPECT_FALSE(fetch.canStartBiz());
    EXPECT_EQ(processRequestMessage(fetch, {T::GOAWAY, moq::GoAway{}}), Result::Ok);
    EXPECT_EQ(processRequestMessage(fetch, ok), Result::InvalidMessage);
    EXPECT_EQ(processRequestMessage(fetch, fetchOk), Result::Ok);
    EXPECT_EQ(processRequestMessage(fetch, fetchOk), Result::InvalidMessage);
    EXPECT_EQ(processRequestMessage(fetch, ok), Result::Ok);
    MoqRequestStream publish(kCodec, T::PUBLISH);
    EXPECT_EQ(processRequestMessage(publish, fetchOk), Result::InvalidMessage);
    EXPECT_EQ(processRequestMessage(publish, ok), Result::Ok);
    EXPECT_EQ(processRequestMessage(publish, ok), Result::InvalidMessage);
    MoqRequestStream subscribe(kCodec, T::SUBSCRIBE);
    EXPECT_EQ(processRequestMessage(subscribe, ok), Result::InvalidMessage);
    EXPECT_EQ(processRequestMessage(subscribe, {T::REQUEST_ERROR, moq::RequestError{}}), Result::Ok);
    EXPECT_EQ(processRequestMessage(subscribe, {T::SUBSCRIBE_OK, moq::SubscribeOk{}}), Result::InvalidMessage);
}

TEST(MoqRequestStreamTest, DistinguishesTruncatedFrameFromMissingResponseAtFin)
{
    using Result = MoqRequestStream::Result;
    uint8_t bytes[64];
    const auto n = kCodec.encodeMessage(bytes, sizeof(bytes), {moq::Type::GOAWAY, moq::GoAway{"", 50}});
    ASSERT_GT(n, 1u);
    size_t delivered = 0;
    const auto deliver = [&](moq::Message&& message, size_t wireSize) {
        EXPECT_EQ(message.type, moq::Type::GOAWAY);
        EXPECT_EQ(wireSize, n);
        ++delivered;
        return true;
    };

    MoqRequestStream truncated(kCodec, moq::Type::PUBLISH);
    EXPECT_EQ(truncated.process(bytes, n - 1, true, deliver), Result::InvalidFrame);
    EXPECT_EQ(delivered, 0u);

    MoqRequestStream stream(kCodec, moq::Type::PUBLISH);
    EXPECT_EQ(stream.process(bytes, 1, false, deliver), Result::Ok);
    EXPECT_EQ(delivered, 0u);
    EXPECT_EQ(stream.process(bytes + 1, n - 1, true, deliver), Result::ResetStream);
    EXPECT_EQ(delivered, 1u);
}

TEST_F(StandaloneRelayTest, RequestGoAwayAcceptsOnlyOneClientHintPerStream)
{
    const moq::Message hint{moq::Type::GOAWAY, moq::GoAway{"", 50}};
    MoqRequestStream local(kCodec, moq::Type::PUBLISH);
    using Result = MoqRequestStream::Result;
    EXPECT_EQ(processRequestMessage(local, hint), Result::Ok);
    EXPECT_EQ(processRequestMessage(local, hint), Result::InvalidGoAway);
    MoqRequestStream remote(kCodec);
    EXPECT_EQ(processRequestMessage(remote, hint), Result::InvalidGoAway);
    ASSERT_EQ(processRequestMessage(remote, {moq::Type::SUBSCRIBE, moq::Subscribe{0, name_}}), Result::Ok);
    EXPECT_EQ(processRequestMessage(remote, {moq::Type::GOAWAY, moq::GoAway{"moqt://other.example", 0}}), Result::InvalidGoAway);
    EXPECT_EQ(processRequestMessage(remote, hint), Result::Ok);
    EXPECT_EQ(processRequestMessage(remote, hint), Result::InvalidGoAway);
}

TEST_F(StandaloneRelayTest, RequestGoAwayResetsOnlyItsLiveStream)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    subscribeTrack(subscriber, subscription());
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE_NAMESPACE, moq::NamespaceRequest{6, name_.trackNamespace, {}}});
    std::function<void()> expire;
    subscriber->requestScheduler_ = [&](auto delay, auto callback) {
        EXPECT_EQ(std::chrono::milliseconds(50), delay);
        expire = std::move(callback);
        return true;
    };
    service_.writes.clear();
    EXPECT_FALSE(subscriber->sendRequestGoAway(99, {}));
    EXPECT_FALSE(subscriber->sendRequestGoAway(4, GoAway{std::string(8193, 'x'), 50}));
    EXPECT_TRUE(subscriber->sendRequestGoAway(4, GoAway{"moqt://other.example", 50}));
    EXPECT_FALSE(subscriber->sendRequestGoAway(4, {}));
    ASSERT_TRUE(expire);
    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(1u, signals.size());
    EXPECT_EQ(104u, signals[0].stream);
    EXPECT_EQ("moqt://other.example", std::get<moq::GoAway>(signals[0].content).uri);
    expire();
    expire();
    EXPECT_EQ(4u, service_.resetReasons.at({subscriber->connId(), 104}));
    EXPECT_TRUE(subscriber->hasConnection());
    EXPECT_TRUE(subscriber->subTracks().empty());
    EXPECT_TRUE(subscriber->requests_.streamId(6));
    service_.writes.clear();
    nativeRequest(subscriber, 12, {moq::Type::TRACK_STATUS, moq::TrackRequest{8, name_, {}}});
    ASSERT_EQ(1u, outgoingSignals(subscriber).size());
    EXPECT_EQ(moq::Type::REQUEST_OK, outgoingSignals(subscriber).front().type);
}

TEST_F(StandaloneRelayTest, RequestGoAwayTimerIgnoresReleasedStreamAndZeroTimeout)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    subscribeTrack(subscriber, subscription());
    std::function<void()> expire;
    subscriber->requestScheduler_ = [&](auto, auto callback) {
        expire = std::move(callback);
        return true;
    };
    ASSERT_TRUE(subscriber->sendRequestGoAway(4, GoAway{"", 100}));
    ASSERT_TRUE(expire);
    subscriber->endRequest(104);
    expire();
    EXPECT_FALSE(service_.resetReasons.count({subscriber->connId(), 104}));
    expire = {};
    auto next = subscription();
    next.requestId = 6;
    subscribeTrack(subscriber, next);
    ASSERT_TRUE(subscriber->sendRequestGoAway(6, {}));
    EXPECT_FALSE(expire);
    EXPECT_TRUE(subscriber->subTracks().count(6));
}

TEST_F(StandaloneRelayTest, PublisherGoAwayOnlyDrainsSubscribersOfThatTrack)
{
    auto publisher = connect();
    auto subscriber = connect();
    moq::Publish pub;
    pub.fullTrackName = name_;
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
    subscribeTrack(subscriber, subscription());
    service_.writes.clear();
    uint8_t bytes[32];
    auto n = kCodec.encodeMessage(bytes, sizeof(bytes), {moq::Type::GOAWAY, moq::GoAway{"", 0}});
    ASSERT_GT(n, 0u);
    receive(publisher, 8, bytes, n, false, false);
    auto hints = outgoingSignals(subscriber);
    ASSERT_EQ(1u, hints.size());
    EXPECT_EQ(104u, hints[0].stream);
    EXPECT_EQ(moq::Type::GOAWAY, hints[0].type);
    EXPECT_FALSE(publisher->peerGoingAway_);
    EXPECT_FALSE(subscriber->goingAway_);
    EXPECT_TRUE(subscriber->subTracks().count(4));
    EXPECT_TRUE(publisher->pubTracks().count(0));
}

TEST_F(StandaloneRelayTest, PendingSubscribeReissuesOnceAndIgnoresOldTimeout)
{
    auto publisher = connect();
    auto subscriber = connect();
    publisher->onPublishNamespace({2, name_.trackNamespace});
    std::vector<std::function<void()>> timers;
    publisher->requestScheduler_ = [&](auto, auto task) {
        timers.push_back(std::move(task));
        return true;
    };
    subscribeTrack(subscriber, subscription());
    ASSERT_EQ(1u, timers.size());
    const auto id = publisher->requests_.pendingSubscribe(name_).value();
    const auto stream = publisher->requests_.streamId(id).value();
    service_.writes.clear();
    publisher->onMoqMessage(stream, {moq::Type::GOAWAY, moq::GoAway{}});
    EXPECT_TRUE(outgoingSignals(publisher).empty());
    publisher->onStreamClose(publisher->connId(), stream, {});
    publisher->onStreamClose(publisher->connId(), stream, {});
    ASSERT_EQ(2u, timers.size());
    const auto retry = outgoingSignals(publisher);
    ASSERT_EQ(1u, retry.size());
    ASSERT_EQ(moq::Type::SUBSCRIBE, retry.front().type);
    const auto next = std::get<moq::Subscribe>(retry.front().content).requestId;
    ASSERT_NE(id, next);
    timers.front()();
    EXPECT_EQ(next, publisher->requests_.pendingSubscribe(name_));
    EXPECT_EQ(next, publisher->requests_.requestId(retry.front().stream));
    publisher->onMoqMessage(retry.front().stream, {moq::Type::SUBSCRIBE_OK, moq::SubscribeOk{TrackAlias(7)}});
    timers.back()();
    EXPECT_FALSE(publisher->requests_.pendingSubscribe(name_));
    EXPECT_EQ(next, publisher->requests_.requestId(retry.front().stream));
    EXPECT_EQ(1u, publisher->pubTracks().count(next));
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(moq::Type::SUBSCRIBE_OK, replies.front().type);
}

TEST_F(StandaloneRelayTest, UpstreamGoAwaySwapsAliasOnlyAfterReplacementSucceeds)
{
    auto publisher = connect();
    auto subscriber = connect();
    publisher->onPublishNamespace({2, name_.trackNamespace});
    subscribeTrack(subscriber, subscription());
    const auto stream = publisher->requests_.streamId(1).value();
    publisher->onMoqMessage(stream, {moq::Type::SUBSCRIBE_OK, moq::SubscribeOk{TrackAlias(7)}});
    service_.writes.clear();
    publisher->onMoqMessage(stream, {moq::Type::GOAWAY, moq::GoAway{"", 25}});
    EXPECT_TRUE(outgoingSignals(publisher).empty());
    EXPECT_EQ(1u, service_.resetReasons.at({publisher->connId(), stream}));
    publisher->onStreamClose(publisher->connId(), stream, {});
    const auto reissued = outgoingSignals(publisher);
    ASSERT_EQ(1u, reissued.size());
    ASSERT_EQ(moq::Type::SUBSCRIBE, reissued[0].type);
    const auto next = std::get<moq::Subscribe>(reissued[0].content).requestId;
    EXPECT_NE(1u, next);
    EXPECT_FALSE(publisher->requests_.streamId(1));
    EXPECT_TRUE(service_.bizResets.count({publisher->connId(), stream}));
    ASSERT_TRUE(publisher->pubByAlias_.count(7));
    publisher->onMoqMessage(reissued[0].stream, {moq::Type::SUBSCRIBE_OK, moq::SubscribeOk{TrackAlias(9)}});
    EXPECT_FALSE(publisher->pubByAlias_.count(7));
    EXPECT_EQ(next, publisher->pubByAlias_.at(9).requestId);
    EXPECT_FALSE(publisher->requests_.streamId(1));
    publisher->endRequest(stream);
    const auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    EXPECT_EQ(next, track->publisher_.requestId);
    EXPECT_EQ(1u, track->subscribers_.size());
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
}

TEST_F(StandaloneRelayTest, ReplacementFailureReleasesOldAliasAndNotifiesSubscriber)
{
    auto publisher = connect();
    auto subscriber = connect();
    publisher->onPublishNamespace({2, name_.trackNamespace});
    moq::Subscribe request{0, name_};
    request.groupOrder = GroupOrder::NewestFirst;
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
    const auto first = publisher->requests_.streamId(1).value();
    publisher->onMoqMessage(first, {moq::Type::SUBSCRIBE_OK, moq::SubscribeOk{TrackAlias(7)}});
    service_.writes.clear();
    publisher->onMoqMessage(first, {moq::Type::GOAWAY, moq::GoAway{}});
    publisher->onStreamClose(publisher->connId(), first, {});
    const auto retry = outgoingSignals(publisher);
    ASSERT_EQ(1u, retry.size());
    EXPECT_EQ(GroupOrder::NewestFirst, std::get<moq::Subscribe>(retry[0].content).groupOrder);
    publisher->onMoqMessage(retry[0].stream, {moq::Type::REQUEST_ERROR, moq::RequestError{}});
    EXPECT_TRUE(publisher->pubByAlias_.empty());
    EXPECT_TRUE(publisher->pubTracks().empty());
    EXPECT_TRUE(subscriber->subTracks().empty());
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(moq::Type::PUBLISH_DONE, replies.front().type);
    EXPECT_TRUE(subscriber->hasConnection());
}

TEST_F(StandaloneRelayTest, PendingPublishGoAwayRespectsCancelledNamespace)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE_TRACKS, moq::NamespaceRequest{0, name_.trackNamespace, {}}});
    const auto stream = subscriber->requests_.streamId(1).value();
    subscriber->onMoqMessage(stream, {moq::Type::GOAWAY, moq::GoAway{}});
    subscriber->endRequest(8);
    service_.writes.clear();
    subscriber->onStreamClose(subscriber->connId(), stream, {});
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
    EXPECT_FALSE(subscriber->requests_.pendingPublish(name_, 0));
    EXPECT_TRUE(subscriber->hasConnection());
}

TEST_F(StandaloneRelayTest, LateOfferFailureDoesNotReportSkippedOnANewSubscriptionToTheSamePrefix)
{
    using T = moq::Type;
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    nativeRequest(subscriber, 8, {T::SUBSCRIBE_TRACKS, moq::NamespaceRequest{0, name_.trackNamespace, {}}});
    const auto oldStream = subscriber->requests_.streamId(1).value();
    subscriber->endRequest(8);
    nativeRequest(subscriber, 12,
                  {T::SUBSCRIBE_TRACKS, moq::NamespaceRequest{2, name_.trackNamespace, {{moq::ParameterType::FORWARD, uint64_t{0}}}}});
    const auto* current = subscriber->requests_.pendingPublish(name_, 2);
    ASSERT_TRUE(current);
    EXPECT_FALSE(current->publish.forward);
    const auto currentId = current->publish.requestId;
    service_.writes.clear();
    subscriber->endRequest(oldStream, true);
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
    EXPECT_FALSE(subscriber->requests_.pendingPublish(name_, 0));
    ASSERT_TRUE(subscriber->requests_.pendingPublish(name_, 2));
    subscriber->onPublishOk(currentId, {});
    ASSERT_TRUE(subscriber->subTracks().count(currentId));
    EXPECT_EQ(2u, subscriber->subTracks().at(currentId).subscribeTracksId);
}

TEST_F(StandaloneRelayTest, GoAwayReissuesAnAcceptedNamespaceOfferOnlyOnce)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE_TRACKS, moq::NamespaceRequest{0, name_.trackNamespace, {}}});
    const auto offer = subscriber->requests_.streamId(1).value();
    subscriber->onMoqMessage(offer, {moq::Type::REQUEST_OK, moq::RequestOk{}});
    ASSERT_TRUE(subscriber->subTracks().count(1));
    service_.writes.clear();
    subscriber->onMoqMessage(offer, {moq::Type::GOAWAY, moq::GoAway{}});
    subscriber->onStreamClose(subscriber->connId(), offer, {});
    subscriber->onStreamClose(subscriber->connId(), offer, {});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    ASSERT_EQ(moq::Type::PUBLISH, replies[0].type);
    const auto& next = std::get<moq::Publish>(replies[0].content);
    EXPECT_NE(1u, next.requestId);
    EXPECT_EQ(name_, next.fullTrackName);
    subscriber->onMoqMessage(replies[0].stream, {moq::Type::REQUEST_OK, moq::RequestOk{}});
    ASSERT_TRUE(subscriber->subTracks().count(next.requestId));
    EXPECT_EQ(0u, subscriber->subTracks().at(next.requestId).subscribeTracksId);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers().size());
    EXPECT_TRUE(track->subscribers().front().viaNamespace);
    EXPECT_FALSE(subscriber->subTracks().count(1));
    EXPECT_TRUE(subscriber->requests_.streamId(0));
}

TEST_F(StandaloneRelayTest, FetchGoAwayReissuesBeforeDataWithoutDuplicatingOk)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    const auto first = publisher->requests_.streamId(1).value();
    const moq::Message ok{moq::Type::FETCH_OK, moq::FetchOk{0, {1, 9}, {}}};
    publisher->onMoqMessage(first, ok);
    service_.writes.clear();
    publisher->onMoqMessage(first, {moq::Type::GOAWAY, moq::GoAway{"", 0}});
    ASSERT_EQ(1u, track->fetchers_.size());
    const auto next = *track->fetchers_.front().publisherRequestId;
    ASSERT_NE(1u, next);
    EXPECT_FALSE(publisher->fetchContexts().count(1));
    publisher->onMoqMessage(publisher->requests_.streamId(next).value(), ok);
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
    EXPECT_TRUE(subscriber->fetchContexts().count(6));
}

TEST_F(StandaloneRelayTest, GoAwayRejectsNewRequestsAndExpiresOnlyOutstandingRequests)
{
    auto publisher = connect();
    publish(publisher);
    for (bool drain : {false, true}) {
        auto subscriber = connect();
        subscribeTrack(subscriber, subscription());
        std::function<void()> expire;
        subscriber->requestScheduler_ = [&](auto delay, auto callback) {
            EXPECT_EQ(std::chrono::milliseconds(250), delay);
            expire = std::move(callback);
            return true;
        };
        subscriber->sendGoAway(GoAway{"moqt://new.example/moq", 250});
        ASSERT_TRUE(expire);
        service_.writes.clear();
        nativeRequest(subscriber, 8, {moq::Type::TRACK_STATUS, moq::TrackRequest{6, name_, {}}});
        const auto replies = outgoingSignals(subscriber);
        ASSERT_EQ(1u, replies.size());
        EXPECT_EQ(moq::RequestErrorCode::GOING_AWAY, std::get<moq::RequestError>(replies.front().content).code);
        if (drain)
            subscriber->endRequest(104);
        expire();
        EXPECT_EQ(!drain, subscriber->closeReasonCode() == "goaway_timeout");
    }
}

TEST_F(StandaloneRelayTest, ObjectTimeoutResetsOnceAndUpdateRestoresDatagrams)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    moq::Subscribe request{0, name_};
    request.timeouts.object = 5;
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    auto& sink = *connections_.back();
    SubgroupHeader group{0x34, TrackAlias(3), 2, 1, std::nullopt};
    group.receivedAt = moq::Clock::now() - std::chrono::seconds(2);
    track->onSubgroupBegin(group, {});
    SubgroupObjectHeader object{};
    object.payloadLength = 1;
    track->onObjectBegin(group, object, copyObjectPayload(nullptr, 0), false, false);
    EXPECT_EQ(1u, sink.closedResponseStreams);
    EXPECT_EQ(0x02u, sink.responseStream_.resetCode_);
    group.receivedAt = moq::Clock::now();
    object.objectId = 1;
    track->onObjectBegin(group, object, copyObjectPayload(nullptr, 0), false, false);
    EXPECT_EQ(1u, sink.closedResponseStreams);
    track->onEndOfStream(group);
    EXPECT_TRUE(sink.subgroups_.empty());

    DatagramObjectHeader d{};
    d.trackAlias = TrackAlias(3);
    d.groupId = 3;
    d.length = 1;
    d.receivedAt = moq::Clock::now() - std::chrono::seconds(2);
    const uint8_t byte = 7;
    track->onDatagram(d, &byte, 1);
    EXPECT_TRUE(sink.lastDatagram.empty());
    subscriber->onMoqMessage(8, {moq::Type::REQUEST_UPDATE, moq::Update{2, {{P::OBJECT_DELIVERY_TIMEOUT, uint64_t{0}}}}});
    d.objectId = 1;
    track->onDatagram(d, &byte, 1);
    EXPECT_FALSE(sink.lastDatagram.empty());
}

TEST_F(StandaloneRelayTest, SubgroupDeliveryTimerStartsAtFin)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    subscribeTrack(subscriber, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    std::function<void()> expire;
    subscriber->requestScheduler_ = [&](auto delay, auto callback) {
        EXPECT_GT(delay.count(), 0);
        expire = std::move(callback);
        return true;
    };
    SubgroupHeader group{0x34, TrackAlias(3), 2, 1, std::nullopt};
    group.firstObject.subgroup = 1000;
    track->onSubgroupBegin(group, {});
    SubgroupObjectHeader object{};
    object.payloadLength = 1;
    const uint8_t byte = 7;
    track->onObjectBegin(group, object, copyObjectPayload(&byte, 1), true, false);
    EXPECT_FALSE(expire);
    group.receivedAt = moq::Clock::now();
    track->onEndOfStream(group);
    ASSERT_TRUE(expire);
    expire();
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, FillUsesSubscriptionIdAndDoesNotCloseTheLiveRequest)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    moq::Publish pub;
    pub.fullTrackName = name_;
    pub.largest = AbsoluteLocation{7, 4};
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
    // Start live at the next object, but fill the current group from its beginning.
    moq::LocationFilter next{moq::LocationFilter::Kind::NextObject, {}, {}};
    moq::Subscribe request{0, name_};
    request.locationFilters = {next};
    request.fillParameters = std::string{1, 0x21, 1, 1};
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    const auto& fill = track->fetchers_.front();
    ASSERT_TRUE(fill.publisherRequestId);
    EXPECT_EQ(0u, fill.fetch.requestId);
    EXPECT_EQ((AbsoluteLocation{7, 0}), fill.startLocation);
    EXPECT_EQ((AbsoluteLocation{7, 4}), fill.endLocation);
    const auto upstream = *fill.publisherRequestId;
    const auto stream = publisher->requests_.streamId(upstream).value();
    publisher->onMoqMessage(stream, {moq::Type::FETCH_OK, moq::FetchOk{0, {7, 4}, {}}});
    publisher->onFetchStreamBegin({10, false}, upstream);
    publisher->onFetchStreamEnd({10, false}, upstream);
    subscriber->onFetchSendResult(0, true);
    EXPECT_TRUE(track->fetchers_.empty());
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_FALSE(writes.empty());
    EXPECT_EQ((std::vector<uint8_t>{5, 0}), *writes.front().payload);
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(1u, replies.size());
    EXPECT_EQ(moq::Type::SUBSCRIBE_OK, replies.front().type);
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_EQ(1u, subscriber->subTracks().size());
    subscriber->onMoqMessage(8, {moq::Type::REQUEST_UPDATE, moq::Update{2, {{P::FORWARD, uint64_t{0}}}}});
    EXPECT_FALSE(track->subscribers_.front().forward);
}

TEST_F(StandaloneRelayTest, PublishDoneCountsCompletedFillsOnTheOriginalSubscription)
{
    auto publisher = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    track->publisher_.updateLargest({7, 4});
    for (bool update : {false, true}) {
        auto subscriber = connect();
        moq::Subscribe request{0, name_};
        if (!update)
            request.fillParameters = std::string{0};
        nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
        if (update)
            subscriber->onMoqMessage(8, {moq::Type::REQUEST_UPDATE, moq::Update{2, {{moq::ParameterType::FILL_PARAMETERS, std::string{0}}}}});
        ASSERT_EQ(1u, track->fetchers_.size());
        const auto& fill = track->fetchers_.front();
        ASSERT_TRUE(fill.publisherRequestId);
        const auto upstream = *fill.publisherRequestId;
        const auto downstream = fill.fetch.requestId;
        ASSERT_EQ(update ? 2u : 0u, downstream);
        const auto stream = publisher->requests_.streamId(upstream).value();
        publisher->onMoqMessage(stream, {moq::Type::FETCH_OK, moq::FetchOk{0, {7, 4}, {}}});
        const MediaStreamContext dataStream{update ? 14u : 10u, false};
        publisher->onFetchStreamBegin(dataStream, upstream);
        publisher->onFetchStreamEnd(dataStream, upstream);
        subscriber->onFetchSendResult(downstream, true);
        ASSERT_TRUE(track->fetchers_.empty());

        service_.writes.clear();
        subscriber->sendPublishDone(name_, {0, PublishDoneStatusCode::TRACK_ENDED});
        const auto replies = outgoingSignals(subscriber);
        ASSERT_EQ(1u, replies.size());
        ASSERT_EQ(moq::Type::PUBLISH_DONE, replies.front().type);
        EXPECT_EQ(1u, std::get<moq::PublishDone>(replies.front().content).streamCount);
    }
}

TEST_F(StandaloneRelayTest, PausedFillIsNotStickyAndCancellationStopsAllUpdateFills)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    track->publisher_.updateLargest({8, 7});
    const moq::Parameter fill{P::FILL_PARAMETERS, std::string{0}};
    moq::Subscribe request{0, name_};
    request.forward = false;
    request.fillParameters = std::string{0};
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
    EXPECT_TRUE(track->fetchers_.empty());
    subscriber->onMoqMessage(8, {moq::Type::REQUEST_UPDATE, moq::Update{2, {{P::FORWARD, uint64_t{1}}}}});
    EXPECT_TRUE(track->fetchers_.empty());
    for (uint64_t id : {4, 6})
        subscriber->onMoqMessage(8, {moq::Type::REQUEST_UPDATE, moq::Update{id, {fill}}});
    ASSERT_EQ(2u, track->fetchers_.size());
    EXPECT_EQ(4u, track->fetchers_[0].fetch.requestId);
    EXPECT_EQ(6u, track->fetchers_[1].fetch.requestId);
    subscriber->endRequest(8);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_TRUE(subscriber->subTracks().empty());
}

TEST_F(StandaloneRelayTest, FailedFillResetsOnlyTheFillStream)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    track->publisher_.updateLargest({8, 7});
    moq::Subscribe request{0, name_};
    request.fillParameters = std::string{0};
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
    ASSERT_EQ(1u, track->fetchers_.size());
    publisher->onMoqMessage(publisher->requests_.streamId(1).value(), {moq::Type::REQUEST_ERROR, moq::RequestError{}});
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_EQ(1u, outgoingSignals(subscriber).size());
    EXPECT_EQ(1u, subscriber->subTracks().size());
    EXPECT_TRUE(subscriber->requests_.streamId(0));
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, UpdateFillInheritsTheOriginalNextObjectBoundary)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    track->publisher_.updateLargest({5, 2});
    moq::LocationFilter next{moq::LocationFilter::Kind::NextObject, {}, {}};
    moq::Subscribe request{0, name_};
    request.locationFilters = {next};
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
    track->publisher_.updateLargest({6, 1});
    subscriber->onMoqMessage(8, {moq::Type::REQUEST_UPDATE, moq::Update{2, {{P::FILL_PARAMETERS, std::string{0}}}}});
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_EQ((AbsoluteLocation{5, 3}), track->fetchers_.front().startLocation);
    EXPECT_EQ((AbsoluteLocation{6, 1}), track->fetchers_.front().endLocation);
}

TEST_F(StandaloneRelayTest, TimeoutUsesFetchOkEndAndExistingStreamBeforeFirstObject)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    std::function<void()> expire;
    subscriber->requestScheduler_ = [&](auto delay, auto callback) {
        EXPECT_EQ(std::chrono::milliseconds(60), delay);
        expire = std::move(callback);
        return true;
    };
    moq::Fetch fetch{0, name_};
    fetch.fillTimeout = 60;
    nativeRequest(subscriber, 8, {moq::Type::FETCH, fetch});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_TRUE(expire);
    ASSERT_EQ(1u, track->fetchers_.size());
    const auto upstream = *track->fetchers_.front().publisherRequestId;
    publisher->onMoqMessage(publisher->requests_.streamId(upstream).value(), {moq::Type::FETCH_OK, moq::FetchOk{0, {7, 4}, {}}});
    publisher->onFetchStreamBegin({10, false}, upstream);
    expire();
    expire();
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_EQ(3u, writes.size());
    moq::FetchDecoder decoder(kCodec);
    FetchObjectHeader header;
    ErrorCode error{};
    ASSERT_EQ(writes[1].payload->size(), decoder.decode(writes[1].payload->data(), writes[1].payload->size(), header, error));
    EXPECT_EQ(FetchObjectHeader::Type::EndOfTimedOutRange, header.type);
    EXPECT_EQ(7u, header.groupId);
    EXPECT_EQ(4u, header.objectId);
    EXPECT_TRUE(writes.back().end);
    subscriber->onFetchSendResult(0, true);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
}

TEST_F(StandaloneRelayTest, FillTimeoutDuringPayloadOrFinalGroupOnlyResetsTheFill)
{
    auto publisher = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    track->publisher_.updateLargest({5, 4});
    for (bool partial : {true, false}) {
        auto subscriber = connect();
        std::function<void()> expire;
        subscriber->requestScheduler_ = [&](auto delay, auto callback) {
            EXPECT_EQ(std::chrono::milliseconds(25), delay);
            expire = std::move(callback);
            return true;
        };
        moq::Subscribe request{0, name_};
        request.fillParameters = std::string{1, 10, 25};
        nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, request});
        ASSERT_TRUE(expire);
        ASSERT_EQ(1u, track->fetchers_.size());
        const auto id = *track->fetchers_.front().publisherRequestId;
        publisher->onFetchStreamBegin({10, false}, id);
        FetchObjectHeader object;
        object.groupId = 5;
        object.objectId = partial ? 4 : 3;
        object.payloadLength = 2;
        publisher->onFetchObjectHeader({10, false}, id, object);
        const uint8_t bytes[] = {1, 2};
        publisher->onFetchObjectPayload({10, false}, id, object, bytes, partial ? 1 : 2, !partial, false);
        auto& sink = *connections_.back();
        const auto writes = sink.responseStream_.pendingSends_.size();
        expire();
        expire();
        EXPECT_EQ(writes, sink.responseStream_.pendingSends_.size());
        EXPECT_EQ(1u, sink.closedResponseStreams);
        EXPECT_EQ(0x06u, sink.responseStream_.resetCode_);
        EXPECT_TRUE(track->fetchers_.empty());
        EXPECT_TRUE(publisher->fetchContexts().empty());
        EXPECT_TRUE(subscriber->fetchContexts().empty());
        EXPECT_TRUE(subscriber->subTracks().count(0));
        EXPECT_TRUE(subscriber->requests_.streamId(0));
    }
}

TEST_F(StandaloneRelayTest, DescendingFillTimeoutEndsAtTheTailOfTheLowestGroup)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    track->publisher_.updateLargest({9, 2});
    moq::LocationFilter range{moq::LocationFilter::Kind::AbsoluteRange, {4, 3}, {8, 1}};
    moq::Fetch fetch{0, name_};
    fetch.fillTimeout = 0;
    fetch.locationFilters = {range};
    fetch.groupOrder = GroupOrder::NewestFirst;
    nativeRequest(subscriber, 8, {moq::Type::FETCH, fetch});
    ASSERT_TRUE(publisher->fetchContexts().empty());
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_EQ(3u, writes.size());
    moq::FetchDecoder decoder(kCodec);
    decoder.descending = true;
    FetchObjectHeader marker;
    ErrorCode error{};
    ASSERT_EQ(writes[1].payload->size(), decoder.decode(writes[1].payload->data(), writes[1].payload->size(), marker, error));
    EXPECT_EQ(FetchObjectHeader::Type::EndOfTimedOutRange, marker.type);
    EXPECT_EQ(4u, marker.groupId);
    EXPECT_EQ(UINT64_MAX, marker.objectId);
    EXPECT_TRUE(writes[2].end);
}

TEST_F(StandaloneRelayTest, ZeroFillTimeoutReportsGapWithoutUpstreamRequest)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    track->publisher_.updateLargest({5, 2});
    moq::Fetch fetch{0, name_};
    fetch.fillTimeout = 0;
    nativeRequest(subscriber, 8, {moq::Type::FETCH, fetch});
    EXPECT_TRUE(publisher->fetchContexts().empty());
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_EQ(3u, writes.size());
    moq::FetchDecoder decoder(kCodec);
    FetchObjectHeader header;
    ErrorCode error{};
    ASSERT_EQ(writes[1].payload->size(), decoder.decode(writes[1].payload->data(), writes[1].payload->size(), header, error));
    EXPECT_EQ(FetchObjectHeader::Type::EndOfTimedOutRange, header.type);
    EXPECT_EQ(5u, header.groupId);
    EXPECT_EQ(2u, header.objectId);
    EXPECT_TRUE(writes[2].end);
    subscriber->onFetchSendResult(0, true);
    EXPECT_TRUE(track->fetchers_.empty());
}

TEST_F(StandaloneRelayTest, DescendingFetchFiltersAndRebasesBeforeFetchOk)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    moq::Fetch fetch{6, name_};
    fetch.groupOrder = GroupOrder::NewestFirst;
    fetch.parameters = {{P::OBJECTID_FILTER, std::string{0, 3}}};
    nativeRequest(subscriber, 8, {moq::Type::FETCH, fetch});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    auto& connection = *connections_[0];
    ASSERT_TRUE(connection.ingressStreamCreate(10, MCUniStream, CreateDir::Passive, 400));
    // Groups 7, 6, 5. The middle object does not pass. Group 5 inherits priority.
    const uint8_t bytes[] = {5, 1, 0x1c, 7, 4, 30, 1, 'a', 0x1c, 0, 2, 40, 1, 'b', 0x0c, 0, 3, 1, 'c'};
    receive(publisher, 10, bytes, sizeof(bytes), true, false);
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_GE(writes.size(), 5u);
    EXPECT_EQ((std::vector<uint8_t>{5, 6}), *writes[0].payload);
    EXPECT_EQ((std::vector<uint8_t>{'a'}), *writes[2].payload);
    EXPECT_EQ((std::vector<uint8_t>{'c'}), *writes[4].payload);
    moq::FetchDecoder decoder(kCodec);
    decoder.descending = true;
    ErrorCode error{};
    FetchObjectHeader header;
    for (size_t index : {1, 3}) {
        const auto& data = *writes[index].payload;
        ASSERT_EQ(data.size(), decoder.decode(data.data(), data.size(), header, error));
        EXPECT_EQ(index == 1 ? 7u : 5u, header.groupId);
        EXPECT_EQ(index == 1 ? 30u : 40u, header.priority);
    }
    EXPECT_TRUE(writes.back().end);
    subscriber->onFetchSendResult(6, true);
    publisher->onMoqMessage(publisher->requests_.streamId(1).value(), {moq::Type::FETCH_OK, moq::FetchOk{0, {7, 4}, {}}});
    EXPECT_TRUE(track->fetchers_.empty());
}

TEST_F(StandaloneRelayTest, SubscriptionFiltersApplyIndependentlyAndCanBeCleared)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto filtered = connect();
    auto other = connect();
    moq::Publish pub;
    pub.fullTrackName = name_;
    pub.properties = {{14, uint64_t{30}}};
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
    moq::Subscribe request{0, name_};
    request.parameters = {{P::OBJECTID_FILTER, std::string{0, 3, 0}}, {P::PRIORITY_FILTER, std::string{0, 30, 0}}};
    nativeRequest(filtered, 8, {moq::Type::SUBSCRIBE, request});
    subscribeTrack(other, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(2u, track->subscribers_.size());
    SubgroupHeader group{0x34, 0, 2, 1, std::nullopt};
    const auto& writes = connections_[1]->responseStream_.pendingSends_;
    auto send = [&](uint64_t id) {
        SubgroupObjectHeader object{};
        object.objectId = id;
        object.payloadLength = 1;
        uint8_t byte = id;
        track->onObjectBegin(group, object, copyObjectPayload(&byte, 1), true, false);
    };
    send(2);
    EXPECT_TRUE(writes.empty());
    EXPECT_FALSE(connections_[2]->responseStream_.pendingSends_.empty());
    send(3);
    ASSERT_FALSE(writes.empty());
    const auto count = writes.size();
    send(4);
    EXPECT_EQ(count, writes.size());
    filtered->onMoqMessage(8, {moq::Type::REQUEST_UPDATE, moq::Update{2, {{P::OBJECTID_FILTER, std::string{}}}}});
    send(5);
    EXPECT_GT(writes.size(), count);
}

TEST_F(StandaloneRelayTest, IncludePropertiesOnlyAffectsTheRequestedResponse)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    moq::Publish pub;
    pub.fullTrackName = name_;
    pub.properties = {{14, uint64_t{30}}};
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
    moq::Parameters omit{{P::INCLUDE_PROPERTIES, uint64_t{0}}};
    nativeRequest(subscriber, 8, {moq::Type::TRACK_STATUS, moq::TrackRequest{0, name_, omit}});
    moq::Subscribe request{2, name_};
    request.includeProperties = false;
    nativeRequest(subscriber, 12, {moq::Type::SUBSCRIBE, request});
    moq::Fetch fetch{4, name_};
    fetch.includeProperties = false;
    nativeRequest(subscriber, 16, {moq::Type::FETCH, fetch});
    const auto fetchStream = outgoingSignals(publisher).back().stream;
    publisher->onMoqMessage(fetchStream, {moq::Type::FETCH_OK, moq::FetchOk{0, {7, 4}, pub.properties}});
    nativeRequest(subscriber, 20, {moq::Type::TRACK_STATUS, moq::TrackRequest{6, name_, {}}});
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(4u, replies.size());
    EXPECT_TRUE(std::get<moq::RequestOk>(replies[0].content).properties.empty());
    EXPECT_TRUE(std::get<moq::SubscribeOk>(replies[1].content).properties.empty());
    EXPECT_TRUE(std::get<moq::FetchOk>(replies[2].content).properties.empty());
    EXPECT_EQ(1u, std::get<moq::RequestOk>(replies[3].content).properties.size());
}

TEST_F(StandaloneRelayTest, TrackPropertyFilterAppliesToExistingAndLaterOffers)
{
    using P = moq::ParameterType;
    auto publisher = connect();
    auto subscriber = connect();
    auto announce = [&](uint64_t id, uint64_t value) {
        moq::Publish pub;
        pub.requestId = id;
        pub.fullTrackName = name_;
        pub.fullTrackName.trackName += std::to_string(id);
        pub.trackAlias = TrackAlias(id);
        pub.properties = {{14, value}};
        nativeRequest(publisher, 8 + 2 * id, {moq::Type::PUBLISH, pub});
    };
    announce(0, 12);
    announce(2, 14);
    nativeRequest(subscriber, 8,
                  {moq::Type::SUBSCRIBE_TRACKS,
                   moq::NamespaceRequest{
                       0, name_.trackNamespace, {{P::TRACK_PROPERTY_FILTER, std::string{0, 14, 12, 0}}, {P::INCLUDE_PROPERTIES, uint64_t{0}}}}});
    announce(4, 12);
    announce(6, 14);
    const auto replies = outgoingSignals(subscriber);
    ASSERT_EQ(3u, replies.size());
    EXPECT_EQ(moq::Type::REQUEST_OK, replies[0].type);
    EXPECT_TRUE(std::get<moq::Publish>(replies[1].content).properties.empty());
    EXPECT_TRUE(std::get<moq::Publish>(replies[2].content).properties.empty());
    EXPECT_EQ(name_.trackName + "0", std::get<moq::Publish>(replies[1].content).fullTrackName.trackName);
    EXPECT_EQ(name_.trackName + "4", std::get<moq::Publish>(replies[2].content).fullTrackName.trackName);
}

TEST_F(StandaloneRelayTest, DirectFetchPayloadRangeAndFinBeforeOkPreserveLifecycle)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    moq::Fetch fetch{6, name_};
    fetch.locationFilters = {{moq::LocationFilter::Kind::AbsoluteRange, {1, 0}, {2, 1}}};
    nativeRequest(subscriber, 106, {moq::Type::FETCH, fetch});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    const uint64_t requestId = *track->fetchers_[0].publisherRequestId;
    const auto queries = service_.connectionQueries;
    publisher->onFetchStreamBegin({9, false}, requestId);
    ASSERT_TRUE(track->fetchers_[0].fetcherStreamStarted);

    FetchObjectHeader header;
    header.groupId = 1;
    header.payloadLength = 3;
    const uint8_t payload[] = {1, 2, 3};
    publisher->onFetchObjectHeader({9, false}, requestId, header);
    publisher->onFetchObjectPayload({9, false}, requestId, header, payload, sizeof(payload), true, false);
    ASSERT_EQ(1u, track->fetchers_.size());
    header.objectId = 1;
    header.payloadLength = 0;
    header.groupId = 2;
    header.type = FetchObjectHeader::Type::EndOfNonExistentRange;
    publisher->onFetchObjectHeader({9, false}, requestId, header);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_EQ(5u, connections_.back()->fetchSendStreams_.at(6).id);
    publisher->onFetchStreamEnd({9, false}, requestId);
    publisher->onFetchStreamEnd({9, false}, requestId);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_TRUE(track->fetchers_[0].publisherStreamEnded);
    EXPECT_FALSE(track->fetchers_[0].fetcherSendComplete);
    EXPECT_EQ(queries, service_.connectionQueries);
    subscriber->onFetchSendResult(6, true);
    EXPECT_TRUE(track->fetchers_[0].fetcherSendComplete);
    EXPECT_TRUE(connections_.back()->fetchSendStreams_.empty());

    // The owner opens one stream, uses the downstream request ID, and accepts one FIN.
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_EQ(5u, writes.size());
    EXPECT_EQ((std::vector<uint8_t>{static_cast<uint8_t>(StreamType::FETCH_HEADER), 6}), *writes[0].payload);
    EXPECT_FALSE(writes[0].end);
    EXPECT_EQ((std::vector<uint8_t>{0x1c, 1, 0, 128, 3}), *writes[1].payload);
    EXPECT_FALSE(writes[1].end);
    EXPECT_EQ(std::vector<uint8_t>({1, 2, 3}), *writes[2].payload);
    EXPECT_FALSE(writes[2].end);
    EXPECT_EQ((std::vector<uint8_t>{0x80, 0x8c, 0, 1}), *writes[3].payload);
    EXPECT_FALSE(writes[3].end);
    EXPECT_TRUE(writes[4].payload->empty());
    EXPECT_TRUE(writes[4].end);

    EXPECT_TRUE(track->notifyFetchOk(publisher.get(), requestId, moq::FetchOk{0, {2, 1}, {}}));
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
}

TEST_F(StandaloneRelayTest, WebSocketMediaWritesSkipConnectionQueriesAndStopAfterDetach)
{
    auto session = connect(true, QuicConnTypeWebSocket);
    auto& connection = *connections_.back();
    const auto queries = service_.connectionQueries;
    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    ASSERT_GT(session->relaySubgroupBegin(subgroup), 0);
    const auto writes = connection.responseStream_.pendingSends_.size();
    ASSERT_GT(writes, 0u);
    session->detachConnection();
    const uint8_t byte = 42;
    EXPECT_EQ(0, session->relayObjectPayload(subgroup, copyObjectPayload(&byte, 1), false));
    EXPECT_EQ(0, session->relayEndOfStream(subgroup));
    EXPECT_EQ(0, session->relayDatagram({}, &byte, 1));
    EXPECT_EQ(writes, connection.responseStream_.pendingSends_.size());
    EXPECT_TRUE(connection.lastDatagram.empty());
    EXPECT_EQ(queries, service_.connectionQueries);
}

TEST_F(StandaloneRelayTest, SubscribersShareOneImmutableObjectFragment)
{
    auto publisher = connect();
    auto first = connect();
    auto second = connect();
    publish(publisher);
    subscribeTrack(first, subscription());
    subscribeTrack(second, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    SubgroupHeader group{};
    group.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    group.trackAlias = track->sourceAlias_;
    SubgroupObjectHeader object{};
    uint8_t data[] = {1, 2, 3};
    object.payloadLength = sizeof(data);
    track->onSubgroupBegin(group, {});
    auto fragment = copyObjectPayload(data, sizeof(data));
    std::weak_ptr<const std::vector<uint8_t>> lifetime = fragment;
    track->onObjectBegin(group, object, fragment, true, false);
    auto& a = connections_[1]->responseStream_;
    auto& b = connections_[2]->responseStream_;
    ASSERT_FALSE(a.pendingSends_.empty());
    ASSERT_FALSE(b.pendingSends_.empty());
    EXPECT_EQ(fragment.get(), a.pendingSends_.back().payload.get());
    EXPECT_EQ(fragment.get(), b.pendingSends_.back().payload.get());
    fragment.reset();
    data[0] = 9;
    a.markClosedFromCallback();
    EXPECT_EQ(1u, b.pendingSends_.back().payload->front());
    b.markClosedFromCallback();
    EXPECT_TRUE(lifetime.expired());
}

TEST_F(StandaloneRelayTest, DirectDatachannelFragmentsAreForwardedWithoutInspection)
{
    name_.trackName = "datachannel";
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    const auto alias = track->subscribers_.at(0).downstreamAlias;
    ASSERT_TRUE(alias);
    auto& outgoing = connections_.back()->subgroups_;
    const SubgroupKey key{alias->value, 1, 0};
    outgoing[key] = 5;
    connections_.back()->responseStream_.subgroupKey_ = key;
    SubgroupHeader subgroup{};
    subgroup.groupId = 1;
    subgroup.subgroupId = 0;
    subgroup.trackAlias = track->sourceAlias_;
    const uint8_t payload[] = {'{', '"', 't', '"', ':', '1', '}'};
    SubgroupObjectHeader header{};
    header.objectId = 0;
    header.payloadLength = sizeof(payload);
    const auto queries = service_.connectionQueries;
    track->onObjectBegin(subgroup, header, copyObjectPayload(payload, 2), false, false);
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_EQ(2u, writes.size());
    EXPECT_EQ(std::vector<uint8_t>(payload, payload + 2), *writes[1].payload);
    track->onObjectPayload(subgroup, header, copyObjectPayload(payload + 2, sizeof(payload) - 2), true, false);
    ASSERT_EQ(3u, writes.size());
    EXPECT_EQ(std::vector<uint8_t>(payload + 2, payload + sizeof(payload)), *writes[2].payload);
    track->onEndOfStream(subgroup);
    EXPECT_EQ(queries, service_.connectionQueries);
    EXPECT_TRUE(outgoing.empty());
    EXPECT_EQ(0u, connections_.back()->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, ObjectCursorStartsAtAbsoluteIdAndTracksDownstreamGaps)
{
    auto session = connect();
    auto& connection = *connections_.back();
    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG_FIRST);
    subgroup.subgroupId = 2;
    subgroup.trackAlias = TrackAlias(7);
    SubgroupObjectHeader object{};
    object.payloadLength = 1;
    object.objectId = 33;
    ASSERT_GT(connection.relayObjectBegin(subgroup, object, copyObjectPayload(nullptr, 0), false), 0);
    object.objectId = 37;
    ASSERT_GT(connection.relayObjectBegin(subgroup, object, copyObjectPayload(nullptr, 0), false), 0);
    const auto& writes = connection.responseStream_.pendingSends_;
    ASSERT_EQ(writes.size(), 3u);
    ASSERT_GE(writes[0].payload->size(), 4u);
    EXPECT_EQ((*writes[0].payload)[0], static_cast<uint8_t>(StreamType::SUBGROUP_HEADER_SG));
    EXPECT_EQ((*writes[0].payload)[3], 2);
    EXPECT_EQ(*writes[1].payload, (std::vector<uint8_t>{33, 1}));
    EXPECT_EQ(*writes[2].payload, (std::vector<uint8_t>{3, 1}));
}

TEST_F(StandaloneRelayTest, InboundSubgroupResumesFromFirstObjectAndStaysBoundToPublication)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        void onSubgroupBegin(MediaStreamContext, const SubgroupHeader&, const SubgroupOptions&, uint64_t publication) override
        {
            publications.push_back(publication);
        }
        void onObjectBegin(MediaStreamContext, const SubgroupHeader&, const SubgroupObjectHeader& object, const SharedPayload& payload, bool, bool)
            override
        {
            objects.push_back(object.objectId);
            this->payload.insert(this->payload.end(), payload->begin(), payload->end());
        }
        void
        onObjectPayload(MediaStreamContext, const SubgroupHeader&, const SubgroupObjectHeader&, const SharedPayload& payload, bool, bool) override
        {
            this->payload.insert(this->payload.end(), payload->begin(), payload->end());
        }
        std::vector<uint64_t> publications;
        std::vector<uint64_t> objects;
        std::vector<uint8_t> payload;
    } receiver;

    StandaloneTestConnection conn(100);
    conn.setIngressObserver(&receiver);
    setupIngress(conn);
    ASSERT_TRUE(conn.ingressStreamCreate(6, MCUniStream, CreateDir::Passive, 4));

    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    subgroup.trackAlias = TrackAlias(3);
    uint8_t wire[64]{};
    auto size = kCodec.encodeSubgroupHeader(wire, sizeof(wire), subgroup);
    ASSERT_GT(size, 0);
    ASSERT_TRUE(conn.ingressData(6, wire, size, false, false));

    SubgroupObjectHeader object{};
    object.payloadLength = 2;
    size = kCodec.encodeObjectHeader(wire, sizeof(wire), subgroup, object);
    ASSERT_GT(size, 0);
    wire[size++] = 11;
    ASSERT_TRUE(conn.ingressData(6, wire, size, false, false));
    EXPECT_TRUE(receiver.publications.empty());
    EXPECT_TRUE(receiver.objects.empty());
    EXPECT_TRUE(receiver.payload.empty());

    conn.bindInboundAlias(3, 1);
    EXPECT_EQ(receiver.publications, (std::vector<uint64_t>{1}));
    EXPECT_EQ(receiver.objects, (std::vector<uint64_t>{0}));
    EXPECT_EQ(receiver.payload, (std::vector<uint8_t>{11}));
    wire[0] = 12;
    ASSERT_TRUE(conn.ingressData(6, wire, 1, false, false));

    object.payloadLength = 1;
    size = kCodec.encodeObjectHeader(wire, sizeof(wire), subgroup, object);
    ASSERT_GT(size, 0);
    wire[size++] = 21;
    ASSERT_TRUE(conn.ingressData(6, wire, size, false, false));
    EXPECT_EQ(receiver.publications, (std::vector<uint64_t>{1}));
    EXPECT_EQ(receiver.objects, (std::vector<uint64_t>{0, 1}));
    EXPECT_EQ(receiver.payload, (std::vector<uint8_t>{11, 12, 21}));

    conn.bindInboundAlias(3, 2);
    conn.unbindInboundAlias(3, 1);
    ASSERT_TRUE(conn.ingressData(6, wire, size, true, false));
    EXPECT_EQ(receiver.objects.size(), 2u);
    ASSERT_TRUE(conn.ingressStreamCreate(10, MCUniStream, CreateDir::Passive, 4));
    const auto headerSize = kCodec.encodeSubgroupHeader(wire, sizeof(wire), subgroup);
    ASSERT_GT(headerSize, 0);
    ASSERT_TRUE(conn.ingressData(10, wire, headerSize, false, false));
    EXPECT_EQ(receiver.publications, (std::vector<uint64_t>{1, 2}));
}

TEST_F(StandaloneRelayTest, CompleteSubgroupWaitsForAliasThroughTransportClose)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        void onObjectBegin(MediaStreamContext, const SubgroupHeader&, const SubgroupObjectHeader& object, const SharedPayload& payload, bool, bool)
            override
        {
            EXPECT_EQ(0u, object.objectId);
            events.emplace_back("object");
        }
        void onEndOfStream(MediaStreamContext, const SubgroupHeader&) override
        {
            events.emplace_back("fin");
        }
        std::vector<std::string> events;
    } receiver;

    for (const bool expire : {false, true}) {
        SCOPED_TRACE(expire);
        receiver.events.clear();
        StandaloneTestConnection conn(100);
        conn.setIngressObserver(&receiver);
        setupIngress(conn);
        ASSERT_TRUE(conn.ingressStreamCreate(6, MCUniStream, CreateDir::Passive, 4));

        SubgroupHeader subgroup{};
        subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
        subgroup.trackAlias = TrackAlias(3);
        uint8_t wire[64]{};
        const auto headerSize = kCodec.encodeSubgroupHeader(wire, sizeof(wire), subgroup);
        ASSERT_GT(headerSize, 0);
        SubgroupObjectHeader object{};
        object.payloadLength = 1;
        const auto objectSize = kCodec.encodeObjectHeader(wire + headerSize, sizeof(wire) - headerSize, subgroup, object);
        ASSERT_GT(objectSize, 0);
        wire[headerSize + objectSize] = 42;
        ASSERT_TRUE(conn.ingressData(6, wire, headerSize + objectSize + 1, true, false));
        ASSERT_TRUE(conn.ingressStreamClose(6, [&] {
            receiver.events.emplace_back("close");
            return true;
        }));
        EXPECT_TRUE(receiver.events.empty());

        if (expire)
            conn.scanIdleStreams(std::chrono::steady_clock::now() + std::chrono::seconds(1));
        conn.bindInboundAlias(3, 1);
        const auto expected = expire ? std::vector<std::string>{"close"} : std::vector<std::string>{"object", "fin", "close"};
        EXPECT_EQ(expected, receiver.events);
    }
}

TEST_F(StandaloneRelayTest, AliasWaitLimitAppliesOnlyToUnreadBytes)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        void onObjectBegin(MediaStreamContext,
                           const SubgroupHeader&,
                           const SubgroupObjectHeader&,
                           const SharedPayload& payload,
                           bool complete,
                           bool fin) override
        {
            ASSERT_TRUE(complete && fin);
            ASSERT_EQ(payload->size(), MoqMediaStream::kMaxWaitingBytes - 4);
            EXPECT_EQ(payload->front(), 42);
            EXPECT_EQ(payload->back(), 42);
            ++objects;
        }
        size_t objects = 0;
    } receiver;
    for (const size_t extra : {0u, 1u}) {
        StandaloneTestConnection conn(100);
        conn.setIngressObserver(&receiver);
        setupIngress(conn);
        ASSERT_TRUE(conn.ingressStreamCreate(6, MCUniStream, CreateDir::Passive, 4));
        // The four bytes before the object are the stream type and subgroup header.
        std::vector<uint8_t> wire{0x10, 3, 2, 128, 0, 0, 0, 0};
        const auto length = MoqMediaStream::kMaxWaitingBytes - 4 + extra;
        ASSERT_EQ(moq::writeVi64(wire.data() + 5, 3, length), 3u);
        wire.resize(8 + length, 42);
        receiver.objects = 0;
        ASSERT_TRUE(conn.ingressData(6, wire.data(), 8192, false, false));
        ASSERT_TRUE(conn.ingressData(6, wire.data() + 8192, wire.size() - 8192, true, false));
        std::fill(wire.begin(), wire.end(), 0);
        EXPECT_EQ(receiver.objects, 0u);
        conn.bindInboundAlias(3, 1);
        EXPECT_EQ(receiver.objects, extra ? 0u : 1u);
        EXPECT_FALSE(conn.isClosed());
    }
}

TEST_F(StandaloneRelayTest, WebSocketControlFinStopsFurtherOwnerIngress)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        void onProtocolViolation(uint64_t, StreamId, bool, const char* reason, uint16_t code) override
        {
            violations.emplace_back(reason, code);
        }
        void onStreamData(uint64_t, StreamId, const uint8_t*, size_t, bool, bool) override
        {
            ++business;
        }
        std::vector<std::pair<std::string, uint16_t>> violations;
        size_t business = 0;
    } receiver;
    StandaloneTestConnection conn(100, QuicConnTypeWebSocket);
    conn.setIngressObserver(&receiver);
    ASSERT_TRUE(conn.ingressStreamCreate(1, MCUniStream, CreateDir::Passive, 4));
    const uint8_t setup[] = {0xaf, 0, 0, 0};
    ASSERT_TRUE(conn.ingressData(1, setup, sizeof(setup), true, false));
    ASSERT_TRUE(conn.ingressStreamCreate(7, MCBidiStream, CreateDir::Passive, 4));
    const uint8_t byte = 1;
    ASSERT_TRUE(conn.ingressData(7, &byte, 1, false, false));
    ASSERT_EQ(receiver.violations.size(), 1u);
    EXPECT_EQ(receiver.violations[0], std::make_pair(std::string("control_stream_closed"), uint16_t{1000}));
    EXPECT_EQ(receiver.business, 0u);
}

TEST_F(StandaloneRelayTest, OwnerReportsFetchInterruptionOnlyAfterHeaderAndBeforeFin)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        void onFetchStreamInterrupted(StreamId stream, uint64_t request) override
        {
            interruptions.emplace_back(stream, request);
        }
        std::vector<std::pair<StreamId, uint64_t>> interruptions;
    } receiver;
    StandaloneTestConnection conn(100);
    conn.setIngressObserver(&receiver);
    setupIngress(conn);
    // FETCH stream type followed by request ID 128 encoded as a two-byte vi64.
    const uint8_t wire[] = {0x05, 0x80, 0x80};
    const auto size = sizeof(wire);
    for (const StreamId stream : {6, 10, 14})
        ASSERT_TRUE(conn.ingressStreamCreate(stream, MCUniStream, CreateDir::Passive, 4));
    ASSERT_TRUE(conn.ingressData(6, wire, size, false, false));
    ASSERT_TRUE(conn.ingressStreamClose(6));
    ASSERT_TRUE(conn.ingressData(10, wire, size, true, false));
    ASSERT_TRUE(conn.ingressStreamClose(10));
    ASSERT_TRUE(conn.ingressData(14, wire, size - 1, false, false));
    ASSERT_TRUE(conn.ingressStreamClose(14));
    EXPECT_EQ(receiver.interruptions, (std::vector<std::pair<StreamId, uint64_t>>{{6, 128}}));
}

TEST_F(StandaloneRelayTest, NativeRequestIdsAreUniqueAcrossStreamsAndAfterRejection)
{
    auto session = connectNative();
    for (uint64_t id : {4, 0, 2}) {
        nativeRequest(session, id + 8, {moq::Type::SUBSCRIBE, moq::Subscribe{id, name_}});
        ASSERT_TRUE(session->hasConnection());
        ASSERT_FALSE(service_.writes.empty());
        const auto& response = service_.writes.back();
        EXPECT_EQ(response.streamId, id + 8);
        EXPECT_TRUE(response.fin);
        moq::Message message;
        size_t n;
        ASSERT_EQ(kCodec.decodeMessage(response.bytes.data(), response.bytes.size(), message, n), ErrorCode::NO_ERROR);
        ASSERT_EQ(message.type, moq::Type::REQUEST_ERROR);
        EXPECT_EQ(std::get<moq::RequestError>(message.body).code, moq::RequestErrorCode::DOES_NOT_EXIST);
    }
    EXPECT_EQ(session->requests_.peerRangeCount(), 1u);
    nativeRequest(session, 18, {moq::Type::SUBSCRIBE, moq::Subscribe{2, name_}});
    EXPECT_FALSE(session->hasConnection());
    auto other = connectNative();
    nativeRequest(other, 8, {moq::Type::SUBSCRIBE, moq::Subscribe{1, name_}});
    EXPECT_FALSE(other->hasConnection());
}

TEST_F(StandaloneRelayTest, NativeCancellationOnlyDetachesItsRequest)
{
    auto publisher = connectNative();
    auto subscriber = connectNative();
    moq::Publish pub;
    pub.fullTrackName = name_;
    pub.trackAlias = 128;
    nativeRequest(publisher, 8, {moq::Type::PUBLISH, pub});
    nativeRequest(subscriber, 8, {moq::Type::SUBSCRIBE, moq::Subscribe{0, name_}});
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(track->subscribers_.size(), 1u);
    subscriber->onStreamClose(subscriber->connId(), 8, {});
    EXPECT_TRUE(track->subscribers_.empty());
    EXPECT_TRUE(subscriber->hasConnection());
    EXPECT_TRUE(subscriber->subTracks().empty());
    nativeRequest(subscriber, 10, {moq::Type::SUBSCRIBE, moq::Subscribe{2, name_}});
    ASSERT_EQ(track->subscribers_.size(), 1u);
    publisher->onStreamClose(publisher->connId(), 8, {});
    EXPECT_TRUE(publisher->hasConnection());
    EXPECT_TRUE(publisher->pubByAlias_.empty());
    EXPECT_TRUE(subscriber->subTracks().empty());
    ASSERT_FALSE(service_.writes.empty());
    const auto& last = service_.writes.back();
    EXPECT_EQ(last.streamId, 10u);
    EXPECT_TRUE(last.fin);
    ASSERT_FALSE(last.bytes.empty());
    EXPECT_EQ(last.bytes.front(), static_cast<uint8_t>(moq::Type::PUBLISH_DONE));
}

TEST_F(StandaloneRelayTest, NativeSubgroupUsesVi64AfterStreamClassification)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        void onObjectBegin(MediaStreamContext stream,
                           const SubgroupHeader& subgroup,
                           const SubgroupObjectHeader& object,
                           const SharedPayload& payload,
                           bool complete,
                           bool fin) override
        {
            EXPECT_FALSE(stream.beforeSetup);
            EXPECT_EQ(subgroup.trackAlias.value, 128u);
            EXPECT_EQ(subgroup.groupId, 100u);
            EXPECT_EQ(object.objectId, 256u);
            ++objects;
        }
        size_t objects = 0;
    } receiver;
    StandaloneTestConnection conn(100, QuicConnTypeQuicRaw);
    conn.setIngressObserver(&receiver);
    ASSERT_TRUE(conn.ingressStreamCreate(2, MCUniStream, CreateDir::Passive, 3));
    const uint8_t setup[] = {0xaf, 0, 0, 0};
    ASSERT_TRUE(conn.ingressData(2, setup, sizeof(setup), false, true));
    conn.bindInboundAlias(128, 1);
    ASSERT_TRUE(conn.ingressStreamCreate(6, MCUniStream, CreateDir::Passive, 3));
    // No priority, explicit subgroup ID. Split inside the alias.
    const uint8_t subgroup[] = {0x34, 0x80, 0x80, 100, 0, 0x81, 0, 1, 42};
    ASSERT_TRUE(conn.ingressData(6, subgroup, 2, false, true));
    ASSERT_TRUE(conn.ingressData(6, subgroup + 2, sizeof(subgroup) - 2, true, true));
    EXPECT_EQ(receiver.objects, 1u);
}

TEST_F(StandaloneRelayTest, NativeReplaysEarlyRequestsOnlyAfterCompleteSetup)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        std::vector<StreamId> messages;
        void onMoqMessage(StreamId id, moq::Message&&, size_t) override
        {
            messages.push_back(id);
        }
    } receiver;
    StandaloneTestConnection conn(100, QuicConnTypeQuicRaw);
    conn.setIngressObserver(&receiver);
    const uint8_t setup[] = {0xaf, 0, 0, 0};
    const uint8_t request[] = {0x0d, 0, 4, 0, 0, 0, 0};
    ASSERT_TRUE(conn.ingressStreamCreate(0, MCBidiStream, CreateDir::Passive, 4));
    ASSERT_TRUE(conn.ingressData(0, request, sizeof(request), false, true));
    ASSERT_TRUE(conn.ingressStreamCreate(2, MCUniStream, CreateDir::Passive, 4));
    ASSERT_TRUE(conn.ingressData(2, setup, 3, false, true));
    ASSERT_TRUE(conn.ingressStreamCreate(4, MCBidiStream, CreateDir::Passive, 4));
    ASSERT_TRUE(conn.ingressData(4, request, 2, false, true));
    ASSERT_TRUE(conn.ingressData(4, request + 2, sizeof(request) - 2, true, true));
    EXPECT_TRUE(receiver.messages.empty());
    ASSERT_TRUE(conn.ingressData(2, setup + 3, 1, false, true));
    EXPECT_EQ(receiver.messages, (std::vector<StreamId>{2, 0, 4}));
}

TEST_F(StandaloneRelayTest, NativeDropsExpiredOrOversizedEarlyRequests)
{
    for (bool expire : {false, true}) {
        StandaloneTestService::Ingress receiver;
        StandaloneTestConnection conn(100, QuicConnTypeQuicRaw);
        conn.setIngressObserver(&receiver);
        ASSERT_TRUE(conn.ingressStreamCreate(5, MCBidiStream, CreateDir::Passive, 4));
        const uint8_t first = 0x0d;
        ASSERT_TRUE(conn.ingressData(5, &first, 1, false, true));
        EXPECT_EQ(conn.closedResponseStreams, 0u);
        if (expire) {
            conn.scanIdleStreams(std::chrono::steady_clock::now() + std::chrono::minutes(1));
        }
        else {
            std::vector<uint8_t> bytes(kCodec.maxMessageSize());
            ASSERT_TRUE(conn.ingressData(5, bytes.data(), bytes.size(), false, true));
        }
        EXPECT_EQ(conn.closedResponseStreams, 1u);
        EXPECT_FALSE(conn.isClosed());
    }
}

TEST_F(StandaloneRelayTest, NativeEarlyRequestsShareOneBudgetAndReleaseItOnClose)
{
    StandaloneTestService::Ingress receiver;
    StandaloneTestConnection conn(100, QuicConnTypeQuicRaw);
    conn.setIngressObserver(&receiver);
    for (StreamId id : {0, 4, 5})
        ASSERT_TRUE(conn.ingressStreamCreate(id, MCBidiStream, CreateDir::Passive, 4));
    const std::vector<uint8_t> bytes(kCodec.maxMessageSize());
    ASSERT_TRUE(conn.ingressData(0, bytes.data(), bytes.size(), false, true));
    ASSERT_TRUE(conn.ingressStreamClose(0));
    ASSERT_TRUE(conn.ingressData(5, bytes.data(), 1, false, true));
    ASSERT_TRUE(conn.ingressData(4, bytes.data(), bytes.size() - 1, false, true));
    EXPECT_EQ(conn.closedResponseStreams, 0u);
    ASSERT_TRUE(conn.ingressData(5, bytes.data(), 1, false, true));
    EXPECT_EQ(conn.closedResponseStreams, 1u);
    EXPECT_FALSE(conn.isClosed());
}

TEST_F(StandaloneRelayTest, NativeControlAndRequestStreamLifetimes)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        std::vector<std::pair<StreamId, moq::Type>> messages;
        size_t failures = 0;
        void onMoqMessage(StreamId id, moq::Message&& message, size_t) override
        {
            messages.emplace_back(id, message.type);
        }
        void onProtocolViolation(uint64_t, StreamId, bool, const char*, uint16_t) override
        {
            ++failures;
        }
    } receiver;
    StandaloneTestConnection conn(100, QuicConnTypeQuicRaw);
    conn.setIngressObserver(&receiver);
    ASSERT_TRUE(conn.ingressStreamCreate(2, MCUniStream, CreateDir::Passive, 3));
    ASSERT_TRUE(conn.ingressStreamCreate(3, MCBidiStream, CreateDir::Passive, 3));
    const uint8_t setup[] = {0xaf, 0, 0, 0};
    const uint8_t request[] = {0x0d, 0, 4, 0, 0, 0, 0};
    ASSERT_TRUE(conn.ingressData(2, setup, 1, false, true));
    ASSERT_TRUE(conn.ingressData(3, request, sizeof(request), true, true));
    EXPECT_TRUE(receiver.messages.empty());
    ASSERT_TRUE(conn.ingressStreamClose(3));
    ASSERT_TRUE(conn.ingressData(2, setup + 1, 3, false, true));
    ASSERT_TRUE(conn.ingressStreamCreate(4, MCBidiStream, CreateDir::Passive, 3));
    ASSERT_TRUE(conn.ingressData(4, request, 2, false, true));
    ASSERT_TRUE(conn.ingressStreamClose(4));
    ASSERT_TRUE(conn.ingressStreamCreate(6, MCBidiStream, CreateDir::Passive, 3));
    ASSERT_TRUE(conn.ingressData(6, request, sizeof(request), true, true));
    ASSERT_TRUE(conn.ingressStreamClose(6));
    EXPECT_EQ(receiver.failures, 0u);
    EXPECT_EQ(receiver.messages, (std::vector<std::pair<StreamId, moq::Type>>{{2, moq::Type::SETUP}, {6, moq::Type::TRACK_STATUS}}));
    ASSERT_TRUE(conn.ingressStreamClose(2));
    EXPECT_EQ(receiver.failures, 1u);
}

TEST_F(StandaloneRelayTest, NativeRejectsMisplacedSetupAndRepeatedControl)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        size_t failures = 0;
        void onProtocolViolation(uint64_t, StreamId, bool, const char*, uint16_t) override
        {
            ++failures;
        }
    };
    for (StreamId id : {2, 3, 4}) {
        Receiver receiver;
        StandaloneTestConnection conn(100, QuicConnTypeQuicRaw);
        conn.setIngressObserver(&receiver);
        const uint8_t setup[] = {0xaf, 0, 0, 0};
        ASSERT_TRUE(conn.ingressStreamCreate(2, MCUniStream, CreateDir::Passive, 3));
        ASSERT_TRUE(conn.ingressData(2, setup, sizeof(setup), false, true));
        if (id != 2) {
            ASSERT_TRUE(conn.ingressStreamCreate(id, id == 3 ? MCBidiStream : MCUniStream, CreateDir::Passive, 3));
        }
        ASSERT_TRUE(conn.ingressData(id, setup, sizeof(setup), false, false));
        EXPECT_EQ(receiver.failures, 1u);
    }
}

TEST_F(StandaloneRelayTest, OwnerDecodesWebTransportSetupOnUnidirectionalStream)
{
    struct Receiver : StandaloneTestService::Ingress
    {
        void onMoqMessage(StreamId stream, moq::Message&&, size_t) override
        {
            setupStream = stream;
        }
        void onStreamData(uint64_t, StreamId, const uint8_t*, size_t, bool, bool) override
        {
            ++rawCallbacks;
        }
        std::optional<StreamId> setupStream;
        size_t rawCallbacks = 0;
    } receiver;
    StandaloneTestConnection conn(100);
    conn.setIngressObserver(&receiver);
    const uint8_t setup[] = {0xaf, 0, 0, 0};
    ASSERT_TRUE(conn.ingressStreamCreate(1, MCUniStream, CreateDir::Passive, 4));
    ASSERT_TRUE(conn.ingressData(1, setup, sizeof(setup), false, true));
    EXPECT_EQ(receiver.setupStream, 1u);
    EXPECT_EQ(receiver.rawCallbacks, 0u);
}

TEST_F(StandaloneRelayTest, QueuedSubgroupCannotAttachToReplacementWithSameAlias)
{
    auto publisher = connect();
    publish(publisher, 10);
    const auto firstPublication = publisher->pubByAlias_.at(3).publicationId;
    auto* conn = service_.connections.at(publisher->connId());
    ASSERT_TRUE(conn->ingressStreamCreate(6, MCUniStream, CreateDir::Passive, relay_->moqStreamLimit()));

    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    subgroup.trackAlias = TrackAlias(3);
    uint8_t wire[64]{};
    const auto size = kCodec.encodeSubgroupHeader(wire, sizeof(wire), subgroup);
    ASSERT_GT(size, 0);
    struct QueuedBegin : StandaloneTestService::Ingress
    {
        void onSubgroupBegin(MediaStreamContext stream, const SubgroupHeader& header, const SubgroupOptions& options, uint64_t publication) override
        {
            events.emplace_back([=](ConnectionObserver& observer) { observer.onSubgroupBegin(stream, header, options, publication); });
        }
        std::vector<std::function<void(ConnectionObserver&)>> events;
    } queued;
    conn->setIngressObserver(&queued);
    ASSERT_TRUE(conn->ingressData(6, wire, size, false, false));
    conn->setIngressObserver(&service_.ingress.at(publisher->connId()));
    ASSERT_EQ(queued.events.size(), 1u);

    moq::Publish replacement{};
    replacement.requestId = 4;
    replacement.fullTrackName = name_;
    replacement.trackAlias = TrackAlias(3);
    replacement.forward = true;
    publisher->onPublish(replacement, 20);
    ASSERT_NE(publisher->pubByAlias_.at(3).publicationId, firstPublication);
    ASSERT_EQ(publisher->pubByAlias_.at(3).requestId, replacement.requestId);
    queued.events.front()(*publisher);
    EXPECT_EQ(Session::ReceivedMedia::State::Ignored, publisher->mediaStreams_.at(6).state);
    publisher->onStreamClose(publisher->connId(), 6, {});
    EXPECT_EQ(0u, publisher->pubByAlias_.at(3).openStreamCount);
    EXPECT_EQ(publisher->pubByAlias_.at(3).startedStreamCount, 0u);
}

TEST_F(StandaloneRelayTest, OwnerClosesIdleIngressOnlyAboveThresholdAndCountsPartialReads)
{
    StandaloneTestConnection conn(100);
    StandaloneTestService::Ingress observer;
    conn.setIngressObserver(&observer);
    setupIngress(conn);
    const uint8_t type = 0x14;
    for (StreamId stream = 5; stream < 305; ++stream) {
        ASSERT_TRUE(conn.ingressStreamCreate(stream, MCUniStream, CreateDir::Passive, 400));
        ASSERT_TRUE(conn.ingressData(stream, &type, 1, false, false));
    }
    auto& media = conn.incomingMedia_.at(5);
    auto now = std::chrono::steady_clock::now();
    media.lastActive = now - std::chrono::seconds(30);
    conn.scanIdleStreams(now);
    EXPECT_EQ(conn.closedResponseStreams, 0u);

    ASSERT_TRUE(conn.ingressStreamCreate(305, MCUniStream, CreateDir::Passive, 400));
    ASSERT_TRUE(conn.ingressData(305, &type, 1, false, false));
    const uint8_t partialType = 0x80;
    ASSERT_TRUE(conn.ingressData(5, &partialType, 1, false, false));
    now = std::chrono::steady_clock::now();
    EXPECT_GT(media.lastActive, now - std::chrono::seconds(1));
    conn.scanIdleStreams(now);
    EXPECT_EQ(conn.closedResponseStreams, 0u);

    media.lastActive = now - std::chrono::seconds(30);
    conn.scanIdleStreams(now);
    EXPECT_EQ(conn.closedResponseStreams, 1u);
    EXPECT_EQ(conn.incomingMedia_.count(5), 1u);
    ASSERT_TRUE(conn.ingressStreamClose(5));
    EXPECT_EQ(conn.incomingMedia_.count(5), 0u);
}

TEST_F(StandaloneRelayTest, PublishDonePreservesLateSubgroupUntilFin)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    PublishDone done{};
    done.requestId = 2;
    done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
    done.streamCount = 1;
    publisher->onPublishDone(done);
    ASSERT_TRUE(publisher->pubTracks().count(2));
    ASSERT_TRUE(service_.connections.at(publisher->connId())->ingressStreamCreate(6, MCUniStream, CreateDir::Passive, relay_->moqStreamLimit()));

    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    subgroup.trackAlias = TrackAlias(3);
    uint8_t bytes[64]{};
    auto size = kCodec.encodeSubgroupHeader(bytes, sizeof(bytes), subgroup);
    ASSERT_GT(size, 0);
    receive(publisher, 6, bytes, size, false, false);
    ASSERT_TRUE(publisher->pubTracks().count(2));
    receive(publisher, 6, bytes, 0, true, false);
    EXPECT_FALSE(publisher->pubTracks().count(2));
    EXPECT_FALSE(relay_->namespaceTree_.findTrackPublisher(name_));
}

TEST_F(StandaloneRelayTest, PublishDoneCountsFinAndCloseOnceAndWaitsForTheLastStream)
{
    auto publisher = connect();
    publish(publisher);
    const auto publication = publisher->pubByAlias_.at(3).publicationId;
    SubgroupHeader group{};
    group.trackAlias = TrackAlias(3);
    publisher->onSubgroupBegin({6, false}, group, {}, publication);
    group.groupId = 1;
    publisher->onSubgroupBegin({10, false}, group, {}, publication);
    publisher->requestScheduler_ = [](auto, auto) {
        ADD_FAILURE() << "Both advertised streams have already started";
        return false;
    };
    PublishDone done{};
    done.requestId = 2;
    done.streamCount = 2;
    done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
    publisher->onPublishDone(done);
    ASSERT_TRUE(publisher->pubByAlias_.at(3).draining);

    group.groupId = 0;
    publisher->onEndOfStream({6, false}, group);
    publisher->onStreamClose(publisher->connId(), 6, {});
    ASSERT_TRUE(publisher->pubTracks().count(2));
    EXPECT_EQ(1u, publisher->pubByAlias_.at(3).openStreamCount);
    publisher->onStreamClose(publisher->connId(), 10, {});
    EXPECT_FALSE(publisher->pubTracks().count(2));
    EXPECT_TRUE(publisher->pubByAlias_.empty());
}

TEST_F(StandaloneRelayTest, PublishDoneTimerFailureKeepsOpenStreamUntilFin)
{
    auto publisher = connect();
    publish(publisher);
    const auto publication = publisher->pubByAlias_.at(3).publicationId;
    SubgroupHeader group{};
    group.trackAlias = TrackAlias(3);
    publisher->onSubgroupBegin({6, false}, group, {}, publication);
    int attempts = 0;
    publisher->requestScheduler_ = [&](auto delay, auto) {
        EXPECT_EQ(delay, std::chrono::seconds(2));
        ++attempts;
        return false;
    };
    PublishDone done{};
    done.requestId = 2;
    done.streamCount = 2;
    done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
    publisher->onPublishDone(done);
    publisher->onPublishDone(done);
    EXPECT_EQ(1, attempts);
    ASSERT_TRUE(publisher->pubByAlias_.at(3).draining);
    publisher->onSubgroupBegin({10, false}, group, {}, publication);
    publisher->onStreamClose(publisher->connId(), 10, {});
    ASSERT_TRUE(publisher->pubTracks().count(2));
    EXPECT_EQ(1u, publisher->pubByAlias_.at(3).openStreamCount);
    publisher->onEndOfStream({6, false}, group);
    EXPECT_FALSE(publisher->pubTracks().count(2));
}

TEST_F(StandaloneRelayTest, PublishDoneDeadlineProtectsOpenStreamAndReusedAlias)
{
    auto publisher = connect();
    publish(publisher);
    std::vector<std::function<void()>> timers;
    publisher->requestScheduler_ = [&](auto delay, auto callback) {
        EXPECT_EQ(delay, std::chrono::seconds(2));
        timers.push_back(std::move(callback));
        return true;
    };
    publisher->requestExecutor_ = [](auto event) {
        event();
        return true;
    };
    auto begin = [&](StreamId id) {
        auto* conn = service_.connections.at(publisher->connId());
        ASSERT_TRUE(conn->ingressStreamCreate(id, MCUniStream, CreateDir::Passive, relay_->moqStreamLimit()));
        SubgroupHeader subgroup{};
        subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
        subgroup.trackAlias = TrackAlias(3);
        uint8_t bytes[64]{};
        const auto size = kCodec.encodeSubgroupHeader(bytes, sizeof(bytes), subgroup);
        ASSERT_GT(size, 0);
        receive(publisher, id, bytes, size, false, false);
    };
    PublishDone done{};
    done.requestId = 2;
    done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
    done.streamCount = 1;
    publisher->onPublishDone(done);
    begin(6);
    receive(publisher, 6, nullptr, 0, true, false);
    ASSERT_FALSE(publisher->pubTracks().count(2));

    moq::Publish replacement{};
    replacement.requestId = 4;
    replacement.fullTrackName = name_;
    replacement.trackAlias = TrackAlias(3);
    replacement.forward = true;
    publisher->onPublish(replacement);
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    begin(10);
    done.requestId = 4;
    done.streamCount = 2;
    publisher->onPublishDone(done);
    ASSERT_EQ(timers.size(), 2u);
    service_.writes.clear();
    timers[0]();
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
    timers[1]();
    auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(signals.size(), 1u);
    EXPECT_EQ(signals[0].type, moq::Type::PUBLISH_DONE);
    EXPECT_TRUE(publisher->pubTracks().count(4));
    receive(publisher, 10, nullptr, 0, true, false);
    EXPECT_FALSE(publisher->pubTracks().count(4));
    EXPECT_EQ(outgoingSignals(subscriber).size(), 1u);
}

TEST_F(StandaloneRelayTest, DatagramUsesApplicationAliasBeforeTheOwnerReceivesTheBinding)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);

    DatagramObjectHeader sourceHeader;
    sourceHeader.trackAlias = TrackAlias(3);
    sourceHeader.groupId = 4;
    sourceHeader.objectId = 2;
    sourceHeader.priority = 17;
    const uint8_t payload[] = {0xaa, 0xbb, 0xcc};
    sourceHeader.length = sizeof(payload);
    uint8_t incoming[64];
    const auto incomingSize = kCodec.encodeDatagram(incoming, sizeof(incoming), sourceHeader, payload, sizeof(payload));
    ASSERT_GT(incomingSize, 0);
    auto& connection = *connections_.front();
    const auto publication = publisher->pubByAlias_.at(sourceHeader.trackAlias.value).publicationId;
    connection.unbindInboundAlias(sourceHeader.trackAlias.value, publication);
    ASSERT_TRUE(connection.ingressDatagram(incoming, incomingSize, false));

    const auto& encoded = connections_.back()->lastDatagram;
    ASSERT_FALSE(encoded.empty());
    DatagramObjectHeader actual;
    const auto headerLength = kCodec.decodeDatagram(encoded.data(), encoded.size(), actual);
    ASSERT_GT(headerLength, 0u);
    ASSERT_EQ(encoded.size(), headerLength + sizeof(payload));
    EXPECT_TRUE(std::equal(std::begin(payload), std::end(payload), encoded.begin() + headerLength));
    EXPECT_EQ(subscriber->subTracks().at(subscription().requestId).downstreamAlias, actual.trackAlias);
    EXPECT_EQ(sourceHeader.groupId, actual.groupId);
    EXPECT_EQ(sourceHeader.objectId, actual.objectId);

    connections_.back()->lastDatagram.clear();
    connection.bindInboundAlias(sourceHeader.trackAlias.value, publication + 1);
    ASSERT_TRUE(connection.ingressDatagram(incoming, incomingSize, false));
    EXPECT_TRUE(connections_.back()->lastDatagram.empty());
}

TEST_F(StandaloneRelayTest, DirectFetchCancelAbortsStreamAndIgnoresLateFin)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    const uint64_t requestId = *track->fetchers_[0].publisherRequestId;
    publisher->onFetchStreamBegin({9, false}, requestId);
    EXPECT_EQ(1u, track->removeFetchers(FetcherFilter::bySession(subscriber.get()), FetcherRemoveEvent::cancelled()));
    EXPECT_EQ(1u, connections_[1]->closedResponseStreams);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
    publisher->onFetchStreamEnd({9, false}, requestId);
    EXPECT_EQ(1u, connections_[1]->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, DirectFetchRangeSendFailureClearsBothContexts)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    const uint64_t requestId = *track->fetchers_[0].publisherRequestId;
    publisher->onFetchStreamBegin({9, false}, requestId);
    service_.closeStream(subscriber->connId(), 5);
    FetchObjectHeader gap;
    gap.type = FetchObjectHeader::Type::EndOfNonExistentRange;
    publisher->onFetchObjectHeader({9, false}, requestId, gap);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
}

TEST_F(StandaloneRelayTest, OnlyOpenedFillStreamsCountTowardTheSubscription)
{
    StandaloneTestConnection conn(100);
    ASSERT_GT(conn.relayFetchStreamBegin(6, GroupOrder::Default, 0), 0);
    ASSERT_GT(conn.relayFetchStreamBegin(6, GroupOrder::Default, 0), 0);
    // The test connection only allows one outgoing unidirectional stream.
    EXPECT_LT(conn.relayFetchStreamBegin(8, GroupOrder::Default, 0), 0);
    EXPECT_EQ(1u, conn.subscriptionStreamCount(0));
    conn.releaseSubgroups(0);
    EXPECT_EQ(0u, conn.subscriptionStreamCount(0));

    StandaloneTestConnection standalone(101);
    ASSERT_GT(standalone.relayFetchStreamBegin(0, GroupOrder::Default), 0);
    EXPECT_EQ(0u, standalone.subscriptionStreamCount(0));
}

TEST_F(StandaloneRelayTest, FetchLargePropertiesAndIndependentSendHistory)
{
    StandaloneTestConnection first(100);
    StandaloneTestConnection second(101);
    ASSERT_GT(first.relayFetchStreamBegin(6, GroupOrder::OldestFirst), 0);
    ASSERT_GT(second.relayFetchStreamBegin(6, GroupOrder::NewestFirst), 0);
    FetchObjectHeader object;
    object.groupId = 8;
    object.priority = 51;
    object.type = FetchObjectHeader::Type::Datagram;
    const std::string value(5000, 'p');
    object.properties = {{1, value}};
    ASSERT_GT(first.relayFetchObjectHeader(6, object), 0);
    object.properties.clear();
    object.groupId = 10;
    ASSERT_GT(first.relayFetchObjectHeader(6, object), 0);
    ASSERT_GT(second.relayFetchObjectHeader(6, object), 0);
    const auto& writes = first.responseStream_.pendingSends_;
    ASSERT_EQ(3u, writes.size());
    moq::FetchDecoder decoder(kCodec);
    ErrorCode error{};
    FetchObjectHeader decoded;
    const auto& bytes = *writes[1].payload;
    ASSERT_EQ(bytes.size(), decoder.decode(bytes.data(), bytes.size(), decoded, error));
    EXPECT_EQ(FetchObjectHeader::Type::Datagram, decoded.type);
    ASSERT_EQ(1u, decoded.properties.size());
    EXPECT_EQ(value, std::get<std::string>(decoded.properties.front().value));
    EXPECT_EQ((std::vector<uint8_t>{0x4c, 1, 0, 0}), *writes[2].payload);
    const auto& other = second.responseStream_.pendingSends_;
    ASSERT_EQ(2u, other.size());
    EXPECT_EQ((std::vector<uint8_t>{0x5c, 10, 0, 51, 0}), *other[1].payload);
    ASSERT_GT(first.relayFetchStreamEnd(6), 0);
    ASSERT_GT(second.relayFetchStreamEnd(6), 0);
}

TEST_F(StandaloneRelayTest, FetchEndDistinguishesAcceptedPayloadFinFromReset)
{
    const uint8_t payload = 11;
    StandaloneTestConnection completed(100);
    ASSERT_GT(completed.relayFetchStreamBegin(6, GroupOrder::Default), 0);
    ASSERT_GT(completed.relayFetchObjectPayload(6, &payload, 1, true), 0);
    completed.unregisterStream(&completed.responseStream_);
    EXPECT_GT(completed.relayFetchStreamEnd(6), 0);
    EXPECT_TRUE(completed.fetchSendStreams_.empty());
    const auto& writes = completed.responseStream_.pendingSends_;
    ASSERT_EQ(2u, writes.size());
    EXPECT_TRUE(writes.back().end);
    EXPECT_EQ((std::vector<uint8_t>{payload}), *writes.back().payload);

    StandaloneTestConnection reset(101);
    ASSERT_GT(reset.relayFetchStreamBegin(6, GroupOrder::Default), 0);
    reset.unregisterStream(&reset.responseStream_);
    EXPECT_LT(reset.relayFetchStreamEnd(6), 0);
    EXPECT_TRUE(reset.fetchSendStreams_.empty());
}

TEST_F(StandaloneRelayTest, FetchCancellationKeepsSameRequestOnOtherSessionUntilSendCompletes)
{
    auto publisher = connect();
    publish(publisher);
    auto first = connect();
    auto second = connect();
    auto track = startFetch(first);
    ASSERT_TRUE(track);
    ASSERT_EQ(track, startFetch(second));
    ASSERT_EQ(2u, track->fetchers_.size());
    ASSERT_TRUE(track->fetchers_.front().publisherRequestId);
    ASSERT_TRUE(track->fetchers_.back().publisherRequestId);
    const auto firstId = *track->fetchers_.front().publisherRequestId;
    const auto secondId = *track->fetchers_.back().publisherRequestId;
    ASSERT_NE(firstId, secondId);
    publisher->onFetchStreamBegin({10, false}, firstId);
    publisher->onFetchStreamBegin({14, false}, secondId);

    // Both downstream sessions used request 6. A late result must not touch its other owner.
    first->onFetchCancel({6});
    first->onFetchSendResult(6, false);
    publisher->onFetchStreamEnd({10, false}, firstId);
    publisher->onFetchStreamEnd({10, false}, secondId);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_EQ(second.get(), track->fetchers_.front().fetcherSession);
    EXPECT_FALSE(track->fetchers_.front().publisherStreamEnded);
    EXPECT_FALSE(publisher->fetchContexts().count(firstId));

    ASSERT_TRUE(publisher->requests_.streamId(secondId));
    publisher->onMoqMessage(publisher->requests_.streamId(secondId).value(), {moq::Type::FETCH_OK, moq::FetchOk{0, {1, 9}, {}}});
    publisher->onFetchStreamEnd({14, false}, secondId);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_TRUE(second->fetchContexts().count(6));
    second->onFetchSendResult(6, true);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(second->fetchContexts().empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
    EXPECT_EQ(track, relay_->namespaceTree_.findTrack(name_));
}

TEST_F(StandaloneRelayTest, FetchOwnerFailureCancelsPendingCompletion)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    const uint64_t requestId = *track->fetchers_[0].publisherRequestId;
    publisher->onFetchStreamBegin({9, false}, requestId);
    publisher->onFetchStreamEnd({9, false}, requestId);
    ASSERT_TRUE(track->fetchers_[0].publisherStreamEnded);

    ASSERT_TRUE(track->notifyFetchOk(publisher.get(), requestId, moq::FetchOk{0, {1, 1}, {}}));
    ASSERT_EQ(1u, track->fetchers_.size());

    subscriber->onFetchSendResult(6, false);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(subscriber->fetchContexts().empty());
    EXPECT_TRUE(publisher->fetchContexts().empty());
    subscriber->onFetchSendResult(6, true);
    EXPECT_TRUE(track->fetchers_.empty());
}

TEST_F(StandaloneRelayTest, PendingQueueOverflowClosesTruncatedMediaStream)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    const auto alias = track->subscribers_.at(0).downstreamAlias;
    ASSERT_TRUE(alias);
    auto& outgoing = connections_.back()->subgroups_;
    const SubgroupKey key{alias->value, 1, 0};
    outgoing[key] = 5;
    connections_.back()->responseStream_.subgroupKey_ = key;
    auto& stream = connections_.back()->responseStream_;
    SubgroupHeader subgroup{};
    subgroup.groupId = 1;
    subgroup.trackAlias = track->sourceAlias_;
    SubgroupObjectHeader header{};
    header.payloadLength = QuicStreamImpl::kMaxPendingSendBytes + 1;
    track->onObjectBegin(subgroup, header, copyObjectPayload(nullptr, 0), false, false);
    ASSERT_GT(stream.pendingBytes_, 0u);
    const std::vector<uint8_t> payload(QuicStreamImpl::kMaxPendingSendBytes - stream.pendingBytes_, 0x7a);
    track->onObjectPayload(subgroup, header, copyObjectPayload(payload.data(), payload.size()), false, false);
    ASSERT_EQ(QuicStreamImpl::kMaxPendingSendBytes, stream.pendingBytes_);
    const size_t acceptedWrites = stream.pendingSends_.size();
    const uint8_t byte = 0x7b;
    track->onObjectPayload(subgroup, header, copyObjectPayload(&byte, 1), false, false);
    EXPECT_TRUE(outgoing.empty());
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
    EXPECT_EQ(acceptedWrites, stream.pendingSends_.size());

    ++header.objectId;
    header.payloadLength = 1;
    track->onObjectBegin(subgroup, header, copyObjectPayload(&byte, 1), true, true);
    track->onEndOfStream(subgroup);
    EXPECT_EQ(acceptedWrites, stream.pendingSends_.size());
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
    EXPECT_TRUE(outgoing.empty());
}

TEST_F(StandaloneRelayTest, TerminalStatusQueueOverflowClosesUnfinishedStream)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    const auto alias = track->subscribers_.at(0).downstreamAlias;
    ASSERT_TRUE(alias);
    auto& outgoing = connections_.back()->subgroups_;
    const SubgroupKey key{alias->value, 1, 0};
    outgoing[key] = 5;
    connections_.back()->responseStream_.subgroupKey_ = key;
    auto& stream = connections_.back()->responseStream_;
    const std::vector<uint8_t> payload(QuicStreamImpl::kMaxPendingSendBytes, 0x7a);
    ASSERT_GT(stream.send({payload.data(), payload.size()}, false), 0);
    const size_t acceptedWrites = stream.pendingSends_.size();
    SubgroupHeader subgroup{};
    subgroup.groupId = 1;
    subgroup.trackAlias = track->sourceAlias_;
    SubgroupObjectHeader status{};
    status.objectStatus = ObjectStatus::END_OF_GROUP;
    track->onObjectStatus(subgroup, status);
    EXPECT_TRUE(outgoing.empty());
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
    EXPECT_EQ(acceptedWrites, stream.pendingSends_.size());
    track->onObjectStatus(subgroup, status);
    track->onEndOfStream(subgroup);
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, FailedEmptyFinClosesUnfinishedStreamExactlyOnce)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscribeTrack(subscriber, subscription());
    auto track = relay_->namespaceTree_.findTrack(name_);
    ASSERT_TRUE(track);
    const auto alias = track->subscribers_.at(0).downstreamAlias;
    ASSERT_TRUE(alias);
    auto& outgoing = connections_.back()->subgroups_;
    const SubgroupKey key{alias->value, 1, 0};
    outgoing[key] = 5;
    connections_.back()->responseStream_.subgroupKey_ = key;
    connections_.back()->responseStream_.markClosedFromCallback();
    SubgroupHeader subgroup{};
    subgroup.groupId = 1;
    subgroup.trackAlias = track->sourceAlias_;
    track->onEndOfStream(subgroup);
    EXPECT_TRUE(outgoing.empty());
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
    track->onEndOfStream(subgroup);
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, BlockedQueueOverflowReturnsFatalErrorWithoutChangingAcceptedWrites)
{
    StandaloneTestConnection connection(999);
    ScriptedStream stream(&connection);
    ASSERT_TRUE(stream.markActive());
    const auto limit = QuicStreamImpl::kMaxPendingSendBytes;
    auto payload = std::make_shared<const std::vector<uint8_t>>(limit, 0x7a);
    std::weak_ptr<const std::vector<uint8_t>> lifetime = payload;
    stream.results = {static_cast<ssize_t>(limit - 1), -XQC_EAGAIN};
    ASSERT_GT(stream.send(StreamData(payload), false), 0);
    EXPECT_EQ(limit, stream.bufferedBytes());
    const uint8_t byte = 0x7b;
    EXPECT_EQ(-XQC_ENOBUF, stream.send({&byte, 1}, false));
    ASSERT_EQ(1u, stream.pendingSends_.size());
    EXPECT_EQ(payload.get(), stream.pendingSends_.front().payload.get());
    EXPECT_FALSE(stream.pendingSends_.front().end);
    payload.reset();
    stream.markClosedFromCallback();
    EXPECT_TRUE(lifetime.expired());
    EXPECT_EQ(0u, stream.bufferedBytes());
}

TEST_F(StandaloneRelayTest, BizRoutesOnlyOnReadySameNameChannelsInTheSameRoom)
{
    auto alice = connectBiz();
    auto bob = connectBiz();
    auto breakoutBob = connectBiz();
    openBiz(alice, 3, FullTrackName{TrackNamespace({"room", "alice"}), "chat"});
    openBiz(bob, 3, FullTrackName{TrackNamespace({"room", "bob"}), "file"});
    openBiz(breakoutBob, 3, FullTrackName{TrackNamespace({"room", "breakout", "bob"}), "chat"});
    ASSERT_EQ(3u, service_.writes.size());
    ASSERT_EQ(BizMsgType::OPEN_OK, parseBiz(service_.writes.back()).type);

    service_.writes.clear();
    sendBiz(alice, 3, "*");
    sendBiz(alice, 3, "bob");
    EXPECT_TRUE(service_.writes.empty());

    openBiz(bob, 7, FullTrackName{TrackNamespace({"room", "bob"}), "chat"});
    ASSERT_TRUE(bob->bizSession().isChannelReady(7));
    service_.writes.clear();
    const auto queries = service_.connectionQueries;
    sendBiz(alice, 3, "*");
    sendBiz(alice, 3, "bob");
    EXPECT_EQ(queries, service_.connectionQueries);
    ASSERT_EQ(2u, service_.writes.size());
    for (const auto& write : service_.writes) {
        EXPECT_EQ(bob->connId(), write.connectionId);
        EXPECT_EQ(7u, write.streamId);
        const auto message = parseBiz(write);
        EXPECT_EQ(BizMsgType::DATA, message.type);
        EXPECT_EQ("alice", message.from);
        ASSERT_EQ(4u, message.payloadLength);
        EXPECT_EQ(255u, message.payload.get()[3]);
    }

    service_.writes.clear();
    closeBiz(bob, 7, 0);
    ASSERT_EQ(1u, service_.writes.size());
    const auto response = parseBiz(service_.writes.front());
    EXPECT_EQ(BizMsgType::CLOSE_OK, response.type);
    EXPECT_EQ(2u, response.finalMessageCount);
    EXPECT_TRUE(service_.writes.front().fin);
    EXPECT_FALSE(bob->bizSession().isChannelReady(7));
    EXPECT_TRUE(bob->bizSession().isChannelReady(3));

    service_.writes.clear();
    sendBiz(alice, 3, "bob");
    EXPECT_TRUE(service_.writes.empty());
    EXPECT_EQ(2u, bob->bizSession().streamCount());  // A peer CLOSE removes routing before transport teardown.
    bob->onStreamClose(bob->connId(), 7, {});
    EXPECT_EQ(1u, bob->bizSession().streamCount());
}

TEST_F(StandaloneRelayTest, BizOpenOkSubmitFailureDoesNotBindMemberOrLeaveARoute)
{
    auto alice = connectBiz();
    auto bob = connectBiz();
    openBiz(alice, 3, FullTrackName{TrackNamespace({"room", "alice"}), "chat"});
    service_.rejectedBizWrite = std::make_pair(bob->connId(), StreamId{3});
    openBiz(bob, 3, FullTrackName{TrackNamespace({"room", "wrong"}), "chat"});
    EXPECT_FALSE(bob->bizSession().isChannelReady(3));
    EXPECT_TRUE(bob->bizSession().member().empty());
    EXPECT_EQ(1u, service_.bizResets.count({bob->connId(), 3}));

    openBiz(bob, 7, FullTrackName{TrackNamespace({"room", "bob"}), "chat"});
    ASSERT_TRUE(bob->bizSession().isChannelReady(7));
    openBiz(bob, 11, FullTrackName{TrackNamespace({"room", "bob"}), "chat"});
    EXPECT_EQ(BidiErrorCode::ALREADY_EXISTS, parseBiz(service_.writes.back()).errorCode);
    openBiz(bob, 15, FullTrackName{TrackNamespace({"room", "wrong"}), "chat"});
    EXPECT_EQ(BidiErrorCode::INVALID_OPEN, parseBiz(service_.writes.back()).errorCode);

    service_.writes.clear();
    service_.rejectedBizWrite = std::make_pair(bob->connId(), StreamId{7});
    sendBiz(alice, 3, "bob");
    EXPECT_EQ(1u, service_.bizResets.count({bob->connId(), 7}));
    EXPECT_FALSE(bob->bizSession().isChannelReady(7));
    EXPECT_TRUE(alice->bizSession().isChannelReady(3));
    sendBiz(alice, 3, "bob");
    EXPECT_TRUE(service_.writes.empty());
}

TEST_F(StandaloneRelayTest, BizOpenAndCloseTimersFollowTheChannelPhase)
{
    auto session = connectBiz();
    openBiz(session, 3, FullTrackName{TrackNamespace({"room", "alice"}), "chat"});
    ASSERT_TRUE(session->bizSession().isChannelReady(3));
    session->bizSession().onChannelTimeout(3, true);
    EXPECT_TRUE(session->bizSession().isChannelReady(3));
    EXPECT_TRUE(service_.bizResets.empty());

    service_.bizStreams.emplace(session->connId(), 7);
    session->bizSession().ensureChannel(7);
    session->bizSession().onChannelTimeout(7, true);
    EXPECT_EQ(1u, service_.bizResets.count({session->connId(), 7}));

    closeBiz(session, 3, 0);
    session->bizSession().onChannelTimeout(3, false);
    EXPECT_EQ(1u, service_.bizResets.count({session->connId(), 3}));
    relay_->onConnectionDestroy(session->connId());
    EXPECT_EQ(0u, session->bizSession().streamCount());
    session->bizSession().onChannelTimeout(3, false);
}
TEST_F(StandaloneRelayTest, BizRejectsOpenBeforeSetupAndAfterGoAway)
{
    auto negotiating = connect(false);
    openBiz(negotiating, 3, FullTrackName{TrackNamespace({"room", "alice"}), "chat"});
    EXPECT_EQ(1u, service_.bizResets.count({negotiating->connId(), 3}));
    EXPECT_TRUE(negotiating->bizSession().member().empty());

    auto active = connectBiz();
    service_.bizStreams.emplace(active->connId(), 11);
    active->onStreamCreate(active->connId(), 11, MCBidiStream, CreateDir::Passive, false);
    sendBiz(active, 11, "*");
    const auto rejected = parseBiz(service_.writes.back());
    EXPECT_EQ(BizMsgType::OPEN_ERROR, rejected.type);
    EXPECT_EQ(BidiErrorCode::PROTOCOL_VIOLATION, rejected.errorCode);
    EXPECT_TRUE(service_.writes.back().fin);
    EXPECT_TRUE(active->bizSession().member().empty());

    openBiz(active, 3, FullTrackName{TrackNamespace({"room", "bob"}), "chat"});
    ASSERT_TRUE(active->bizSession().isChannelReady(3));
    active->sendGoAway(GoAway{});
    openBiz(active, 7, FullTrackName{TrackNamespace({"room", "bob"}), "file"});
    EXPECT_EQ(BidiErrorCode::INVALID_OPEN, parseBiz(service_.writes.back()).errorCode);
    EXPECT_TRUE(active->bizSession().isChannelReady(3));
    closeBiz(active, 3, 0);
    EXPECT_EQ(BizMsgType::CLOSE_OK, parseBiz(service_.writes.back()).type);
    EXPECT_FALSE(active->bizSession().isChannelReady(3));
}
}  // namespace
