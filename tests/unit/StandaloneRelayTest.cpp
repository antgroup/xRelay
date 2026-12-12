// SPDX-License-Identifier: MIT
#include "MoqRelay.h"
#include "MoqStream.h"
#include "quic_server/QuicStream.h"
#include "util/moq/QuicUtil.h"
#include <gtest/gtest.h>

#include <algorithm>
#include <future>
#include <set>

namespace {
class PendingTestStream : public QuicStreamImpl {
public:
    using QuicStreamImpl::QuicStreamImpl;
    bool markActive() override
    {
        return true;
    }
};

class StandaloneTestConnection : public MConnection {
public:
    // The draft-14 fixtures use the WebTransport adapter. Native tests select raw QUIC explicitly.
    explicit StandaloneTestConnection(uint64_t id, QuicConnType type = QuicConnTypeWt)
        : MConnection(id), type_(type), stream_(this, MCBidiStream), responseStream_(this, MCUniStream)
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
    void setObserver(MConnectionObserver* observer) override
    {
        observer_ = observer;
    }
    MConnectionObserver* getObserver() override
    {
        return observer_;
    }
    void close() override
    {
        closed_ = true;
    }
    bool isClosed() override
    {
        return closed_;
    }
    QuicEngineType engineType() override
    {
        return MStreamEngineTypeXquic;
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
    DatagramId sendDataGram(const uint8_t* data, size_t size) override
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
    bool doActivateStream(MStream*) override
    {
        return true;
    }
    void doCloseStream(MStream* stream) override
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
    MConnectionObserver* observer_ = nullptr;
    bool closed_ = false;
};

class StandaloneTestService : public QService {
public:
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
    std::unordered_map<uint64_t, MConnection*> connections;
    std::atomic<bool> rejectNextApplicationTask{false};
    bool start() override { return true; }
    void stop() override {}
    uint64_t connect(const QServiceConnConfig&) override { return 0; }
    void closeConnection(uint64_t id, uint16_t = 1000) override { if (connections.count(id)) connections.at(id)->close(); }
    bool isConnectionClosed(uint64_t id) override { return !connections.count(id) || connections.at(id)->isClosed(); }
    void setSessionReady(uint64_t) override {}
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
    ssize_t relayObjectHeader(uint64_t id, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override
    {
        return connections.at(id)->relayObjectHeader(subgroup, object);
    }
    ssize_t relayObjectStatus(uint64_t id, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) override
    {
        return connections.at(id)->relayObjectStatus(subgroup, object);
    }
    ssize_t relayObjectPayload(uint64_t id, const SubgroupHeader& subgroup, const uint8_t* data, size_t size, bool fin) override
    {
        return connections.at(id)->relayObjectPayload(subgroup, data, size, fin);
    }
    ssize_t relayEndOfStream(uint64_t id, const SubgroupHeader& subgroup) override
    {
        return connections.at(id)->relayEndOfStream(subgroup);
    }
    ssize_t relayDatagram(uint64_t id, const DatagramObjectHeader& header, const uint8_t* data, size_t size) override
    {
        return connections.at(id)->relayDatagram(header, data, size);
    }
    ssize_t relayFetchStreamBegin(uint64_t id, uint64_t requestId) override
    {
        return connections.at(id)->relayFetchStreamBegin(requestId);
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
    void relayFetchAbort(uint64_t id, uint64_t requestId) override
    {
        if (connections.count(id))
            connections.at(id)->relayFetchAbort(requestId);
    }
    std::optional<uint64_t> subgroupCount(uint64_t id, uint64_t alias) override
    {
        return connections.at(id)->subgroupCount(alias);
    }
    void releaseSubgroups(uint64_t id, uint64_t alias) override
    {
        connections.at(id)->releaseSubgroups(alias);
    }
    ssize_t sendStream(uint64_t id, StreamId sid, const uint8_t* data, size_t size, bool end) override {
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
    StreamId openStream(uint64_t id, MCStreamType type) override {
        return isConnectionClosed(id) ? 0 : connections.at(id)->openStream(type);
    }
    void closeStream(uint64_t id, StreamId sid) override
    {
        if (bizStreams.count({id, sid})) {
            bizResets.emplace(id, sid);
        }
        else if (connections.count(id)) {
            connections.at(id)->closeStream(sid);
        }
    }
    DatagramId sendDataGram(uint64_t id, const uint8_t* data, size_t size) override {
        return isConnectionClosed(id) ? static_cast<DatagramId>(-1) : connections.at(id)->sendDataGram(data, size);
    }
    bool canCreateNewOutgoingStream(uint64_t id, MCStreamType type) override {
        return !isConnectionClosed(id) && connections.at(id)->canCreateNewOutgoingStream(type);
    }
    size_t getConnectionCount() override { return connections.size(); }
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
    bool updateCert(const std::string&, const std::string&) override { return true; }
    void setLogLevel(int) override {}
};

class StandaloneRelayTest : public testing::Test {
protected:
    StandaloneTestService service_;
    MoqMsgWriter writer_;
    void SetUp() override
    {
        MoqLogger::instance().init(spdlog::level::off, "_standalone_test", "/tmp");
        RelayConfig config("");
        relay_ = std::make_shared<MoqRelay>(config);
        relay_->setQservice(&service_);
        name_.trackNamespace = TrackNamespace({"tenant", "app", "room", "publisher"});
        name_.trackName = "video";
    }
    void TearDown() override
    {
        relay_->worker_->stop();
        relay_->disconnectAllSessions();
        relay_.reset();
    }
    std::shared_ptr<MoqSession> connect(bool setup = true, QuicConnType type = QuicConnTypeWt)
    {
        const uint64_t id = connections_.size() + 101;
        connections_.push_back(std::make_unique<StandaloneTestConnection>(id, type));
        service_.connections[id] = connections_.back().get();
        connections_.back()->setIngressObserver(relay_.get());
        relay_->onConnectionCreate(id, type == QuicConnTypeWebSocket ? ConnectionType::WebSocket : ConnectionType::WebTransport);
        auto session = relay_->connMap_.at(id);
        connections_.back()->ingressStreamCreate(1, MCBidiStream, CreateDir::Passive, relay_->moqStreamLimit());
        session->handleStreamCreate(1, MCBidiStream, CreateDir::Passive);
        if (setup)
            session->onClientSetup(clientSetup());
        return session;
    }
    void receive(const std::shared_ptr<MoqSession>& session, StreamId id, const uint8_t* bytes, size_t size, bool fin, bool before)
    {
        auto* conn = service_.connections.at(session->getConnId());
        ASSERT_TRUE(conn->ingressData(id, bytes, size, fin, before));
    }
    ClientSetup clientSetup()
    {
        ClientSetup setup;
        setup.supportedVersions = {0xff00000E};
        return setup;
    }
    std::shared_ptr<MoqSession> connectBiz()
    {
        auto session = connect(false);
        auto setup = clientSetup();
        setup.params.insertParam(Parameter(PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION));
        session->onClientSetup(setup);
        return session;
    }
    void openBiz(const std::shared_ptr<MoqSession>& session, StreamId streamId, const FullTrackName& name)
    {
        service_.bizStreams.emplace(session->getConnId(), streamId);
        relay_->onStreamCreate(session->getConnId(), streamId, MCBidiStream, CreateDir::Passive, false);
        uint8_t bytes[1024];
        ErrorCode error = ErrorCode::NO_ERROR;
        const auto size = writer_.writeBizOpen(bytes, sizeof(bytes), name, error);
        ASSERT_GT(size, 2);
        relay_->onStreamData(session->getConnId(), streamId, bytes, 2, false, false);
        relay_->onStreamData(session->getConnId(), streamId, bytes + 2, size - 2, false, false);
    }
    void sendBiz(const std::shared_ptr<MoqSession>& session, StreamId streamId, const std::string& to)
    {
        const uint8_t payload[] = {0, 1, 2, 255};
        uint8_t bytes[1024];
        ErrorCode error = ErrorCode::NO_ERROR;
        const auto size = writer_.writeBizData(bytes, sizeof(bytes), "spoof", to, payload, sizeof(payload), error);
        ASSERT_GT(size, 0);
        relay_->onStreamData(session->getConnId(), streamId, bytes, size, false, false);
    }
    void closeBiz(const std::shared_ptr<MoqSession>& session, StreamId streamId, uint64_t finalCount)
    {
        uint8_t bytes[1024];
        ErrorCode error = ErrorCode::NO_ERROR;
        const auto size = writer_.writeBizClose(bytes, sizeof(bytes), BidiErrorCode::NO_ERROR, finalCount, "", error);
        ASSERT_GT(size, 0);
        relay_->onStreamData(session->getConnId(), streamId, bytes, size, true, false);
    }
    MoqBizMessage parseBiz(const StandaloneTestService::StreamWrite& write)
    {
        auto* start = write.bytes.data();
        auto* end = start + write.bytes.size();
        uint64_t type = 0;
        uint64_t length = 0;
        const auto typeBytes = QuicUtil::readVint(start, end, &type);
        EXPECT_GT(typeBytes, 0);
        if (typeBytes <= 0)
            return {};
        start += typeBytes;
        const auto lengthBytes = QuicUtil::readVint(start, end, &length);
        EXPECT_GT(lengthBytes, 0);
        if (lengthBytes <= 0)
            return {};
        start += lengthBytes;
        EXPECT_EQ(static_cast<uint64_t>(end - start), length);
        MoqBizParser parser;
        MoqBizMessage message;
        EXPECT_EQ(ErrorCode::NO_ERROR, parser.parseMessage(static_cast<MoqBizMsgType>(type), start, end - start, message));
        return message;
    }
    void publish(const std::shared_ptr<MoqSession>& session, uint64_t seqTimestamp = 0)
    {
        Publish publish;
        publish.requestId = 2;
        publish.fullTrackName = name_;
        publish.trackAlias = TrackAlias(3);
        publish.forward = true;
        if (seqTimestamp != 0)
            MoqUtil::upsertSeqTimestamp(publish.params, seqTimestamp);
        session->onPublish(publish);
    }
    std::vector<MoqSignalInfo> outgoingSignals(const std::shared_ptr<MoqSession>& session)
    {
        MoqControlStream parser(0xff00000E);
        std::vector<MoqSignalInfo> signals;
        for (const auto& write : service_.writes) {
            if (write.connectionId != session->getConnId() || write.streamId != 1)
                continue;
            const auto previousCount = signals.size();
            const auto result = parser.process(write.bytes.data(), write.bytes.size(), [&](MoqSignalInfo&& info, bool pending) {
                EXPECT_FALSE(pending);
                signals.push_back(std::move(info));
                return true;
            });
            EXPECT_EQ(MoqControlStream::ProcessResult::NeedInput, result);
            EXPECT_EQ(previousCount + 1, signals.size());
        }
        return signals;
    }
    Subscribe subscription()
    {
        Subscribe sub;
        sub.requestId = 4;
        sub.fullTrackName = name_;
        sub.forward = true;
        sub.locType = LocationType::LargestObject;
        return sub;
    }
    std::shared_ptr<Track> startFetch(const std::shared_ptr<MoqSession>& subscriber)
    {
        Fetch fetch;
        fetch.requestId = 6;
        fetch.fetchType = FetchType::Standalone;
        fetch.standalone = FetchStandalone{};
        fetch.standalone->fullTrackName = name_;
        fetch.standalone->startLocation = {1, 0};
        fetch.standalone->endLocation = {1, 9};
        relay_->onFetch(subscriber.get(), fetch);
        return relay_->namespaceManager_.findTrack(name_);
    }
    FullTrackName name_;
    std::vector<std::unique_ptr<StandaloneTestConnection>> connections_;
    std::shared_ptr<MoqRelay> relay_;
};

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
    session->handleStreamCreate(3, MCUniStream, CreateDir::Passive, true);
    EXPECT_EQ("websocket_before_setup", session->closeReasonCode());
    EXPECT_FALSE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, WebSocketRejectsQueuedPreSetupDataAfterReady)
{
    auto session = connect(false, QuicConnTypeWebSocket);
    uint8_t setup[1024];
    ErrorCode error = ErrorCode::NO_ERROR;
    MoqMsgWriter writer;
    const int size = writer.writeClientSetup(setup, sizeof(setup), clientSetup(), error);
    ASSERT_GT(size, 0);
    receive(session, 1, setup, size, false, true);
    ASSERT_TRUE(session->isSetupOk());
    const uint8_t data = 0;
    receive(session, 1, &data, 1, false, true);
    EXPECT_EQ("websocket_before_setup", session->closeReasonCode());
    EXPECT_FALSE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, WebSocketRejectsSetupWithPipelinedSignalBytes)
{
    auto session = connect(false, QuicConnTypeWebSocket);
    uint8_t data[1024];
    ErrorCode error = ErrorCode::NO_ERROR;
    MoqMsgWriter writer;
    const int size = writer.writeClientSetup(data, sizeof(data) - 1, clientSetup(), error);
    ASSERT_GT(size, 0);
    data[size] = 0;
    receive(session, 1, data, size + 1, false, true);
    EXPECT_EQ("websocket_before_setup", session->closeReasonCode());
    EXPECT_FALSE(session->hasConnection());
}

TEST_F(StandaloneRelayTest, SetupNeedsNoTicketAndIgnoresUntrustedToken)
{
    auto session = connect();
    ASSERT_TRUE(session->isSetupOk());
    auto another = connect(false);
    auto setup = clientSetup();
    setup.params.insertParam(Parameter(PARAM_KEY_AUTH_TOKEN, "not-a-ticket"));
    another->onClientSetup(setup);
    EXPECT_TRUE(another->isSetupOk());
}

TEST_F(StandaloneRelayTest, ConnectionLimitRejectsAndReleasesCapacity)
{
    relay_->config_.maxConnections_ = 1;
    auto first = connect();
    StandaloneTestConnection rejected(999);
    service_.connections[rejected.getConnId()] = &rejected;
    relay_->onConnectionCreate(rejected.getConnId(), ConnectionType::Quic);
    EXPECT_TRUE(rejected.isClosed());
    EXPECT_EQ(relay_->connMap_.size(), 1u);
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
    ASSERT_EQ(session->getPubTrack().size(), 1u);
    Publish extra;
    extra.requestId = 4;
    extra.trackAlias = TrackAlias(5);
    extra.fullTrackName = name_;
    extra.fullTrackName.trackName = "excess";
    session->onPublish(extra);
    EXPECT_FALSE(session->isSetupOk());
    EXPECT_FALSE(relay_->namespaceManager_.findTrack(extra.fullTrackName));
    EXPECT_EQ(session->getPubTrack().size(), 1u);
}

TEST_F(StandaloneRelayTest, PublicationCapacityIsReusableAfterPublishDone)
{
    relay_->config_.maxSessionResources_ = 1;
    auto session = connect();
    for (uint64_t id : {2u, 4u, 6u}) {
        Publish pub;
        pub.requestId = id;
        pub.trackAlias = TrackAlias(id + 1);
        pub.fullTrackName = name_;
        pub.forward = true;
        session->onPublish(pub);
        ASSERT_TRUE(session->isSetupOk());
        ASSERT_EQ(session->getPubTrack().size(), 1u);
        PublishDone done;
        done.requestId = id;
        done.statusCode = PublishDoneStatusCode::GOING_AWAY;
        session->onPublishDone(done);
        EXPECT_TRUE(session->getPubTrack().empty());
        EXPECT_FALSE(relay_->namespaceManager_.findTrack(name_));
    }
}

TEST_F(StandaloneRelayTest, SubscriptionCapacityIsReusableAfterUnsubscribe)
{
    auto publisher = connect();
    publish(publisher);
    relay_->config_.maxSessionResources_ = 1;
    auto subscriber = connect();
    subscriber->onSubscribe(subscription());
    ASSERT_EQ(subscriber->getSubTrack().size(), 1u);
    UnSubscribe unsubscribe;
    unsubscribe.requestId = 4;
    subscriber->onUnSubscribe(unsubscribe);
    ASSERT_TRUE(subscriber->getSubTrack().empty());
    auto again = subscription();
    again.requestId = 6;
    subscriber->onSubscribe(again);
    EXPECT_TRUE(subscriber->isSetupOk());
    EXPECT_EQ(subscriber->getSubTrack().size(), 1u);
    again.requestId = 8;
    subscriber->onSubscribe(again);
    EXPECT_FALSE(subscriber->isSetupOk());
    EXPECT_EQ(subscriber->getSubTrack().size(), 1u);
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
            ASSERT_GT(stream->send(payload.data(), payload.size(), false), 0);
        streams.push_back(std::move(stream));
    }
    QuicStreamImpl extra(&connection, MCUniStream);
    extra.setStreamId(200);
    connection.registerStream(&extra);
    EXPECT_EQ(extra.send(payload.data(), payload.size(), false), -XQC_ENOBUF);
    connection.unregisterStream(streams.back().get());
    streams.pop_back();
    EXPECT_GT(extra.send(payload.data(), payload.size(), false), 0);
    connection.unregisterStream(&extra);
    for (const auto& stream : streams)
        connection.unregisterStream(stream.get());
}

TEST_F(StandaloneRelayTest, EmptyPendingWritesHaveAnItemLimit)
{
    StandaloneTestConnection connection(999);
    QuicStreamImpl stream(&connection, MCUniStream);
    for (size_t i = 0; i < 1024; ++i)
        ASSERT_GT(stream.send(nullptr, 0, false), 0);
    EXPECT_EQ(stream.send(nullptr, 0, false), -XQC_ENOBUF);
    EXPECT_EQ(stream.pendingSends_.size(), 1024u);
}

TEST_F(StandaloneRelayTest, EmptyBlockedWritesHaveAnItemLimit)
{
    StandaloneTestConnection connection(999);
    QuicStreamImpl stream(&connection, MCUniStream);
    for (size_t i = 0; i < 1024; ++i)
        ASSERT_TRUE(stream.enqueueBlockedWrite(nullptr, 0, false));
    EXPECT_FALSE(stream.enqueueBlockedWrite(nullptr, 0, false));
    EXPECT_EQ(stream.blockedWrites_.size(), 1024u);
}

TEST_F(StandaloneRelayTest, ActivationStopsOnFirstSendFailure)
{
    StandaloneTestConnection connection(999);
    QuicStreamImpl stream(&connection, MCUniStream);
    const uint8_t data = 7;
    ASSERT_GT(stream.send(&data, 1, false), 0);
    ASSERT_GT(stream.send(&data, 1, true), 0);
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
    auto setup = clientSetup();
    setup.params.insertParam(Parameter(0xF1, "relay-peer"));
    setup.params.insertParam(Parameter(0xF3, "relay-id"));
    setup.params.insertParam(Parameter(PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION));
    session->onClientSetup(setup);
    EXPECT_TRUE(session->isSetupOk());
    EXPECT_TRUE(session->isBidiChannelEnabled());
    EXPECT_EQ(MoqSession::SessionRole::SdkClient, session->remoteRole_);
}

TEST_F(StandaloneRelayTest, RejectsRepeatedSetup)
{
    auto session = connect();
    session->onClientSetup(clientSetup());
    EXPECT_EQ("setup_repeated", session->closeReasonCode());
}

TEST_F(StandaloneRelayTest, LocalPublishSubscribeUnsubscribeAndPublisherDisconnect)
{
    auto publisher = connect();
    auto subscriber = connect();
    publish(publisher);
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(publisher.get(), track->publisher_.session);
    subscriber->onSubscribe(subscription());
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_EQ(subscriber.get(), track->subscribers_[0].session);
    EXPECT_TRUE(track->subscribers_[0].haveSentSubOk);
    EXPECT_EQ(RequestErrorCode::NO_ERROR, relay_->onUnSubscribe(subscriber.get(), name_, 4));
    EXPECT_TRUE(track->subscribers_.empty());
    relay_->onConnectionDestroy(connections_[0]->getConnId());
    EXPECT_EQ(nullptr, relay_->namespaceManager_.queryPublisher(name_));
}

TEST_F(StandaloneRelayTest, InitialForwardOffResumesAtTheNextObject)
{
    auto publisher = connect();
    auto paused = connect();
    auto active = connect();
    Publish publication{};
    publication.requestId = 2;
    publication.fullTrackName = name_;
    publication.trackAlias = TrackAlias(3);
    publication.forward = false;
    publisher->onPublish(publication);
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);

    auto subscribe = subscription();
    subscribe.forward = false;
    paused->onSubscribe(subscribe);
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_TRUE(track->subscribers_[0].haveSentSubOk);
    EXPECT_FALSE(track->publisher_.forward);

    active->onSubscribe(subscription());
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
    track->onObjectHeader(subgroup, object);
    track->onObjectPayload(subgroup, object, payload, 1, false, false);
    EXPECT_TRUE(pausedWrites.empty());

    SubscribeUpdate resume{};
    resume.requestId = subscribe.requestId + 2;
    resume.subscriptionRequestId = subscribe.requestId;
    resume.start = AbsoluteLocation{0, 0};
    resume.endGroup = 0;
    resume.forward = true;
    paused->onSubscribeUpdate(resume);

    track->onObjectPayload(subgroup, object, payload + 1, 1, true, false);
    EXPECT_TRUE(pausedWrites.empty());
    ASSERT_FALSE(connections_[2]->responseStream_.pendingSends_.empty());
    EXPECT_EQ(std::vector<uint8_t>({2}), connections_[2]->responseStream_.pendingSends_.back().data);

    SubgroupObjectHeader missing{};
    missing.objectId = 1;
    missing.objectStatus = ObjectStatus::OBJECT_NOT_EXIST;
    track->onObjectStatus(subgroup, missing);
    ASSERT_EQ(2u, pausedWrites.size());

    object.objectId = 2;
    track->onObjectHeader(subgroup, object);
    track->onObjectPayload(subgroup, object, payload, sizeof(payload), true, false);
    ASSERT_EQ(4u, pausedWrites.size());
    EXPECT_EQ(std::vector<uint8_t>({1, 2}), pausedWrites.back().data);
}

TEST_F(StandaloneRelayTest, MissingLocalPublisherFailsWithoutLeavingPendingInterests)
{
    auto subscriber = connect();
    subscriber->onSubscribe(subscription());
    EXPECT_TRUE(subscriber->getSubTrack().empty());
    EXPECT_EQ(nullptr, relay_->namespaceManager_.findTrack(name_));
    Fetch fetch;
    fetch.requestId = 6;
    fetch.fetchType = FetchType::Standalone;
    fetch.standalone = FetchStandalone{};
    fetch.standalone->fullTrackName = name_;
    fetch.standalone->startLocation = {1, 0};
    fetch.standalone->endLocation = {1, 9};
    relay_->onFetch(subscriber.get(), fetch);
    EXPECT_EQ(nullptr, relay_->namespaceManager_.findTrack(name_));
    EXPECT_TRUE(subscriber->getFetchTrack().empty());
}

TEST_F(StandaloneRelayTest, PublishedNamespaceRoutesSubscribeToUpstreamPublisher)
{
    auto publisher = connect();
    PublishNamespace publishNamespace;
    publishNamespace.requestId = 2;
    publishNamespace.trackNamespace = TrackNamespace({"tenant", "app"});
    publisher->onPublishNamespace(publishNamespace);

    ASSERT_EQ(publisher.get(), relay_->namespaceManager_.queryNamespacePublisher(name_.trackNamespace));
    ASSERT_EQ(1u, publisher->getPubNamespace().size());

    auto subscriber = connect();
    subscriber->onSubscribe(subscription());
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_EQ(nullptr, track->publisher_.session);
    EXPECT_FALSE(track->subscribers_[0].haveSentSubOk);

    const auto pending = publisher->requests_.find(1);
    ASSERT_TRUE(pending.has_value());
    const auto* upstream = std::get_if<MoqSession::SubscribeContext>(&pending->context);
    ASSERT_NE(nullptr, upstream);
    EXPECT_EQ(name_, upstream->subscribe.fullTrackName);

    SubscribeOk ok;
    ok.requestId = 1;
    ok.trackAlias = TrackAlias(7);
    ok.groupOrder = GroupOrder::OldestFirst;
    publisher->onSubscribeOk(ok);

    ASSERT_EQ(publisher.get(), track->publisher_.session);
    EXPECT_TRUE(track->subscribers_[0].haveSentSubOk);

    relay_->onConnectionDestroy(connections_[0]->getConnId());
    EXPECT_EQ(nullptr, relay_->namespaceManager_.queryNamespacePublisher(name_.trackNamespace));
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

    const auto publishers = relay_->namespaceManager_.queryNamespacePublishers(name_.trackNamespace);
    ASSERT_EQ(2u, publishers.size());
    EXPECT_NE(publishers.end(), std::find(publishers.begin(), publishers.end(), firstPublisher.get()));
    EXPECT_NE(publishers.end(), std::find(publishers.begin(), publishers.end(), secondPublisher.get()));
    EXPECT_EQ(secondPublisher.get(), relay_->namespaceManager_.queryNamespacePublisher(name_.trackNamespace));

    auto subscriber = connect();
    subscriber->onSubscribe(subscription());
    EXPECT_TRUE(firstPublisher->requests_.find(1).has_value());
    EXPECT_TRUE(secondPublisher->requests_.find(1).has_value());
    EXPECT_EQ(1u, subscriber->getSubTrack().size());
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
    const Subscribe subscribe = subscription();
    service_.writes.clear();
    subscriber->onSubscribe(subscribe);
    EXPECT_FALSE(prefixPublisher->requests_.find(1));
    ASSERT_TRUE(firstPublisher->requests_.find(1));
    ASSERT_TRUE(secondPublisher->requests_.find(1));

    firstPublisher->onRequestError({1, RequestErrorCode::TRACK_NOT_EXIST, ""}, MoqMsgType::SUBSCRIBE_ERROR);
    EXPECT_TRUE(outgoingSignals(subscriber).empty());

    SubscribeOk ok;
    ok.requestId = 1;
    ok.trackAlias = TrackAlias(7);
    ok.groupOrder = GroupOrder::OldestFirst;
    secondPublisher->onSubscribeOk(ok);
    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(1u, signals.size());
    ASSERT_EQ(MoqMsgType::SUBSCRIBE_OK, signals.front().type);
    EXPECT_EQ(subscribe.requestId, std::get<SubscribeOk>(signals.front().content).requestId);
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
    const Subscribe subscribe = subscription();
    service_.writes.clear();
    subscriber->onSubscribe(subscribe);
    ASSERT_TRUE(expire);
    ASSERT_TRUE(disconnectedPublisher->requests_.find(1));

    relay_->onConnectionDestroy(disconnectedPublisher->getConnId());
    EXPECT_FALSE(disconnectedPublisher->requests_.find(1));
    EXPECT_TRUE(outgoingSignals(subscriber).empty());
    expire();
    expire();

    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(1u, signals.size());
    ASSERT_EQ(MoqMsgType::SUBSCRIBE_ERROR, signals.front().type);
    const auto& error = std::get<RequestError>(signals.front().content);
    EXPECT_EQ(subscribe.requestId, error.requestId);
    EXPECT_EQ(RequestErrorCode::TIMEOUT, error.errorCode);
    EXPECT_TRUE(subscriber->getSubTrack().empty());
    EXPECT_EQ(nullptr, relay_->namespaceManager_.findTrack(name_));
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
    ASSERT_EQ(2u, relay_->namespaceManager_.queryNamespacePublishers(name_.trackNamespace).size());

    PublishNamespaceDone done;
    done.trackNamespace = first.trackNamespace;
    firstPublisher->onPublishNamespaceDone(done);

    const auto publishers = relay_->namespaceManager_.queryNamespacePublishers(name_.trackNamespace);
    ASSERT_EQ(1u, publishers.size());
    EXPECT_EQ(secondPublisher.get(), publishers.front());
    EXPECT_TRUE(firstPublisher->getPubNamespace().empty());
    EXPECT_EQ(1u, secondPublisher->getPubNamespace().size());
}

TEST_F(StandaloneRelayTest, FailedUpstreamSubscribeReturnsErrorAndRemovesDownstreamState)
{
    auto publisher = connect();
    PublishNamespace publishNamespace;
    publishNamespace.requestId = 2;
    publishNamespace.trackNamespace = TrackNamespace({"tenant", "app"});
    publisher->onPublishNamespace(publishNamespace);
    service_.closeStream(publisher->getConnId(), 1);

    auto subscriber = connect();
    subscriber->onSubscribe(subscription());

    EXPECT_TRUE(subscriber->getSubTrack().empty());
    EXPECT_EQ(nullptr, relay_->namespaceManager_.findTrack(name_));
    EXPECT_FALSE(publisher->requests_.find(1).has_value());
}

TEST_F(StandaloneRelayTest, NamespaceSubscriberReceivesLaterLocalPublisher)
{
    auto subscriber = connect();
    SubscribeNamespace ns;
    ns.requestId = 4;
    ns.trackNamespacePrefix = TrackNamespace({"tenant", "app", "room"});
    subscriber->onSubscribeNamespace(ns);
    ASSERT_EQ(1u, subscriber->getSubNamespace().size());
    auto publisher = connect();
    publish(publisher);
    PublishOk ok;
    ok.requestId = subscriber->requestId_ - 2;
    ok.forward = true;
    ok.locType = LocationType::LargestObject;
    subscriber->onPublishOk(ok);
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    EXPECT_EQ(subscriber.get(), track->subscribers_[0].session);
    EXPECT_TRUE(track->subscribers_[0].isNamespaceSubscribe);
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
    const auto pending = subscriber->requestId_ - 2;
    subscriber->onSubscribe(subscription());
    const auto alias = subscriber->channelMap_.at(name_.describe()).mockAlias;
    service_.writes.clear();
    PublishOk ok{};
    ok.requestId = pending;
    subscriber->onPublishOk(ok);
    const auto& channel = subscriber->channelMap_.at(name_.describe());
    EXPECT_EQ(channel.requestId, subscription().requestId);
    EXPECT_EQ(channel.mockAlias, alias);
    EXPECT_EQ(subscriber->getSubTrack().count(pending), 0u);
    const auto signals = outgoingSignals(subscriber);
    ASSERT_EQ(signals.size(), 1u);
    ASSERT_EQ(signals.front().type, MoqMsgType::PUBLISH_DONE);
    EXPECT_EQ(std::get<PublishDone>(signals.front().content).streamCount, 0u);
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
    directSubscriber->onSubscribe(subscription());
    PublishOk oldOk;
    oldOk.requestId = namespaceSubscriber->requestId_ - 2;
    oldOk.forward = true;
    oldOk.locType = LocationType::LargestObject;
    namespaceSubscriber->onPublishOk(oldOk);
    auto track = relay_->namespaceManager_.findTrack(name_);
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
    ASSERT_EQ(MoqMsgType::PUBLISH_DONE, directSignals[0].type);
    const auto& directDone = std::get<PublishDone>(directSignals[0].content);
    EXPECT_EQ(PublishDoneStatusCode::TRACK_ENDED, directDone.statusCode);
    EXPECT_EQ(4u, directDone.requestId);

    const auto namespaceSignals = outgoingSignals(namespaceSubscriber);
    ASSERT_EQ(2u, namespaceSignals.size());
    ASSERT_EQ(MoqMsgType::PUBLISH_DONE, namespaceSignals[0].type);
    const auto& namespaceDone = std::get<PublishDone>(namespaceSignals[0].content);
    EXPECT_EQ(PublishDoneStatusCode::TRACK_ENDED, namespaceDone.statusCode);
    EXPECT_EQ(oldOk.requestId, namespaceDone.requestId);
    ASSERT_EQ(MoqMsgType::PUBLISH, namespaceSignals[1].type);
    const auto& newPublish = std::get<Publish>(namespaceSignals[1].content);
    EXPECT_EQ(name_, newPublish.fullTrackName);
    EXPECT_NE(oldOk.requestId, newPublish.requestId);

    EXPECT_TRUE(publisher->getPubTrack().empty());
    EXPECT_EQ(1u, replacement->getPubTrack().size());
    EXPECT_TRUE(track->subscribers_.empty());
    EXPECT_TRUE(directSubscriber->getSubTrack().empty());
    EXPECT_TRUE(namespaceSubscriber->getSubTrack().empty());
    EXPECT_TRUE(directSubscriber->channelMap_.empty());
    EXPECT_TRUE(namespaceSubscriber->channelMap_.empty());
    EXPECT_EQ(1u, namespaceSubscriber->getSubNamespace().size());

    service_.writes.clear();
    relay_->onConnectionDestroy(publisher->getConnId());
    EXPECT_EQ(replacement.get(), track->publisher_.session);
    EXPECT_TRUE(outgoingSignals(directSubscriber).empty());
    EXPECT_TRUE(outgoingSignals(namespaceSubscriber).empty());

    auto again = subscription();
    again.requestId = 6;
    directSubscriber->onSubscribe(again);
    PublishOk newOk = oldOk;
    newOk.requestId = newPublish.requestId;
    namespaceSubscriber->onPublishOk(newOk);
    EXPECT_EQ(2u, track->subscribers_.size());
    EXPECT_EQ(1u, directSubscriber->getSubTrack().count(again.requestId));
    EXPECT_EQ(1u, namespaceSubscriber->getSubTrack().count(newOk.requestId));
    EXPECT_TRUE(directSubscriber->hasConnection());
    EXPECT_TRUE(namespaceSubscriber->hasConnection());
}

TEST_F(StandaloneRelayTest, FetchUsesLocalPublisherAndDisconnectClearsIt)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    Fetch fetch;
    fetch.requestId = 6;
    fetch.fetchType = FetchType::Standalone;
    fetch.standalone = FetchStandalone{};
    fetch.standalone->fullTrackName = name_;
    fetch.standalone->startLocation = {1, 0};
    fetch.standalone->endLocation = {1, 9};
    relay_->onFetch(subscriber.get(), fetch);
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_EQ(publisher.get(), track->fetchers_[0].publisherSession);
    EXPECT_EQ(subscriber.get(), track->fetchers_[0].fetcherSession);
    relay_->onConnectionDestroy(connections_[0]->getConnId());
    EXPECT_TRUE(track->fetchers_.empty());
}

TEST_F(StandaloneRelayTest, DirectFetchPayloadStatusAndFinBeforeOkPreserveLifecycle)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    const uint64_t requestId = *track->fetchers_[0].publisherRequestId;
    track->onFetchStreamBegin(requestId, 9);
    ASSERT_TRUE(track->fetchers_[0].fetcherStreamStarted);

    FetchObjectHeader header;
    header.groupId = 1;
    header.payloadLength = 3;
    const uint8_t payload[] = {1, 2, 3};
    track->onFetchObjectHeader(requestId, 9, header);
    track->onFetchObjectPayload(requestId, 9, header, payload, sizeof(payload), true, false);
    ASSERT_EQ(1u, track->fetchers_.size());
    header.objectId = 1;
    header.payloadLength = 0;
    header.objectStatus = ObjectStatus::END_OF_GROUP;
    track->onFetchObjectStatus(requestId, 9, header);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_EQ(5u, connections_.back()->fetchSendStreams_.at(6));
    track->onFetchStreamEnd(requestId, 9);
    track->onFetchStreamEnd(requestId, 9);
    ASSERT_EQ(1u, track->fetchers_.size());
    EXPECT_TRUE(track->fetchers_[0].publisherStreamEnded);
    EXPECT_FALSE(track->fetchers_[0].fetcherStreamEnded);
    relay_->onFetchSendResult(subscriber->getConnId(), 6, true);
    EXPECT_TRUE(track->fetchers_[0].fetcherStreamEnded);
    EXPECT_TRUE(connections_.back()->fetchSendStreams_.empty());

    // The owner opens one stream, uses the downstream request ID, and accepts one FIN.
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_EQ(5u, writes.size());
    EXPECT_EQ((std::vector<uint8_t>{static_cast<uint8_t>(StreamType::FETCH_HEADER), 6}), writes[0].data);
    EXPECT_FALSE(writes[0].end);
    EXPECT_FALSE(writes[1].data.empty());
    EXPECT_FALSE(writes[1].end);
    EXPECT_EQ(std::vector<uint8_t>({1, 2, 3}), writes[2].data);
    EXPECT_FALSE(writes[2].end);
    EXPECT_FALSE(writes[3].data.empty());
    EXPECT_FALSE(writes[3].end);
    EXPECT_TRUE(writes[4].data.empty());
    EXPECT_TRUE(writes[4].end);

    FetchOk ok;
    ok.requestId = requestId;
    ok.groupOrder = GroupOrder::OldestFirst;
    ok.endOfTrack = false;
    ok.endLocation = {1, 1};
    EXPECT_TRUE(track->notifyFetchOk(publisher.get(), ok));
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(subscriber->getFetchTrack().empty());
    EXPECT_TRUE(publisher->getFetchTrack().empty());
}

TEST_F(StandaloneRelayTest, DirectDatachannelFragmentsAreForwardedWithoutInspection)
{
    name_.trackName = "datachannel";
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscriber->onSubscribe(subscription());
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    auto& channel = subscriber->channelMap_.at(name_.describe());
    auto& outgoing = connections_.back()->subgroups_;
    const SubgroupKey key{channel.mockAlias.value, 1, 0};
    outgoing[key] = 5;
    connections_.back()->responseStream_.subgroupKey_ = key;
    SubgroupHeader subgroup{};
    subgroup.groupId = 1;
    subgroup.subGroupId = 0;
    subgroup.trackAlias = track->alias_;
    const uint8_t payload[] = {'{', '"', 't', '"', ':', '1', '}'};
    SubgroupObjectHeader header{};
    header.objectId = 0;
    header.payloadLength = sizeof(payload);
    track->onObjectHeader(subgroup, header);
    track->onObjectPayload(subgroup, header, payload, 2, false, false);
    EXPECT_EQ(2u, track->subscribers_[0].payloadSizeSum->load());
    track->onObjectPayload(subgroup, header, payload + 2, sizeof(payload) - 2, true, false);
    EXPECT_EQ(sizeof(payload), track->subscribers_[0].payloadSizeSum->load());
    const auto& writes = connections_.back()->responseStream_.pendingSends_;
    ASSERT_EQ(3u, writes.size());
    EXPECT_EQ(std::vector<uint8_t>(payload, payload + 2), writes[1].data);
    EXPECT_EQ(std::vector<uint8_t>(payload + 2, payload + sizeof(payload)), writes[2].data);
    track->onEndOfStream(subgroup);
    EXPECT_TRUE(outgoing.empty());
    EXPECT_EQ(0u, connections_.back()->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, ObjectCursorStartsAtAbsoluteIdAndTracksDownstreamGaps)
{
    auto session = connect();
    auto& connection = *connections_.back();
    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG_FIRST);
    subgroup.subGroupId = 2;
    subgroup.trackAlias = TrackAlias(7);
    SubgroupObjectHeader object{};
    object.payloadLength = 1;
    object.objectId = 33;
    ASSERT_GT(connection.relayObjectHeader(subgroup, object), 0);
    object.objectId = 37;
    ASSERT_GT(connection.relayObjectHeader(subgroup, object), 0);
    const auto& writes = connection.responseStream_.pendingSends_;
    ASSERT_EQ(writes.size(), 3u);
    ASSERT_GE(writes[0].data.size(), 4u);
    EXPECT_EQ(writes[0].data[0], static_cast<uint8_t>(StreamType::SUBGROUP_HEADER_SG));
    EXPECT_EQ(writes[0].data[3], 2);
    EXPECT_EQ(writes[1].data, (std::vector<uint8_t>{33, 1}));
    EXPECT_EQ(writes[2].data, (std::vector<uint8_t>{3, 1}));
}

TEST_F(StandaloneRelayTest, InboundSubgroupResumesFromFirstObjectAndStaysBoundToPublication)
{
    struct Receiver : QServiceObserver
    {
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
        void onSubgroupBegin(uint64_t, StreamId, const SubgroupHeader&, const SubgroupOptions&, uint64_t publication, bool) override
        {
            publications.push_back(publication);
        }
        void onObjectHeader(uint64_t, StreamId, const SubgroupHeader&, const SubgroupObjectHeader& object, bool) override
        {
            objects.push_back(object.objectId);
        }
        void
        onObjectPayload(uint64_t, StreamId, const SubgroupHeader&, const SubgroupObjectHeader&, const uint8_t* data, size_t size, bool, bool, bool)
            override
        {
            payload.insert(payload.end(), data, data + size);
        }
        std::vector<uint64_t> publications;
        std::vector<uint64_t> objects;
        std::vector<uint8_t> payload;
    } receiver;

    StandaloneTestConnection conn(100);
    conn.setIngressObserver(&receiver);
    ASSERT_TRUE(conn.ingressStreamCreate(6, MCUniStream, CreateDir::Passive, 4));

    MoqMsgWriter writer;
    writer.setVersion(kRelayMoqVersion);
    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    subgroup.trackAlias = TrackAlias(3);
    uint8_t wire[64]{};
    auto size = writer.writeSubgroupHeader(wire, sizeof(wire), subgroup);
    ASSERT_GT(size, 0);
    ASSERT_TRUE(conn.ingressData(6, wire, size, false, false));

    SubgroupObjectHeader object{};
    object.payloadLength = 2;
    size = writer.writeSubgroupObjectHeader(wire, sizeof(wire), subgroup, object);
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
    size = writer.writeSubgroupObjectHeader(wire, sizeof(wire), subgroup, object);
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
    const auto headerSize = writer.writeSubgroupHeader(wire, sizeof(wire), subgroup);
    ASSERT_GT(headerSize, 0);
    ASSERT_TRUE(conn.ingressData(10, wire, headerSize, false, false));
    EXPECT_EQ(receiver.publications, (std::vector<uint64_t>{1, 2}));
}

TEST_F(StandaloneRelayTest, CompleteSubgroupWaitsForAliasThroughTransportClose)
{
    struct Receiver : QServiceObserver
    {
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
        void onObjectHeader(uint64_t, StreamId, const SubgroupHeader&, const SubgroupObjectHeader& object, bool) override
        {
            EXPECT_EQ(0u, object.objectId);
            events.emplace_back("object");
        }
        void onEndOfStream(uint64_t, StreamId, const SubgroupHeader&, bool) override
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
        ASSERT_TRUE(conn.ingressStreamCreate(6, MCUniStream, CreateDir::Passive, 4));

        MoqMsgWriter writer;
        writer.setVersion(kRelayMoqVersion);
        SubgroupHeader subgroup{};
        subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
        subgroup.trackAlias = TrackAlias(3);
        uint8_t wire[64]{};
        const auto headerSize = writer.writeSubgroupHeader(wire, sizeof(wire), subgroup);
        ASSERT_GT(headerSize, 0);
        SubgroupObjectHeader object{};
        object.payloadLength = 1;
        const auto objectSize = writer.writeSubgroupObjectHeader(wire + headerSize, sizeof(wire) - headerSize, subgroup, object);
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

TEST_F(StandaloneRelayTest, WebSocketControlFinStopsFurtherOwnerIngress)
{
    struct Receiver : QServiceObserver
    {
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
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
    ASSERT_TRUE(conn.ingressStreamCreate(1, MCBidiStream, CreateDir::Passive, 4));
    ASSERT_TRUE(conn.ingressData(1, nullptr, 0, true, false));
    ASSERT_TRUE(conn.ingressStreamCreate(7, MCBidiStream, CreateDir::Passive, 4));
    const uint8_t byte = 1;
    ASSERT_TRUE(conn.ingressData(7, &byte, 1, false, false));
    ASSERT_EQ(receiver.violations.size(), 1u);
    EXPECT_EQ(receiver.violations[0], std::make_pair(std::string("signal_stream_closed"), uint16_t{1000}));
    EXPECT_EQ(receiver.business, 0u);
}

TEST_F(StandaloneRelayTest, OwnerReportsFetchInterruptionOnlyAfterHeaderAndBeforeFin)
{
    struct Receiver : QServiceObserver
    {
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
        void onFetchStreamInterrupted(uint64_t, StreamId stream, uint64_t request) override
        {
            interruptions.emplace_back(stream, request);
        }
        std::vector<std::pair<StreamId, uint64_t>> interruptions;
    } receiver;
    StandaloneTestConnection conn(100);
    conn.setIngressObserver(&receiver);
    MoqMsgWriter writer;
    writer.setVersion(kRelayMoqVersion);
    uint8_t wire[16]{};
    const auto size = writer.writeFetchHeader(wire, sizeof(wire), 0);
    ASSERT_GT(size, 1);
    for (const StreamId stream : {6, 10, 14})
        ASSERT_TRUE(conn.ingressStreamCreate(stream, MCUniStream, CreateDir::Passive, 4));
    ASSERT_TRUE(conn.ingressData(6, wire, size, false, false));
    ASSERT_TRUE(conn.ingressStreamClose(6));
    ASSERT_TRUE(conn.ingressData(10, wire, size, true, false));
    ASSERT_TRUE(conn.ingressStreamClose(10));
    ASSERT_TRUE(conn.ingressData(14, wire, size - 1, false, false));
    ASSERT_TRUE(conn.ingressStreamClose(14));
    EXPECT_EQ(receiver.interruptions, (std::vector<std::pair<StreamId, uint64_t>>{{6, 0}}));
}

TEST_F(StandaloneRelayTest, NativeSubgroupUsesVi64AfterStreamClassification)
{
    struct Receiver : QServiceObserver
    {
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
        void onObjectHeader(uint64_t, StreamId, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object, bool before) override
        {
            EXPECT_FALSE(before);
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

TEST_F(StandaloneRelayTest, NativeControlAndRequestStreamLifetimes)
{
    struct Receiver : QServiceObserver
    {
        std::vector<std::pair<StreamId, moq::Type>> messages;
        size_t failures = 0;
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
        void onMoqMessage(uint64_t, StreamId id, const moq::Message& message, size_t) override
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
    struct Receiver : QServiceObserver
    {
        size_t failures = 0;
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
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

TEST_F(StandaloneRelayTest, OwnerAdoptsActiveWebTransportControlWithoutCreateCallback)
{
    struct Receiver : QServiceObserver
    {
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
        void onServerSetup(uint64_t, StreamId stream, const ServerSetup&, bool) override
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
    MoqMsgWriter writer;
    writer.setVersion(kRelayMoqVersion);
    ServerSetup setup{};
    setup.selectedVersion = kRelayMoqVersion;
    uint8_t wire[64]{};
    ErrorCode error = ErrorCode::NO_ERROR;
    const auto size = writer.writeServerSetup(wire, sizeof(wire), setup, error);
    ASSERT_GT(size, 0);
    // The fixture registers stream 1 as an active WebTransport bidi shell, with no ingress create event.
    ASSERT_TRUE(conn.ingressData(1, wire, size, false, true));
    EXPECT_EQ(receiver.setupStream, 1u);
    EXPECT_EQ(receiver.rawCallbacks, 0u);
}

TEST_F(StandaloneRelayTest, QueuedSubgroupCannotAttachToReplacementWithSameAlias)
{
    auto publisher = connect();
    publish(publisher, 10);
    const auto firstPublication = publisher->trackMap_.at(3).publication;
    auto* conn = service_.connections.at(publisher->getConnId());
    ASSERT_TRUE(conn->ingressStreamCreate(6, MCUniStream, CreateDir::Passive, relay_->moqStreamLimit()));
    publisher->handleStreamCreate(6, MCUniStream, CreateDir::Passive, false);

    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    subgroup.trackAlias = TrackAlias(3);
    MoqMsgWriter writer;
    writer.setVersion(kRelayMoqVersion);
    uint8_t wire[64]{};
    const auto size = writer.writeSubgroupHeader(wire, sizeof(wire), subgroup);
    ASSERT_GT(size, 0);
    struct QueuedBegin : QServiceObserver
    {
        void onConnectionCreate(uint64_t, ConnectionType) override {}
        void onConnectionDestroy(uint64_t) override {}
        void onSubgroupBegin(uint64_t id,
                             StreamId stream,
                             const SubgroupHeader& header,
                             const SubgroupOptions& options,
                             uint64_t publication,
                             bool before) override
        {
            events.emplace_back([=](QServiceObserver& observer) { observer.onSubgroupBegin(id, stream, header, options, publication, before); });
        }
        std::vector<std::function<void(QServiceObserver&)>> events;
    } queued;
    conn->setIngressObserver(&queued);
    ASSERT_TRUE(conn->ingressData(6, wire, size, false, false));
    conn->setIngressObserver(relay_.get());
    ASSERT_EQ(queued.events.size(), 1u);

    Publish replacement{};
    replacement.requestId = 4;
    replacement.fullTrackName = name_;
    replacement.trackAlias = TrackAlias(3);
    replacement.forward = true;
    MoqUtil::upsertSeqTimestamp(replacement.params, 20);
    publisher->onPublish(replacement);
    ASSERT_NE(publisher->trackMap_.at(3).publication, firstPublication);
    ASSERT_EQ(publisher->trackMap_.at(3).requestId, replacement.requestId);
    queued.events.front()(*relay_);
    EXPECT_TRUE(publisher->recvStreams_.at(6).ignored);
    EXPECT_EQ(publisher->trackMap_.at(3).startedStreams, 0u);
}

TEST_F(StandaloneRelayTest, OwnerClosesIdleIngressOnlyAboveThresholdAndCountsPartialReads)
{
    StandaloneTestConnection conn(100);
    for (StreamId stream = 5; stream < 305; ++stream)
        ASSERT_TRUE(conn.ingressStreamCreate(stream, MCUniStream, CreateDir::Passive, 400));

    auto& media = conn.incomingMedia_.at(5);
    auto now = std::chrono::steady_clock::now();
    media.lastActive = now - std::chrono::seconds(30);
    conn.scanIdleStreams(now);
    EXPECT_EQ(conn.closedResponseStreams, 0u);

    ASSERT_TRUE(conn.ingressStreamCreate(305, MCUniStream, CreateDir::Passive, 400));
    conn.setIngressObserver(relay_.get());
    const uint8_t partialType = 0x40;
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
    subscriber->onSubscribe(subscription());
    PublishDone done{};
    done.requestId = 2;
    done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
    done.streamCount = 1;
    publisher->onPublishDone(done);
    ASSERT_TRUE(publisher->getPubTrack().count(2));
    ASSERT_TRUE(service_.connections.at(publisher->getConnId())->ingressStreamCreate(6, MCUniStream, CreateDir::Passive, relay_->moqStreamLimit()));
    publisher->handleStreamCreate(6, MCUniStream, CreateDir::Passive, false);

    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
    subgroup.trackAlias = TrackAlias(3);
    uint8_t bytes[64]{};
    MoqMsgWriter writer;
    writer.setVersion(0xff00000e);
    int size = writer.writeSubgroupHeader(bytes, sizeof(bytes), subgroup);
    ASSERT_GT(size, 0);
    receive(publisher, 6, bytes, size, false, false);
    ASSERT_TRUE(publisher->getPubTrack().count(2));
    receive(publisher, 6, bytes, 0, true, false);
    EXPECT_FALSE(publisher->getPubTrack().count(2));
    EXPECT_FALSE(relay_->namespaceManager_.queryPublisher(name_));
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
        auto* conn = service_.connections.at(publisher->getConnId());
        ASSERT_TRUE(conn->ingressStreamCreate(id, MCUniStream, CreateDir::Passive, relay_->moqStreamLimit()));
        publisher->handleStreamCreate(id, MCUniStream, CreateDir::Passive, false);
        SubgroupHeader subgroup{};
        subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG);
        subgroup.trackAlias = TrackAlias(3);
        uint8_t bytes[64]{};
        MoqMsgWriter writer;
        writer.setVersion(0xff00000e);
        const int size = writer.writeSubgroupHeader(bytes, sizeof(bytes), subgroup);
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
    ASSERT_FALSE(publisher->getPubTrack().count(2));

    Publish replacement{};
    replacement.requestId = 4;
    replacement.fullTrackName = name_;
    replacement.trackAlias = TrackAlias(3);
    replacement.forward = true;
    publisher->onPublish(replacement);
    auto subscriber = connect();
    subscriber->onSubscribe(subscription());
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
    EXPECT_EQ(signals[0].type, MoqMsgType::PUBLISH_DONE);
    EXPECT_TRUE(publisher->getPubTrack().count(4));
    receive(publisher, 10, nullptr, 0, true, false);
    EXPECT_FALSE(publisher->getPubTrack().count(4));
    EXPECT_EQ(outgoingSignals(subscriber).size(), 1u);
}

TEST_F(StandaloneRelayTest, DatagramUsesApplicationAliasBeforeTheOwnerReceivesTheBinding)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscriber->onSubscribe(subscription());
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);

    DatagramObjectHeader sourceHeader;
    sourceHeader.trackAlias = TrackAlias(3);
    sourceHeader.groupId = 4;
    sourceHeader.objectId = 2;
    sourceHeader.priority = 17;
    const uint8_t payload[] = {0xaa, 0xbb, 0xcc};
    sourceHeader.length = sizeof(payload);
    MoqMsgWriter writer;
    writer.setVersion(kRelayMoqVersion);
    uint8_t incoming[64];
    const int incomingSize = writer.writeDatagramObject(incoming, sizeof(incoming), sourceHeader, payload, sizeof(payload));
    ASSERT_GT(incomingSize, 0);
    auto& connection = *connections_.front();
    const auto publication = publisher->trackMap_.at(sourceHeader.trackAlias.value).publication;
    connection.unbindInboundAlias(sourceHeader.trackAlias.value, publication);
    ASSERT_TRUE(connection.ingressDatagram(incoming, incomingSize, false));

    const auto& encoded = connections_.back()->lastDatagram;
    ASSERT_FALSE(encoded.empty());
    uint64_t type = 0;
    const int typeLength = QuicUtil::readVint(encoded.data(), encoded.data() + encoded.size(), &type);
    ASSERT_GT(typeLength, 0);
    DatagramObjectHeader actual;
    ErrorCode code = ErrorCode::NO_ERROR;
    MoqMsgParser parser;
    parser.setVersion(0xff00000E);
    const int headerLength = parser.parseDatagramObjectHeader(encoded.data() + typeLength,
                                                               encoded.size() - typeLength,
                                                               static_cast<DatagramType>(type),
                                                               actual,
                                                               code);
    ASSERT_GT(headerLength, 0);
    EXPECT_EQ(ErrorCode::NO_ERROR, code);
    EXPECT_EQ(subscriber->channelMap_.at(name_.describe()).mockAlias.value, actual.trackAlias.value);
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
    track->onFetchStreamBegin(requestId, 9);
    EXPECT_EQ(1u, track->removeFetchers(FetcherFilter::bySession(subscriber.get()), FetcherRemoveEvent::cancelled()));
    EXPECT_EQ(1u, connections_[1]->closedResponseStreams);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(subscriber->getFetchTrack().empty());
    EXPECT_TRUE(publisher->getFetchTrack().empty());
    track->onFetchStreamEnd(requestId, 9);
    EXPECT_EQ(1u, connections_[1]->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, DirectFetchStatusSendFailureClearsBothContexts)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    auto track = startFetch(subscriber);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->fetchers_.size());
    const uint64_t requestId = *track->fetchers_[0].publisherRequestId;
    track->onFetchStreamBegin(requestId, 9);
    service_.closeStream(subscriber->getConnId(), 5);
    FetchObjectHeader status;
    status.objectStatus = ObjectStatus::OBJECT_NOT_EXIST;
    track->onFetchObjectStatus(requestId, 9, status);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(subscriber->getFetchTrack().empty());
    EXPECT_TRUE(publisher->getFetchTrack().empty());
}

TEST_F(StandaloneRelayTest, FetchEndDistinguishesAcceptedPayloadFinFromReset)
{
    const uint8_t payload = 11;
    StandaloneTestConnection completed(100);
    ASSERT_GT(completed.relayFetchStreamBegin(6), 0);
    ASSERT_GT(completed.relayFetchObjectPayload(6, &payload, 1, true), 0);
    completed.unregisterStream(&completed.responseStream_);
    EXPECT_GT(completed.relayFetchStreamEnd(6), 0);
    EXPECT_TRUE(completed.fetchSendStreams_.empty());
    const auto& writes = completed.responseStream_.pendingSends_;
    ASSERT_EQ(2u, writes.size());
    EXPECT_TRUE(writes.back().end);
    EXPECT_EQ((std::vector<uint8_t>{payload}), writes.back().data);

    StandaloneTestConnection reset(101);
    ASSERT_GT(reset.relayFetchStreamBegin(6), 0);
    reset.unregisterStream(&reset.responseStream_);
    EXPECT_LT(reset.relayFetchStreamEnd(6), 0);
    EXPECT_TRUE(reset.fetchSendStreams_.empty());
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
    track->onFetchStreamBegin(requestId, 9);
    track->onFetchStreamEnd(requestId, 9);
    ASSERT_TRUE(track->fetchers_[0].publisherStreamEnded);

    FetchOk ok;
    ok.requestId = requestId;
    ok.endLocation = {1, 1};
    ASSERT_TRUE(track->notifyFetchOk(publisher.get(), ok));
    ASSERT_EQ(1u, track->fetchers_.size());

    relay_->onFetchSendResult(subscriber->getConnId(), 6, false);
    EXPECT_TRUE(track->fetchers_.empty());
    EXPECT_TRUE(subscriber->getFetchTrack().empty());
    EXPECT_TRUE(publisher->getFetchTrack().empty());
    relay_->onFetchSendResult(subscriber->getConnId(), 6, true);
    EXPECT_TRUE(track->fetchers_.empty());
}

TEST_F(StandaloneRelayTest, PendingQueueOverflowClosesTruncatedMediaStream)
{
    auto publisher = connect();
    publish(publisher);
    auto subscriber = connect();
    subscriber->onSubscribe(subscription());
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);
    ASSERT_EQ(1u, track->subscribers_.size());
    auto& channel = subscriber->channelMap_.at(name_.describe());
    auto& outgoing = connections_.back()->subgroups_;
    const SubgroupKey key{channel.mockAlias.value, 1, 0};
    outgoing[key] = 5;
    connections_.back()->responseStream_.subgroupKey_ = key;
    auto& stream = connections_.back()->responseStream_;
    SubgroupHeader subgroup{};
    subgroup.groupId = 1;
    subgroup.trackAlias = track->alias_;
    SubgroupObjectHeader header{};
    header.payloadLength = QuicStreamImpl::kMaxPendingSendBytes + 1;
    track->onObjectHeader(subgroup, header);
    ASSERT_GT(stream.pendingBytes_, 0u);
    const std::vector<uint8_t> payload(QuicStreamImpl::kMaxPendingSendBytes - stream.pendingBytes_, 0x7a);
    track->onObjectPayload(subgroup, header, payload.data(), payload.size(), false, false);
    ASSERT_EQ(QuicStreamImpl::kMaxPendingSendBytes, stream.pendingBytes_);
    const size_t acceptedWrites = stream.pendingSends_.size();
    const uint8_t byte = 0x7b;
    track->onObjectPayload(subgroup, header, &byte, 1, false, false);
    EXPECT_TRUE(outgoing.empty());
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
    EXPECT_EQ(acceptedWrites, stream.pendingSends_.size());

    ++header.objectId;
    header.payloadLength = 1;
    track->onObjectHeader(subgroup, header);
    track->onObjectPayload(subgroup, header, &byte, 1, true, true);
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
    subscriber->onSubscribe(subscription());
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);
    auto& channel = subscriber->channelMap_.at(name_.describe());
    auto& outgoing = connections_.back()->subgroups_;
    const SubgroupKey key{channel.mockAlias.value, 1, 0};
    outgoing[key] = 5;
    connections_.back()->responseStream_.subgroupKey_ = key;
    auto& stream = connections_.back()->responseStream_;
    const std::vector<uint8_t> payload(QuicStreamImpl::kMaxPendingSendBytes, 0x7a);
    ASSERT_GT(stream.send(payload.data(), payload.size(), false), 0);
    const size_t acceptedWrites = stream.pendingSends_.size();
    SubgroupHeader subgroup{};
    subgroup.groupId = 1;
    subgroup.trackAlias = track->alias_;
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
    subscriber->onSubscribe(subscription());
    auto track = relay_->namespaceManager_.findTrack(name_);
    ASSERT_TRUE(track);
    auto& channel = subscriber->channelMap_.at(name_.describe());
    auto& outgoing = connections_.back()->subgroups_;
    const SubgroupKey key{channel.mockAlias.value, 1, 0};
    outgoing[key] = 5;
    connections_.back()->responseStream_.subgroupKey_ = key;
    connections_.back()->responseStream_.markClosedFromCallback();
    SubgroupHeader subgroup{};
    subgroup.groupId = 1;
    subgroup.trackAlias = track->alias_;
    track->onEndOfStream(subgroup);
    EXPECT_TRUE(outgoing.empty());
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
    track->onEndOfStream(subgroup);
    EXPECT_EQ(1u, connections_.back()->closedResponseStreams);
}

TEST_F(StandaloneRelayTest, BlockedQueueOverflowReturnsFatalErrorWithoutChangingAcceptedWrites)
{
    auto session = connect();
    auto& stream = connections_.back()->responseStream_;
    // Opaque non-null token: the already-blocked branch must not call transport.
    stream.stream_ = reinterpret_cast<xqc_stream_t*>(&stream);
    stream.writeBlocked_ = true;
    const std::vector<uint8_t> payload(QuicStreamImpl::kMaxBlockedWriteBytes, 0x7a);
    ASSERT_TRUE(stream.enqueueBlockedWrite(payload.data(), payload.size(), false));
    const uint8_t byte = 0x7b;
    EXPECT_EQ(-XQC_ENOBUF, stream.dosend(&byte, 1, false));
    ASSERT_EQ(1u, stream.blockedWrites_.size());
    EXPECT_EQ(payload, stream.blockedWrites_.front().data);
    EXPECT_FALSE(stream.blockedWrites_.front().fin);
    stream.stream_ = nullptr;
}

TEST_F(StandaloneRelayTest, BizRoutesOnlyOnReadySameNameChannelsInTheSameRoom)
{
    auto alice = connectBiz();
    auto bob = connectBiz();
    auto breakoutBob = connectBiz();
    openBiz(alice, 3, FullTrackName{TrackNamespace({"room", "alice"}), "chat"});
    openBiz(bob, 3, FullTrackName{TrackNamespace({"room", "bob"}), "file"});
    openBiz(breakoutBob, 3, FullTrackName{TrackNamespace({"room", "breakout", "bob"}), "chat"});
    ASSERT_EQ(6u, service_.writes.size());
    ASSERT_EQ(MoqBizMsgType::OPEN_OK, parseBiz(service_.writes.back()).type);

    service_.writes.clear();
    sendBiz(alice, 3, "*");
    sendBiz(alice, 3, "bob");
    EXPECT_TRUE(service_.writes.empty());

    openBiz(bob, 7, FullTrackName{TrackNamespace({"room", "bob"}), "chat"});
    ASSERT_TRUE(bob->bizSession().isChannelReady(7));
    service_.writes.clear();
    sendBiz(alice, 3, "*");
    sendBiz(alice, 3, "bob");
    ASSERT_EQ(2u, service_.writes.size());
    for (const auto& write : service_.writes) {
        EXPECT_EQ(bob->getConnId(), write.connectionId);
        EXPECT_EQ(7u, write.streamId);
        const auto message = parseBiz(write);
        EXPECT_EQ(MoqBizMsgType::DATA, message.type);
        EXPECT_EQ("alice", message.from);
        ASSERT_EQ(4u, message.payloadLength);
        EXPECT_EQ(255u, message.payload.get()[3]);
    }

    service_.writes.clear();
    closeBiz(bob, 7, 0);
    ASSERT_EQ(1u, service_.writes.size());
    const auto response = parseBiz(service_.writes.front());
    EXPECT_EQ(MoqBizMsgType::CLOSE_OK, response.type);
    EXPECT_EQ(2u, response.finalMessageCount);
    EXPECT_TRUE(service_.writes.front().fin);
    EXPECT_FALSE(bob->bizSession().isChannelReady(7));
    EXPECT_TRUE(bob->bizSession().isChannelReady(3));

    service_.writes.clear();
    sendBiz(alice, 3, "bob");
    EXPECT_TRUE(service_.writes.empty());
    EXPECT_EQ(2u, bob->bizSession().streamCount());  // A peer CLOSE removes routing before transport teardown.
    relay_->onStreamClose(bob->getConnId(), 7, {});
    EXPECT_EQ(1u, bob->bizSession().streamCount());
}

TEST_F(StandaloneRelayTest, BizOpenOkSubmitFailureDoesNotBindMemberOrLeaveARoute)
{
    auto alice = connectBiz();
    auto bob = connectBiz();
    openBiz(alice, 3, FullTrackName{TrackNamespace({"room", "alice"}), "chat"});
    service_.rejectedBizWrite = std::make_pair(bob->getConnId(), StreamId{3});
    openBiz(bob, 3, FullTrackName{TrackNamespace({"room", "wrong"}), "chat"});
    EXPECT_FALSE(bob->bizSession().isChannelReady(3));
    EXPECT_TRUE(bob->bizSession().member().empty());
    EXPECT_EQ(1u, service_.bizResets.count({bob->getConnId(), 3}));

    openBiz(bob, 7, FullTrackName{TrackNamespace({"room", "bob"}), "chat"});
    ASSERT_TRUE(bob->bizSession().isChannelReady(7));
    openBiz(bob, 11, FullTrackName{TrackNamespace({"room", "bob"}), "chat"});
    EXPECT_EQ(BidiErrorCode::ALREADY_EXISTS, parseBiz(service_.writes.back()).errorCode);
    openBiz(bob, 15, FullTrackName{TrackNamespace({"room", "wrong"}), "chat"});
    EXPECT_EQ(BidiErrorCode::INVALID_OPEN, parseBiz(service_.writes.back()).errorCode);

    service_.writes.clear();
    service_.rejectedBizWrite = std::make_pair(bob->getConnId(), StreamId{7});
    sendBiz(alice, 3, "bob");
    EXPECT_EQ(1u, service_.bizResets.count({bob->getConnId(), 7}));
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

    service_.bizStreams.emplace(session->getConnId(), 7);
    relay_->onStreamCreate(session->getConnId(), 7, MCBidiStream, CreateDir::Passive, false);
    session->bizSession().onChannelTimeout(7, true);
    EXPECT_EQ(1u, service_.bizResets.count({session->getConnId(), 7}));

    closeBiz(session, 3, 0);
    session->bizSession().onChannelTimeout(3, false);
    EXPECT_EQ(1u, service_.bizResets.count({session->getConnId(), 3}));
    relay_->onConnectionDestroy(session->getConnId());
    EXPECT_EQ(0u, session->bizSession().streamCount());
    session->bizSession().onChannelTimeout(3, false);
}
TEST_F(StandaloneRelayTest, BizRejectsOpenBeforeSetupAndAfterGoAway)
{
    auto negotiating = connect(false);
    openBiz(negotiating, 3, FullTrackName{TrackNamespace({"room", "alice"}), "chat"});
    EXPECT_EQ(1u, service_.bizResets.count({negotiating->getConnId(), 3}));
    EXPECT_TRUE(negotiating->bizSession().member().empty());

    auto active = connectBiz();
    service_.bizStreams.emplace(active->getConnId(), 11);
    relay_->onStreamCreate(active->getConnId(), 11, MCBidiStream, CreateDir::Passive, false);
    sendBiz(active, 11, "*");
    const auto rejected = parseBiz(service_.writes.back());
    EXPECT_EQ(MoqBizMsgType::OPEN_ERROR, rejected.type);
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
    EXPECT_EQ(MoqBizMsgType::CLOSE_OK, parseBiz(service_.writes.back()).type);
    EXPECT_FALSE(active->bizSession().isChannelReady(3));
}
}  // namespace
