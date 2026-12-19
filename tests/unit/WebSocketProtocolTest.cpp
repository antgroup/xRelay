// SPDX-License-Identifier: MIT
#include "transport/reactor/Reactor.h"
#include "transport/websocket/WebSocketCodec.h"
#include "transport/websocket/WebSocketConnection.h"
#include <cerrno>
#include <chrono>
#include <functional>
#include <future>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

using WebSocketCodec::Envelope;
using WebSocketCodec::Error;
using WebSocketCodec::Type;

namespace {
std::vector<uint8_t> encode(Type type, uint64_t id = 0, std::string payload = {}, uint64_t reason = 0)
{
    std::vector<uint8_t> bytes;
    EXPECT_EQ(WebSocketCodec::encode({type, id, reason, reinterpret_cast<const uint8_t*>(payload.data()), payload.size()}, bytes), Error::None);
    return bytes;
}

TEST(WebSocketCodec, GoldenVectors)
{
    const std::vector<std::pair<std::vector<uint8_t>, Envelope>> cases = {
        {{0x01, 0}, {Type::Ping}},
        {{0x02, 0x40, 0x40}, {Type::Pong, 0, 0, nullptr, 0, 64}},
        {{0x08, 0}, {Type::Stream, 0}},
        {{0x09, 0}, {Type::StreamFin, 0}},
        {{0x08, 2, 0x61}, {Type::Stream, 2, 0, reinterpret_cast<const uint8_t*>("a"), 1}},
        {{0x09, 3, 0x62}, {Type::StreamFin, 3, 0, reinterpret_cast<const uint8_t*>("b"), 1}},
        {{0x04, 0, 0x40, 0xff}, {Type::Reset, 0, 255}},
        {{0x30, 0xaa}, {Type::Datagram, 0, 0, reinterpret_cast<const uint8_t*>("\xaa"), 1}},
        {{0x08, 0x40, 0x41}, {Type::Stream, 65}},
    };
    for (const auto& [wire, expected] : cases) {
        std::vector<uint8_t> encoded;
        ASSERT_EQ(WebSocketCodec::encode(expected, encoded), Error::None);
        EXPECT_EQ(encoded, wire);
        Envelope decoded;
        ASSERT_EQ(WebSocketCodec::decode(wire.data(), wire.size(), decoded), Error::None);
        EXPECT_EQ(decoded.type, expected.type);
        EXPECT_EQ(decoded.streamId, expected.streamId);
        EXPECT_EQ(decoded.reason, expected.reason);
        EXPECT_EQ(decoded.timestamp, expected.timestamp);
        ASSERT_EQ(decoded.payloadSize, expected.payloadSize);
        if (expected.payloadSize)
            EXPECT_EQ(*decoded.payload, *expected.payload);
    }
}

TEST(WebSocketCodec, VarintBoundariesAndLongEncoding)
{
    const std::vector<std::pair<uint64_t, std::vector<uint8_t>>> cases = {
        {0, {0}},
        {63, {0x3f}},
        {64, {0x40, 0x40}},
        {16383, {0x7f, 0xff}},
        {16384, {0x80, 0, 0x40, 0}},
        {(uint64_t{1} << 30) - 1, {0xbf, 0xff, 0xff, 0xff}},
        {uint64_t{1} << 30, {0xc0, 0, 0, 0, 0x40, 0, 0, 0}},
        {WebSocketCodec::kMaxVarint, {0xc0, 0x1f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
    };
    for (const auto& [id, wire] : cases) {
        auto encoded = encode(Type::Stream, id);
        EXPECT_EQ(std::vector<uint8_t>(encoded.begin() + 1, encoded.end()), wire);
        Envelope decoded;
        ASSERT_EQ(WebSocketCodec::decode(encoded.data(), encoded.size(), decoded), Error::None);
        EXPECT_EQ(decoded.streamId, id);
    }
    for (const auto& encoded : std::vector<std::vector<uint8_t>>{{8, 0x40, 0}, {8, 0x80, 0, 0, 0}, {8, 0xc0, 0, 0, 0, 0, 0, 0, 0}}) {
        Envelope decoded;
        ASSERT_EQ(WebSocketCodec::decode(encoded.data(), encoded.size(), decoded), Error::None);
        EXPECT_EQ(decoded.streamId, 0u);
    }
}

TEST(WebSocketCodec, RejectsMalformedBeforeReturningView)
{
    const std::vector<std::vector<uint8_t>> invalid = {
        {},
        {0},
        {3},
        {5},
        {6},
        {7},
        {0x0a},
        {0x80},
        {8},
        {1},
        {2},
        {1, 0, 0},
        {2, 0x40},
        {1, 0xc0, 0x20, 0, 0, 0, 0, 0, 0},
        {8, 0x40},
        {8, 0x80, 1, 2},
        {9, 0xc0, 1, 2, 3},
        {0x30},
        {4, 0},
        {4, 0, 0x40},
        {4, 0, 0, 0xaa},
        {8, 0xc0, 0x20, 0, 0, 0, 0, 0, 0},
        {4, 0, 0xc0, 0x20, 0, 0, 0, 0, 0, 0},
    };
    for (const auto& bytes : invalid) {
        Envelope envelope;
        envelope.streamId = 123;
        EXPECT_EQ(WebSocketCodec::decode(bytes.data(), bytes.size(), envelope), Error::Protocol);
        EXPECT_EQ(envelope.streamId, 123u);
    }
    std::vector<uint8_t> bytes;
    EXPECT_EQ(WebSocketCodec::encode({Type::Stream, uint64_t{1} << 53}, bytes), Error::Protocol);
    EXPECT_EQ(WebSocketCodec::encode({Type::Reset, 0, uint64_t{1} << 53}, bytes), Error::Protocol);
    EXPECT_EQ(WebSocketCodec::encode({Type::Ping, 1}, bytes), Error::Protocol);
    EXPECT_EQ(WebSocketCodec::encode({Type::Pong, 0, 1}, bytes), Error::Protocol);
}

TEST(WebSocketCodec, ConfiguredMessageLimitIncludesActualHeader)
{
    std::vector<uint8_t> payload(40000, 0x61), bytes;
    EXPECT_EQ(WebSocketCodec::encode({Type::Stream, 0, 0, payload.data(), payload.size()}, bytes), Error::None);
    EXPECT_EQ(bytes.size(), 40002u);
    Envelope decoded;
    EXPECT_EQ(WebSocketCodec::decode(bytes.data(), bytes.size(), decoded), Error::None);
    EXPECT_EQ(WebSocketCodec::decode(bytes.data(), bytes.size(), decoded, 40001), Error::TooLarge);
    EXPECT_EQ(WebSocketCodec::encode({Type::Stream, 0, 0, payload.data(), payload.size()}, bytes, 40002), Error::None);
    EXPECT_EQ(WebSocketCodec::encode({Type::Stream, 64, 0, payload.data(), payload.size()}, bytes, 40002), Error::TooLarge);
    EXPECT_EQ(WebSocketCodec::encode({Type::Stream, 64}, bytes, 1), Error::TooLarge);
}

class WebSocketProtocol : public ::testing::Test, public ReactorObserver {
protected:
    std::unique_ptr<Reactor> reactor;
    std::shared_ptr<WebSocketConnection> connection;
    std::vector<StreamId> created, closed;
    std::vector<std::tuple<StreamId, std::string, bool>> received;
    std::vector<std::vector<uint8_t>> sent;
    std::vector<std::function<void()>> consumption;
    std::vector<uint64_t> discarded;
    std::vector<std::string> events, datagrams;
    uint16_t closeCode = 0;
    bool holdWrites = false, rejectWrites = false, cancelOnCreate = false;

    void sync(std::function<void()> fn)
    {
        auto done = std::make_shared<std::promise<void>>();
        auto future = done->get_future();
        auto* task = new std::function<void()>([done, fn = std::move(fn)] {
            fn();
            done->set_value();
        });
        ASSERT_EQ(reactor->pushQueue(task), 0);
        ASSERT_EQ(future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        future.get();
    }

    void SetUp() override
    {
        reactor.reset(Reactor::create());
        ASSERT_TRUE(reactor->enableQueue(this, nullptr));
        ASSERT_TRUE(reactor->start("ws-protocol"));
        resetConnection();
    }

    void resetConnection(size_t maxStreams = 256, size_t maxPending = 256 * 1024)
    {
        sync([&] {
            if (connection)
                connection->shutdown();
            WebSocketConnection::Callbacks callbacks;
            callbacks.send = [&](std::vector<uint8_t> bytes, std::function<void()> consumed, bool) {
                if (rejectWrites)
                    return false;
                sent.push_back(std::move(bytes));
                if (holdWrites)
                    consumption.push_back(std::move(consumed));
                return true;
            };
            callbacks.streamCreate = [&](StreamId id, MCStreamType, CreateDir) {
                created.push_back(id);
                events.push_back("create");
                if (cancelOnCreate)
                    connection->closeStream(id);
            };
            callbacks.streamData = [&](StreamId id, const uint8_t* data, size_t size, bool fin) {
                received.emplace_back(id, std::string(reinterpret_cast<const char*>(data), size), fin);
                events.push_back(fin ? "fin" : "data");
            };
            callbacks.streamClose = [&](StreamId id, uint64_t, uint64_t) {
                closed.push_back(id);
                events.push_back("close");
            };
            callbacks.datagram = [&](const uint8_t* data, size_t size) { datagrams.emplace_back(reinterpret_cast<const char*>(data), size); };
            callbacks.close = [&](uint16_t code, const char*) { closeCode = code; };
            callbacks.discardPending = [&](uint64_t id) { discarded.push_back(id); };
            connection =
                std::make_shared<WebSocketConnection>(42, moq::Version::Draft22, reactor.get(), std::move(callbacks), maxStreams, maxPending);
            created.clear();
            closed.clear();
            received.clear();
            sent.clear();
            consumption.clear();
            events.clear();
            discarded.clear();
            closeCode = 0;
        });
    }

    bool receive(Type type, uint64_t id = 0, std::string payload = {}, uint64_t reason = 0)
    {
        auto bytes = encode(type, id, std::move(payload), reason);
        return connection->receive(bytes.data(), bytes.size());
    }

    void TearDown() override
    {
        sync([&] {
            connection->shutdown();
            connection.reset();
            consumption.clear();
        });
        reactor->stop();
        for (void* item : reactor->takePendingQueueItems())
            delete static_cast<std::function<void()>*>(item);
        reactor.reset();
    }
    bool onQueueData(void* item, void*) override
    {
        std::unique_ptr<std::function<void()>> task(static_cast<std::function<void()>*>(item));
        (*task)();
        return true;
    }
    bool onFdEvent(int, uint32_t, void*) override
    {
        return true;
    }
    bool onTimeout(int) override
    {
        return true;
    }
    bool onTimerOnce(uint64_t, void*) override
    {
        return true;
    }
};

TEST_F(WebSocketProtocol, OpenPayloadAndFinPreserveOrder)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 2, "ab"));
        ASSERT_TRUE(receive(Type::Stream, 2, "cd"));
        ASSERT_TRUE(receive(Type::StreamFin, 2, "e"));
        EXPECT_EQ(events, (std::vector<std::string>{"create", "data", "data", "fin", "close"}));
        ASSERT_EQ(received.size(), 3u);
        EXPECT_EQ(std::get<1>(received[0]) + std::get<1>(received[1]) + std::get<1>(received[2]), "abcde");
        EXPECT_TRUE(std::get<2>(received[2]));
        EXPECT_FALSE(receive(Type::Stream, 2, "late"));
        EXPECT_EQ(received.size(), 3u);
        EXPECT_EQ(closed.size(), 1u);
    });
}

TEST_F(WebSocketProtocol, BidiHalfCloseKeepsResponseDirection)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 0));
        ASSERT_TRUE(receive(Type::StreamFin, 0));
        EXPECT_TRUE(closed.empty());
        const uint8_t response[] = {'o', 'k'};
        EXPECT_EQ(connection->sendStream(created[0], response, 2, true), 2);
        ASSERT_EQ(sent.size(), 1u);
        EXPECT_EQ(sent[0], encode(Type::StreamFin, 0, "ok"));
        EXPECT_EQ(closed.size(), 1u);
    });
}

TEST_F(WebSocketProtocol, RepeatedFinWhileBidiActiveIsError)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 0));
        ASSERT_TRUE(receive(Type::StreamFin, 0));
        EXPECT_FALSE(receive(Type::StreamFin, 0));
        EXPECT_EQ(closeCode, 4001);
    });
}

TEST_F(WebSocketProtocol, DataAfterPeerFinWhileBidiActiveIsError)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 0));
        ASSERT_TRUE(receive(Type::StreamFin, 0));
        EXPECT_FALSE(receive(Type::Stream, 0, "late"));
        EXPECT_EQ(closeCode, 4001);
    });
}

TEST_F(WebSocketProtocol, PendingCancellationDoesNotConsumeWireId)
{
    sync([&] {
        StreamId cancelled = connection->openStream(MCUniStream);
        ASSERT_NE(cancelled, 0u);
        connection->closeStream(cancelled);
        EXPECT_TRUE(sent.empty());
        StreamId active = connection->openStream(MCUniStream);
        ASSERT_NE(active, cancelled);
        const uint8_t data[] = {'a'};
        ASSERT_EQ(connection->sendStream(active, data, 1, true), 1);
        ASSERT_EQ(sent.size(), 1u);
        EXPECT_EQ(sent[0], encode(Type::StreamFin, 3, "a"));
    });
    sync([&] { EXPECT_EQ(sent.size(), 1u); });
}

TEST_F(WebSocketProtocol, EmptyOpenIsCommittedAndUniRejectsPeerData)
{
    StreamId id = 0;
    sync([&] { id = connection->openStream(MCUniStream); });
    sync([&] {
        ASSERT_NE(id, 0u);
        ASSERT_EQ(sent.size(), 1u);
        EXPECT_EQ(sent[0], encode(Type::Stream, 3));
        EXPECT_FALSE(receive(Type::Stream, 3, "wrong direction"));
        EXPECT_EQ(closeCode, 4001);
    });
}

TEST_F(WebSocketProtocol, CapacityRefusalConsumesOpenId)
{
    resetConnection(1);
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 0));
        ASSERT_TRUE(receive(Type::Stream, 2, "drop"));
        EXPECT_EQ(created.size(), 1u);
        EXPECT_TRUE(received.empty());
        EXPECT_EQ(sent.back(), encode(Type::Reset, 2, "", 1));
        ASSERT_TRUE(receive(Type::Reset, 0));
        ASSERT_TRUE(receive(Type::Stream, 6, "accepted"));
        EXPECT_EQ(created.size(), 2u);
        EXPECT_EQ(std::get<1>(received.back()), "accepted");
        EXPECT_FALSE(receive(Type::Stream, 2, "late refused bytes"));
    });
}

TEST_F(WebSocketProtocol, CreateCallbackCancellationDropsOpenPayload)
{
    cancelOnCreate = true;
    sync([&] {
        EXPECT_TRUE(receive(Type::Stream, 0, "must be dropped"));
        EXPECT_TRUE(received.empty());
        ASSERT_EQ(closed.size(), 1u);
        ASSERT_EQ(sent.size(), 1u);
        EXPECT_EQ(sent[0], encode(Type::Reset, 0));
    });
}

TEST_F(WebSocketProtocol, ResetCancelsBothDirectionsWithoutEcho)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 0));
        ASSERT_TRUE(receive(Type::Reset, 0, "", 255));
        EXPECT_EQ(closed.size(), 1u);
        EXPECT_EQ(discarded, (std::vector<uint64_t>{0}));
        EXPECT_TRUE(sent.empty());
        EXPECT_FALSE(receive(Type::Stream, 0, "late"));
        EXPECT_EQ(closed.size(), 1u);
    });
}

TEST_F(WebSocketProtocol, NewStreamSkipsDoNotOpenLowerIds)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 8, "first"));
        ASSERT_EQ(created.size(), 1u);
        ASSERT_TRUE(receive(Type::StreamFin, 2, "uni"));
        ASSERT_EQ(created.size(), 2u);
        EXPECT_FALSE(receive(Type::Reset, 4));
        EXPECT_EQ(closeCode, 4001);
    });
    resetConnection();
    sync([&] {
        EXPECT_FALSE(receive(Type::Stream, 1, "server-owned"));
        EXPECT_EQ(closeCode, 4001);
    });
}

TEST_F(WebSocketProtocol, MultipleBidiAndDatagramsAreTransportNeutral)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 0));
        ASSERT_TRUE(receive(Type::Stream, 4, "request"));
        ASSERT_EQ(created.size(), 2u);
        EXPECT_NE(created[0], created[1]);
        EXPECT_TRUE(receive(Type::Datagram, 0, "whole"));
        EXPECT_EQ(datagrams.back(), "whole");
        EXPECT_NE(connection->sendDatagram(reinterpret_cast<const uint8_t*>("reply"), 5), 0u);
        EXPECT_EQ(sent.back(), encode(Type::Datagram, 0, "reply"));
    });
}

TEST_F(WebSocketProtocol, SplitLargeWriteAndHoldPendingBudgetUntilConsumed)
{
    holdWrites = true;
    resetConnection(256, 40000);
    sync([&] {
        const StreamId id = connection->openStream(MCUniStream);
        std::vector<uint8_t> payload(40000, 0x61);
        EXPECT_EQ(connection->sendStream(id, payload.data(), payload.size(), false), 40000);
        EXPECT_EQ(connection->sendStream(id, payload.data(), 1, false), 0);
        EXPECT_EQ(closeCode, 0);
        std::vector<uint8_t> reconstructed;
        ASSERT_EQ(sent.size(), 3u);
        for (const auto& message : sent) {
            ASSERT_LE(message.size(), WebSocketCodec::kStreamChunkBytes);
            Envelope envelope;
            ASSERT_EQ(WebSocketCodec::decode(message.data(), message.size(), envelope), Error::None);
            reconstructed.insert(reconstructed.end(), envelope.payload, envelope.payload + envelope.payloadSize);
        }
        EXPECT_EQ(reconstructed, payload);
        consumption.clear();
        EXPECT_EQ(connection->sendStream(id, nullptr, 0, true), 1);
    });
}

TEST_F(WebSocketProtocol, CrossThreadReservationsShareStreamBudget)
{
    resetConnection(256, 16);
    StreamId id = 0;
    sync([&] { id = connection->openStream(MCBidiStream); });
    auto pending = connection->reservePending(id, 16);
    ASSERT_TRUE(pending);
    EXPECT_FALSE(connection->reservePending(id, 1));
    sync([&] {
        const uint8_t data[] = {'x'};
        EXPECT_EQ(connection->sendStream(id, data, 1, false), 0);
    });
    pending.reset();
    sync([&] {
        const uint8_t data[] = {'x'};
        EXPECT_EQ(connection->sendStream(id, data, 1, false), 1);
    });
}

TEST_F(WebSocketProtocol, NormalFinWaitsForQueuedMessagesAndResetCanStillCancel)
{
    holdWrites = true;
    sync([&] {
        const StreamId id = connection->openStream(MCUniStream);
        const uint8_t payload[] = {'x'};
        ASSERT_EQ(connection->sendStream(id, payload, 1, true), 1);
        EXPECT_TRUE(closed.empty());
        ASSERT_TRUE(receive(Type::Reset, 3));
        EXPECT_EQ(discarded, (std::vector<uint64_t>{3}));
        EXPECT_EQ(closed.size(), 1u);
        consumption.clear();
        EXPECT_EQ(closed.size(), 1u);
    });
}

TEST_F(WebSocketProtocol, RepeatedLocalEmptyFinPreservesQueuedBytes)
{
    holdWrites = true;
    sync([&] {
        const StreamId id = connection->openStream(MCUniStream);
        const uint8_t payload[] = {'x'};
        ASSERT_GT(connection->sendStream(id, payload, 1, true), 0);
        const auto count = sent.size();
        EXPECT_GT(connection->sendStream(id, nullptr, 0, true), 0);
        EXPECT_EQ(sent.size(), count);
        EXPECT_TRUE(discarded.empty());
        EXPECT_TRUE(closed.empty());
        EXPECT_LT(connection->sendStream(id, payload, 1, true), 0);
        EXPECT_LT(connection->sendStream(id, payload, 1, false), 0);
        connection->closeStream(id);
        EXPECT_LT(connection->sendStream(id, nullptr, 0, true), 0);
        EXPECT_EQ(discarded, (std::vector<uint64_t>{3}));
    });
}

TEST_F(WebSocketProtocol, LocalResetStaysAfterCommittedOpen)
{
    StreamId id = 0;
    sync([&] { id = connection->openStream(MCBidiStream); });
    sync([&] {
        connection->closeStream(id);
        ASSERT_EQ(sent.size(), 2u);
        EXPECT_EQ(sent[0], encode(Type::Stream, 1));
        EXPECT_EQ(sent[1], encode(Type::Reset, 1));
        EXPECT_EQ(discarded, (std::vector<uint64_t>{1}));
        EXPECT_EQ(closed.size(), 1u);
    });
}

TEST_F(WebSocketProtocol, SendFailureClosesConnectionAndShutdownNotifiesOnce)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 0));
        rejectWrites = true;
        const uint8_t data[] = {'x'};
        EXPECT_EQ(connection->sendStream(created[0], data, 1, false), -1);
        EXPECT_EQ(closeCode, 4003);
        connection->shutdown();
        connection->shutdown();
        EXPECT_EQ(closed.size(), 1u);
    });
}

TEST_F(WebSocketProtocol, ApplicationWriteAfterFinResetsOnlyTheStream)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::Stream, 0));
        const uint8_t data[] = {'x'};
        const auto id = created.at(0);
        connection->sendApplicationStream(id, data, 1, true);
        connection->sendApplicationStream(id, data, 1, false);
        ASSERT_EQ(sent.size(), 2u);
        WebSocketCodec::Envelope reset{};
        ASSERT_EQ(WebSocketCodec::decode(sent[1].data(), sent[1].size(), reset), WebSocketCodec::Error::None);
        EXPECT_EQ(reset.type, Type::Reset);
        EXPECT_EQ(reset.streamId, 0u);
        EXPECT_EQ(reset.reason, 1u);
        EXPECT_FALSE(connection->isClosed());
        EXPECT_EQ(closed, (std::vector<StreamId>{id}));
    });
}

TEST_F(WebSocketProtocol, FirstStreamFinAndIndependentIdClasses)
{
    sync([&] {
        ASSERT_TRUE(receive(Type::StreamFin, 2, "one-shot"));
        EXPECT_EQ(events, (std::vector<std::string>{"create", "fin", "close"}));
        ASSERT_TRUE(receive(Type::Stream, 0));
        const auto bidi = connection->openStream(MCBidiStream);
        const auto uni = connection->openStream(MCUniStream);
        ASSERT_EQ(connection->sendStream(bidi, nullptr, 0, true), 1);
        ASSERT_EQ(connection->sendStream(uni, nullptr, 0, true), 1);
        EXPECT_EQ(sent[0], encode(Type::StreamFin, 1));
        EXPECT_EQ(sent[1], encode(Type::StreamFin, 3));
        const auto next = connection->openStream(MCBidiStream);
        ASSERT_EQ(connection->sendStream(next, nullptr, 0, true), 1);
        EXPECT_EQ(sent[2], encode(Type::StreamFin, 5));
    });
}

TEST_F(WebSocketProtocol, PingPongDoesNotCreateStreams)
{
    sync([&] {
        for (uint64_t timestamp : {uint64_t{0}, uint64_t{63}, uint64_t{64}, uint64_t{16384}, WebSocketCodec::kMaxVarint}) {
            Envelope ping{Type::Ping};
            ping.timestamp = timestamp;
            std::vector<uint8_t> bytes;
            ASSERT_EQ(WebSocketCodec::encode(ping, bytes), Error::None);
            ASSERT_TRUE(connection->receive(bytes.data(), bytes.size()));
            Envelope pong;
            ASSERT_EQ(WebSocketCodec::decode(sent.back().data(), sent.back().size(), pong), Error::None);
            EXPECT_EQ(pong.type, Type::Pong);
            EXPECT_EQ(pong.timestamp, timestamp);
        }
        ASSERT_EQ(sent.size(), 5u);
        EXPECT_TRUE(receive(Type::Pong));
        EXPECT_EQ(sent.size(), 5u);
        EXPECT_TRUE(created.empty());
        EXPECT_TRUE(received.empty());
        EXPECT_EQ(closeCode, 0);
    });
}

TEST(WebSocketCodec, KeepaliveTimestampLimits)
{
    Envelope ping{Type::Ping};
    ping.timestamp = WebSocketCodec::kMaxVarint;
    std::vector<uint8_t> bytes;
    EXPECT_EQ(WebSocketCodec::encode(ping, bytes, 8), Error::TooLarge);
    ASSERT_EQ(WebSocketCodec::encode(ping, bytes, 9), Error::None);
    EXPECT_EQ(bytes, (std::vector<uint8_t>{1, 0xc0, 0x1f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}));
    ping.timestamp++;
    EXPECT_EQ(WebSocketCodec::encode(ping, bytes), Error::Protocol);
    const uint8_t longer[] = {2, 0x80, 0, 0, 1};
    Envelope decoded;
    ASSERT_EQ(WebSocketCodec::decode(longer, sizeof(longer), decoded), Error::None);
    EXPECT_EQ(decoded.timestamp, 1u);
}

}  // namespace
