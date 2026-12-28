// SPDX-License-Identifier: MIT
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <vector>

#include "protocol/MoqCodec.h"
#include "protocol/MoqStream.h"
#include "util/Logger.h"

namespace {
constexpr moq::Codec kCodec{moq::Version::Draft22};

void expectSubgroupHeaderRoundTrip(StreamType type, uint64_t expectedSubgroup, int expectedLength)
{
    SubgroupHeader expected{};
    expected.type = static_cast<uint64_t>(type);
    expected.trackAlias = TrackAlias(7);
    expected.groupId = 3;
    expected.subgroupId = 11;
    expected.priority = 42;

    std::array<uint8_t, 64> encoded{};
    const int length = kCodec.encodeSubgroupHeader(encoded.data(), encoded.size(), expected);
    ASSERT_EQ(expectedLength, length);

    uint64_t wireType = 0;
    const int typeLength = moq::readVi64(encoded.data(), length, wireType);
    ASSERT_GT(typeLength, 0);
    EXPECT_EQ(expected.type, wireType);

    moq::SubgroupDecoder parser(kCodec);
    SubgroupHeader actual{};
    actual.subgroupId = 99;
    ErrorCode code = ErrorCode::NO_ERROR;
    const auto options = moq::getSubgroupOptions(type);
    const int processed = parser.parseSubgroupHeader(encoded.data() + typeLength, length - typeLength, actual, options, code);

    EXPECT_EQ(length - typeLength, processed);
    EXPECT_EQ(ErrorCode::NO_ERROR, code);
    EXPECT_EQ(expected.trackAlias.value, actual.trackAlias.value);
    EXPECT_EQ(expected.groupId, actual.groupId);
    EXPECT_EQ(expectedSubgroup, actual.subgroupId);
    ASSERT_TRUE(actual.priority.has_value());
    EXPECT_EQ(expected.priority, actual.priority);
}

TEST(MediaObjectCodecTest, SubgroupHeaderOmitsZeroSubgroupId)
{
    expectSubgroupHeaderRoundTrip(StreamType::SUBGROUP_HEADER_SG_ZERO, 0, 4);
}

TEST(MediaObjectCodecTest, SubgroupHeaderOmitsFirstObjectSubgroupId)
{
    expectSubgroupHeaderRoundTrip(StreamType::SUBGROUP_HEADER_SG_FIRST, 0, 4);
}

TEST(MediaObjectCodecTest, SubgroupHeaderWritesExplicitSubgroupId)
{
    expectSubgroupHeaderRoundTrip(StreamType::SUBGROUP_HEADER_SG, 11, 5);
}

class CapturingMediaCallback : public MediaCallback {
public:
    void onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions&) override
    {
        subgroupBegins.push_back(header);
    }

    void onObjectBegin(const SubgroupHeader& header, const SubgroupObjectHeader& object, const uint8_t* data, size_t size, bool complete, bool fin)
        override
    {
        objectHeaders.push_back(header);
        objects.push_back(object);
        fragments.emplace_back(data, data + size);
        completed.push_back(complete);
        fins.push_back(fin);
    }

    void onObjectPayload(const SubgroupHeader&, const SubgroupObjectHeader&, const uint8_t* data, size_t size, bool complete, bool fin) override
    {
        fragments.emplace_back(data, data + size);
        completed.push_back(complete);
        fins.push_back(fin);
    }

    std::vector<std::vector<uint8_t>> fragments;
    std::vector<bool> completed, fins;
    std::vector<SubgroupHeader> subgroupBegins;
    std::vector<SubgroupHeader> objectHeaders;
    std::vector<SubgroupObjectHeader> objects;
};

TEST(MediaObjectCodecTest, RejectsInvalidInputWithoutConsumingPartialHeader)
{
    CapturingMediaCallback callback;
    MoqMediaStream stream(kCodec, 1, 0x10, &callback, "[test]");
    const uint8_t bytes[] = {1, 2, 128, 3};
    ASSERT_EQ(stream.process(bytes, sizeof(bytes), false), ErrorCode::NO_ERROR);
    EXPECT_EQ(stream.process(nullptr, 1, true), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(stream.process(bytes, SIZE_MAX, true), ErrorCode::INTERNAL_ERROR);
    EXPECT_FALSE(stream.finReceived_);
    EXPECT_TRUE(callback.objects.empty());
    const uint8_t tail[] = {1, 'a'};
    ASSERT_EQ(stream.process(tail, sizeof(tail), true), ErrorCode::NO_ERROR);
    ASSERT_EQ(callback.objects.size(), 1u);
    EXPECT_EQ(callback.objects.front().objectId, 3u);
    EXPECT_EQ(callback.fragments, (std::vector<std::vector<uint8_t>>{{'a'}}));
}

TEST(MediaObjectCodecTest, WaitingForAliasRejectsOverflowWithoutLosingBufferedData)
{
    struct Receiver : CapturingMediaCallback
    {
        bool canStartSubgroup(const SubgroupHeader&) const override
        {
            return ready;
        }
        bool ready = false;
    } receiver;
    MoqMediaStream stream(kCodec, 1, 0x10, &receiver, "[test]");
    const uint8_t bytes[] = {1, 2, 128, 3};
    ASSERT_EQ(stream.process(bytes, sizeof(bytes), false), ErrorCode::NO_ERROR);
    std::vector<uint8_t> tail(MoqMediaStream::kMaxWaitingBytes, 'a');
    const auto payloadSize = tail.size() - 4;
    ASSERT_EQ(moq::writeVi64(tail.data(), tail.size(), payloadSize), 3u);
    EXPECT_EQ(stream.process(tail.data(), tail.size(), false), ErrorCode::INTERNAL_ERROR);
    ASSERT_EQ(stream.process(tail.data(), tail.size() - 1, true), ErrorCode::NO_ERROR);
    EXPECT_TRUE(receiver.objects.empty());
    receiver.ready = true;
    ASSERT_EQ(stream.process(nullptr, 0, false), ErrorCode::NO_ERROR);
    ASSERT_EQ(receiver.objects.size(), 1u);
    EXPECT_EQ(receiver.objects.front().objectId, 3u);
    EXPECT_EQ(receiver.fragments, (std::vector<std::vector<uint8_t>>{std::vector<uint8_t>(payloadSize, 'a')}));
    EXPECT_EQ(receiver.fins, std::vector<bool>{true});
}

TEST(MediaObjectCodecTest, PartialHeaderAllowsFullSizePayloadWithoutCompaction)
{
    CapturingMediaCallback callback;
    MoqMediaStream stream(kCodec, 1, 0x10, &callback, "[test]");
    const uint8_t bytes[] = {1, 2, 128, 3};
    ASSERT_EQ(stream.process(bytes, sizeof(bytes), false), ErrorCode::NO_ERROR);
    constexpr size_t payloadSize = MoqMediaStream::kMaxHeaderBytes;
    std::vector<uint8_t> tail(payloadSize + 3);
    ASSERT_EQ(moq::writeVi64(tail.data(), tail.size(), payloadSize), 3u);
    ASSERT_EQ(stream.process(tail.data(), tail.size(), true), ErrorCode::NO_ERROR);
    ASSERT_EQ(callback.objects.size(), 1u);
    EXPECT_EQ(callback.objects.front().objectId, 3u);
    EXPECT_EQ(callback.objects.front().payloadLength, payloadSize);
    ASSERT_EQ(callback.fragments.size(), 1u);
    EXPECT_EQ(callback.fragments.front().size(), payloadSize);
    EXPECT_EQ(callback.fins, std::vector<bool>{true});
}

TEST(MediaObjectCodecTest, EmptyNormalObjectReachesFinAtTheObjectBoundary)
{
    const std::array<uint8_t, 6> bytes{1, 2, 128, 3, 0, 0};
    CapturingMediaCallback callback;
    MoqMediaStream stream(kCodec, 1, 0x10, &callback, "[test]");
    EXPECT_EQ(stream.process(bytes.data(), bytes.size(), true), ErrorCode::NO_ERROR);
    EXPECT_EQ(callback.objectHeaders.size(), 1u);
    EXPECT_EQ(callback.fragments, (std::vector<std::vector<uint8_t>>{{}}));
    EXPECT_EQ(callback.completed, std::vector<bool>{true});
    EXPECT_EQ(callback.fins, std::vector<bool>{true});
    EXPECT_EQ(stream.parseState_, MoqMediaStream::ParseState::STREAM_FIN_DELIVERED);
}

TEST(MediaObjectCodecTest, ObjectBeginIncludesOnlyAvailableBytesOfThisObject)
{
    const uint8_t bytes[] = {1, 2, 128, 0, 3, 'a', 'b', 'c', 0, 1, 'd'};
    for (size_t split = 5; split <= 8; ++split) {
        SCOPED_TRACE(split);
        CapturingMediaCallback callback;
        MoqMediaStream stream(kCodec, 1, 0x10, &callback, "[test]");
        ASSERT_EQ(stream.process(bytes, split, false), ErrorCode::NO_ERROR);
        ASSERT_EQ(callback.objects.size(), 1u);
        EXPECT_EQ(callback.objects.front().payloadLeft, 8 - split);
        ASSERT_EQ(callback.fragments.size(), 1u);
        EXPECT_EQ(callback.fragments.front(), std::vector<uint8_t>(bytes + 5, bytes + split));
        EXPECT_EQ(callback.completed.front(), split == 8);
        EXPECT_FALSE(callback.fins.front());
        ASSERT_EQ(stream.process(bytes + split, sizeof(bytes) - split, true), ErrorCode::NO_ERROR);
        EXPECT_EQ(callback.objects.size(), 2u);
        ASSERT_EQ(callback.fragments.size(), split < 8 ? 3u : 2u);
        if (split < 8) {
            EXPECT_EQ(callback.fragments[1], std::vector<uint8_t>(bytes + split, bytes + 8));
            EXPECT_TRUE(callback.completed[1]);
            EXPECT_FALSE(callback.fins[1]);
        }
        EXPECT_EQ(callback.fragments.back(), std::vector<uint8_t>{'d'});
        EXPECT_TRUE(callback.completed.back());
        EXPECT_TRUE(callback.fins.back());
    }
}

TEST(MediaObjectCodecTest, FragmentedSubgroupWithoutPriorityKeepsPropertiesLocalToEachObject)
{
    // Alias 128, group 1, subgroup 2. Object 128 has one property and object 129 has none.
    const uint8_t bytes[] = {0x80, 0x80, 1, 2, 0x80, 0x80, 2, 2, 10, 1, 'a', 0, 0, 1, 'b'};
    for (size_t split = 0; split <= sizeof(bytes); ++split) {
        SCOPED_TRACE(split);
        CapturingMediaCallback callback;
        MoqMediaStream stream(kCodec, 1, 0x35, &callback, "[test]");
        ASSERT_EQ(stream.process(bytes, split, false), ErrorCode::NO_ERROR);
        ASSERT_EQ(stream.process(bytes + split, sizeof(bytes) - split, true), ErrorCode::NO_ERROR);
        ASSERT_EQ(callback.subgroupBegins.size(), 1u);
        const auto& subgroup = callback.subgroupBegins.front();
        EXPECT_EQ(subgroup.trackAlias.value, 128u);
        EXPECT_EQ(subgroup.subgroupId, 2u);
        EXPECT_FALSE(subgroup.priority);
        ASSERT_EQ(callback.objects.size(), 2u);
        EXPECT_EQ(callback.objects[0].objectId, 128u);
        ASSERT_EQ(callback.objects[0].properties.size(), 1u);
        EXPECT_EQ(callback.objects[0].properties.front().type, 2u);
        EXPECT_EQ(std::get<uint64_t>(callback.objects[0].properties.front().value), 10u);
        EXPECT_EQ(callback.objects[1].objectId, 129u);
        EXPECT_TRUE(callback.objects[1].properties.empty());
        EXPECT_EQ(stream.parseState_, MoqMediaStream::ParseState::STREAM_FIN_DELIVERED);
    }
}

TEST(MediaObjectCodecTest, FirstObjectSubgroupIdIsResolvedBeforeCallbacks)
{
    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG_FIRST);
    subgroup.trackAlias = TrackAlias(7);
    subgroup.groupId = 3;
    subgroup.priority = 42;

    SubgroupObjectHeader object{};
    object.objectIdDelta = 128;
    object.payloadLength = 1;

    std::array<uint8_t, 64> encoded{};
    int length = kCodec.encodeSubgroupHeader(encoded.data(), encoded.size(), subgroup);
    ASSERT_GT(length, 0);
    const int objectHeaderLength = kCodec.encodeObjectHeader(encoded.data() + length, encoded.size() - length, subgroup, object);
    ASSERT_GT(objectHeaderLength, 0);
    length += objectHeaderLength;
    encoded[length++] = 0xAB;

    CapturingMediaCallback callback;
    // Connection consumes the stream type before handing the rest to the media parser.
    MoqMediaStream stream(kCodec, 1, subgroup.type, &callback, "[test]");
    ASSERT_EQ(encoded[0], subgroup.type);
    EXPECT_EQ(ErrorCode::NO_ERROR, stream.process(encoded.data() + 1, length - 1, 1));

    ASSERT_EQ(1, callback.subgroupBegins.size());
    ASSERT_EQ(1, callback.objectHeaders.size());
    EXPECT_EQ(128, callback.subgroupBegins.front().subgroupId);
    EXPECT_EQ(128, callback.objectHeaders.front().subgroupId);
}

TEST(MediaObjectCodecTest, SplitPropertiesLeaveThePayloadInTheInput)
{
    struct Receiver : CapturingMediaCallback
    {
        void onObjectBegin(const SubgroupHeader& group, const SubgroupObjectHeader& object, const uint8_t* data, size_t size, bool complete, bool fin)
            override
        {
            EXPECT_EQ(expected, data);
            CapturingMediaCallback::onObjectBegin(group, object, data, size, complete, fin);
        }
        const uint8_t* expected = nullptr;
    } receiver;

    SubgroupHeader subgroup{};
    subgroup.type = 0x11;
    SubgroupObjectHeader object{};
    object.properties = {{1, std::string(50 * 1024, 'p')}};
    object.payloadLength = 96 * 1024;
    std::vector<uint8_t> wire{1, 2, 128};
    wire.resize(3 + MoqMediaStream::kMaxHeaderBytes);
    const auto header = kCodec.encodeObjectHeader(wire.data() + 3, wire.size() - 3, subgroup, object);
    ASSERT_GT(header, 50u * 1024);
    wire.resize(3 + header);
    wire.resize(3 + header + object.payloadLength, 42);
    receiver.expected = wire.data() + 3 + header;
    MoqMediaStream stream(kCodec, 1, subgroup.type, &receiver, "[test]");
    constexpr size_t split = 49 * 1024;
    ASSERT_EQ(stream.process(wire.data(), split, false), ErrorCode::NO_ERROR);
    EXPECT_TRUE(receiver.fragments.empty());
    ASSERT_EQ(stream.process(wire.data() + split, wire.size() - split, true), ErrorCode::NO_ERROR);
    ASSERT_EQ(receiver.fragments.size(), 1u);
    EXPECT_EQ(receiver.fragments[0].size(), object.payloadLength);
    EXPECT_TRUE(receiver.completed[0]);
    EXPECT_TRUE(receiver.fins[0]);
}

TEST(MediaObjectCodecTest, HeaderLimitExcludesThePayloadAndTheNextObject)
{
    SubgroupHeader subgroup{};
    subgroup.type = 0x11;
    SubgroupObjectHeader object{};
    object.payloadLength = 1;
    constexpr size_t limit = MoqMediaStream::kMaxHeaderBytes;
    // One delta, two three-byte lengths, a property key and the payload length.
    for (size_t extra : {0u, 1u}) {
        object.properties = {{1, std::string(limit - 9 + extra, 'p')}};
        std::vector<uint8_t> wire{1, 2, 128};
        wire.resize(3 + limit + extra);
        ASSERT_EQ(kCodec.encodeObjectHeader(wire.data() + 3, wire.size() - 3, subgroup, object), limit + extra);
        wire.insert(wire.end(), {'a', 0, 0, 1, 'b'});
        for (const size_t split : {size_t{0}, size_t{4096}, limit - 1}) {
            CapturingMediaCallback callback;
            MoqMediaStream stream(kCodec, 1, subgroup.type, &callback, "[test]");
            ASSERT_EQ(stream.process(wire.data(), split, false), ErrorCode::NO_ERROR);
            const auto result = stream.process(wire.data() + split, wire.size() - split, false);
            if (extra) {
                EXPECT_EQ(result, ErrorCode::INTERNAL_ERROR);
                EXPECT_TRUE(callback.fragments.empty());
            }
            else {
                EXPECT_EQ(result, ErrorCode::NO_ERROR);
                EXPECT_EQ(callback.fragments, (std::vector<std::vector<uint8_t>>{{'a'}, {'b'}}));
                EXPECT_EQ(stream.process(nullptr, 0, true), ErrorCode::NO_ERROR);
            }
        }
    }
}

TEST(MediaObjectCodecTest, FinRejectsAnIncompleteHeaderOrPayload)
{
    Logger::instance().init(spdlog::level::off, "_media_test", "/tmp");
    const uint8_t bytes[] = {1, 2, 128, 0, 3, 'a', 'b', 'c'};
    for (size_t end : {1u, 2u, 4u, 5u, 6u, 7u}) {
        MoqMediaStream stream(kCodec, 1, 0x10, nullptr, "[test]");
        ASSERT_EQ(stream.process(bytes, end, false), ErrorCode::NO_ERROR);
        EXPECT_EQ(stream.process(nullptr, 0, true), ErrorCode::PROTOCOL_VIOLATION);
    }
}

TEST(MediaObjectCodecTest, FetchResumesSplitHeadersAndCommitsHistoryOnce)
{
    struct Receiver : MediaCallback
    {
        void onFetchStreamBegin(uint64_t request, uint64_t) override
        {
            EXPECT_EQ(request, 128u);
        }
        void onFetchObjectHeader(uint64_t, uint64_t, const FetchObjectHeader& object) override
        {
            ids.push_back(object.objectId);
        }
        void onFetchObjectPayload(uint64_t, uint64_t, const FetchObjectHeader&, const uint8_t* data, size_t size, bool complete, bool fin) override
        {
            bytes.append(reinterpret_cast<const char*>(data), size);
            if (complete)
                ends.push_back(fin);
        }
        void onFetchStreamEnd(uint64_t, uint64_t) override
        {
            ++closed;
        }
        std::vector<uint64_t> ids;
        std::string bytes;
        std::vector<bool> ends;
        int closed = 0;
    } receiver;
    // Request 128, group 1, object 128 with one property, then implicit delta +1.
    const uint8_t wire[] = {0x80, 0x80, 0x3c, 1, 0x80, 0x80, 42, 4, 1, 2, 'p', 'q', 2, 'a', 'b', 0, 1, 'c'};
    MoqMediaStream stream(kCodec, 1, static_cast<uint64_t>(StreamType::FETCH_HEADER), &receiver, "[test]");
    for (size_t i = 0; i < sizeof(wire); ++i)
        ASSERT_EQ(stream.process(wire + i, 1, i + 1 == sizeof(wire)), ErrorCode::NO_ERROR);
    EXPECT_EQ(receiver.ids, (std::vector<uint64_t>{128, 129}));
    EXPECT_EQ(receiver.bytes, "abc");
    EXPECT_EQ(receiver.ends, (std::vector<bool>{false, true}));
    EXPECT_EQ(receiver.closed, 1);
}

}  // namespace
