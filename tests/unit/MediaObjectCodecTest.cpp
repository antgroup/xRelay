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

    void onObjectHeader(const SubgroupHeader& header, const SubgroupObjectHeader& object) override
    {
        objectHeaders.push_back(header);
        objects.push_back(object);
    }

    std::vector<SubgroupHeader> subgroupBegins;
    std::vector<SubgroupHeader> objectHeaders;
    std::vector<SubgroupObjectHeader> objects;
};

TEST(MediaObjectCodecTest, RejectsInvalidMediaBufferPositions)
{
    MoqMediaStream stream(kCodec, 1, 0x10, nullptr, "[test]");
    stream.readPos_ = 1;
    EXPECT_EQ(stream.process(nullptr, 0, false), ErrorCode::INTERNAL_ERROR);
    stream.writePos_ = sizeof(stream.buffer_) + 1;
    EXPECT_EQ(stream.process(nullptr, 0, false), ErrorCode::INTERNAL_ERROR);
}

TEST(MediaObjectCodecTest, RejectsOversizedInputBeforeCompactingUnreadData)
{
    ASSERT_TRUE(Logger::instance().init(spdlog::level::off, "_media_object_test", "/tmp"));
    CapturingMediaCallback callback;
    MoqMediaStream stream(kCodec, 1, 0x10, &callback, "[test]");
    const uint8_t bytes[] = {1, 2, 128, 3};
    ASSERT_EQ(stream.process(bytes, sizeof(bytes), false), ErrorCode::NO_ERROR);
    ASSERT_EQ(stream.readPos_, 3u);
    ASSERT_EQ(stream.writePos_, 4u);
    EXPECT_EQ(stream.process(bytes, SIZE_MAX, false), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(stream.process(bytes, sizeof(stream.buffer_), false), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(stream.readPos_, 3u);
    EXPECT_EQ(stream.writePos_, 4u);
    const uint8_t tail[] = {1, 'a'};
    ASSERT_EQ(stream.process(tail, sizeof(tail), true), ErrorCode::NO_ERROR);
    ASSERT_EQ(callback.objects.size(), 1u);
    EXPECT_EQ(callback.objects.front().objectId, 3u);
}

TEST(MediaObjectCodecTest, CompactsPartialHeaderAndFillsMediaBufferExactly)
{
    CapturingMediaCallback callback;
    MoqMediaStream stream(kCodec, 1, 0x10, &callback, "[test]");
    const uint8_t bytes[] = {1, 2, 128, 3};
    ASSERT_EQ(stream.process(bytes, sizeof(bytes), false), ErrorCode::NO_ERROR);
    std::vector<uint8_t> tail(sizeof(stream.buffer_) - 1);
    const auto payloadSize = tail.size() - 3;
    ASSERT_EQ(moq::writeVi64(tail.data(), tail.size(), payloadSize), 3u);
    ASSERT_EQ(stream.process(tail.data(), tail.size(), true), ErrorCode::NO_ERROR);
    EXPECT_EQ(stream.readPos_, sizeof(stream.buffer_));
    EXPECT_EQ(stream.writePos_, sizeof(stream.buffer_));
    ASSERT_EQ(callback.objects.size(), 1u);
    EXPECT_EQ(callback.objects.front().objectId, 3u);
    EXPECT_EQ(callback.objects.front().payloadLength, payloadSize);
}

TEST(MediaObjectCodecTest, EmptyNormalObjectReachesFinAtTheObjectBoundary)
{
    const std::array<uint8_t, 6> bytes{1, 2, 128, 3, 0, 0};
    CapturingMediaCallback callback;
    MoqMediaStream stream(kCodec, 1, 0x10, &callback, "[test]");
    EXPECT_EQ(stream.process(bytes.data(), bytes.size(), true), ErrorCode::NO_ERROR);
    EXPECT_EQ(callback.objectHeaders.size(), 1u);
    EXPECT_EQ(stream.parseState_, MoqMediaStream::ParseState::STREAM_FIN_DELIVERED);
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

}  // namespace
