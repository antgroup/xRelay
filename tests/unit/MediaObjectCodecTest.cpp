// SPDX-License-Identifier: MIT
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <vector>

#include "src/MoqMessage.h"
#include "src/MoqStream.h"
#include "src/util/moq/MoqUtil.h"
#include "src/util/moq/QuicUtil.h"

namespace {

constexpr uint64_t kDraft14 = 0xff00000E;

void expectSubgroupHeaderRoundTrip(StreamType type, uint64_t expectedSubgroup, int expectedLength)
{
    SubgroupHeader expected{};
    expected.type = static_cast<uint64_t>(type);
    expected.trackAlias = TrackAlias(7);
    expected.groupId = 3;
    expected.subGroupId = 11;
    expected.priority = 42;

    std::array<uint8_t, 64> encoded{};
    MoqMsgWriter writer;
    writer.setVersion(kDraft14);
    const int length = writer.writeSubgroupHeader(encoded.data(), encoded.size(), expected);
    ASSERT_EQ(expectedLength, length);

    uint64_t wireType = 0;
    const int typeLength = QuicUtil::readVint(encoded.data(), encoded.data() + length, &wireType);
    ASSERT_GT(typeLength, 0);
    EXPECT_EQ(expected.type, wireType);

    MoqMsgParser parser;
    parser.setVersion(kDraft14);
    SubgroupHeader actual{};
    actual.subGroupId = 99;
    ErrorCode code = ErrorCode::NO_ERROR;
    const auto options = MoqUtil::getSubgroupOptions(kDraft14, type);
    const int processed = parser.parseSubgroupHeader(encoded.data() + typeLength, length - typeLength, actual, options, code);

    EXPECT_EQ(length - typeLength, processed);
    EXPECT_EQ(ErrorCode::NO_ERROR, code);
    EXPECT_EQ(expected.trackAlias.value, actual.trackAlias.value);
    EXPECT_EQ(expected.groupId, actual.groupId);
    EXPECT_EQ(expectedSubgroup, actual.subGroupId);
    ASSERT_TRUE(actual.priority.has_value());
    EXPECT_EQ(expected.priority, actual.priority);
}

TEST(MediaObjectCodecTest, PublishLargestIsPresentOnlyWhenAdvertised)
{
    Publish publish{};
    publish.fullTrackName = {TrackNamespace({"example"}), "video"};
    publish.largest = AbsoluteLocation{64, 257};
    MoqMsgWriter writer;
    MoqMsgParser parser;
    writer.setVersion(kDraft14);
    parser.setVersion(kDraft14);
    Publish decoded{};
    for (bool present : {true, false}) {
        if (!present)
            publish.largest.reset();
        std::array<uint8_t, 128> bytes{};
        ErrorCode code = ErrorCode::NO_ERROR;
        const int size = writer.writePublish(bytes.data(), bytes.size(), publish, code);
        uint64_t type = 0;
        ASSERT_GT(size, 0);
        const auto prefix = QuicUtil::readVint(bytes.data(), bytes.data() + size, &type) + 2;
        ASSERT_EQ(parser.parsePublish(bytes.data() + prefix, size - prefix, decoded, code), size - prefix);
        ASSERT_EQ(decoded.largest.has_value(), present);
        if (present) {
            EXPECT_EQ(decoded.largest->group, 64u);
            EXPECT_EQ(decoded.largest->object, 257u);
        }
    }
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

TEST(MediaObjectCodecTest, ParsesMaxRequestIdAndRejectsTrailingPayload)
{
    const std::array<uint8_t, 2> payload{49, 0};
    MoqMsgParser parser;
    MaxRequestId maxRequestId;
    ErrorCode code = ErrorCode::NO_ERROR;

    EXPECT_EQ(1, parser.parseMaxRequestId(payload.data(), 1, maxRequestId, code));
    EXPECT_EQ(ErrorCode::NO_ERROR, code);
    EXPECT_EQ(49, maxRequestId.requestId);

    EXPECT_EQ(0, parser.parseMaxRequestId(payload.data(), payload.size(), maxRequestId, code));
    EXPECT_EQ(ErrorCode::PROTOCOL_VIOLATION, code);
}

TEST(MediaObjectCodecTest, ParsesRequestsBlocked)
{
    const std::array<uint8_t, 1> payload{51};
    MoqMsgParser parser;
    RequestsBlocked requestsBlocked;
    ErrorCode code = ErrorCode::NO_ERROR;

    EXPECT_EQ(1, parser.parseRequestsBlocked(payload.data(), payload.size(), requestsBlocked, code));
    EXPECT_EQ(ErrorCode::NO_ERROR, code);
    EXPECT_EQ(51, requestsBlocked.maxRequestId);
}

class CapturingMediaCallback : public MediaCallback {
public:
    void onConnectionError() override {}

    void onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions&) override
    {
        subgroupBegins.push_back(header);
    }

    void onObjectHeader(const SubgroupHeader& header, const SubgroupObjectHeader&) override
    {
        objectHeaders.push_back(header);
    }

    std::vector<SubgroupHeader> subgroupBegins;
    std::vector<SubgroupHeader> objectHeaders;
};

TEST(MediaObjectCodecTest, EmptyNormalObjectReachesFinAtTheObjectBoundary)
{
    std::array<uint8_t, 7> bytes{0x10, 1, 2, 128, 3, 0, 0};
    CapturingMediaCallback callback;
    MoqMediaStream stream(1, &callback, "[test]");
    stream.setSelectVersion(kDraft14);
    EXPECT_EQ(stream.process(bytes.data(), bytes.size(), true), ErrorCode::NO_ERROR);
    EXPECT_EQ(callback.objectHeaders.size(), 1u);
    EXPECT_EQ(stream.parseState_, MoqMediaStream::ParseState::STREAM_FIN_DELIVERED);
}

TEST(MediaObjectCodecTest, FirstObjectSubgroupIdIsResolvedBeforeCallbacks)
{
    SubgroupHeader subgroup{};
    subgroup.type = static_cast<uint64_t>(StreamType::SUBGROUP_HEADER_SG_FIRST);
    subgroup.trackAlias = TrackAlias(7);
    subgroup.groupId = 3;
    subgroup.priority = 42;

    SubgroupObjectHeader object{};
    object.objectIdDelta = 11;
    object.payloadLength = 1;

    std::array<uint8_t, 64> encoded{};
    MoqMsgWriter writer;
    writer.setVersion(kDraft14);
    int length = writer.writeSubgroupHeader(encoded.data(), encoded.size(), subgroup);
    ASSERT_GT(length, 0);
    const int objectHeaderLength = writer.writeSubgroupObjectHeader(encoded.data() + length, encoded.size() - length, subgroup, object);
    ASSERT_GT(objectHeaderLength, 0);
    length += objectHeaderLength;
    encoded[length++] = 0xAB;

    CapturingMediaCallback callback;
    MoqMediaStream stream(1, &callback, "[test]");
    stream.setSelectVersion(kDraft14);
    EXPECT_EQ(ErrorCode::NO_ERROR, stream.process(encoded.data(), length, 1));

    ASSERT_EQ(1, callback.subgroupBegins.size());
    ASSERT_EQ(1, callback.objectHeaders.size());
    EXPECT_EQ(11, callback.subgroupBegins.front().subGroupId);
    EXPECT_EQ(11, callback.objectHeaders.front().subGroupId);
}

}  // namespace
