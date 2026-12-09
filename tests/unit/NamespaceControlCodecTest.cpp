// SPDX-License-Identifier: MIT
#include <gtest/gtest.h>

#include <array>
#include <cstdint>

#include "src/MoqMessage.h"
#include "src/MoqStream.h"
#include "src/util/moq/QuicUtil.h"

namespace {

constexpr uint64_t kDraft14 = 0xff00000E;

TEST(NamespaceControlCodecTest, PublishNamespaceDoneRoundTripsDraft14Namespace)
{
    PublishNamespaceDone expected;
    expected.trackNamespace = TrackNamespace({"moq-test", "interop"});

    std::array<uint8_t, 128> encoded{};
    ErrorCode code = ErrorCode::NO_ERROR;
    MoqMsgWriter writer;
    writer.setVersion(kDraft14);
    const int length = writer.writePublishNamespaceDone(encoded.data(), encoded.size(), expected, code);
    ASSERT_GT(length, 0);
    ASSERT_EQ(ErrorCode::NO_ERROR, code);

    uint64_t type = 0;
    const int typeLength = QuicUtil::readVint(encoded.data(), encoded.data() + length, &type);
    ASSERT_GT(typeLength, 0);
    EXPECT_EQ(static_cast<uint64_t>(MoqMsgType::PUBLISH_NAMESPACE_DONE), type);

    uint64_t payloadLength = 0;
    const int lengthBytes = QuicUtil::readVarintLength(encoded.data() + typeLength, &payloadLength);
    PublishNamespaceDone actual;
    MoqMsgParser parser;
    parser.setVersion(kDraft14);
    const int processed = parser.parsePublishNamespaceDone(encoded.data() + typeLength + lengthBytes, payloadLength, actual, code);

    EXPECT_EQ(static_cast<int>(payloadLength), processed);
    EXPECT_EQ(ErrorCode::NO_ERROR, code);
    EXPECT_EQ(expected.trackNamespace, actual.trackNamespace);
}

TEST(NamespaceControlCodecTest, SignalParserAcceptsPublishNamespaceDone)
{
    PublishNamespaceDone message;
    message.trackNamespace = TrackNamespace({"moq-test", "interop"});

    std::array<uint8_t, 128> encoded{};
    ErrorCode code = ErrorCode::NO_ERROR;
    MoqMsgWriter writer;
    writer.setVersion(kDraft14);
    const int length = writer.writePublishNamespaceDone(encoded.data(), encoded.size(), message, code);
    ASSERT_GT(length, 0);

    MoqControlStream parser(kDraft14);
    size_t delivered = 0;
    const auto result = parser.process(encoded.data(), length, [&](const MoqSignalInfo& info, bool pending) {
        ++delivered;
        EXPECT_FALSE(pending);
        EXPECT_EQ(MoqMsgType::PUBLISH_NAMESPACE_DONE, info.type);
        EXPECT_EQ(message.trackNamespace, std::get<PublishNamespaceDone>(info.content).trackNamespace);
        return true;
    });
    EXPECT_EQ(MoqControlStream::ProcessResult::NeedInput, result);
    EXPECT_EQ(1u, delivered);
}

TEST(NamespaceControlCodecTest, RejectsTrailingPublishNamespaceDonePayload)
{
    const std::array<uint8_t, 15> payload{0x02, 0x08, 'm', 'o', 'q', '-', 't', 'e', 's', 't', 0x02, 'o', 'k', 0x00, 0x00};
    PublishNamespaceDone message;
    ErrorCode code = ErrorCode::NO_ERROR;
    MoqMsgParser parser;
    parser.setVersion(kDraft14);
    EXPECT_EQ(0, parser.parsePublishNamespaceDone(payload.data(), payload.size(), message, code));
    EXPECT_EQ(ErrorCode::PROTOCOL_VIOLATION, code);
}

}  // namespace
