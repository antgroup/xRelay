// SPDX-License-Identifier: MIT
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>

#include "src/MoqMessage.h"
#include "src/util/moq/QuicUtil.h"

namespace {

constexpr uint64_t kDraft14 = 0xff00000E;

TEST(SubscribeUpdateCodecTest, UsesDraft14WireOrder)
{
    const std::array<uint8_t, 8> payload{0x01, 0x03, 0x05, 0x07, 0x00, 0x7f, 0x01, 0x00};
    MoqMsgParser parser;
    parser.setVersion(kDraft14);
    SubscribeUpdate update;
    ErrorCode code = ErrorCode::NO_ERROR;
    const int processed = parser.parseSubscribeUpdate(payload.data(), payload.size(), update, code);

    EXPECT_TRUE(processed == static_cast<int>(payload.size()) && code == ErrorCode::NO_ERROR && update.requestId == 1 &&
                update.subscriptionRequestId == 3 && update.start == AbsoluteLocation(5, 7) && update.endGroup == 0 && update.priority == 0x7f &&
                update.forward == true && update.params.empty())
        << "SUBSCRIBE_UPDATE parses priority before Forward using draft-14 wire order";

    std::array<uint8_t, 32> encoded{};
    MoqMsgWriter writer;
    writer.setVersion(kDraft14);
    const int length = writer.writeSubscribeUpdate(encoded.data(), encoded.size(), update, code);
    const std::array<uint8_t, 11> expected{0x02, 0x00, 0x08, 0x01, 0x03, 0x05, 0x07, 0x00, 0x7f, 0x01, 0x00};
    EXPECT_TRUE(length == static_cast<int>(expected.size()) && std::equal(expected.begin(), expected.end(), encoded.begin()))
        << "SUBSCRIBE_UPDATE writer emits the fixed draft-14 byte sequence";
}

TEST(SubscribeUpdateCodecTest, RoundTripsForwardFalse)
{
    SubscribeUpdate expected;
    expected.requestId = 9;
    expected.subscriptionRequestId = 11;
    expected.start = AbsoluteLocation{13, 17};
    expected.endGroup = 0;
    expected.priority = 42;
    expected.forward = false;
    expected.params.insertParam(Parameter(2, static_cast<uint64_t>(19)));

    std::array<uint8_t, 128> encoded{};
    ErrorCode code = ErrorCode::NO_ERROR;
    MoqMsgWriter writer;
    writer.setVersion(kDraft14);
    const int length = writer.writeSubscribeUpdate(encoded.data(), encoded.size(), expected, code);

    uint64_t type = 0;
    const int typeLength = QuicUtil::readVint(encoded.data(), encoded.data() + length, &type);
    uint64_t payloadLength = 0;
    const int lengthBytes = QuicUtil::readVarintLength(encoded.data() + typeLength, &payloadLength);
    SubscribeUpdate actual;
    MoqMsgParser parser;
    parser.setVersion(kDraft14);
    const int processed = parser.parseSubscribeUpdate(encoded.data() + typeLength + lengthBytes, payloadLength, actual, code);

    EXPECT_TRUE(length > 0 && type == static_cast<uint64_t>(MoqMsgType::SUBSCRIBE_UPDATE) && processed == static_cast<int>(payloadLength) &&
                actual.requestId == expected.requestId && actual.subscriptionRequestId == expected.subscriptionRequestId &&
                actual.start == expected.start && actual.endGroup == expected.endGroup && actual.priority == expected.priority &&
                actual.forward == expected.forward && actual.params.size() == 1 && actual.params.at(0).key == 2 && actual.params.at(0).asUint64 == 19)
        << "SUBSCRIBE_UPDATE forward=0 round-trips with parameters";
}

TEST(SubscribeUpdateCodecTest, RejectsInvalidMessages)
{
    MoqMsgParser parser;
    parser.setVersion(kDraft14);
    ErrorCode code = ErrorCode::NO_ERROR;
    SubscribeUpdate update;

    const std::array<uint8_t, 8> invalidForward{0x01, 0x03, 0x05, 0x07, 0x00, 0x7f, 0x02, 0x00};
    EXPECT_TRUE(parser.parseSubscribeUpdate(invalidForward.data(), invalidForward.size(), update, code) == 0 && code == ErrorCode::PROTOCOL_VIOLATION)
        << "SUBSCRIBE_UPDATE rejects Forward values other than 0 or 1";

    const std::array<uint8_t, 9> trailingByte{0x01, 0x03, 0x05, 0x07, 0x00, 0x7f, 0x01, 0x00, 0x00};
    EXPECT_TRUE(parser.parseSubscribeUpdate(trailingByte.data(), trailingByte.size(), update, code) == 0 && code == ErrorCode::PROTOCOL_VIOLATION)
        << "SUBSCRIBE_UPDATE rejects trailing payload bytes";

    const std::array<uint8_t, 6> missingForward{0x01, 0x03, 0x05, 0x07, 0x00, 0x7f};
    EXPECT_TRUE(parser.parseSubscribeUpdate(missingForward.data(), missingForward.size(), update, code) == 0 && code == ErrorCode::PARSE_UNDERFLOW)
        << "SUBSCRIBE_UPDATE rejects a missing Forward field";

    MoqMsgWriter writer;
    writer.setVersion(kDraft14);
    std::array<uint8_t, 64> encoded{};
    SubscribeUpdate missingRequired;
    missingRequired.forward = true;
    EXPECT_TRUE(writer.writeSubscribeUpdate(encoded.data(), encoded.size(), missingRequired, code) == 0 && code == ErrorCode::INTERNAL_ERROR)
        << "SUBSCRIBE_UPDATE writer rejects missing Start and End Group";
}

}  // namespace
