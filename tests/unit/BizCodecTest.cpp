// SPDX-License-Identifier: MIT
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <string>
#include <vector>

#include "src/MoqMessage.h"
#include "src/biz/MoqBizParser.h"
#include "src/util/moq/MoqUtil.h"
#include "src/util/moq/QuicUtil.h"

namespace {

FullTrackName makeFullTrackName()
{
    FullTrackName fullTrackName;
    fullTrackName.trackNamespace = TrackNamespace({"tenant", "app", "room", "alice"});
    fullTrackName.trackName = "datachannel";
    return fullTrackName;
}

struct BizFrame
{
    MoqBizMsgType type = MoqBizMsgType::UNKNOWN;
    const uint8_t* payload = nullptr;
    size_t payloadLength = 0;
    size_t headerLength = 0;
};

bool parseFrame(const uint8_t* data, size_t length, BizFrame& frame)
{
    uint64_t type = 0;
    int ret = QuicUtil::readVint(data, data + length, &type);
    if (ret <= 0) {
        return false;
    }
    size_t offset = static_cast<size_t>(ret);
    uint64_t payloadLength = 0;
    ret = QuicUtil::readVint(data + offset, data + length, &payloadLength);
    if (ret <= 0) {
        return false;
    }
    offset += static_cast<size_t>(ret);
    if (payloadLength != length - offset) {
        return false;
    }
    frame.type = static_cast<MoqBizMsgType>(type);
    frame.payload = data + offset;
    frame.payloadLength = static_cast<size_t>(payloadLength);
    frame.headerLength = offset;
    return true;
}

void appendVarint(std::vector<uint8_t>& output, uint64_t value)
{
    std::array<uint8_t, 8> encoded{};
    uint8_t* end = QuicUtil::writeVarint(encoded.data(), value);
    output.insert(output.end(), encoded.data(), end);
}

void appendString(std::vector<uint8_t>& output, const std::string& value)
{
    appendVarint(output, value.size());
    output.insert(output.end(), value.begin(), value.end());
}

TEST(BizCodecTest, SetupBidiCapabilityRoundTrips)
{
    ClientSetup setup;
    setup.supportedVersions.push_back(0xff00000E);
    setup.params.insertParam(Parameter(PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION));

    std::array<uint8_t, 256> encoded{};
    ErrorCode code = ErrorCode::NO_ERROR;
    MoqMsgWriter writer;
    const int length = writer.writeClientSetup(encoded.data(), encoded.size(), setup, code);
    EXPECT_TRUE(length > 3 && code == ErrorCode::NO_ERROR) << "CLIENT_SETUP with BIDI_CHANNEL encodes";

    uint64_t type = 0;
    const int typeLength = QuicUtil::readVint(encoded.data(), encoded.data() + length, &type);
    const uint64_t payloadLength = (static_cast<uint64_t>(encoded[typeLength]) << 8) | encoded[typeLength + 1];
    ClientSetup decoded;
    MoqMsgParser parser;
    const int processed = parser.parseClientSetup(encoded.data() + typeLength + 2, payloadLength, decoded, code);
    bool capabilityFound = false;
    for (const auto& parameter : decoded.params) {
        capabilityFound = capabilityFound || (parameter.key == PARAM_KEY_BIDI_CHANNEL && parameter.asUint64 == BIDI_CHANNEL_VERSION);
    }
    EXPECT_TRUE(type == static_cast<uint64_t>(MoqMsgType::CLIENT_SETUP) && processed == static_cast<int>(payloadLength) && capabilityFound)
        << "CLIENT_SETUP BIDI_CHANNEL uses the existing even-key varint codec";
}

TEST(BizCodecTest, OpenRoundTrips)
{
    const FullTrackName expected = makeFullTrackName();
    std::array<uint8_t, 1024> encoded{};
    ErrorCode code = ErrorCode::NO_ERROR;
    MoqMsgWriter writer;
    const int length = writer.writeBizOpen(encoded.data(), encoded.size(), expected, code);

    BizFrame frame;
    EXPECT_TRUE(length > 0 && parseFrame(encoded.data(), static_cast<size_t>(length), frame) && frame.type == MoqBizMsgType::OPEN)
        << "OPEN uses QUIC-varint Type and Length framing";
    MoqBizMessage message;
    MoqBizParser parser;
    EXPECT_TRUE(parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR &&
                message.version == BIDI_CHANNEL_VERSION && message.fullTrackName == expected)
        << "OPEN payload round-trips through MoqMessage codec";
}

TEST(BizCodecTest, ValidatesOpen)
{
    MoqMsgWriter writer;
    std::array<uint8_t, 1024> encoded{};
    ErrorCode code = ErrorCode::NO_ERROR;

    FullTrackName invalid = makeFullTrackName();
    invalid.trackNamespace = TrackNamespace({"tenant", ""});
    EXPECT_TRUE(writer.writeBizOpen(encoded.data(), encoded.size(), invalid, code) == 0 && code == ErrorCode::PROTOCOL_VIOLATION)
        << "OPEN writer rejects a non-canonical namespace";

    invalid = makeFullTrackName();
    invalid.trackName.assign(32, 'x');
    EXPECT_TRUE(writer.writeBizOpen(encoded.data(), encoded.size(), invalid, code) == 0) << "OPEN writer enforces the 31-byte channel name limit";

    std::vector<uint8_t> payload;
    appendVarint(payload, BIDI_CHANNEL_VERSION);
    appendString(payload, "tenant//room");
    appendString(payload, "datachannel");
    MoqBizMessage message;
    MoqBizParser parser;
    EXPECT_TRUE(parser.parseMessage(MoqBizMsgType::OPEN, payload.data(), payload.size(), message) == ErrorCode::PROTOCOL_VIOLATION)
        << "OPEN parser rejects a namespace that cannot form a normalized FullTrackName";
}

TEST(BizCodecTest, EncodesOpenResponses)
{
    MoqMsgWriter writer;
    MoqBizParser parser;
    std::array<uint8_t, 64> encoded{};
    ErrorCode code = ErrorCode::NO_ERROR;

    int length = writer.writeBizOpenOk(encoded.data(), encoded.size(), code);
    BizFrame frame;
    MoqBizMessage message;
    EXPECT_TRUE(length > 0 && parseFrame(encoded.data(), static_cast<size_t>(length), frame) && frame.payloadLength == 0 &&
                parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR)
        << "OPEN_OK requires an empty payload";

    const std::string reason = "already exists";
    length = writer.writeBizOpenError(encoded.data(), encoded.size(), BidiErrorCode::ALREADY_EXISTS, reason, code);
    EXPECT_TRUE(length > 0 && parseFrame(encoded.data(), static_cast<size_t>(length), frame) &&
                parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR &&
                message.errorCode == BidiErrorCode::ALREADY_EXISTS && message.reason == reason)
        << "OPEN_ERROR round-trips the BIDI v3 error code and reason";
    EXPECT_TRUE(writer.writeBizOpenError(encoded.data(), encoded.size(), BidiErrorCode::NO_ERROR, "", code) == 0)
        << "OPEN_ERROR rejects NO_ERROR code zero";
    EXPECT_TRUE(writer.writeBizOpenError(encoded.data(), encoded.size(), BidiErrorCode::INTERNAL, std::string(513, 'r'), code) == 0)
        << "OPEN_ERROR enforces the 512-byte reason limit";

    length = writer.writeBizOpenError(encoded.data(), encoded.size(), BidiErrorCode::INTERNAL, "", code);
    EXPECT_TRUE(length > 0 && parseFrame(encoded.data(), static_cast<size_t>(length), frame) &&
                parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR && message.reason.empty())
        << "OPEN_ERROR encodes an explicit zero-length reason";

    std::vector<uint8_t> legacyPayload;
    appendVarint(legacyPayload, static_cast<uint64_t>(BidiErrorCode::INTERNAL));
    EXPECT_TRUE(parser.parseMessage(MoqBizMsgType::OPEN_ERROR, legacyPayload.data(), legacyPayload.size(), message) == ErrorCode::PARSE_UNDERFLOW)
        << "OPEN_ERROR rejects the obsolete error-code-only payload";
}

TEST(BizCodecTest, CloseRoundTripsAndEnforcesLimits)
{
    MoqMsgWriter writer;
    MoqBizParser parser;
    std::array<uint8_t, 1024> encoded{};
    ErrorCode code = ErrorCode::NO_ERROR;
    const std::string reason(100, 'r');
    const int length = writer.writeBizClose(encoded.data(), encoded.size(), BidiErrorCode::NO_ERROR, 37, reason, code);

    BizFrame frame;
    MoqBizMessage message;
    EXPECT_TRUE(length > 0 && parseFrame(encoded.data(), static_cast<size_t>(length), frame) && frame.type == MoqBizMsgType::CLOSE &&
                frame.headerLength == 4)
        << "CLOSE type and length both use two-byte QUIC varints for values above 63";
    EXPECT_TRUE(parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR &&
                message.errorCode == BidiErrorCode::NO_ERROR && message.finalMessageCount == 37 && message.reason == reason)
        << "CLOSE payload round-trips error, final count and reason";

    std::string oversizedReason(513, 'r');
    EXPECT_TRUE(writer.writeBizClose(encoded.data(), encoded.size(), BidiErrorCode::NO_ERROR, 0, oversizedReason, code) == 0)
        << "CLOSE writer enforces the 512-byte reason limit";

    std::vector<uint8_t> trailing(frame.payload, frame.payload + frame.payloadLength);
    trailing.push_back(0);
    EXPECT_TRUE(parser.parseMessage(MoqBizMsgType::CLOSE, trailing.data(), trailing.size(), message) == ErrorCode::PROTOCOL_VIOLATION)
        << "CLOSE parser rejects trailing payload bytes";

    const int closeOkLength = writer.writeBizCloseOk(encoded.data(), encoded.size(), 19, code);
    EXPECT_TRUE(closeOkLength > 0 && parseFrame(encoded.data(), static_cast<size_t>(closeOkLength), frame) &&
                parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR &&
                message.finalMessageCount == 19)
        << "CLOSE_OK round-trips the responder's own final send count";
}

TEST(BizCodecTest, DataRoundTripsAndEnforcesLimits)
{
    MoqMsgWriter writer;
    MoqBizParser parser;
    ErrorCode code = ErrorCode::NO_ERROR;
    const std::string from = "alice";
    const std::string to = "bob";
    const std::vector<uint8_t> payload{0x00, 0x01, 0x7f, 0xff};
    std::vector<uint8_t> encoded(1024);

    const int length = writer.writeBizData(encoded.data(), encoded.size(), from, to, payload.data(), payload.size(), code);
    BizFrame frame;
    MoqBizMessage message;
    EXPECT_TRUE(length > 0 && parseFrame(encoded.data(), static_cast<size_t>(length), frame) && frame.type == MoqBizMsgType::DATA)
        << "DATA uses the common Type-Length-Payload framing";
    EXPECT_TRUE(parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR && message.from == from &&
                message.to == to && message.payloadLength == payload.size() && std::equal(payload.begin(), payload.end(), message.payload.get()))
        << "DATA from, to and binary payload round-trip through MoqMessage codec";

    EXPECT_TRUE(writer.writeBizData(encoded.data(), encoded.size(), from, to, nullptr, 0, code) == 0) << "DATA writer rejects an empty payload";
    EXPECT_TRUE(writer.writeBizData(encoded.data(), encoded.size(), std::string(BIDI_MAX_IDENTITY_LENGTH + 1, 'a'), to, payload.data(),
                                    payload.size(), code) == 0)
        << "DATA writer enforces the 128-byte identity limit";
    EXPECT_TRUE(writer.writeBizData(encoded.data(), encoded.size(), from, to, payload.data(), BIDI_MAX_DATA_LENGTH + 1, code) == 0)
        << "DATA writer enforces the 10 MiB payload limit before reading input";

    std::vector<uint8_t> emptyData;
    appendString(emptyData, from);
    appendString(emptyData, to);
    EXPECT_TRUE(parser.parseMessage(MoqBizMsgType::DATA, emptyData.data(), emptyData.size(), message) == ErrorCode::PROTOCOL_VIOLATION)
        << "DATA parser rejects an empty business payload";

    std::vector<uint8_t> oversizedIdentity;
    appendString(oversizedIdentity, std::string(BIDI_MAX_IDENTITY_LENGTH + 1, 'a'));
    appendString(oversizedIdentity, to);
    oversizedIdentity.push_back(0x01);
    EXPECT_TRUE(parser.parseMessage(MoqBizMsgType::DATA, oversizedIdentity.data(), oversizedIdentity.size(), message) ==
                ErrorCode::PROTOCOL_VIOLATION)
        << "DATA parser enforces the 128-byte identity limit";

    const std::vector<uint8_t> oneByte{0x2a};
    encoded.resize(64);
    const int emptyIdentityLength = writer.writeBizData(encoded.data(), encoded.size(), "", "", oneByte.data(), oneByte.size(), code);
    EXPECT_TRUE(emptyIdentityLength > 0 && parseFrame(encoded.data(), static_cast<size_t>(emptyIdentityLength), frame) &&
                parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR && message.from.empty() &&
                message.to.empty())
        << "DATA codec leaves role-specific empty identity validation to MoqRelay";
}

TEST(BizCodecTest, AcceptsMaximumDataPayload)
{
    const std::string from(BIDI_MAX_IDENTITY_LENGTH, 'a');
    const std::string to(BIDI_MAX_IDENTITY_LENGTH, 'b');
    const std::vector<uint8_t> payload(BIDI_MAX_DATA_LENGTH, 0x5a);
    std::vector<uint8_t> encoded(BIDI_MAX_DATA_PAYLOAD_LENGTH + 16);
    ErrorCode code = ErrorCode::NO_ERROR;
    MoqMsgWriter writer;
    const int length = writer.writeBizData(encoded.data(), encoded.size(), from, to, payload.data(), payload.size(), code);

    BizFrame frame;
    MoqBizMessage message;
    MoqBizParser parser;
    EXPECT_TRUE(length > 0 && parseFrame(encoded.data(), static_cast<size_t>(length), frame) &&
                parser.parseMessage(frame.type, frame.payload, frame.payloadLength, message) == ErrorCode::NO_ERROR && message.from == from &&
                message.to == to && message.payloadLength == BIDI_MAX_DATA_LENGTH && message.payload[0] == 0x5a &&
                message.payload[BIDI_MAX_DATA_LENGTH - 1] == 0x5a)
        << "DATA accepts the 128-byte identities and 10 MiB payload boundary";
}

TEST(BizCodecTest, ExtractsRoomPathFromVariableDepthNamespace)
{
    const FullTrackName source = makeFullTrackName();
    EXPECT_EQ(MoqUtil::bizRoomPath(source), std::vector<std::string>({"tenant", "app", "room"}));

    const FullTrackName shortName{TrackNamespace({"room", "alice"}), source.trackName};
    EXPECT_EQ(MoqUtil::bizRoomPath(shortName), std::vector<std::string>({"room"}));

    const FullTrackName longName{TrackNamespace({"tenant", "app", "region", "room", "alice"}), source.trackName};
    EXPECT_EQ(MoqUtil::bizRoomPath(longName), std::vector<std::string>({"tenant", "app", "region", "room"}));

    const FullTrackName noRoom{TrackNamespace({"alice"}), source.trackName};
    const FullTrackName emptySegment{TrackNamespace({"tenant", "", "alice"}), source.trackName};
    EXPECT_FALSE(MoqUtil::bizRoomPath(noRoom).has_value());
    EXPECT_FALSE(MoqUtil::bizRoomPath(emptySegment).has_value());
}

}  // namespace
