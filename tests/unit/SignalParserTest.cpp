// SPDX-License-Identifier: MIT
#include "MoqLogger.h"
#include "MoqStream.h"
#include <gtest/gtest.h>
#include <random>
#include <vector>

namespace {
MoqControlStream controlStream()
{
    static const bool loggerInitialized = [] {
        MoqLogger::instance().init(spdlog::level::off, "_signal_parser_test", "/tmp");
        return true;
    }();
    (void)loggerInitialized;
    return MoqControlStream(0xff00000E);
}

using ProcessResult = MoqControlStream::ProcessResult;

bool rejectUnexpectedFrame(const MoqSignalInfo&, bool)
{
    ADD_FAILURE() << "Unexpected control frame";
    return false;
}

TEST(SignalParserTest, RejectsTrailingBytesInsideDeclaredFrame)
{
    auto parser = controlStream();
    const uint8_t frame[] = {0x0a, 0, 2, 1, 0};
    EXPECT_EQ(parser.process(frame, sizeof(frame), rejectUnexpectedFrame), ProcessResult::ProtocolViolation);
}

TEST(SignalParserTest, RejectsTruncatedFieldInCompleteFrame)
{
    auto parser = controlStream();
    const uint8_t frame[] = {0x0a, 0, 1, 0x40};
    EXPECT_EQ(parser.process(frame, sizeof(frame), rejectUnexpectedFrame), ProcessResult::ProtocolViolation);
}

TEST(SignalParserTest, RejectsOversizeLengthBeforeWaitingForPayload)
{
    auto parser = controlStream();
    const uint8_t frame[] = {0x0a, 0xff, 0xff};
    EXPECT_EQ(parser.process(frame, sizeof(frame), rejectUnexpectedFrame), ProcessResult::ProtocolViolation);
}

TEST(SignalParserTest, RejectsEmptyPayload)
{
    auto parser = controlStream();
    const uint8_t frame[] = {0x0a, 0, 0};
    EXPECT_EQ(parser.process(frame, sizeof(frame), rejectUnexpectedFrame), ProcessResult::ProtocolViolation);
}

TEST(SignalParserTest, AcceptsEveryFragmentBoundary)
{
    const uint8_t frame[] = {0x0a, 0, 2, 0x40, 0x41};
    for (size_t split = 1; split < sizeof(frame); ++split) {
        auto parser = controlStream();
        EXPECT_EQ(parser.process(frame, split, rejectUnexpectedFrame), ProcessResult::NeedInput);
        std::vector<uint64_t> ids;
        const auto result = parser.process(frame + split, sizeof(frame) - split, [&](const MoqSignalInfo& info, bool pending) {
            EXPECT_FALSE(pending);
            ids.push_back(std::get<UnSubscribe>(info.content).requestId);
            return true;
        });
        EXPECT_EQ(result, ProcessResult::NeedInput);
        EXPECT_EQ(ids, (std::vector<uint64_t>{65}));
    }
}

TEST(SignalParserTest, KeepsConcatenatedFramesSeparate)
{
    auto parser = controlStream();
    const uint8_t frames[] = {0x0a, 0, 1, 3, 0x0a, 0, 1, 5};
    std::vector<uint64_t> ids;
    std::vector<bool> pendingAfterFrame;
    const auto result = parser.process(frames, sizeof(frames), [&](const MoqSignalInfo& info, bool pending) {
        ids.push_back(std::get<UnSubscribe>(info.content).requestId);
        pendingAfterFrame.push_back(pending);
        return true;
    });
    EXPECT_EQ(result, ProcessResult::NeedInput);
    EXPECT_EQ(ids, (std::vector<uint64_t>{3, 5}));
    EXPECT_EQ(pendingAfterFrame, (std::vector<bool>{true, false}));
}

TEST(SignalParserTest, StopsBeforeParsingNextFrameWhenCallbackRejects)
{
    auto parser = controlStream();
    const uint8_t frames[] = {0x0a, 0, 1, 3, 0x0a, 0, 0};
    std::vector<uint64_t> ids;
    const auto result = parser.process(frames, sizeof(frames), [&](const MoqSignalInfo& info, bool pending) {
        EXPECT_TRUE(pending);
        ids.push_back(std::get<UnSubscribe>(info.content).requestId);
        return false;
    });
    EXPECT_EQ(result, ProcessResult::Stopped);
    EXPECT_EQ(ids, (std::vector<uint64_t>{3}));
}

TEST(SignalParserTest, RandomizedFramingCorpusTerminatesWithinInputBound)
{
    std::mt19937 random(0x52454c41);
    for (size_t sample = 0; sample < 4096; ++sample) {
        auto parser = controlStream();
        std::vector<uint8_t> bytes(3 + random() % 253);
        for (auto& byte : bytes)
            byte = static_cast<uint8_t>(random());
        // Mix arbitrary framing with complete bounded payloads to exercise
        // actual message decoders as well as early framing rejection.
        if (sample % 2 == 0) {
            bytes[0] = static_cast<uint8_t>(random() % 32);
            bytes[1] = 0;
            bytes[2] = static_cast<uint8_t>(bytes.size() - 3);
        }
        size_t completed = 0;
        const auto result = parser.process(bytes.data(), bytes.size(), [&](const MoqSignalInfo&, bool) { return ++completed <= bytes.size(); });
        EXPECT_NE(result, ProcessResult::Stopped);
        EXPECT_LE(completed, bytes.size());
    }
}
}  // namespace
