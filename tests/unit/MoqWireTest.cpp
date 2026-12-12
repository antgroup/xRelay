// SPDX-License-Identifier: MIT
#include "MoqWire.h"
#include <gtest/gtest.h>

namespace moq {
namespace {
    using Bytes = std::vector<uint8_t>;
    using P = ParameterType;

    void expectFrame(const Message& source, const Bytes& expected)
    {
        Bytes encoded(expected.size());
        ASSERT_EQ(encodeMessage(encoded.data(), encoded.size(), source), expected.size());
        EXPECT_EQ(encoded, expected);
        Message result{Type::GOAWAY, GoAway{}};
        size_t consumed = 0;
        for (size_t n = 0; n < expected.size(); ++n) {
            SCOPED_TRACE(n);
            EXPECT_EQ(encodeMessage(encoded.data(), n, source), 0u);
            EXPECT_EQ(decodeMessage(expected.data(), n, result, consumed), ErrorCode::PARSE_UNDERFLOW);
            EXPECT_EQ(consumed, 0u);
            EXPECT_EQ(result.type, Type::GOAWAY);
        }
        ASSERT_EQ(decodeMessage(expected.data(), expected.size(), result, consumed), ErrorCode::NO_ERROR);
        EXPECT_EQ(consumed, expected.size());
        EXPECT_EQ(result.type, source.type);
        EXPECT_EQ(result.body.index(), source.body.index());
        ASSERT_EQ(encodeMessage(encoded.data(), encoded.size(), result), expected.size());
        EXPECT_EQ(encoded, expected);
    }

    void expectInvalid(const Bytes& input)
    {
        Message message{Type::GOAWAY, GoAway{"unmodified", 2}};
        size_t consumed = 123;
        EXPECT_EQ(decodeMessage(input.data(), input.size(), message, consumed), ErrorCode::PROTOCOL_VIOLATION);
        EXPECT_EQ(consumed, 0u);
        ASSERT_EQ(message.type, Type::GOAWAY);
        EXPECT_EQ(std::get<GoAway>(message.body).uri, "unmodified");
    }

    TEST(MoqWire, Vi64DraftExamplesAndNonMinimalWidths)
    {
        const std::pair<uint64_t, Bytes> examples[] = {{37, {0x25}},
                                                       {15293, {0xbb, 0xbd}},
                                                       {226442877, {0xed, 0x7f, 0x3e, 0x7d}},
                                                       {2893212287960, {0xfa, 0xa1, 0xa0, 0xe4, 0x03, 0xd8}},
                                                       {151288809941952, {0xfc, 0x89, 0x98, 0xab, 0xc6, 0x6b, 0xc0}},
                                                       {70423237261249041, {0xfe, 0xfa, 0x31, 0x8f, 0xa8, 0xe3, 0xca, 0x11}},
                                                       {UINT64_MAX, Bytes(9, 0xff)}};
        for (const auto& [number, bytes] : examples) {
            Bytes out(bytes.size());
            uint64_t value = 0;
            EXPECT_EQ(writeVi64(out.data(), out.size(), number), bytes.size());
            EXPECT_EQ(out, bytes);
            EXPECT_EQ(readVi64(bytes.data(), bytes.size(), value), bytes.size());
            EXPECT_EQ(value, number);
        }
        for (size_t n = 2; n <= 9; ++n) {
            Bytes input(n);
            input[0] = static_cast<uint8_t>(0xffu << (9 - n));
            input.back() = 37;
            uint64_t value = 0;
            EXPECT_EQ(readVi64(input.data(), input.size(), value), n);
            EXPECT_EQ(value, 37u);
        }
    }

    TEST(MoqWire, Vi64EveryWidthAndShortBuffer)
    {
        for (size_t n = 1; n <= 9; ++n) {
            const uint64_t low = n == 1 ? 0 : uint64_t{1} << (7 * (n - 1));
            const uint64_t high = n == 9 ? UINT64_MAX : (uint64_t{1} << (7 * n)) - 1;
            for (auto v : {low, high}) {
                Bytes data(n, 0x55);
                EXPECT_EQ(writeVi64(data.data(), n - 1, v), 0u);
                EXPECT_EQ(data, Bytes(n, 0x55));
                ASSERT_EQ(writeVi64(data.data(), n, v), n);
                uint64_t parsed = 13;
                for (size_t i = 0; i < n; ++i) {
                    EXPECT_EQ(readVi64(data.data(), i, parsed), 0u);
                    EXPECT_EQ(parsed, 13u);
                }
                EXPECT_EQ(readVi64(data.data(), n, parsed), n);
                EXPECT_EQ(parsed, v);
            }
        }
    }

    TEST(MoqWire, SetupHasNoCountAndUsesAbsoluteTypeParity)
    {
        expectFrame({Type::SETUP, moq::Setup{}}, {0xaf, 0, 0, 0});
        moq::Setup setup{{{1, std::string("/a")}, {5, std::string("x")}, {8, uint64_t{128}}, {0x79, std::string("b")}, {0x79, std::string()}}};
        expectFrame({Type::SETUP, setup}, {0xaf, 0, 0, 15, 1, 2, '/', 'a', 4, 1, 'x', 3, 0x80, 0x80, 0x71, 1, 'b', 0, 0});
        expectFrame({Type::GOAWAY, GoAway{"", 128}}, {0x10, 0, 3, 0, 0x80, 0x80});
    }

    TEST(MoqWire, TrackRequestHasBinaryNamesAndTypedParameters)
    {
        TrackRequest req{128,
                         {TrackNamespace({"ab", std::string(1, '\0')}), "t"},
                         {{P::FORWARD, uint64_t{0}},
                          {P::SUBSCRIBER_PRIORITY, uint64_t{255}},
                          {P::LOCATION_FILTER, LocationFilter{LocationFilter::Kind::AbsoluteRange, {12, 3}, {16, 2}}}}};
        expectFrame({Type::SUBSCRIBE, req}, {3, 0, 21, 0x80, 0x80, 2, 2, 'a', 'b', 1, 0, 1, 't', 3, 0x10, 0, 0x10, 0xff, 1, 4, 12, 3, 4, 2});
        expectFrame({Type::FETCH, TrackRequest{}}, {0x16, 0, 4, 0, 0, 0, 0});
        expectFrame({Type::TRACK_STATUS, TrackRequest{}}, {0xd, 0, 4, 0, 0, 0, 0});
    }

    TEST(MoqWire, ResponsesOmitRequestIdAndResetPropertyDeltas)
    {
        const Properties properties{{0xe, uint64_t{128}}, {0x79, std::string("X")}};
        Publish publish;
        publish.requestId = 2;
        publish.alias = 3;
        publish.properties = properties;
        expectFrame({Type::PUBLISH, publish}, {0x1d, 0, 11, 2, 0, 0, 3, 0, 0xe, 0x80, 0x80, 0x6b, 1, 'X'});
        expectFrame({Type::SUBSCRIBE_OK, SubscribeOk{3, {{P::LARGEST_OBJECT, AbsoluteLocation{5, 7}}}, properties}},
                    {4, 0, 11, 3, 1, 9, 5, 7, 0xe, 0x80, 0x80, 0x6b, 1, 'X'});
        expectFrame({Type::REQUEST_OK, RequestOk{}}, {7, 0, 1, 0});
        expectFrame({Type::FETCH_OK, FetchOk{1, {4, 2}, {}}}, {0x18, 0, 4, 1, 4, 2, 0});
        expectFrame({Type::PUBLISH_DONE, PublishDone{2, 5, "ok"}}, {0xb, 0, 5, 2, 5, 2, 'o', 'k'});
        expectFrame({Type::PUBLISH_STATE_NOTIFY, Parameters{{P::FORWARD, uint64_t{1}}}}, {0x22, 0, 3, 1, 0x10, 1});
        expectFrame({Type::REQUEST_UPDATE, Update{7, {{P::FORWARD, uint64_t{0}}}}}, {2, 0, 4, 7, 1, 0x10, 0});
    }

    TEST(MoqWire, NamespacePrefixesAndSuffixes)
    {
        const TrackNamespace ns({"a"});
        for (auto type : {Type::PUBLISH_NAMESPACE, Type::SUBSCRIBE_NAMESPACE, Type::SUBSCRIBE_TRACKS}) {
            expectFrame({type, NamespaceRequest{2, ns, {}}}, {static_cast<uint8_t>(type), 0, 5, 2, 1, 1, 'a', 0});
        }
        expectFrame({Type::NAMESPACE, ns}, {8, 0, 3, 1, 1, 'a'});
        expectFrame({Type::NAMESPACE_DONE, TrackNamespace{}}, {0xe, 0, 1, 0});
        expectFrame({Type::PUBLISH_SKIPPED, FullTrackName{ns, "t"}}, {0xf, 0, 5, 1, 1, 'a', 1, 't'});
        expectFrame({Type::REQUEST_UPDATE, Update{4, {{P::TRACK_NAMESPACE_PREFIX, ns}}}}, {2, 0, 6, 4, 1, 0x34, 1, 1, 'a'});
    }

    TEST(MoqWire, RequestErrorHasRedirectOnlyWhenRequired)
    {
        RequestError error{RequestErrorCode::DOES_NOT_EXIST, 0, "no", std::nullopt};
        expectFrame({Type::REQUEST_ERROR, error}, {5, 0, 5, 0x10, 0, 2, 'n', 'o'});
        error.code = RequestErrorCode::REDIRECT;
        error.redirect = Redirect{"", {TrackNamespace({"a"}), "b"}};
        expectFrame({Type::REQUEST_ERROR, error}, {5, 0, 11, 0x34, 0, 2, 'n', 'o', 0, 1, 1, 'a', 1, 'b'});
        expectInvalid({5, 0, 3, 0x34, 0, 0});
        expectInvalid({5, 0, 4, 0x10, 0, 0, 0});
    }

    TEST(MoqWire, ConsumesOneFrameAndOwnsDecodedBytes)
    {
        Bytes input{0xaf, 0, 0, 3, 7, 1, 'X', 0x10, 0, 2, 0, 0};
        Message first{}, second{};
        size_t n = 0;
        ASSERT_EQ(decodeMessage(input.data(), input.size(), first, n), ErrorCode::NO_ERROR);
        ASSERT_EQ(n, 7u);
        size_t next = 0;
        ASSERT_EQ(decodeMessage(input.data() + n, input.size() - n, second, next), ErrorCode::NO_ERROR);
        EXPECT_EQ(n + next, input.size());
        input[6] = 'y';
        ASSERT_EQ(first.type, Type::SETUP);
        const auto& options = std::get<moq::Setup>(first.body).options;
        ASSERT_EQ(options.size(), 1u);
        EXPECT_EQ(std::get<std::string>(options[0].value), "X");
        EXPECT_EQ(second.type, Type::GOAWAY);
    }

    TEST(MoqWire, RejectsUnknownTypesTruncatedFieldsAndOverflow)
    {
        expectInvalid({0x20, 0, 0});
        expectInvalid({0x21, 0, 0});
        expectInvalid({0xaf, 0, 0, 2, 1, 1, 7, 0, 1, 0});
        expectInvalid({0xaf, 0, 0, 4, 1, 0xc1, 0, 0});
        expectInvalid({0xaf, 0, 0, 12, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 1, 0});
        expectInvalid({2, 0, 4, 1, 1, 0x10, 2});
        expectInvalid({2, 0, 4, 1, 1, 0x7f, 0});
        expectInvalid({2, 0, 6, 1, 2, 0x10, 1, 0, 0});
        expectInvalid({2, 0, 15, 1, 1, 0x21, 3, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 1});
        expectInvalid({8, 0, 2, 1, 0});
        expectInvalid({8, 0, 1, 33});
        expectInvalid({0x18, 0, 4, 0, 0, 0, 1});
    }

    TEST(MoqWire, EnforcesParameterScopeAndRepeatability)
    {
        expectInvalid({0xaf, 0, 0, 4, 8, 1, 0, 2});
        expectInvalid({0x50, 0, 5, 0, 0, 1, 0x10, 1});
        expectInvalid({7, 0, 3, 1, 0x10, 1});
        expectInvalid({0x22, 0, 3, 1, 0x20, 1});
        expectInvalid({0x16, 0, 6, 2, 0, 0, 1, 0x22, 0});
        expectInvalid({3, 0, 6, 2, 0, 0, 1, 0x35, 2});
        expectFrame({Type::SUBSCRIBE, TrackRequest{0, {}, {{P::SUBGROUP_FILTER, std::string("ab")}, {P::SUBGROUP_FILTER, std::string("c")}}}},
                    {3, 0, 11, 0, 0, 0, 2, 0x25, 2, 'a', 'b', 0, 1, 'c'});
    }

    TEST(MoqWire, PerStreamFragmentationAndCoalescing)
    {
        using Result = MessageDecoder::Result;
        const Bytes input{0xaf, 0, 0, 3, 7, 1, 'x', 0x10, 0, 2, 0, 0};
        for (size_t split = 0; split <= input.size(); ++split) {
            MessageDecoder stream;
            std::vector<Type> received;
            auto onMessage = [&](Message&& m, size_t n) {
                EXPECT_EQ(n, m.type == Type::SETUP ? 7u : 5u);
                received.push_back(m.type);
                return true;
            };
            EXPECT_EQ(stream.process(input.data(), split, false, onMessage), Result::NeedInput);
            EXPECT_EQ(stream.process(input.data() + split, input.size() - split, false, onMessage), Result::NeedInput);
            EXPECT_EQ(received, (std::vector<Type>{Type::SETUP, Type::GOAWAY}));
        }
    }

    TEST(MoqWire, InterleavedStreamsAndTruncatedFin)
    {
        using Result = MessageDecoder::Result;
        MessageDecoder first, second;
        const Bytes request{3, 0, 4, 2, 0, 0, 0};
        const Bytes update{2, 0, 4, 4, 1, 0x10, 1};
        std::vector<Type> frames;
        auto collect = [&](Message&& m, size_t n) {
            EXPECT_EQ(n, 7u);
            frames.push_back(m.type);
            return true;
        };
        EXPECT_EQ(first.process(request.data(), 1, false, collect), Result::NeedInput);
        for (auto byte : update)
            EXPECT_EQ(second.process(&byte, 1, false, collect), Result::NeedInput);
        EXPECT_EQ(first.process(request.data() + 1, request.size() - 1, true, collect), Result::NeedInput);
        EXPECT_EQ(frames, (std::vector<Type>{Type::REQUEST_UPDATE, Type::SUBSCRIBE}));
        EXPECT_EQ(second.process(request.data(), 3, false, collect), Result::NeedInput);
        EXPECT_EQ(second.process(nullptr, 0, true, collect), Result::ProtocolViolation);
        EXPECT_EQ(frames.size(), 2u);
    }

    TEST(MoqWire, StopsBeforeInvalidNextMessage)
    {
        MessageDecoder stream;
        const Bytes frames{7, 0, 1, 0, 0x20, 0, 0};
        size_t count = 0;
        auto stop = [&](Message&&, size_t) {
            ++count;
            return false;
        };
        EXPECT_EQ(stream.process(frames.data(), frames.size(), false, stop), MessageDecoder::Result::Stopped);
        EXPECT_EQ(count, 1u);
    }

    TEST(MoqWire, EnforcesNameAndMessageLimits)
    {
        Bytes buf(70000);
        TrackRequest req{0, {TrackNamespace({std::string(4095, 'x')}), "a"}, {}};
        EXPECT_GT(encodeMessage(buf.data(), buf.size(), {Type::SUBSCRIBE, req}), 0u);
        req.name.trackName += "b";
        EXPECT_EQ(encodeMessage(buf.data(), buf.size(), {Type::SUBSCRIBE, req}), 0u);
        moq::Setup setup{{{7, std::string(65531, 'a')}}};
        const auto size = encodeMessage(buf.data(), buf.size(), {Type::SETUP, setup});
        ASSERT_EQ(size, 65539u);
        Message result{};
        size_t n = 0;
        EXPECT_EQ(decodeMessage(buf.data(), size, result, n), ErrorCode::NO_ERROR);
        EXPECT_EQ(n, size);
        std::get<std::string>(setup.options[0].value).push_back('x');
        EXPECT_EQ(encodeMessage(buf.data(), buf.size(), {Type::SETUP, setup}), 0u);
        EXPECT_EQ(encodeMessage(buf.data(), buf.size(), {Type::SETUP, RequestOk{}}), 0u);
        EXPECT_EQ(encodeMessage(buf.data(), buf.size(), {Type::SETUP, moq::Setup{{{4, uint64_t{0}}, {1, std::string("x")}}}}), 0u);
    }
}  // namespace
}  // namespace moq
