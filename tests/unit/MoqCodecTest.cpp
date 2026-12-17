// SPDX-License-Identifier: MIT
#include "protocol/MoqCodec.h"
#include <algorithm>
#include <gtest/gtest.h>
#include <random>

namespace moq {
namespace {
    constexpr moq::Codec kCodec{moq::Version::Draft22};
    using Bytes = std::vector<uint8_t>;
    using P = ParameterType;

    void expectFrame(const Message& source, const Bytes& expected)
    {
        Bytes encoded(expected.size());
        ASSERT_EQ(kCodec.encodeMessage(encoded.data(), encoded.size(), source), expected.size());
        EXPECT_EQ(encoded, expected);
        Message result{Type::GOAWAY, GoAway{}};
        size_t consumed = 0;
        for (size_t n = 0; n < expected.size(); ++n) {
            SCOPED_TRACE(n);
            EXPECT_EQ(kCodec.encodeMessage(encoded.data(), n, source), 0u);
            EXPECT_EQ(kCodec.decodeMessage(expected.data(), n, result, consumed), ErrorCode::PARSE_UNDERFLOW);
            EXPECT_EQ(consumed, 0u);
            EXPECT_EQ(result.type, Type::GOAWAY);
        }
        ASSERT_EQ(kCodec.decodeMessage(expected.data(), expected.size(), result, consumed), ErrorCode::NO_ERROR);
        EXPECT_EQ(consumed, expected.size());
        EXPECT_EQ(result.type, source.type);
        EXPECT_EQ(result.body.index(), source.body.index());
        ASSERT_EQ(kCodec.encodeMessage(encoded.data(), encoded.size(), result), expected.size());
        EXPECT_EQ(encoded, expected);
    }

    void expectInvalid(const Bytes& input)
    {
        Message message{Type::GOAWAY, GoAway{"unmodified", 2}};
        size_t consumed = 123;
        EXPECT_EQ(kCodec.decodeMessage(input.data(), input.size(), message, consumed), ErrorCode::PROTOCOL_VIOLATION);
        EXPECT_EQ(consumed, 0u);
        ASSERT_EQ(message.type, Type::GOAWAY);
        EXPECT_EQ(std::get<GoAway>(message.body).uri, "unmodified");
    }

    TEST(MoqCodec, Vi64DraftExamplesAndNonMinimalWidths)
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

    TEST(MoqCodec, Vi64EveryWidthAndShortBuffer)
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

    TEST(MoqCodec, TokenCacheValidatesAliasesAndChargesOnlyRegisteredValues)
    {
        AuthTokenCache cache;
        const std::string use{2, 7}, retire{0, 7}, literal{3, 1, 'a'}, reg{1, 7, 1, 'a'};
        EXPECT_EQ(ErrorCode::PROTOCOL_VIOLATION, cache.process({use}, true));
        EXPECT_EQ(ErrorCode::PROTOCOL_VIOLATION, cache.process({retire}, true));
        EXPECT_EQ(ErrorCode::KEY_VALUE_FORMATTING_ERROR, cache.process({std::string{1, 7}}, false));
        EXPECT_EQ(ErrorCode::KEY_VALUE_FORMATTING_ERROR, cache.process({std::string{2, 7, 0}}, false));
        EXPECT_EQ(ErrorCode::NO_ERROR, cache.process({reg}, true));
        EXPECT_EQ(ErrorCode::DUPLICATE_AUTH_TOKEN_ALIAS, cache.process({reg}, false));
        EXPECT_EQ(ErrorCode::MALFORMED_AUTH_TOKEN, cache.process({literal, use}, false));
        const auto full = std::string{1, 8, 1} + std::string(AuthTokenCache::capacity - 16, 'x');
        EXPECT_EQ(ErrorCode::NO_ERROR, cache.process({full}, true));
        EXPECT_EQ(ErrorCode::UNKNOWN_AUTH_TOKEN_ALIAS, cache.process({std::string{2, 8}}, false));
        EXPECT_EQ(ErrorCode::AUTH_TOKEN_CACHE_OVERFLOW, cache.process({full}, false));
        EXPECT_EQ(ErrorCode::NO_ERROR, cache.process({retire, full}, false));
        EXPECT_EQ(ErrorCode::UNKNOWN_AUTH_TOKEN_ALIAS, cache.process({use}, false));
    }

    TEST(MoqCodec, SetupHasNoCountAndUsesAbsoluteTypeParity)
    {
        expectFrame({Type::SETUP, moq::Setup{}}, {0xaf, 0, 0, 0});
        moq::Setup setup{{{1, std::string("/a")}, {5, std::string("x")}, {8, uint64_t{128}}, {0x79, std::string("b")}, {0x79, std::string()}}};
        expectFrame({Type::SETUP, setup}, {0xaf, 0, 0, 15, 1, 2, '/', 'a', 4, 1, 'x', 3, 0x80, 0x80, 0x71, 1, 'b', 0, 0});
        expectFrame({Type::GOAWAY, GoAway{"", 128}}, {0x10, 0, 3, 0, 0x80, 0x80});
    }

    TEST(MoqCodec, TrackRequestHasBinaryNamesAndTypedParameters)
    {
        Subscribe req{128, {TrackNamespace({"ab", std::string(1, '\0')}), "t"}};
        req.forward = false;
        req.priority = 255;
        req.locationFilters.push_back({LocationFilter::Kind::AbsoluteRange, {12, 3}, {16, 2}});
        expectFrame({Type::SUBSCRIBE, req}, {3, 0, 21, 0x80, 0x80, 2, 2, 'a', 'b', 1, 0, 1, 't', 3, 0x10, 0, 0x10, 0xff, 1, 4, 12, 3, 4, 2});
        expectFrame({Type::FETCH, Fetch{}}, {0x16, 0, 4, 0, 0, 0, 0});
        expectFrame({Type::TRACK_STATUS, TrackRequest{}}, {0xd, 0, 4, 0, 0, 0, 0});
    }

    TEST(MoqCodec, SubscribeParametersUseWireOrderAndPreserveExplicitZeroes)
    {
        Subscribe sub;
        expectFrame({Type::SUBSCRIBE, sub}, {3, 0, 4, 0, 0, 0, 0});
        sub.timeouts = {0, 6};
        sub.rendezvousTimeoutMs = 5;
        sub.forward = false;
        sub.priority = 7;
        sub.locationFilters = {{LocationFilter::Kind::NextObject}};
        sub.groupOrder = GroupOrder::NewestFirst;
        sub.fillParameters = std::string{0};
        sub.parameters = {
            {P::AUTHORIZATION_TOKEN, std::string("a")}, {P::AUTHORIZATION_TOKEN, std::string("b")}, {P::OBJECTID_FILTER, std::string{0, 3}}};
        sub.newGroup = 0;
        sub.includeProperties = false;
        expectFrame({Type::SUBSCRIBE, sub},
                    {3, 0, 35, 0, 0, 0, 13, 2, 0, 1, 1, 'a', 0, 1, 'b', 1, 5, 2, 6, 10, 0, 16, 7, 1, 5, 1, 2, 1, 1, 0, 3, 2, 0, 3, 12, 0, 3, 0});
        expectFrame({Type::SUBSCRIBE_OK, SubscribeOk{7, AbsoluteLocation{5, 7}, {}, 0}}, {4, 0, 7, 7, 2, 8, 0, 1, 5, 7});
    }

    TEST(MoqCodec, SubscribeKeepsRepeatedParametersAroundSparseFields)
    {
        const Bytes input{3, 0, 18, 2, 0, 0, 5, 3, 1, 'a', 0, 1, 'b', 0x1e, 5, 4, 2, 0, 2, 0x0d, 0};
        Message message;
        size_t consumed = 0;
        ASSERT_EQ(kCodec.decodeMessage(input.data(), input.size(), message, consumed), ErrorCode::NO_ERROR);
        ASSERT_EQ(input.size(), consumed);
        const auto& sub = std::get<Subscribe>(message.body);
        EXPECT_TRUE(sub.forward);
        EXPECT_TRUE(sub.includeProperties);
        EXPECT_EQ(128, sub.priority);
        EXPECT_EQ(GroupOrder::Default, sub.groupOrder);
        EXPECT_FALSE(sub.timeouts.object);
        EXPECT_FALSE(sub.fillParameters);
        EXPECT_EQ(0u, sub.newGroup);
        ASSERT_EQ(1u, sub.locationFilters.size());
        EXPECT_EQ(LocationFilter::Kind::NextObject, sub.locationFilters.front().kind);
        ASSERT_EQ(3u, sub.parameters.size());
        EXPECT_EQ(P::AUTHORIZATION_TOKEN, sub.parameters[0].type);
        EXPECT_EQ(P::AUTHORIZATION_TOKEN, sub.parameters[1].type);
        EXPECT_EQ(P::SUBGROUP_FILTER, sub.parameters[2].type);
        expectFrame(message, input);
    }

    TEST(MoqCodec, ResponsesOmitRequestIdAndResetPropertyDeltas)
    {
        const Properties properties{{0xe, uint64_t{128}}, {0x79, std::string("X")}};
        Publish publish;
        publish.requestId = 2;
        publish.trackAlias = 3;
        publish.properties = properties;
        expectFrame({Type::PUBLISH, publish}, {0x1d, 0, 11, 2, 0, 0, 3, 0, 0xe, 0x80, 0x80, 0x6b, 1, 'X'});
        expectFrame({Type::SUBSCRIBE_OK, SubscribeOk{3, AbsoluteLocation{5, 7}, properties}},
                    {4, 0, 11, 3, 1, 9, 5, 7, 0xe, 0x80, 0x80, 0x6b, 1, 'X'});
        expectFrame({Type::REQUEST_OK, RequestOk{}}, {7, 0, 1, 0});
        expectFrame({Type::FETCH_OK, FetchOk{1, {4, 2}, {}}}, {0x18, 0, 4, 1, 4, 2, 0});
        expectFrame({Type::PUBLISH_DONE, PublishDone{2, 5, "ok"}}, {0xb, 0, 5, 2, 5, 2, 'o', 'k'});
        expectFrame({Type::PUBLISH_STATE_NOTIFY, Parameters{{P::FORWARD, uint64_t{1}}}}, {0x22, 0, 3, 1, 0x10, 1});
        expectFrame({Type::REQUEST_UPDATE, Update{7, {{P::FORWARD, uint64_t{0}}}}}, {2, 0, 4, 7, 1, 0x10, 0});
    }

    TEST(MoqCodec, Draft22TrackPropertyAndFetchBoundaries)
    {
        EXPECT_FALSE(kCodec.hasUnsupportedTrackProperties({{0x3fff, uint64_t{0}}, {0x8000, uint64_t{0}}}));
        EXPECT_TRUE(kCodec.hasUnsupportedTrackProperties({{0x4000, uint64_t{0}}}));
        EXPECT_TRUE(kCodec.hasUnsupportedTrackProperties({{0x7fff, uint64_t{0}}}));
        EXPECT_TRUE(canEncodeFetchRangeEnd(std::nullopt, 0));
        EXPECT_FALSE(canEncodeFetchRangeEnd(AbsoluteLocation{3, 4}, 3));
        EXPECT_TRUE(canEncodeFetchRangeEnd(AbsoluteLocation{3, 4}, 2));
    }

    TEST(MoqCodec, ForwardPreservesOmittedAndExplicitValues)
    {
        expectFrame({Type::REQUEST_UPDATE, Update{7, {}}}, {2, 0, 2, 7, 0});
        expectFrame({Type::REQUEST_UPDATE, Update{7, {{P::FORWARD, uint64_t{1}}}}}, {2, 0, 4, 7, 1, 0x10, 1});
        expectFrame({Type::SUBSCRIBE_TRACKS, NamespaceRequest{0, {}, {{P::FORWARD, uint64_t{0}}}}}, {0x51, 0, 5, 0, 0, 1, 0x10, 0});
        expectFrame({Type::REQUEST_UPDATE,
                     Update{7, {{P::OBJECT_DELIVERY_TIMEOUT, uint64_t{3}}, {P::FORWARD, uint64_t{0}}, {P::SUBSCRIBER_PRIORITY, uint64_t{2}}}}},
                    {2, 0, 8, 7, 3, 2, 3, 0xe, 0, 0x10, 2});
        Bytes out(32);
        EXPECT_EQ(kCodec.encodeMessage(out.data(), out.size(), {Type::SUBSCRIBE_NAMESPACE, NamespaceRequest{0, {}, {{P::FORWARD, uint64_t{1}}}}}),
                  0u);
        EXPECT_EQ(
            kCodec.encodeMessage(out.data(), out.size(), {Type::REQUEST_UPDATE, Update{7, {{P::FORWARD, uint64_t{0}}, {P::FORWARD, uint64_t{1}}}}}),
            0u);
    }

    TEST(MoqCodec, PublishLargestIsPresentOnlyWhenAdvertised)
    {
        Publish publish;
        publish.requestId = 2;
        publish.trackAlias = 3;
        expectFrame({Type::PUBLISH, publish}, {0x1d, 0, 5, 2, 0, 0, 3, 0});
        publish.largest = AbsoluteLocation{64, 257};
        expectFrame({Type::PUBLISH, publish}, {0x1d, 0, 9, 2, 0, 0, 3, 1, 9, 64, 0x81, 1});
    }

    TEST(MoqCodec, PublishAndRequestOkUseTypedParametersInWireOrder)
    {
        Publish pub;
        pub.trackAlias = 7;
        pub.timeouts = {0, 4};
        pub.parameters = {{P::AUTHORIZATION_TOKEN, std::string("a")}, {P::AUTHORIZATION_TOKEN, std::string("b")}};
        pub.expires = 0;
        pub.largest = AbsoluteLocation{5, 7};
        pub.forward = false;
        pub.priority = 255;
        pub.filter = LocationFilter{};
        pub.groupOrder = GroupOrder::OldestFirst;
        pub.properties = {{14, uint64_t{30}}};
        expectFrame({Type::PUBLISH, pub},
                    {0x1d, 0, 30, 0, 0, 0, 7, 10, 2, 0, 1, 1, 'a', 0, 1, 'b', 3, 4, 2, 0, 1, 5, 7, 7, 0, 16, 255, 1, 0, 1, 1, 14, 30});
        expectFrame({Type::REQUEST_OK, PublishOk{0, {}, {}}}, {7, 0, 3, 1, 8, 0});
        expectFrame({Type::REQUEST_OK, RequestOk{12, AbsoluteLocation{5, 7}, {}}}, {7, 0, 6, 2, 8, 12, 1, 5, 7});

        Bytes out(128);
        pub.parameters = {{P::OBJECTID_FILTER, std::string{0, 3}}};
        EXPECT_EQ(kCodec.encodeMessage(out.data(), out.size(), {Type::PUBLISH, pub}), 0u);
    }

    TEST(MoqCodec, FetchAndFetchOkUseTypedParametersInWireOrder)
    {
        Fetch fetch;
        fetch.fillTimeout = 0;
        fetch.priority = 0;
        fetch.groupOrder = GroupOrder::NewestFirst;
        fetch.includeProperties = false;
        fetch.locationFilters = {{LocationFilter::Kind::NextObject}};
        fetch.parameters = {{P::AUTHORIZATION_TOKEN, std::string("a")}, {P::OBJECTID_FILTER, std::string{0, 3}}};
        expectFrame({Type::FETCH, fetch}, {0x16, 0, 21, 0, 0, 0, 7, 3, 1, 'a', 7, 0, 22, 0, 1, 5, 1, 2, 4, 2, 0, 3, 15, 0});
        expectFrame({Type::FETCH_OK, FetchOk{1, {4, 2}, {{14, uint64_t{30}}}}}, {0x18, 0, 6, 1, 4, 2, 0, 14, 30});
        expectInvalid({0x18, 0, 4, 2, 4, 2, 0});
        expectInvalid({0x18, 0, 4, 0, 4, 2, 1});
        Bytes out(128);
        fetch.parameters = {{P::SUBSCRIBER_PRIORITY, uint64_t{12}}};
        EXPECT_EQ(kCodec.encodeMessage(out.data(), out.size(), {Type::FETCH, fetch}), 0u);
    }

    TEST(MoqCodec, DatagramFlagsAndProperties)
    {
        DatagramObjectHeader header{};
        const Bytes wire{0x0f, 0x80, 0x80, 99, 5, 2, 7, 1, 1, 'a', 42};
        ASSERT_EQ(kCodec.decodeDatagram(wire.data(), wire.size(), header), wire.size() - 1);
        EXPECT_EQ(header.trackAlias.value, 128u);
        EXPECT_EQ(header.groupId, 99u);
        EXPECT_EQ(header.objectId, 0u);
        EXPECT_FALSE(header.priority.has_value());
        EXPECT_TRUE(header.endOfGroup);
        ASSERT_EQ(header.properties.size(), 2u);
        EXPECT_EQ(header.properties.back().type, 3u);
        Bytes out(wire.size());
        for (size_t n = 0; n < wire.size(); ++n)
            EXPECT_EQ(kCodec.encodeDatagram(out.data(), n, header, &wire.back(), 1), 0u);
        ASSERT_EQ(kCodec.encodeDatagram(out.data(), out.size(), header, &wire.back(), 1), wire.size());
        EXPECT_EQ(out, wire);
        for (const auto& bad : std::vector<Bytes>{
                 {0x10}, {0x40}, {0x22, 1, 2, 3, 4, 3}, {0x0d, 1, 2, 0}, {0x2c, 1, 2, 3, 1}, {0x2d, 1, 2, 2, 2, 1, 3}, {0x0d, 1, 2, 2, 1}}) {
            EXPECT_EQ(kCodec.decodeDatagram(bad.data(), bad.size(), header), 0u);
        }
    }

    TEST(MoqCodec, SubgroupHeaderAndObjectUseVi64)
    {
        SubgroupHeader subgroup{0x35, 128, 99, 256, std::nullopt};
        Bytes out(256);
        ASSERT_EQ(kCodec.encodeSubgroupHeader(out.data(), out.size(), subgroup), 6u);
        EXPECT_EQ(Bytes(out.begin(), out.begin() + 6), (Bytes{0x35, 0x80, 0x80, 99, 0x81, 0}));
        SubgroupObjectHeader object{};
        object.objectIdDelta = 128;
        object.properties = {{1, std::string(128, 'a')}};
        object.payloadLength = 256;
        const size_t size = kCodec.encodeObjectHeader(out.data(), out.size(), subgroup, object);
        ASSERT_EQ(size, 137u);
        EXPECT_EQ(Bytes(out.begin(), out.begin() + 7), (Bytes{0x80, 0x80, 0x80, 131, 1, 0x80, 0x80}));
        EXPECT_EQ(out[size - 2], 0x81);
        EXPECT_EQ(out[size - 1], 0);
        for (size_t n = 0; n < size; ++n)
            EXPECT_EQ(kCodec.encodeObjectHeader(out.data(), n, subgroup, object), 0u);
    }

    TEST(MoqCodec, RangeFiltersCombineSetsAndReplaceOnlyTheSelectedRule)
    {
        Filters filters;
        const Properties track{{14, uint64_t{9}}}, object{{4, uint64_t{8}}}, none;
        ASSERT_TRUE(applyRangeFilters({{P::SUBGROUP_FILTER, std::string{0, 3, 2, 5, 5}},
                                       {P::OBJECTID_FILTER, std::string{0, 7}},
                                       {P::PRIORITY_FILTER, std::string{0, 9, 0}},
                                       {P::OBJECT_PROPERTY_FILTER, std::string{1, 4, 8, 0}},
                                       {P::TRACK_PROPERTY_FILTER, std::string{1, 14, 9, 0}}},
                                      filters));
        ASSERT_TRUE(filters);
        EXPECT_TRUE(filters->matches(track, &none, 5, 7, 9));
        EXPECT_TRUE(filters->matches(track, &none, 10, 20, 9));
        EXPECT_FALSE(filters->matches(track, &none, 6, 9, 9));
        EXPECT_FALSE(filters->matches(track, &none, 4, 6, 9));
        EXPECT_FALSE(filters->matches(track, &none, 4, 7, 8));
        EXPECT_TRUE(filters->matches(track, &object, std::nullopt, 0, 1));
        EXPECT_FALSE(filters->matches(none, &object, std::nullopt, 0, 1));
        const auto original = filters;
        ASSERT_TRUE(applyRangeFilters({{P::OBJECTID_FILTER, std::string{0, 2, 0}}, {P::PRIORITY_FILTER, std::string{}}}, filters, true));
        EXPECT_TRUE(filters->matches(track, &none, 4, 2, 99));
        EXPECT_FALSE(filters->matches(track, &none, 4, 7, 9));
        EXPECT_TRUE(original->matches(track, &none, 4, 7, 9));
    }

    TEST(MoqCodec, InvalidFilterUpdatesLeavePriorSelectionIntact)
    {
        Filters filters;
        ASSERT_TRUE(applyRangeFilters({{P::OBJECTID_FILTER, std::string(129, 0)}}, filters));
        auto old = filters;
        EXPECT_FALSE(applyRangeFilters({{P::SUBGROUP_FILTER, std::string{1, 0}}}, filters, true));
        EXPECT_FALSE(applyRangeFilters({{P::OBJECTID_FILTER, std::string{0, 3}}, {P::OBJECTID_FILTER, std::string{0, 4}}}, filters, true));
        EXPECT_FALSE(applyRangeFilters({{P::OBJECT_PROPERTY_FILTER, std::string{1, 3, 9}}}, filters, true));
        EXPECT_FALSE(applyRangeFilters({{P::PRIORITY_FILTER, std::string{1, char(0x81), 0}}}, filters, true));
        std::string overflow(10, char(0xff));
        overflow[0] = 0;
        overflow.push_back(1);
        EXPECT_FALSE(applyRangeFilters({{P::OBJECTID_FILTER, overflow}}, filters, true));
        EXPECT_EQ(old, filters);
        ASSERT_TRUE(applyRangeFilters({{P::OBJECTID_FILTER, std::string{}}}, filters, true));
        EXPECT_FALSE(filters);
    }

    TEST(MoqCodec, FetchHeaderUsesOnlyTheOutgoingStreamHistory)
    {
        Bytes bytes(32);
        ASSERT_EQ(3u, kCodec.encodeFetchHeader(bytes.data(), bytes.size(), 128));
        EXPECT_EQ((Bytes{5, 0x80, 0x80}), Bytes(bytes.begin(), bytes.begin() + 3));
        EXPECT_EQ(0u, kCodec.encodeFetchHeader(bytes.data(), 2, 128));

        FetchHistory history;
        FetchObjectHeader object;
        object.groupId = 7;
        object.subgroupId = 2;
        object.objectId = 4;
        object.priority = 100;
        object.properties = {{14, uint64_t{1}}};
        const Bytes expected{0x3f, 7, 2, 4, 100, 2, 14, 1, 0};
        for (size_t capacity = 0; capacity < expected.size(); ++capacity)
            EXPECT_EQ(0u, kCodec.encodeFetchObjectHeader(bytes.data(), capacity, object, history, GroupOrder::OldestFirst));
        ASSERT_EQ(expected.size(), kCodec.encodeFetchObjectHeader(bytes.data(), bytes.size(), object, history, GroupOrder::OldestFirst));
        EXPECT_TRUE(std::equal(expected.begin(), expected.end(), bytes.begin()));

        history.record(object);
        object.properties.clear();
        object.objectId = 5;
        object.type = FetchObjectHeader::Type::Datagram;
        ASSERT_EQ(2u, kCodec.encodeFetchObjectHeader(bytes.data(), bytes.size(), object, history, GroupOrder::OldestFirst));
        EXPECT_EQ((Bytes{0x40, 0}), Bytes(bytes.begin(), bytes.begin() + 2));
        history.record(object);
        object.type = FetchObjectHeader::Type::Subgroup;
        object.objectId = 6;
        ASSERT_EQ(3u, kCodec.encodeFetchObjectHeader(bytes.data(), bytes.size(), object, history, GroupOrder::OldestFirst));
        EXPECT_EQ((Bytes{3, 2, 0}), Bytes(bytes.begin(), bytes.begin() + 3));
        object.groupId = 6;
        EXPECT_EQ(0u, kCodec.encodeFetchObjectHeader(bytes.data(), bytes.size(), object, history, GroupOrder::OldestFirst));
        ASSERT_EQ(5u, kCodec.encodeFetchObjectHeader(bytes.data(), bytes.size(), object, history, GroupOrder::NewestFirst));
        EXPECT_EQ((Bytes{15, 0, 2, 6, 0}), Bytes(bytes.begin(), bytes.begin() + 5));
    }

    TEST(MoqCodec, FetchRangeEndsPreserveTheLastObjectPriorityAndSubgroup)
    {
        using Kind = FetchObjectHeader::Type;
        for (auto type : {Kind::EndOfNonExistentRange, Kind::EndOfUnknownRange, Kind::EndOfTimedOutRange}) {
            FetchHistory history;
            FetchDecoder decoder(kCodec);
            ErrorCode error{};
            FetchObjectHeader object;
            object.groupId = 1;
            object.subgroupId = 3;
            object.priority = 90;
            const auto roundTrip = [&](const FetchObjectHeader& sent, const Bytes& expected) {
                Bytes bytes(expected.size());
                ASSERT_EQ(bytes.size(), kCodec.encodeFetchObjectHeader(bytes.data(), bytes.size(), sent, history, GroupOrder::OldestFirst));
                EXPECT_EQ(bytes, expected);
                history.record(sent);
                FetchObjectHeader received;
                ASSERT_EQ(bytes.size(), decoder.decode(bytes.data(), bytes.size(), received, error));
                EXPECT_EQ(received.type, sent.type);
                EXPECT_EQ(received.groupId, sent.groupId);
                EXPECT_EQ(received.objectId, sent.objectId);
                if (!received.isRangeEnd()) {
                    EXPECT_EQ(received.priority, sent.priority);
                    EXPECT_EQ(received.subgroupId, sent.subgroupId);
                }
            };
            roundTrip(object, {0x1f, 1, 3, 0, 90, 0});
            FetchObjectHeader gap;
            gap.type = type;
            gap.groupId = 1;
            Bytes bytes(32);
            EXPECT_EQ(0u, kCodec.encodeFetchObjectHeader(bytes.data(), bytes.size(), gap, history, GroupOrder::OldestFirst));
            gap.groupId = 3;
            gap.objectId = 4;
            roundTrip(gap, type == Kind::EndOfNonExistentRange ? Bytes{0x80, 0x8c, 1, 4} :
                           type == Kind::EndOfUnknownRange     ? Bytes{0x81, 0x0c, 1, 4} :
                                                                 Bytes{0x82, 0x0c, 1, 4});
            object.groupId = 3;
            object.objectId = 5;
            roundTrip(object, {1, 0});
        }
    }

    TEST(MoqCodec, DescendingFetchRejectsUnderflowWithoutAdvancing)
    {
        FetchDecoder decoder(kCodec);
        decoder.descending = true;
        FetchObjectHeader header;
        ErrorCode error{};
        const Bytes first{0x1c, 3, 4, 10, 0};
        ASSERT_EQ(decoder.decode(first.data(), first.size(), header, error), first.size());
        const Bytes bad{0x0c, 3, 2, 0};
        EXPECT_EQ(decoder.decode(bad.data(), bad.size(), header, error), 0u);
        EXPECT_EQ(error, ErrorCode::PROTOCOL_VIOLATION);
        EXPECT_EQ(header.groupId, 3u);
        const Bytes last{0x0c, 2, 1, 0};
        ASSERT_EQ(decoder.decode(last.data(), last.size(), header, error), last.size());
        EXPECT_EQ(header.groupId, 0u);
        EXPECT_EQ(header.objectId, 1u);
    }

    TEST(MoqCodec, FetchDeltasCommitOnlyOnCompleteHeader)
    {
        FetchDecoder decoder(kCodec);
        FetchObjectHeader header;
        ErrorCode error{};
        const Bytes first{0x3f, 7, 2, 4, 100, 2, 0xe, 1, 0};
        for (size_t i = 0; i < first.size(); ++i) {
            EXPECT_EQ(decoder.decode(first.data(), i, header, error), 0u);
            EXPECT_EQ(error, ErrorCode::PARSE_UNDERFLOW);
            EXPECT_EQ(header.groupId, 0u);
        }
        ASSERT_EQ(decoder.decode(first.data(), first.size(), header, error), first.size());
        EXPECT_EQ(header.type, FetchObjectHeader::Type::Subgroup);
        EXPECT_EQ(header.subgroupId, 2u);
        ASSERT_EQ(header.properties.size(), 1u);
        EXPECT_EQ(header.properties.front().type, 0xeu);
        const Bytes next{2, 5};
        ASSERT_EQ(decoder.decode(next.data(), next.size(), header, error), 2u);
        EXPECT_EQ(header.groupId, 7u);
        EXPECT_EQ(header.objectId, 5u);
        EXPECT_EQ(header.subgroupId, 3u);
        EXPECT_EQ(header.priority, 100);
        EXPECT_EQ(header.payloadLength, 5u);
        const Bytes range{0x80, 0x8c, 0, 2};
        ASSERT_EQ(decoder.decode(range.data(), range.size(), header, error), range.size());
        EXPECT_EQ(header.groupId, 8u);
        EXPECT_EQ(header.objectId, 2u);
        EXPECT_EQ(header.payloadLength, 0u);
        EXPECT_EQ(header.type, FetchObjectHeader::Type::EndOfNonExistentRange);
        for (const Bytes invalid : {Bytes{0, 0}, Bytes{0x0c, 0, 0, 0}, Bytes{0x1d, 0, 0, 0, 0}, Bytes{0x80, 0x80}}) {
            FetchDecoder fresh(kCodec);
            EXPECT_EQ(fresh.decode(invalid.data(), invalid.size(), header, error), 0u);
            EXPECT_EQ(error, ErrorCode::PROTOCOL_VIOLATION);
        }
    }

    TEST(MoqCodec, NamespacePrefixesAndSuffixes)
    {
        const TrackNamespace ns({"a"});
        for (auto type : {Type::PUBLISH_NAMESPACE, Type::SUBSCRIBE_NAMESPACE, Type::SUBSCRIBE_TRACKS}) {
            expectFrame({type, NamespaceRequest{2, ns, {}}}, {static_cast<uint8_t>(type), 0, 5, 2, 1, 1, 'a', 0});
        }
        expectFrame({Type::NAMESPACE, ns}, {8, 0, 3, 1, 1, 'a'});
        expectFrame({Type::NAMESPACE_DONE, TrackNamespace{}}, {0xe, 0, 1, 0});
        expectFrame({Type::NAMESPACE_DONE, ns}, {0xe, 0, 3, 1, 1, 'a'});
        expectInvalid({0xe, 0, 4, 1, 1, 'a', 0});
        expectFrame({Type::PUBLISH_SKIPPED, FullTrackName{ns, "t"}}, {0xf, 0, 5, 1, 1, 'a', 1, 't'});
        expectFrame({Type::REQUEST_UPDATE, Update{4, {{P::TRACK_NAMESPACE_PREFIX, ns}}}}, {2, 0, 6, 4, 1, 0x34, 1, 1, 'a'});
    }

    TEST(MoqCodec, RequestErrorHasRedirectOnlyWhenRequired)
    {
        RequestError error{RequestErrorCode::DOES_NOT_EXIST, 0, "no", std::nullopt};
        expectFrame({Type::REQUEST_ERROR, error}, {5, 0, 5, 0x10, 0, 2, 'n', 'o'});
        error.code = RequestErrorCode::REDIRECT;
        error.redirect = Redirect{"", {TrackNamespace({"a"}), "b"}};
        expectFrame({Type::REQUEST_ERROR, error}, {5, 0, 11, 0x34, 0, 2, 'n', 'o', 0, 1, 1, 'a', 1, 'b'});
        expectInvalid({5, 0, 3, 0x34, 0, 0});
        expectInvalid({5, 0, 4, 0x10, 0, 0, 0});
    }

    TEST(MoqCodec, ConsumesOneFrameAndOwnsDecodedBytes)
    {
        Bytes input{0xaf, 0, 0, 3, 7, 1, 'X', 0x10, 0, 2, 0, 0};
        Message first{}, second{};
        size_t n = 0;
        ASSERT_EQ(kCodec.decodeMessage(input.data(), input.size(), first, n), ErrorCode::NO_ERROR);
        ASSERT_EQ(n, 7u);
        size_t next = 0;
        ASSERT_EQ(kCodec.decodeMessage(input.data() + n, input.size() - n, second, next), ErrorCode::NO_ERROR);
        EXPECT_EQ(n + next, input.size());
        input[6] = 'y';
        ASSERT_EQ(first.type, Type::SETUP);
        const auto& options = std::get<moq::Setup>(first.body).options;
        ASSERT_EQ(options.size(), 1u);
        EXPECT_EQ(std::get<std::string>(options[0].value), "X");
        EXPECT_EQ(second.type, Type::GOAWAY);
    }

    TEST(MoqCodec, RejectsUnknownTypesTruncatedFieldsAndOverflow)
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

    TEST(MoqCodec, RequestUpdateRejectsInvalidForwardAndTruncatedPriority)
    {
        expectInvalid({2, 0, 4, 7, 1, 0x10, 2});
        expectInvalid({2, 0, 3, 7, 1, 0x20});
        Bytes out(32);
        EXPECT_EQ(kCodec.encodeMessage(out.data(), out.size(), {Type::REQUEST_UPDATE, Update{7, {{P::FORWARD, uint64_t{2}}}}}), 0u);
    }

    TEST(MoqCodec, EnforcesParameterScopeAndRepeatability)
    {
        expectInvalid({0xaf, 0, 0, 4, 8, 1, 0, 2});
        expectInvalid({0x50, 0, 5, 0, 0, 1, 0x10, 1});
        expectInvalid({7, 0, 3, 1, 0x10, 1});
        expectInvalid({0x22, 0, 3, 1, 0x20, 1});
        expectInvalid({0x16, 0, 6, 2, 0, 0, 1, 0x22, 0});
        expectInvalid({3, 0, 6, 2, 0, 0, 1, 0x35, 2});
        expectInvalid({3, 0, 8, 2, 0, 0, 2, 0x10, 0, 0, 1});
        expectInvalid({4, 0, 6, 1, 2, 8, 0, 0, 1});
        Subscribe sub;
        Bytes out(32);
        sub.parameters = {{P::FORWARD, uint64_t{0}}};
        EXPECT_EQ(kCodec.encodeMessage(out.data(), out.size(), {Type::SUBSCRIBE, sub}), 0u);
        sub.parameters = {{P::SUBGROUP_FILTER, std::string("ab")}, {P::SUBGROUP_FILTER, std::string("c")}};
        expectFrame({Type::SUBSCRIBE, sub}, {3, 0, 11, 0, 0, 0, 2, 0x25, 2, 'a', 'b', 0, 1, 'c'});
    }

    TEST(MoqCodec, FragmentedMaximumFrameLeavesTheNextMessageIntact)
    {
        using Result = MessageDecoder::Result;
        // A non-minimal nine-byte SETUP type and a maximum size body.
        Bytes input{0xff, 0, 0, 0, 0, 0, 0, 0x2f, 0, 0xff, 0xff, 7, 0xc0, 0xff, 0xfb};
        input.insert(input.end(), 65531, 'a');
        ASSERT_EQ(kCodec.maxMessageSize(), input.size());
        input.insert(input.end(), {0x10, 0, 2, 0, 0});
        MessageDecoder decoder(kCodec);
        std::vector<size_t> sizes;
        auto receive = [&](Message&& message, size_t size) {
            EXPECT_EQ(message.type, sizes.empty() ? Type::SETUP : Type::GOAWAY);
            sizes.push_back(size);
            return true;
        };
        for (size_t i = 0; i < 11; ++i)
            ASSERT_EQ(decoder.process(&input[i], 1, false, receive), Result::NeedInput);
        EXPECT_TRUE(decoder.pending());
        EXPECT_EQ(decoder.process(input.data() + 11, input.size() - 11, true, receive), Result::NeedInput);
        EXPECT_FALSE(decoder.pending());
        EXPECT_EQ(sizes, (std::vector<size_t>{kCodec.maxMessageSize(), 5}));
    }

    TEST(MoqCodec, PerStreamFragmentationAndCoalescing)
    {
        using Result = MessageDecoder::Result;
        const Bytes input{0xaf, 0, 0, 3, 7, 1, 'x', 0x10, 0, 2, 0, 0};
        for (size_t split = 0; split <= input.size(); ++split) {
            MessageDecoder stream(kCodec);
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

    TEST(MoqCodec, InterleavedStreamsAndTruncatedFin)
    {
        using Result = MessageDecoder::Result;
        MessageDecoder first(kCodec), second(kCodec);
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

    TEST(MoqCodec, StopsBeforeInvalidNextMessage)
    {
        MessageDecoder stream(kCodec);
        const Bytes frames{7, 0, 1, 0, 0x20, 0, 0};
        size_t count = 0;
        auto stop = [&](Message&&, size_t) {
            ++count;
            return false;
        };
        EXPECT_EQ(stream.process(frames.data(), frames.size(), false, stop), MessageDecoder::Result::Stopped);
        EXPECT_EQ(count, 1u);
    }

    TEST(MoqCodec, RandomizedFramingCorpusTerminatesWithinInputBound)
    {
        std::mt19937 random(0x52454c41);
        for (size_t sample = 0; sample < 4096; ++sample) {
            MessageDecoder parser(kCodec);
            Bytes bytes(3 + random() % 253);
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
            const auto result = parser.process(bytes.data(), bytes.size(), true, [&](const Message&, size_t) { return ++completed <= bytes.size(); });
            EXPECT_NE(result, MessageDecoder::Result::Stopped);
            EXPECT_LE(completed, bytes.size());
        }
    }

    TEST(MoqCodec, EnforcesNameAndMessageLimits)
    {
        Bytes buf(70000);
        Subscribe req{0, {TrackNamespace({std::string(4095, 'x')}), "a"}};
        EXPECT_GT(kCodec.encodeMessage(buf.data(), buf.size(), {Type::SUBSCRIBE, req}), 0u);
        req.fullTrackName.trackName += "b";
        EXPECT_EQ(kCodec.encodeMessage(buf.data(), buf.size(), {Type::SUBSCRIBE, req}), 0u);
        moq::Setup setup{{{7, std::string(65531, 'a')}}};
        const auto size = kCodec.encodeMessage(buf.data(), buf.size(), {Type::SETUP, setup});
        ASSERT_EQ(size, 65539u);
        Message result{};
        size_t n = 0;
        EXPECT_EQ(kCodec.decodeMessage(buf.data(), size, result, n), ErrorCode::NO_ERROR);
        EXPECT_EQ(n, size);
        std::get<std::string>(setup.options[0].value).push_back('x');
        EXPECT_EQ(kCodec.encodeMessage(buf.data(), buf.size(), {Type::SETUP, setup}), 0u);
        EXPECT_EQ(kCodec.encodeMessage(buf.data(), buf.size(), {Type::SETUP, RequestOk{}}), 0u);
        EXPECT_EQ(kCodec.encodeMessage(buf.data(), buf.size(), {Type::SETUP, moq::Setup{{{4, uint64_t{0}}, {1, std::string("x")}}}}), 0u);
    }
}  // namespace
}  // namespace moq
