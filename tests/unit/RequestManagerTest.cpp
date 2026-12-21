// SPDX-License-Identifier: MIT
#include "relay/RequestManager.h"
#include <gtest/gtest.h>

using Followup = RequestManager::Followup;
using Type = moq::Type;

TEST(RequestManagerTest, ResponseReleasesPendingKeyButKeepsRequestStream)
{
    RequestManager requests(1);
    RequestManager::SubscribeContext sub{};
    ASSERT_EQ(1u, requests.beginRequest(sub));
    ASSERT_TRUE(requests.bindStream(1, 8));
    EXPECT_FALSE(requests.beginRequest(sub));
    EXPECT_FALSE(requests.acceptResponse<RequestManager::FetchRequestContext>(1));
    EXPECT_EQ(1u, requests.pendingSubscribe(sub.subscribe.fullTrackName));
    EXPECT_EQ(Followup::MismatchedResponse, requests.matchFollowup(8, Type::FETCH_OK).value().kind);
    EXPECT_EQ(Followup::InitialResponse, requests.matchFollowup(8, Type::SUBSCRIBE_OK).value().kind);
    auto accepted = requests.acceptResponse<RequestManager::SubscribeContext>(1);
    ASSERT_TRUE(accepted);
    EXPECT_EQ(1u, accepted->subscribe.requestId);
    EXPECT_FALSE(requests.pendingSubscribe(sub.subscribe.fullTrackName));
    EXPECT_FALSE(requests.cancelPending(1));
    EXPECT_EQ(1u, requests.requestId(8));
    EXPECT_EQ(3u, requests.beginRequest(sub));
    EXPECT_TRUE(requests.endRequest(8));
    EXPECT_TRUE(requests.streamsEmpty());
    EXPECT_EQ(3u, requests.pendingSubscribe(sub.subscribe.fullTrackName));
}

TEST(RequestManagerTest, TimeoutReleasesPendingRequestAndStreamOnce)
{
    RequestManager requests;
    const auto id = requests.beginRequest(RequestManager::SubscribeContext{}).value();
    ASSERT_EQ(0u, id);
    ASSERT_TRUE(requests.bindStream(id, 8));
    auto cancelled = requests.cancelPending(id);
    ASSERT_TRUE(cancelled);
    EXPECT_EQ(id, cancelled->requestId);
    EXPECT_TRUE(cancelled->pending);
    EXPECT_EQ(8u, cancelled->streamId);
    EXPECT_FALSE(requests.requestId(8));
    EXPECT_FALSE(requests.streamId(id));
    EXPECT_FALSE(requests.cancelPending(id));
    EXPECT_FALSE(requests.endRequest(8));
    EXPECT_TRUE(requests.beginRequest(RequestManager::SubscribeContext{}));
}

TEST(RequestManagerTest, ReleaseRemovesBothBindingsButRetainsPeerHistory)
{
    RequestManager requests;
    ASSERT_TRUE(requests.acceptRequest(0));
    ASSERT_TRUE(requests.bindStream(0, 8, false));
    ASSERT_TRUE(requests.bindStream(2, 12));
    EXPECT_FALSE(requests.bindStream(0, 16));
    EXPECT_FALSE(requests.bindStream(4, 8));
    EXPECT_FALSE(requests.streamId(4));
    EXPECT_FALSE(requests.requestId(16));
    EXPECT_FALSE(requests.includeProperties(0));
    EXPECT_EQ(8u, requests.streamId(0));
    EXPECT_EQ(0u, requests.requestId(8));
    auto closed = requests.endRequest(8);
    ASSERT_TRUE(closed);
    EXPECT_EQ(0u, closed->requestId);
    EXPECT_FALSE(requests.endRequest(8));
    EXPECT_FALSE(requests.streamId(0));
    EXPECT_FALSE(requests.requestId(8));
    EXPECT_FALSE(requests.acceptRequest(0));
    EXPECT_EQ(2u, requests.requestId(12));
    requests.clear();
    EXPECT_TRUE(requests.streamsEmpty());
    EXPECT_FALSE(requests.requestId(12));
    EXPECT_TRUE(requests.acceptRequest(0));
}

TEST(RequestManagerTest, DeduplicationUsesTrackSegmentsAndRequestKind)
{
    RequestManager requests(1);
    RequestManager::SubscribeContext sub{};
    sub.subscribe.fullTrackName = {TrackNamespace({"a", "b"}), "c"};
    const auto name = sub.subscribe.fullTrackName;
    ASSERT_EQ(1u, requests.beginRequest(sub));
    sub.subscribe.fullTrackName = {TrackNamespace({"a"}), "b/c"};
    ASSERT_EQ(name.describe(), sub.subscribe.fullTrackName.describe());
    EXPECT_EQ(3u, requests.beginRequest(sub));
    RequestManager::PublishContext pub{};
    pub.publish.fullTrackName = name;
    ASSERT_EQ(5u, requests.beginRequest(pub));
    EXPECT_FALSE(requests.beginRequest(pub));
    ASSERT_TRUE(requests.pendingPublish(name, pub.subscribeTracksId));
    EXPECT_EQ(5u, requests.pendingPublish(name, pub.subscribeTracksId)->publish.requestId);
    requests.beginRequest(RequestManager::FetchRequestContext{});
    EXPECT_EQ(2u, requests.clear().size());
    EXPECT_EQ(0u, requests.pendingCount());
    EXPECT_FALSE(requests.pendingPublish(name, pub.subscribeTracksId));
    EXPECT_FALSE(requests.pendingSubscribe(name));
}

TEST(RequestManagerTest, PendingOffersAreScopedToTheOriginatingSubscribeTracks)
{
    RequestManager requests(1);
    RequestManager::PublishContext offer{};
    const auto& name = offer.publish.fullTrackName;
    offer.seqTimestamp = 100;
    offer.publish.trackAlias = TrackAlias(17);
    ASSERT_EQ(1u, requests.beginRequest(offer));
    EXPECT_FALSE(requests.beginRequest(offer));
    EXPECT_EQ(TrackAlias(17), requests.pendingPublishAlias(name, 100));
    EXPECT_FALSE(requests.pendingPublishAlias(name, 101));
    offer.subscribeTracksId = 2;
    offer.publish.trackAlias = TrackAlias(18);
    ASSERT_EQ(3u, requests.beginRequest(offer));
    EXPECT_FALSE(requests.pendingPublishAlias(name, 100));
    requests.cancelRequest(1);
    EXPECT_FALSE(requests.pendingPublish(name, 0));
    ASSERT_TRUE(requests.pendingPublish(name, 2));
    EXPECT_EQ(3u, requests.pendingPublish(name, 2)->publish.requestId);
    EXPECT_EQ(TrackAlias(18), requests.pendingPublishAlias(name, 100));
    ASSERT_TRUE(requests.acceptResponse<RequestManager::PublishContext>(3));
    EXPECT_FALSE(requests.pendingPublish(name, 2));
}

TEST(RequestManagerTest, InitialResponsePrecedesCoalescedUpdate)
{
    RequestManager requests(1);
    const auto id = requests.beginRequest(RequestManager::FetchRequestContext{});
    ASSERT_TRUE(requests.bindStream(id, 8));
    SubscribeUpdate update{};
    update.subscriptionRequestId = id;
    update.subscriberPriority = 7;
    EXPECT_EQ(3u, requests.beginUpdate(update).value().requestId);
    requests.markUpdateSent(id);
    update.newGroup = 10;
    EXPECT_FALSE(requests.beginUpdate(update).value().requestId);
    update.forward = false;
    update.subscriberPriority = 0;
    update.newGroup = 5;
    EXPECT_FALSE(requests.beginUpdate(update).value().requestId);
    EXPECT_EQ(Followup::InitialResponse, requests.matchFollowup(8, Type::REQUEST_ERROR).value().kind);
    EXPECT_EQ(Followup::MismatchedResponse, requests.matchFollowup(8, Type::REQUEST_OK).value().kind);
    ASSERT_TRUE(requests.acceptResponse<RequestManager::FetchRequestContext>(id));
    EXPECT_EQ(Followup::UpdateResponse, requests.matchFollowup(8, Type::REQUEST_OK).value().kind);
    auto next = requests.acceptUpdateResponse(id);
    ASSERT_TRUE(next);
    EXPECT_EQ(id, next->subscriptionRequestId);
    EXPECT_EQ(false, next->forward);
    EXPECT_EQ(0u, next->subscriberPriority);
    EXPECT_EQ(10u, next->newGroup);
    EXPECT_FALSE(requests.acceptUpdateResponse(id));
    EXPECT_EQ(5u, requests.beginUpdate(*next).value().requestId);
}

TEST(RequestManagerTest, StreamCloseReturnsPendingContextForReissueOnlyOnce)
{
    RequestManager requests(1);
    RequestManager::SubscribeContext sub{};
    ASSERT_EQ(1u, requests.beginRequest(sub));
    ASSERT_TRUE(requests.bindStream(1, 8));
    requests.markForReissue(1);
    EXPECT_FALSE(requests.matchFollowup(8, Type::SUBSCRIBE_OK));
    const auto closed = requests.endRequest(8);
    ASSERT_TRUE(closed);
    EXPECT_TRUE(closed->reissue);
    EXPECT_TRUE(closed->pending);
    EXPECT_FALSE(requests.cancelPending(1));
    EXPECT_FALSE(requests.endRequest(8));
    ASSERT_EQ(3u, requests.beginRequest(sub));
    ASSERT_TRUE(requests.bindStream(3, 12));
    EXPECT_EQ(12u, requests.streamForGoAway(3));
    requests.markGoAwaySent(3);
    requests.markForReissue(3);
    EXPECT_FALSE(requests.streamForGoAway(3));
    EXPECT_FALSE(requests.endRequest(12).value().reissue);
}
