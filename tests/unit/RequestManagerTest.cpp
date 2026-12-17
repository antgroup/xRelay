// SPDX-License-Identifier: MIT
#include "relay/RequestManager.h"
#include <gtest/gtest.h>

TEST(RequestManagerTest, ResponseReleasesPendingKeyButKeepsRequestStream)
{
    RequestManager requests(1);
    const auto id = requests.allocateId();
    EXPECT_EQ(1u, id);
    EXPECT_EQ(3u, requests.nextId());
    ASSERT_TRUE(requests.bind(id, 8));
    ASSERT_EQ(RequestManager::AddResult::Added, requests.addPending(id, "track", RequestManager::SubscribeContext{}));
    EXPECT_FALSE(requests.takePending<RequestManager::FetchRequestContext>(id));
    EXPECT_TRUE(requests.contains("track"));
    ASSERT_TRUE(requests.takePending<RequestManager::SubscribeContext>(id));
    EXPECT_FALSE(requests.contains("track"));
    EXPECT_FALSE(requests.cancelPending(id));
    ASSERT_NE(nullptr, requests.bindingForStream(8));
    EXPECT_EQ(id, requests.bindingForStream(8)->requestId);
    EXPECT_TRUE(requests.unbindStream(8));
    EXPECT_TRUE(requests.streamsEmpty());
}

TEST(RequestManagerTest, TimeoutReleasesPendingRequestAndStreamOnce)
{
    RequestManager requests;
    const auto id = requests.allocateId();
    ASSERT_TRUE(requests.bind(id, 8));
    ASSERT_EQ(RequestManager::AddResult::Added, requests.addPending(id, "track", RequestManager::SubscribeContext{}));
    auto cancelled = requests.cancelPending(id);
    ASSERT_TRUE(cancelled);
    EXPECT_EQ(id, cancelled->pending.requestId);
    ASSERT_TRUE(cancelled->streamId);
    EXPECT_EQ(8u, *cancelled->streamId);
    EXPECT_FALSE(requests.contains("track"));
    EXPECT_EQ(nullptr, requests.bindingForStream(8));
    EXPECT_EQ(nullptr, requests.binding(id));
    EXPECT_FALSE(requests.cancelPending(id));
}
