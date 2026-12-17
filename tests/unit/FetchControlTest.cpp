// SPDX-License-Identifier: MIT
#include <gtest/gtest.h>

#include <optional>
#include <type_traits>
#include <utility>

#include "relay/Session.h"
#include "relay/Track.h"

namespace {

using SendFetchSignature = std::optional<uint64_t> (Session::*)(Fetch, std::weak_ptr<Track>);
using SendFetchOkSignature = bool (Session::*)(const FetchOk&);
using AddFetcherSignature = bool (Track::*)(Session*, const Fetch&);
using StartPendingFetchesSignature = void (Track::*)(Session*);
using NotifyFetchOkSignature = bool (Track::*)(Session*, const FetchOk&);
using RemoveFetchersSignature = size_t (Track::*)(const FetcherFilter&, const FetcherRemoveEvent&);
using FetchContextsSignature = const std::map<uint64_t, Session::FetchContext>& (Session::*)() const;

static_assert(std::is_same_v<decltype(&Session::sendFetch), SendFetchSignature>);
static_assert(std::is_same_v<decltype(&Session::sendFetchOk), SendFetchOkSignature>);
static_assert(std::is_same_v<decltype(&Track::addFetcher), AddFetcherSignature>);
static_assert(std::is_same_v<decltype(&Track::startPendingFetches), StartPendingFetchesSignature>);
static_assert(std::is_same_v<decltype(&Track::notifyFetchOk), NotifyFetchOkSignature>);
static_assert(std::is_same_v<decltype(&Track::removeFetchers), RemoveFetchersSignature>);
static_assert(std::is_same_v<decltype(&Session::fetchContexts), FetchContextsSignature>);

template <typename T, typename = void>
struct HasSendFetch : std::false_type
{
};
template <typename T>
struct HasSendFetch<T, std::void_t<decltype(&T::sendFetch)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasOnFetchOk : std::false_type
{
};
template <typename T>
struct HasOnFetchOk<T, std::void_t<decltype(&T::onFetchOk)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasOnFetchError : std::false_type
{
};
template <typename T>
struct HasOnFetchError<T, std::void_t<decltype(&T::onFetchError)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasCancelFetch : std::false_type
{
};
template <typename T>
struct HasCancelFetch<T, std::void_t<decltype(&T::cancelFetch)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasFail : std::false_type
{
};
template <typename T>
struct HasFail<T, std::void_t<decltype(&T::fail)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasFinish : std::false_type
{
};
template <typename T>
struct HasFinish<T, std::void_t<decltype(&T::finish)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasSourceSession : std::false_type
{
};
template <typename T>
struct HasSourceSession<T, std::void_t<decltype(&T::sourceSession)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasEnsurePublisher : std::false_type
{
};
template <typename T>
struct HasEnsurePublisher<T, std::void_t<decltype(&T::ensurePublisher)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasInterestRegistered : std::false_type
{
};
template <typename T>
struct HasInterestRegistered<T, std::void_t<decltype(&T::interestRegistered)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasCompleteFetch : std::false_type
{
};
template <typename T>
struct HasCompleteFetch<T, std::void_t<decltype(&T::complete_fetch)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasFailFetcher : std::false_type
{
};
template <typename T>
struct HasFailFetcher<T, std::void_t<decltype(&T::fail_fetcher)>> : std::true_type
{
};

template <typename T, typename = void>
struct HasCancelFetcher : std::false_type
{
};
template <typename T>
struct HasCancelFetcher<T, std::void_t<decltype(&T::cancel_fetcher)>> : std::true_type
{
};

static_assert(!HasSendFetch<TrackFetcher>::value);
static_assert(!HasOnFetchOk<TrackFetcher>::value);
static_assert(!HasOnFetchError<TrackFetcher>::value);
static_assert(!HasCancelFetch<TrackFetcher>::value);
static_assert(!HasFail<TrackFetcher>::value);
static_assert(!HasFinish<TrackFetcher>::value);
static_assert(!HasSourceSession<TrackPublisher>::value);
static_assert(!HasEnsurePublisher<Track>::value);
static_assert(!HasInterestRegistered<TrackFetcher>::value);
static_assert(!HasCompleteFetch<Track>::value);
static_assert(!HasFailFetcher<Track>::value);
static_assert(!HasCancelFetcher<Track>::value);

FullTrackName makeFullTrackName()
{
    FullTrackName fullTrackName;
    fullTrackName.trackNamespace.trackNamespace = {"tenant", "app", "room", "user"};
    fullTrackName.trackName = "video";
    return fullTrackName;
}

Fetch makeFetch(uint64_t requestId, uint64_t group)
{
    Fetch fetch;
    fetch.requestId = requestId;
    fetch.range = {makeFullTrackName(), {group, 0}, {group, 9}};
    return fetch;
}

TEST(FetchControlTest, TrackFetcherUsesSafeDefaults)
{
    TrackFetcher fetcher;
    EXPECT_TRUE(fetcher.publisherSession == nullptr);
    EXPECT_TRUE(!fetcher.publisherRequestId.has_value());
    EXPECT_TRUE(fetcher.fetcherSession == nullptr);
    EXPECT_TRUE(fetcher.fetcherRequestId == 0);
    EXPECT_TRUE(fetcher.state == TrackFetcherState::WaitingPublisher);

    TrackPublisher publisher;
    EXPECT_TRUE(!publisher.largest.has_value());
}

TEST(FetchControlTest, PublisherLargestLocationIsMonotonic)
{
    TrackPublisher publisher;
    publisher.updateLargest(AbsoluteLocation{2, 3});
    EXPECT_TRUE(publisher.largest == AbsoluteLocation(2, 3));

    publisher.updateLargest(AbsoluteLocation{1, 99});
    EXPECT_TRUE(publisher.largest == AbsoluteLocation(2, 3));

    publisher.updateLargest(AbsoluteLocation{2, 4});
    EXPECT_TRUE(publisher.largest == AbsoluteLocation(2, 4));
}

TEST(FetchControlTest, SupportsMultipleRangesWithSessionLocalRequestIds)
{
    RequestManager firstSessionRequests;
    RequestManager secondSessionRequests;
    const Fetch firstFetch = makeFetch(2, 10);
    const Fetch secondFetch = makeFetch(4, 20);

    EXPECT_TRUE(firstSessionRequests.addPending(2, RequestManager::FetchRequestContext{firstFetch}) == RequestManager::AddResult::Added);
    EXPECT_TRUE(firstSessionRequests.addPending(4, RequestManager::FetchRequestContext{secondFetch}) == RequestManager::AddResult::Added);
    EXPECT_TRUE(secondSessionRequests.addPending(2, RequestManager::FetchRequestContext{firstFetch}) == RequestManager::AddResult::Added);

    const auto first = firstSessionRequests.takePending(2);
    const auto second = firstSessionRequests.takePending(4);
    const auto sameRequestIdInSecondSession = secondSessionRequests.takePending(2);
    EXPECT_TRUE(first.has_value());
    EXPECT_TRUE(second.has_value());
    EXPECT_TRUE(sameRequestIdInSecondSession.has_value());
    EXPECT_TRUE(std::get<RequestManager::FetchRequestContext>(first->context).fetch.range.startLocation.group == 10);
    EXPECT_TRUE(std::get<RequestManager::FetchRequestContext>(second->context).fetch.range.startLocation.group == 20);
    EXPECT_TRUE(std::get<RequestManager::FetchRequestContext>(sameRequestIdInSecondSession->context).fetch.range.startLocation.group == 10);
}

TEST(FetchControlTest, FetcherFilterMatchesBothEndpoints)
{
    auto* fetcherSession = reinterpret_cast<Session*>(0x1);
    auto* publisherSession = reinterpret_cast<Session*>(0x2);
    TrackFetcher fetcher;
    fetcher.fetcherSession = fetcherSession;
    fetcher.fetcherRequestId = 10;
    fetcher.publisherSession = publisherSession;
    fetcher.publisherRequestId = 20;
    fetcher.state = TrackFetcherState::WaitingFetchOk;

    EXPECT_TRUE(FetcherFilter::bySession(fetcherSession).matches(fetcher));
    EXPECT_TRUE(FetcherFilter::bySession(publisherSession).matches(fetcher));
    EXPECT_TRUE(FetcherFilter::byFetcherRequest(fetcherSession, 10).matches(fetcher));
    EXPECT_TRUE(!FetcherFilter::byFetcherRequest(fetcherSession, 11).matches(fetcher));
    EXPECT_TRUE(FetcherFilter::byPublisherRequest(publisherSession, 20).matches(fetcher));
    EXPECT_TRUE(!FetcherFilter::byPublisherRequest(publisherSession, 21).matches(fetcher));
    EXPECT_TRUE(FetcherFilter::byState(TrackFetcherState::WaitingFetchOk).matches(fetcher));
    EXPECT_TRUE(!FetcherFilter::byState(TrackFetcherState::WaitingPublisher).matches(fetcher));
}

}  // namespace
