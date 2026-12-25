// SPDX-License-Identifier: MIT
#include "transport/reactor/ReactorLinux.h"

#include <chrono>
#include <functional>
#include <future>
#include <gtest/gtest.h>
#include <poll.h>
#include <thread>
#include <time.h>

namespace {
thread_local int interruptEventfd = -1;
}

extern "C" int __real_eventfd_write(int fd, eventfd_t value);
extern "C" int __wrap_eventfd_write(int fd, eventfd_t value)
{
    if (fd == interruptEventfd) {
        interruptEventfd = -1;
        errno = EINTR;
        return -1;
    }
    return __real_eventfd_write(fd, value);
}

namespace {
using namespace std::chrono_literals;

class TimerObserver : public ReactorObserver {
public:
    std::function<void(uint64_t, void*)> once;
    std::function<void(int)> periodic;

    bool onTimeout(int id) override
    {
        periodic(id);
        return false;
    }

    bool onTimerOnce(uint64_t delay, void* data) override
    {
        once(delay, data);
        return true;
    }

    bool onQueueData(void*, void*) override
    {
        return true;
    }
};

TEST(ReactorTimerTest, DrainsOrphanedExpirationAndReusesTimer)
{
    int payload = 0;
    std::promise<void> fired;
    auto completion = fired.get_future();
    TimerObserver observer;
    ReactorLinux reactor;
    observer.once = [&](uint64_t delay, void* data) {
        EXPECT_EQ(delay, 2000u);
        EXPECT_EQ(data, &payload);
        fired.set_value();
    };

    ASSERT_TRUE(reactor.setTimerOnce(1000, &observer, nullptr));
    const int fd = reactor.obsTimerMap_.at(&observer).tfd;
    ASSERT_EQ(reactor.onceTimers_.erase(fd), 1u);
    pollfd timer{fd, POLLIN, 0};
    ASSERT_EQ(poll(&timer, 1, 3000), 1);
    ASSERT_TRUE(timer.revents & POLLIN);

    ASSERT_TRUE(reactor.start("orphan-timer"));
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (poll(&timer, 1, 0) == 1 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    ASSERT_EQ(poll(&timer, 1, 0), 0);
    EXPECT_EQ(completion.wait_for(0ms), std::future_status::timeout);

    ASSERT_TRUE(reactor.setTimerOnce(2000, &observer, &payload));
    EXPECT_EQ(completion.wait_for(3s), std::future_status::ready);
}

TEST(ReactorTimerTest, ExpiredAbsoluteDeadlineDoesNotRestartTheDelay)
{
    std::promise<uint64_t> fired;
    auto completion = fired.get_future();
    TimerObserver observer;
    ReactorLinux reactor;
    observer.once = [&](uint64_t delay, void*) { fired.set_value(delay); };

    // Simulate resuming after the requested deadline with no other events to wake the loop.
    constexpr uint64_t delayUs = 30000000;
    timespec now{};
    ASSERT_EQ(clock_gettime(CLOCK_MONOTONIC, &now), 0);
    const uint64_t expiredDeadlineUs = now.tv_sec * 1000000ULL + now.tv_nsec / 1000;
    ASSERT_TRUE(reactor.setTimerOnce(delayUs, &observer, nullptr, expiredDeadlineUs));
    ASSERT_TRUE(reactor.start("expired-timer"));
    ASSERT_EQ(completion.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(completion.get(), delayUs);
}

TEST(ReactorTimerTest, RearmsOneShotFromCallback)
{
    int callbacks = 0;
    std::promise<void> fired;
    auto completion = fired.get_future();
    TimerObserver observer;
    ReactorLinux reactor;
    observer.once = [&](uint64_t, void*) {
        if (++callbacks == 1) {
            EXPECT_TRUE(reactor.setTimerOnce(1000, &observer, nullptr));
        }
        else if (callbacks == 2) {
            fired.set_value();
        }
    };

    ASSERT_TRUE(reactor.start("rearm-timer"));
    ASSERT_TRUE(reactor.setTimerOnce(1000, &observer, nullptr));
    EXPECT_EQ(completion.wait_for(3s), std::future_status::ready);
    reactor.stop();
    EXPECT_EQ(callbacks, 2);
}

TEST(ReactorTimerTest, DispatchesImmediatePeriodicTimer)
{
    std::promise<int> fired;
    auto completion = fired.get_future();
    TimerObserver observer;
    ReactorLinux reactor;
    observer.periodic = [&](int id) { fired.set_value(id); };

    ASSERT_TRUE(reactor.start("periodic-timer"));
    const int id = reactor.addTimer(0, true, &observer);
    ASSERT_GE(id, 0);
    ASSERT_EQ(completion.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(completion.get(), id);
}

TEST(ReactorQueueTest, RetriesInterruptedNotificationsAndRearmsWithoutAnotherProducer)
{
    struct Observer : TimerObserver
    {
        std::vector<void*> received;
        std::vector<size_t> batchEnds;
        void onQueueBatchEnd() override
        {
            batchEnds.push_back(received.size());
        }
        bool onQueueData(void* data, void*) override
        {
            received.push_back(data);
            return true;
        }
    } observer;
    ReactorLinux reactor;
    ASSERT_TRUE(reactor.enableQueue(&observer, nullptr, Reactor::QueueType::EventFd));
    const int fd = reactor.qeventfd_;
    int items[257]{};
    std::vector<void*> expected;
    for (auto& item : items)
        expected.push_back(&item);

    interruptEventfd = fd;
    ASSERT_EQ(reactor.pushQueue(expected.front()), 0);
    EXPECT_EQ(interruptEventfd, -1);
    interruptEventfd = fd;
    ASSERT_EQ(reactor.pushQueueBatch({expected.begin() + 1, expected.end()}), 0);
    EXPECT_EQ(interruptEventfd, -1);

    // Drain both producer notifications before consuming the first 256 items.
    eventfd_t count;
    ASSERT_EQ(eventfd_read(fd, &count), 0);
    EXPECT_EQ(count, 2u);
    interruptEventfd = fd;
    reactor.handleQueue();
    EXPECT_EQ(interruptEventfd, -1);
    ASSERT_EQ(observer.received.size(), 256u);
    EXPECT_EQ(observer.batchEnds, (std::vector<size_t>{256}));
    ASSERT_EQ(eventfd_read(fd, &count), 0);
    EXPECT_EQ(count, 1u);
    reactor.handleQueue();
    EXPECT_EQ(observer.received, expected);
    reactor.handleQueue();  // An empty turn must not issue another flush.
    EXPECT_EQ(observer.batchEnds, (std::vector<size_t>{256, 257}));
    EXPECT_TRUE(reactor.takePendingQueueItems().empty());
}
}  // namespace
