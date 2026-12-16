// SPDX-License-Identifier: MIT
#include "transport/reactor/ReactorLinux.h"

#include <chrono>
#include <functional>
#include <future>
#include <gtest/gtest.h>
#include <poll.h>
#include <thread>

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
}  // namespace
