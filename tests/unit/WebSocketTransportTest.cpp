// SPDX-License-Identifier: MIT
#include "quic_server/websocket/WebSocketTransport.h"
#include "quic_server/reactor/Reactor.h"
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <gtest/gtest.h>
#include <memory>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace std::chrono_literals;
namespace {
class Observer : public ReactorObserver {
public:
    std::function<bool(int, uint32_t)> fd = [](int, uint32_t) { return true; };
    std::function<void()> timer = [] {};
    bool onFdEvent(int value, uint32_t events, void*) override
    {
        return fd(value, events);
    }
    bool onTimeout(int) override
    {
        timer();
        return false;
    }
    bool onTimerOnce(uint64_t, void*) override
    {
        timer();
        return true;
    }
    bool onQueueData(void* value, void*) override
    {
        std::unique_ptr<std::function<void()>> task(static_cast<std::function<void()>*>(value));
        (*task)();
        return true;
    }
};
struct SocketPair
{
    int fd[2]{-1, -1};
    SocketPair()
    {
        EXPECT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fd), 0);
    }
    ~SocketPair()
    {
        for (int value : fd)
            if (value >= 0)
                close(value);
    }
};
}  // namespace

TEST(ReactorFdTest, CombinedReadWriteAndInterestChange)
{
    SocketPair sockets;
    Observer observer;
    std::unique_ptr<Reactor> reactor(Reactor::create());
    std::promise<void> complete;
    auto future = complete.get_future();
    int calls = 0;
    observer.fd = [&](int fd, uint32_t events) {
        if (++calls == 1) {
            EXPECT_TRUE(events & Reactor::Writable);
            EXPECT_TRUE(events & Reactor::Readable);
            char byte;
            EXPECT_EQ(read(fd, &byte, 1), 1);
            EXPECT_TRUE(reactor->updateFd(fd, Reactor::Readable, &observer, nullptr));
            EXPECT_EQ(write(sockets.fd[1], "b", 1), 1);
            return true;
        }
        EXPECT_TRUE(events & Reactor::Readable);
        EXPECT_FALSE(events & Reactor::Writable);
        complete.set_value();
        return false;
    };
    ASSERT_TRUE(reactor->addFd(sockets.fd[0], Reactor::Readable | Reactor::Writable, &observer, nullptr));
    ASSERT_EQ(write(sockets.fd[1], "a", 1), 1);
    ASSERT_TRUE(reactor->start("fd-mask-test"));
    EXPECT_EQ(future.wait_for(3s), std::future_status::ready);
    reactor->stop();
    EXPECT_EQ(calls, 2);
}

TEST(ReactorFdTest, CallbackReRegistersSameFdBeforeReturningFalse)
{
    SocketPair sockets;
    Observer oldObserver, newObserver;
    std::unique_ptr<Reactor> reactor(Reactor::create());
    std::promise<void> complete;
    auto future = complete.get_future();
    oldObserver.fd = [&](int fd, uint32_t) {
        reactor->delFd(fd, &oldObserver, nullptr);
        EXPECT_TRUE(reactor->addFd(fd, Reactor::Writable, &newObserver, nullptr));
        return false;  // must not remove the new registration
    };
    newObserver.fd = [&](int, uint32_t events) {
        EXPECT_TRUE(events & Reactor::Writable);
        complete.set_value();
        return false;
    };
    ASSERT_TRUE(reactor->addFd(sockets.fd[0], Reactor::Writable, &oldObserver, nullptr));
    ASSERT_TRUE(reactor->start("fd-replace-test"));
    EXPECT_EQ(future.wait_for(3s), std::future_status::ready);
    reactor->stop();
}

TEST(ReactorFdTest, StaleBatchDoesNotReachReusedFd)
{
    int fds[] = {eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC), eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC)};
    ASSERT_GE(fds[0], 0);
    ASSERT_GE(fds[1], 0);
    Observer oldObserver, newObserver, timer;
    std::unique_ptr<Reactor> reactor(Reactor::create());
    std::promise<void> inspected, complete;
    auto inspectedFuture = inspected.get_future();
    auto completeFuture = complete.get_future();
    std::atomic<int> reused{-1}, calls{0};
    oldObserver.fd = [&](int fd, uint32_t) {
        int other = fds[fd == fds[0] ? 1 : 0];
        reactor->delFd(other, &oldObserver, nullptr);
        close(other);
        int fresh = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        EXPECT_GE(fresh, 0);
        if (fresh != other) {
            EXPECT_EQ(dup2(fresh, other), other);
            close(fresh);
        }
        reused = other;
        EXPECT_TRUE(reactor->addFd(other, Reactor::Readable, &newObserver, nullptr));
        EXPECT_TRUE(reactor->setTimerOnce(20000, &timer, nullptr));
        return false;
    };
    newObserver.fd = [&](int fd, uint32_t) {
        uint64_t value = 0;
        ++calls;
        if (read(fd, &value, sizeof(value)) == sizeof(value)) {
            complete.set_value();
            return false;
        }
        return true;
    };
    timer.timer = [&] { inspected.set_value(); };
    ASSERT_TRUE(reactor->addFd(fds[0], Reactor::Readable, &oldObserver, nullptr));
    ASSERT_TRUE(reactor->addFd(fds[1], Reactor::Readable, &oldObserver, nullptr));
    ASSERT_TRUE(reactor->start("fd-reuse-test"));
    EXPECT_EQ(inspectedFuture.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(calls.load(), 0);
    uint64_t one = 1;
    ASSERT_GE(reused.load(), 0);
    EXPECT_EQ(write(reused, &one, sizeof(one)), sizeof(one));
    EXPECT_EQ(completeFuture.wait_for(3s), std::future_status::ready);
    reactor->stop();
    EXPECT_EQ(calls.load(), 1);
    close(fds[0]);
    close(fds[1]);
}

TEST(ReactorFdTest, HangupAndMismatchedOwner)
{
    SocketPair sockets;
    Observer observer, wrong;
    std::unique_ptr<Reactor> reactor(Reactor::create());
    std::promise<void> complete;
    auto future = complete.get_future();
    observer.fd = [&](int, uint32_t events) {
        EXPECT_TRUE(events & Reactor::Hangup);
        complete.set_value();
        return false;
    };
    ASSERT_TRUE(reactor->addFd(sockets.fd[0], Reactor::Readable, &observer, nullptr));
    EXPECT_FALSE(reactor->updateFd(sockets.fd[0], Reactor::Writable, &wrong, nullptr));
    reactor->delFd(sockets.fd[0], &wrong, nullptr);
    close(sockets.fd[1]);
    sockets.fd[1] = -1;
    ASSERT_TRUE(reactor->start("fd-hangup-test"));
    EXPECT_EQ(future.wait_for(3s), std::future_status::ready);
    reactor->stop();
}

TEST(ReactorQueueTest, SustainedTasksYieldToTimer)
{
    Observer observer;
    std::unique_ptr<Reactor> reactor(Reactor::create());
    ASSERT_TRUE(reactor->enableQsynQueue(&observer, nullptr));
    std::promise<void> complete;
    auto future = complete.get_future();
    std::atomic<bool> running{true};
    std::function<void()> pump;
    pump = [&] {
        if (running)
            reactor->pushQueue(new std::function<void()>(pump));
    };
    observer.timer = [&] {
        running = false;
        complete.set_value();
    };
    reactor->pushQueue(new std::function<void()>(pump));
    ASSERT_TRUE(reactor->setTimerOnce(10000, &observer, nullptr));
    ASSERT_TRUE(reactor->start("queue-fair-test"));
    EXPECT_EQ(future.wait_for(3s), std::future_status::ready);
    running = false;
    reactor->stop();
    for (auto* item : reactor->takePendingQueueItems())
        delete static_cast<std::function<void()>*>(item);
}

TEST(WebSocketBudgetTest, CountsInFlightBytesUntilReceiptDies)
{
    auto budget = std::make_shared<WebSocketBudget>(8, 3);
    auto first = budget->acquire(std::vector<uint8_t>(8));
    ASSERT_TRUE(first);
    auto moved = std::move(first->data);
    EXPECT_FALSE(budget->acquire({1}));  // moving the buffer does not release the receipt
    first.reset();
    EXPECT_TRUE(budget->acquire(std::vector<uint8_t>(8)));
}
TEST(WebSocketBudgetTest, EmptyMessagesAreBoundedAndShutdownRejectsNewWork)
{
    auto budget = std::make_shared<WebSocketBudget>(8, 2);
    auto first = budget->acquire({});
    auto second = budget->acquire({});
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_FALSE(budget->acquire({}));
    first.reset();
    auto third = budget->acquire({});
    EXPECT_TRUE(third);
    budget->close();
    second.reset();
    third.reset();
    EXPECT_FALSE(budget->acquire({}));
}

TEST(WebSocketBudgetTest, CancellationReserveSharesAbsoluteByteLimit)
{
    auto budget = std::make_shared<WebSocketBudget>(8, 3, 2, 1);
    auto data = budget->acquire(std::vector<uint8_t>(6));
    ASSERT_TRUE(data);
    EXPECT_FALSE(budget->acquire({1}));
    auto cancel = budget->acquire({1, 2}, true);
    ASSERT_TRUE(cancel);
    EXPECT_FALSE(budget->acquire({3}, true));
    cancel.reset();
    EXPECT_TRUE(budget->acquire({3, 4}, true));
    EXPECT_FALSE(budget->acquire({1}));
    data.reset();
    EXPECT_TRUE(budget->acquire(std::vector<uint8_t>(6)));
}

TEST(WebSocketBudgetTest, CancellationTaskSlotSurvivesOrdinaryTaskSaturation)
{
    auto budget = std::make_shared<WebSocketBudget>(8, 3, 2, 1);
    auto first = budget->acquire({});
    auto second = budget->acquire({});
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_FALSE(budget->acquire({}));
    auto cancel = budget->acquire({}, true);
    ASSERT_TRUE(cancel);
    EXPECT_FALSE(budget->acquire({}, true));
    // The raw cancellation task releases its slot before encoding RESET.
    cancel.reset();
    EXPECT_TRUE(budget->acquire({5, 2, 0}, true));
    budget->close();
    first.reset();
    second.reset();
    EXPECT_FALSE(budget->acquire({}, true));
}

TEST(WebSocketBudgetTest, ReceiveStreamReservationFollowsLastBusinessReceipt)
{
    auto budget = std::make_shared<WebSocketBudget>(8, 3);
    auto receipt = budget->acquire({1, 2, 3, 4});
    ASSERT_TRUE(receipt);
    auto pending = std::make_shared<std::atomic<size_t>>(4);
    receipt->streamReservation = std::shared_ptr<void>(pending.get(),
        [pending](void*) { pending->fetch_sub(4); });
    auto streamCreateTask = receipt;
    auto streamDataTask = receipt;
    receipt.reset();
    streamCreateTask.reset();
    EXPECT_EQ(pending->load(), 4u);
    // Closing the transport does not release bytes still retained by a
    // dispatched business callback, which may outlive its stream entry.
    budget->close();
    EXPECT_EQ(pending->load(), 4u);
    streamDataTask.reset();
    EXPECT_EQ(pending->load(), 0u);
}
