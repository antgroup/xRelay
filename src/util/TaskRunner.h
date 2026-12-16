// SPDX-License-Identifier: MIT
#ifndef TASK_RUNNER_H_
#define TASK_RUNNER_H_

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

class TaskRunner {
public:
    TaskRunner();
    ~TaskRunner();

    bool start(const std::string& name);
    void stop();

    bool runsInCurrentThread() const;

    bool postTask(std::function<void()> fn);
    bool postDelayedTask(uint64_t delayMs, std::function<void()> fn);

private:
    struct DelayedTask
    {
        std::chrono::steady_clock::time_point due;
        std::function<void()> fn;
    };

    struct DelayedTaskCmp
    {
        bool operator()(const DelayedTask& a, const DelayedTask& b) const
        {
            return a.due > b.due;  // Min-heap.
        }
    };

private:
    void threadMain();
    void runLoop();

private:
    mutable std::mutex mtx_;
    std::condition_variable cv_;

    std::deque<std::function<void()>> readyTasks_;

    std::priority_queue<DelayedTask, std::vector<DelayedTask>, DelayedTaskCmp> delayedTasks_;

    std::atomic<bool> started_{false};
    std::atomic<bool> stopping_{false};
    std::atomic<bool> acceptingTasks_{false};

    std::thread worker_;
    std::thread::id workerThreadId_;
    std::string threadName_;
};

#endif  // TASK_RUNNER_H_
