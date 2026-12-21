// SPDX-License-Identifier: MIT
#include "util/TaskRunner.h"

#ifdef __linux__
#include <pthread.h>
#endif

TaskRunner::TaskRunner() = default;

TaskRunner::~TaskRunner()
{
    stop();
}

bool TaskRunner::start(const std::string& name)
{
    bool expected = false;
    if (!started_.compare_exchange_strong(expected, true)) {
        return false;
    }

    threadName_ = name;
    stopping_.store(false);
    acceptingTasks_.store(true);

    worker_ = std::thread([this] { threadMain(); });

    return true;
}

void TaskRunner::stop()
{
    if (!started_.load()) {
        return;
    }

    {
        std::lock_guard<std::mutex> lock(mtx_);
        acceptingTasks_.store(false);
        stopping_.store(true);
    }
    cv_.notify_all();

    if (worker_.joinable()) {
        worker_.join();
    }

    started_.store(false);
}

bool TaskRunner::runsInCurrentThread() const
{
    return std::this_thread::get_id() == workerThreadId_;
}

bool TaskRunner::postTask(std::function<void()> fn)
{
    if (!fn)
        return false;
    if (!acceptingTasks_.load())
        return false;

    {
        std::lock_guard<std::mutex> lk(mtx_);
        if (!acceptingTasks_.load())
            return false;
        readyTasks_.push_back(std::move(fn));
    }

    cv_.notify_one();
    return true;
}

bool TaskRunner::postDelayedTask(uint64_t delayMs, std::function<void()> fn)
{
    if (!fn)
        return false;
    if (!acceptingTasks_.load())
        return false;

    DelayedTask task;
    task.due = std::chrono::steady_clock::now() + std::chrono::milliseconds(delayMs);
    task.fn = std::move(fn);

    {
        std::lock_guard<std::mutex> lk(mtx_);
        if (!acceptingTasks_.load())
            return false;
        delayedTasks_.push(std::move(task));
    }

    cv_.notify_one();
    return true;
}

void TaskRunner::threadMain()
{
    workerThreadId_ = std::this_thread::get_id();

#ifdef __linux__
    if (!threadName_.empty()) {
        pthread_setname_np(pthread_self(), threadName_.substr(0, 15).c_str());
    }
#endif

    runLoop();

    workerThreadId_ = std::thread::id{};
}

void TaskRunner::runLoop()
{
    while (true) {
        std::function<void()> taskToRun;

        {
            std::unique_lock<std::mutex> lk(mtx_);

            while (true) {
                // Prioritize immediate tasks.
                if (!readyTasks_.empty()) {
                    taskToRun = std::move(readyTasks_.front());
                    readyTasks_.pop_front();
                    break;
                }

                // Stop semantics:
                // - Exit after executing ready_tasks_.
                // - Discard delayed_tasks_ without waiting.
                if (stopping_.load()) {
                    while (!delayedTasks_.empty()) {
                        delayedTasks_.pop();
                    }
                    return;
                }

                // Execute a delayed task if it is due.
                if (!delayedTasks_.empty()) {
                    auto now = std::chrono::steady_clock::now();
                    auto due = delayedTasks_.top().due;  // Copy; do not retain a reference to top().

                    if (due <= now) {
                        taskToRun = std::move(const_cast<DelayedTask&>(delayedTasks_.top()).fn);
                        delayedTasks_.pop();
                        break;
                    }

                    cv_.wait_until(lk, due);
                    continue;
                }

                // No tasks are available; wait.
                cv_.wait(lk);
            }
        }

        if (taskToRun) {
            taskToRun();
        }
    }
}
