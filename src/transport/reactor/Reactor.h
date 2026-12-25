// SPDX-License-Identifier: MIT
#ifndef _REACTOR_H_
#define _REACTOR_H_

#include <stdint.h>
#include <string.h>
#include <string>
#include <vector>

/**
 * @brief Reactor event callback interface (observer).
 *
 * Implemented by the application to receive events dispatched by the Reactor:
 * - Periodic and one-shot timer events.
 * - File descriptor readable/writable events.
 * - Cross-thread queue events carrying data posted by PushQueue.
 *
 * Suggested threading contract:
 * - Except for PushQueue(), callbacks normally run on the Reactor event-loop thread that runs start()/loop().
 * - Avoid long blocking operations in callbacks; dispatch expensive work to an application thread pool if needed.
 *
 * Suggested return-value contract, to be applied consistently by implementations:
 * - true: event processing succeeded; keep listening or continue scheduling.
 * - false: cancel the event source, stop, or treat processing as failed, depending on the implementation.
 */
class ReactorObserver {
public:
    ReactorObserver() {}
    virtual ~ReactorObserver() {}
    virtual bool onFdEvent(int fd, uint32_t events, void* arg)
    {
        if ((events & (1u | 4u | 8u)) && !onReadable(fd, arg))
            return false;
        return !(events & 2u) || onWritable(fd, arg);
    }

    /**
     * @brief Periodic timer callback for timers created by AddTimer.
     *
     * @param id Timer ID returned by AddTimer().
     * @return Processing result; suggested semantics are true to retain the timer and false to remove it (implementation-defined).
     *
     * Note:
     * - Callback timing precision depends on the Linux timerfd backend.
     */
    virtual bool onTimeout(int id) = 0;

    /**
     * @brief File descriptor readable callback.
     *
     * @param fd File descriptor that triggered the event.
     * @param arg Application context supplied when registering with AddReadable().
     * @return Processing result; false may cancel monitoring for this fd (implementation-defined).
     *
     * Note:
     * - Readability does not guarantee that one read consumes all data; keep reading until EAGAIN.
     */
    virtual bool onReadable(int fd, void* arg)
    {
        return true;
    }

    /**
     * @brief File descriptor writable callback.
     *
     * @param fd File descriptor that triggered the event.
     * @param arg Context supplied when registering with AddReadable().
     * @return Processing result; false may disable write monitoring once the send buffer is empty (implementation-defined).
     *
     * Note:
     * - Enable write events only when needed to avoid a busy loop.
     */
    virtual bool onWritable(int fd, void* arg)
    {
        return true;
    }

    /**
     * @brief Cross-thread queue callback triggered by PushQueue.
     *
     * @param data Pointer posted through PushQueue().
     * @param arg Context supplied when registering with enableQueue().
     * @return Processing result; false may disable queue callbacks or signal an error (implementation-defined).
     *
     * Memory ownership contract (must be consistent across the project):
     * - Document who releases data and when; typically the callback consumes and releases it.
     */
    virtual bool onQueueData(void* data, void* arg) = 0;

    // Called after a nonempty queue turn, including a yield with more work pending.
    virtual void onQueueBatchEnd() {}

    /**
     * @brief One-shot timer callback for timers created by SetTimerOnce.
     *
     * @param wakeTimeUs Delay in microseconds, matching wakeTimeUs passed to SetTimerOnce.
     * @param user_data Application data supplied when registering with SetTimerOnce.
     * @return Processing result; the one-shot timer is removed after firing, so this is generally used for errors/statistics.
     */
    virtual bool onTimerOnce(uint64_t wakeTimeUs, void* userData) = 0;
};

/**
 * @brief Abstract Reactor interface.
 *
 * The Reactor dispatches readable/writable I/O events, timers, and cross-thread queue events
 * to registered ReactorObserver instances on a single event-loop thread.
 *
 * The Linux backend uses epoll with timerfd and eventfd.
 *
 * Typical usage:
 * 1) Reactor* r = Reactor::create();
 * 2) r->AddReadable(fd, obs, ctx);
 * 3) r->AddTimer(..., obs);
 * 4) r->start("reactor"); // Or call r->loop() directly, depending on the implementation.
 * 5) Other threads call r->PushQueue(data) to post work to the Reactor thread.
 * 6) r->stop();
 */
class Reactor {
public:
    enum { Readable = 1u, Writable = 2u, Error = 4u, Hangup = 8u };
    virtual bool addFd(int fd, uint32_t events, ReactorObserver* obs, void* context) = 0;
    virtual bool updateFd(int fd, uint32_t events, ReactorObserver* obs, void* context) = 0;
    virtual void delFd(int fd, ReactorObserver* obs, void* context) = 0;
    Reactor() {}
    virtual ~Reactor() {}

    /**
     * @brief Add a periodic timer.
     *
     * @param timeout Timeout, preferably in milliseconds; units are implementation-defined and must match the implementation.
     * @param immediately If true, call onTimeout once immediately after adding the timer, then periodically.
     * @param obs Callback receiver.
     * @return Timer ID for DelTimer, or a negative value/0 on failure (implementation-defined).
     */
    virtual int addTimer(uint64_t timeout, bool immediately, ReactorObserver* obs) = 0;

    /**
     * @brief Remove a periodic timer.
     *
     * @param id Timer ID returned by AddTimer.
     *
     * Thread safety:
     * - Cross-thread support is implementation-defined; otherwise use PushQueue to remove the timer on the Reactor thread.
     */
    virtual void delTimer(int id) = 0;

    static constexpr uint64_t kMinWakeTimeUs = 1000;

    /**
     * @brief Set a one-shot timer that invokes onTimerOnce.
     *
     * @param wakeTimeUs Requested delay in microseconds, clamped to kMinWakeTimeUs for the callback.
     * @param obs Callback receiver; each observer has its own independent timerfd.
     * @param userData Application data passed through to onTimerOnce.
     * @param deadlineUs Absolute CLOCK_MONOTONIC deadline in microseconds, including the minimum delay.
     *                   Zero selects a relative timer using the clamped wakeTimeUs.
     * @return true on success; false on failure.
     *
     * Notes:
     * - Each observer automatically reuses its timerfd; no manual management is required.
     * - After firing, the timer stays disarmed until the next setting.
     * - May be called from any thread; internally thread-safe.
     * - Call CancelTimerOnce to clean up the timerfd when destroying the observer.
     */
    virtual bool setTimerOnce(uint64_t wakeTimeUs, ReactorObserver* obs, void* userData, uint64_t deadlineUs = 0) = 0;

    /**
     * @brief Cancel an observer's one-shot timer and release its resources.
     *
     * @param obs Observer to clean up.
     *
     * Notes:
     * - Call before destroying the observer to avoid a dangling pointer.
     * - Closes the timerfd and removes it from epoll.
     */
    virtual void cancelTimerOnce(ReactorObserver* obs) {}

    /**
     * @brief Register readable/writable event monitoring for an fd.
     *
     * @param fd File descriptor.
     * @param obs Callback receiver.
     * @param context Application context passed through to onReadable/onWritable.
     * @return true on success; false on failure.
     *
     * Contract:
     * - Read/write monitoring and write-event enablement are implementation-defined; an implementation may expose EnableWrite.
     */
    virtual bool addReadable(int fd, ReactorObserver* obs, void* context) = 0;

    /**
     * @brief Cancel event monitoring for an fd.
     *
     * @param fd File descriptor.
     * @param obs Matching observer, used to prevent accidental removal.
     * @param context Matching context, used to prevent accidental removal.
     */
    virtual void delReadable(int fd, ReactorObserver* obs, void* context) = 0;

    /**
     * @brief Enable a cross-thread queue for posting data/tasks to the Reactor thread.
     *
     * @param obs Queue callback receiver (onQueueData).
     * @param context Context passed through to onQueueData.
     * @return true on success; false on failure.
     *
     * Notes:
     * - enableQueue typically creates an eventfd/pipe and registers it with the Reactor loop;
     *   PushQueue() enqueues data and wakes the loop.
     */
    enum class QueueType { EventFd, CondVar };
    virtual bool enableQueue(ReactorObserver* obs, void* context, QueueType type = QueueType::EventFd) = 0;

    /**
     * @brief Post data/a task to the Reactor's cross-thread queue and wake the event loop.
     *
     * @param data Pointer delivered through onQueueData on the Reactor thread.
     * @return Submission result, such as nonnegative on success and negative on failure (implementation-defined).
     *
     * Memory ownership contract (must be consistent across the project):
     * - Define who releases data; typically onQueueData releases it or returns it to an object pool after consumption.
     */
    virtual int pushQueue(void* data) = 0;

    // Append all items in order and notify once. Ownership transfers only on success.
    virtual int pushQueueBatch(const std::vector<void*>& items) = 0;

    /**
     * @brief Start the Reactor.
     *
     * @param name Thread or instance name, usable for pthread_setname_np or logging.
     * @return true on success; false on failure.
     *
     * Contract:
     * - One implementation may create a thread in start() and run loop() on that thread.
     * - Another may only initialize in start(), leaving the caller to run loop() on the current thread.
     * Document the chosen behavior in the implementation.
     */
    virtual bool start(const std::string& name) = 0;

    /**
     * @brief Run the event loop.
     *
     * Usually blocks until stop() is called.
     * If start() creates an internal thread, callers generally need not invoke loop() directly.
     */
    virtual void loop() = 0;

    /**
     * @brief Stop the event loop/Reactor.
     *
     * Contract:
     * - Wake loop() so it exits promptly.
     * - Calling stop() from other threads and its idempotence are implementation-defined.
     */
    virtual void stop() = 0;

    /**
     * @brief Check whether the current thread is the Reactor event-loop thread.
     *
     * @return true on the Reactor thread; false otherwise.
     *
     * Use this to decide whether a thread-sensitive operation must be posted to the Reactor thread.
     * Return false before the Reactor starts (before loop() runs).
     */
    virtual bool isOnReactorThread() const
    {
        return false;
    }

    /**
     * @brief Extract all pending queue items and empty the queue.
     *
     * Call only after the Reactor stops. The caller must release the returned items.
     *
     * @return Pending items as void* pointers previously posted by PushQueue.
     */
    virtual std::vector<void*> takePendingQueueItems()
    {
        return {};
    }

    /**
     * @brief Factory: create a Reactor with a concrete backend.
     *
     * @return Reactor pointer, or nullptr on failure (implementation-defined).
     *
     * Lifetime:
     * - The caller releases the returned object with delete or an implementation-provided destruction API, if available.
     */
    static Reactor* create();
};

#endif  //_REACTOR_H_
