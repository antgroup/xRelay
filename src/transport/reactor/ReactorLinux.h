// SPDX-License-Identifier: MIT
// ReactorLinux.h
#include "transport/reactor/Reactor.h"

#include <errno.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/timerfd.h>
#include <unistd.h>

#ifdef __linux__
#include <pthread.h>
#endif

#include <atomic>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

struct FdWatch
{
    int fd;
    ReactorObserver* obs;
    void* ctx;
    uint32_t events;  // EPOLLIN/EPOLLOUT
    uint32_t token;
};

struct TimerWatch
{
    int id;
    int tfd;  // timerfd
    ReactorObserver* obs;
};

// One-shot timer state.
struct OnceTimerInfo
{
    int id;
    int tfd;  // timerfd
    ReactorObserver* obs;
    void* userData;
    uint64_t wakeTimeUs;
};

class ReactorLinux final : public Reactor {
public:
    ReactorLinux() = default;

    ~ReactorLinux() override
    {
        stop();
        cleanup();
    }

    int addTimer(uint64_t timeoutMs, bool immediately, ReactorObserver* obs) override
    {
        if (!obs)
            return -1;
        if (!ensureEpoll())
            return -1;

        int tfd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
        if (tfd < 0)
            return -1;

        itimerspec its{};
        if (immediately) {
            its.it_value.tv_sec = 0;
            its.it_value.tv_nsec = 1;  // ASAP
        }
        else {
            its.it_value.tv_sec = timeoutMs / 1000;
            its.it_value.tv_nsec = (timeoutMs % 1000) * 1000000ULL;
        }
        its.it_interval.tv_sec = timeoutMs / 1000;
        its.it_interval.tv_nsec = (timeoutMs % 1000) * 1000000ULL;

        if (timerfd_settime(tfd, 0, &its, nullptr) != 0) {
            close(tfd);
            return -1;
        }

        int id = nextTimerId_++;

        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = tfd;

        {
            std::lock_guard<std::mutex> lk(timerMtx_);
            if (epoll_ctl(epfd_, EPOLL_CTL_ADD, tfd, &ev) != 0) {
                close(tfd);
                return -1;
            }
            TimerWatch tw{id, tfd, obs};
            timersByFd_[tfd] = tw;
            timersById_[id] = tfd;
        }

        // Wake epoll_wait so new timers are noticed promptly.
        wake();

        return id;
    }

    void delTimer(int id) override
    {
        std::lock_guard<std::mutex> lk(timerMtx_);
        auto it = timersById_.find(id);
        if (it == timersById_.end())
            return;

        int tfd = it->second;
        timersById_.erase(it);

        auto it2 = timersByFd_.find(tfd);
        if (it2 != timersByFd_.end())
            timersByFd_.erase(it2);

        if (epfd_ >= 0)
            epoll_ctl(epfd_, EPOLL_CTL_DEL, tfd, nullptr);
        close(tfd);
    }

    /**
     * Set a one-shot timer.
     * Each observer reuses its timerfd, allowing multiple observers' timers to coexist.
     * This supports multiple xquic engines sharing one Reactor:
     * each engine (observer) has an independent timerfd.
     *
     * Do not call wake_(); timerfd expiration automatically triggers an epoll event.
     */
    bool setTimerOnce(uint64_t wakeTimeUs, ReactorObserver* obs, void* userData) override
    {
        if (!obs)
            return false;
        if (!ensureEpoll())
            return false;

        // Enforce a minimum delay to avoid excessive CPU usage from very short timers.
        // xquic may supply zero or very small delays, causing repeated immediate timerfd wakeups.
        const uint64_t kMinWakeTimeUs = 1000;  // Minimum delay: 1ms.
        if (wakeTimeUs < kMinWakeTimeUs) {
            // Silently handle excessively short timers to avoid flooding the logs.
            wakeTimeUs = kMinWakeTimeUs;
        }

        itimerspec its{};
        its.it_value.tv_sec = wakeTimeUs / 1000000ULL;
        its.it_value.tv_nsec = (wakeTimeUs % 1000000ULL) * 1000ULL;  // us -> ns
        // one-shot: it_interval = 0

        // A zero timerfd it_value means cancel, so it cannot represent an immediate trigger.
        if (its.it_value.tv_sec == 0 && its.it_value.tv_nsec == 0) {
            its.it_value.tv_nsec = 1;  // Minimum 1ns: trigger as soon as possible.
        }

        // Dispatch takes the same lock before reading the timerfd or its registration.
        std::lock_guard<std::mutex> lk(timerMtx_);
        auto it = obsTimerMap_.find(obs);
        const bool isNewTimer = it == obsTimerMap_.end();
        int tfd;
        if (isNewTimer) {
            tfd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
            if (tfd < 0)
                return false;

            epoll_event ev{};
            ev.events = EPOLLIN;
            ev.data.fd = tfd;
            if (epoll_ctl(epfd_, EPOLL_CTL_ADD, tfd, &ev) != 0) {
                close(tfd);
                return false;
            }
        }
        else {
            tfd = it->second.tfd;
        }

        if (timerfd_settime(tfd, 0, &its, nullptr) != 0) {
            if (isNewTimer) {
                epoll_ctl(epfd_, EPOLL_CTL_DEL, tfd, nullptr);
                close(tfd);
            }
            return false;
        }

        int id = nextOnceTimerId_++;
        obsTimerMap_[obs] = {tfd, id};
        onceTimers_[tfd] = OnceTimerInfo{id, tfd, obs, userData, wakeTimeUs};

        // Do not call wake_(); let timerfd expiration trigger epoll naturally.
        return true;
    }

    void cancelTimerOnce(ReactorObserver* obs) override
    {
        if (!obs)
            return;

        int tfd = -1;
        {
            std::lock_guard<std::mutex> lk(timerMtx_);
            auto it = obsTimerMap_.find(obs);
            if (it == obsTimerMap_.end())
                return;

            tfd = it->second.tfd;
            obsTimerMap_.erase(it);
            onceTimers_.erase(tfd);
        }

        if (tfd >= 0) {
            epoll_ctl(epfd_, EPOLL_CTL_DEL, tfd, nullptr);
            close(tfd);
        }
    }

    bool addFd(int fd, uint32_t events, ReactorObserver* obs, void* context) override
    {
        if (fd < 0 || !obs || !(events & (Readable | Writable)))
            return false;
        if (!ensureEpoll())
            return false;

        std::lock_guard<std::mutex> lk(fdwMtx_);
        if (fdw_.count(fd))
            return false;

        if (!nextFdToken_)
            ++nextFdToken_;
        FdWatch w{fd, obs, context, epollEvents(events), nextFdToken_++};
        if (!addFdwatch(w))
            return false;
        fdw_[fd] = w;
        return true;
    }

    bool updateFd(int fd, uint32_t events, ReactorObserver* obs, void* context) override
    {
        if (!(events & (Readable | Writable)))
            return false;
        std::lock_guard<std::mutex> lk(fdwMtx_);
        auto it = fdw_.find(fd);
        if (it == fdw_.end() || it->second.obs != obs || it->second.ctx != context)
            return false;
        auto updated = it->second;
        updated.events = epollEvents(events);
        if (!modFdwatch(updated))
            return false;
        it->second = updated;
        return true;
    }

    void delFd(int fd, ReactorObserver* obs, void* context) override
    {
        std::lock_guard<std::mutex> lk(fdwMtx_);
        auto it = fdw_.find(fd);
        if (it == fdw_.end() || it->second.obs != obs || it->second.ctx != context)
            return;

        epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
        fdw_.erase(it);
    }

    bool addReadable(int fd, ReactorObserver* obs, void* context) override
    {
        return addFd(fd, Readable, obs, context);
    }
    void delReadable(int fd, ReactorObserver* obs, void* context) override
    {
        delFd(fd, obs, context);
    }

    bool enableQueue(ReactorObserver* obs, void* context, QueueType type) override
    {
        if (!obs || queueEnabled_)
            return false;
        if (type == QueueType::CondVar) {
            if (epfd_ >= 0)
                return false;
            queueOnly_ = true;
            qobs_ = obs;
            qctx_ = context;
            queueEnabled_ = true;
            return true;
        }
        if (!ensureEpoll())
            return false;

        qobs_ = obs;
        qctx_ = context;

        qeventfd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (qeventfd_ < 0)
            return false;

        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = qeventfd_;
        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, qeventfd_, &ev) != 0) {
            close(qeventfd_);
            qeventfd_ = -1;
            return false;
        }

        queueEnabled_ = true;
        return true;
    }

    int pushQueue(void* data) override
    {
        if (!queueEnabled_)
            return -1;

        {
            std::lock_guard<std::mutex> lk(qmtx_);
            q_.push_back(data);
        }

        notifyQueue();
        return 0;
    }

    int pushQueueBatch(const std::vector<void*>& items) override
    {
        if (!queueEnabled_)
            return -1;
        if (items.empty())
            return 0;
        {
            std::lock_guard<std::mutex> lock(qmtx_);
            q_.insert(q_.end(), items.begin(), items.end());
        }
        // A previous producer may still be between unlocking and notifying.
        notifyQueue();
        return 0;
    }

    bool start(const std::string& name) override
    {
        if (running_.load())
            return false;
        if (!queueOnly_ && !ensureEpoll())
            return false;

        stopRequested_.store(false);
        running_.store(true);
        threadName_ = name;

        th_ = std::thread([this] { this->loop(); });
        return true;
    }

    void loop() override
    {
        if (!queueOnly_ && !ensureEpoll())
            return;

        currentReactor_ = this;

#ifdef __linux__
        if (!threadName_.empty()) {
            pthread_setname_np(pthread_self(), threadName_.substr(0, 15).c_str());
        }
#endif

        if (queueOnly_) {
            runQueue();
            currentReactor_ = nullptr;
            running_.store(false);
            return;
        }

        constexpr int MAXE = 1024;
        epoll_event events[MAXE];

        while (!stopRequested_.load()) {
            int n = epoll_wait(epfd_, events, MAXE, -1);
            if (n < 0) {
                if (errno == EINTR)
                    continue;
                break;
            }

            for (int i = 0; i < n; i++) {
                int fd = events[i].data.fd;
                uint32_t evs = events[i].events;

                uint64_t token = events[i].data.u64 >> 32;
                if (token) {
                    FdWatch watch{};
                    {
                        std::lock_guard<std::mutex> lk(fdwMtx_);
                        auto it = fdw_.find(fd);
                        if (it == fdw_.end() || it->second.token != token)
                            continue;
                        watch = it->second;
                    }
                    uint32_t ready = 0;
                    if (evs & watch.events & EPOLLIN)
                        ready |= Readable;
                    if (evs & watch.events & EPOLLOUT)
                        ready |= Writable;
                    if (evs & EPOLLERR)
                        ready |= Error;
                    if (evs & (EPOLLHUP | EPOLLRDHUP))
                        ready |= Hangup;
                    if (!ready)
                        continue;
                    if (!watch.obs->onFdEvent(fd, ready, watch.ctx)) {
                        std::lock_guard<std::mutex> lk(fdwMtx_);
                        auto it = fdw_.find(fd);
                        if (it != fdw_.end() && it->second.token == token) {
                            epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
                            fdw_.erase(it);
                        }
                    }
                    continue;
                }

                if (fd == wakeEventfd_) {
                    drainEventfd(wakeEventfd_);
                    continue;
                }

                if (queueEnabled_ && fd == qeventfd_) {
                    drainEventfd(qeventfd_);
                    handleQueue();
                    continue;
                }

                OnceTimerInfo once{};
                TimerWatch periodic{};
                {
                    std::lock_guard<std::mutex> lk(timerMtx_);
                    auto onceIt = onceTimers_.find(fd);
                    if (onceIt != onceTimers_.end()) {
                        // A readiness event may predate a rearm of the same fd.
                        if (consumeTimerExpiration(fd)) {
                            once = onceIt->second;
                            onceTimers_.erase(onceIt);
                        }
                    }
                    else if (auto it = timersByFd_.find(fd); it != timersByFd_.end()) {
                        if (consumeTimerExpiration(fd))
                            periodic = it->second;
                    }
                    else {
                        // Drain orphaned timerfds still owned by this Reactor. A stale
                        // event for a closed fd may now refer to a different file.
                        for (const auto& entry : obsTimerMap_) {
                            if (entry.second.tfd == fd) {
                                consumeTimerExpiration(fd);
                                break;
                            }
                        }
                    }
                }

                if (once.obs) {
                    (void)once.obs->onTimerOnce(once.wakeTimeUs, once.userData);
                }
                else if (periodic.obs && !periodic.obs->onTimeout(periodic.id)) {
                    delTimer(periodic.id);
                }
            }
        }

        currentReactor_ = nullptr;
        running_.store(false);
    }

    void stop() override
    {
        if (queueOnly_) {
            {
                std::lock_guard<std::mutex> lock(qmtx_);
                stopRequested_.store(true);
            }
            queueReady_.notify_one();
        }
        else {
            stopRequested_.store(true);
            wake();
        }
        if (th_.joinable())
            th_.join();
    }

    bool isOnReactorThread() const override
    {
        return currentReactor_ == this;
    }

    std::vector<void*> takePendingQueueItems() override
    {
        std::vector<void*> items;
        std::lock_guard<std::mutex> lk(qmtx_);
        items.reserve(q_.size());
        for (void* item : q_) {
            items.push_back(item);
        }
        q_.clear();
        return items;
    }

private:
    bool ensureEpoll()
    {
        if (queueOnly_)
            return false;
        if (epfd_ >= 0)
            return true;

        epfd_ = epoll_create1(EPOLL_CLOEXEC);
        if (epfd_ < 0)
            return false;

        wakeEventfd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (wakeEventfd_ < 0)
            return false;

        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = wakeEventfd_;
        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, wakeEventfd_, &ev) != 0)
            return false;

        return true;
    }

    void cleanup()
    {
        // Periodic timers
        {
            std::lock_guard<std::mutex> lk(timerMtx_);
            for (auto& kv : timersByFd_) {
                epoll_ctl(epfd_, EPOLL_CTL_DEL, kv.first, nullptr);
                close(kv.first);
            }
            timersByFd_.clear();
            timersById_.clear();

            // One-shot timers: clean up through obs_timer_map_ to avoid closing an fd twice.
            for (auto& kv : obsTimerMap_) {
                epoll_ctl(epfd_, EPOLL_CTL_DEL, kv.second.tfd, nullptr);
                close(kv.second.tfd);
            }
            obsTimerMap_.clear();
            onceTimers_.clear();
        }

        // queue
        if (qeventfd_ >= 0)
            close(qeventfd_);
        qeventfd_ = -1;
        queueEnabled_ = false;
        qobs_ = nullptr;
        qctx_ = nullptr;

        // wake/epoll
        if (wakeEventfd_ >= 0)
            close(wakeEventfd_);
        wakeEventfd_ = -1;

        if (epfd_ >= 0)
            close(epfd_);
        epfd_ = -1;

        fdw_.clear();
    }

    void wake()
    {
        if (wakeEventfd_ >= 0)
            signalEventfd(wakeEventfd_);
    }

    void notifyQueue()
    {
        if (queueOnly_)
            queueReady_.notify_one();
        else
            signalEventfd(qeventfd_);
    }

    static void signalEventfd(int efd)
    {
        // EAGAIN means the counter is already readable. EINTR leaves no notification.
        int result;
        do {
            result = eventfd_write(efd, 1);
        } while (result < 0 && errno == EINTR);
    }

    static void drainEventfd(int efd)
    {
        eventfd_t value;
        while (eventfd_read(efd, &value) == 0 || errno == EINTR) {
        }
    }

    static bool consumeTimerExpiration(int tfd)
    {
        uint64_t expirations;
        ssize_t n;
        do {
            n = read(tfd, &expirations, sizeof(expirations));
        } while (n < 0 && errno == EINTR);
        return n == static_cast<ssize_t>(sizeof(expirations));
    }

    void runQueue()
    {
        std::deque<void*> batch;
        for (;;) {
            {
                std::unique_lock<std::mutex> lock(qmtx_);
                queueReady_.wait(lock, [this] { return stopRequested_ || !q_.empty(); });
                // Application producers have stopped before the queue reactor
                // is joined. Finish their callbacks on this thread.
                if (q_.empty())
                    return;
                batch.swap(q_);
            }
            for (void* item : batch)
                qobs_->onQueueData(item, qctx_);
            batch.clear();
        }
    }

    void handleQueue()
    {
        if (!qobs_)
            return;
        // Yield between bounded batches so active producers cannot starve fd IO or stop.
        for (size_t count = 0; count < 256 && !stopRequested_; ++count) {
            void* item;
            {
                std::lock_guard<std::mutex> lock(qmtx_);
                if (q_.empty())
                    return;
                item = q_.front();
                q_.pop_front();
            }
            qobs_->onQueueData(item, qctx_);
        }
        {
            std::lock_guard<std::mutex> lock(qmtx_);
            if (q_.empty())
                return;
        }
        signalEventfd(qeventfd_);
    }

    static uint32_t epollEvents(uint32_t events)
    {
        return ((events & Readable) ? EPOLLIN : 0) | ((events & Writable) ? EPOLLOUT : 0) | EPOLLRDHUP;
    }
    bool addFdwatch(const FdWatch& w)
    {
        epoll_event ev{};
        ev.events = w.events;
        ev.data.u64 = (static_cast<uint64_t>(w.token) << 32) | static_cast<uint32_t>(w.fd);

        int rc = epoll_ctl(epfd_, EPOLL_CTL_ADD, w.fd, &ev);
        return rc == 0;
    }

    bool modFdwatch(const FdWatch& w)
    {
        epoll_event ev{};
        ev.events = w.events;
        ev.data.u64 = (static_cast<uint64_t>(w.token) << 32) | static_cast<uint32_t>(w.fd);
        return epoll_ctl(epfd_, EPOLL_CTL_MOD, w.fd, &ev) == 0;
    }

private:
    int epfd_{-1};

    // stop/wake
    int wakeEventfd_{-1};
    std::atomic<bool> running_{false};
    std::atomic<bool> stopRequested_{false};
    std::thread th_;
    inline static thread_local ReactorLinux* currentReactor_ = nullptr;
    std::string threadName_;

    // fd watches
    std::mutex fdwMtx_;
    std::unordered_map<int, FdWatch> fdw_;
    uint32_t nextFdToken_ = 1;

    // Periodic timers (AddTimer/DelTimer), protected by timer_mtx_.
    std::mutex timerMtx_;
    std::atomic<int> nextTimerId_{1};
    std::unordered_map<int, TimerWatch> timersByFd_;  // tfd -> watch
    std::unordered_map<int, int> timersById_;         // id  -> tfd

    // One-shot timers: each observer reuses its timerfd.
    // For xquic, each engine (observer) has an independent timerfd.
    struct ObsTimerInfo
    {
        int tfd;
        int id;
    };
    std::unordered_map<ReactorObserver*, ObsTimerInfo> obsTimerMap_;  // obs -> {tfd, id}
    std::unordered_map<int, OnceTimerInfo> onceTimers_;               // tfd -> info
    std::atomic<int> nextOnceTimerId_{1};

    // queue
    bool queueEnabled_{false};
    bool queueOnly_{false};
    int qeventfd_{-1};
    ReactorObserver* qobs_{nullptr};
    void* qctx_{nullptr};
    std::mutex qmtx_;
    std::condition_variable queueReady_;
    std::deque<void*> q_;
};
