// SPDX-License-Identifier: MIT
#include "transport/websocket/LwsReactorAdapter.h"
#include <algorithm>

LwsReactorAdapter::~LwsReactorAdapter()
{
    detach();
}

const lws_plugin_evlib_t* LwsReactorAdapter::eventLibrary()
{
    static const lws_event_loop_ops ops = [] {
        lws_event_loop_ops value{};
        value.name = "relay-reactor";
        value.init_pt = initThread;
        value.init_vhost_listen_wsi = add;
        value.sock_accept = add;
        value.wsi_logical_close = remove;
        value.io = io;
        value.evlib_size_pt = sizeof(LwsReactorAdapter*);
        return value;
    }();
    static const lws_plugin_evlib_t plugin = [] {
        lws_plugin_evlib_t value{};
        value.hdr.name = "relay-reactor";
        value.hdr._class = "lws_evlib_plugin";
        value.hdr.lws_build_hash = LWS_BUILD_HASH;
        value.hdr.api_magic = LWS_PLUGIN_API_MAGIC;
        value.ops = &ops;
        return value;
    }();
    return &plugin;
}

int LwsReactorAdapter::initThread(lws_context* context, void* loop, int tsi)
{
    *static_cast<LwsReactorAdapter**>(lws_evlib_tsi_to_evlib_pt(context, tsi)) = static_cast<LwsReactorAdapter*>(loop);
    return 0;
}

LwsReactorAdapter& LwsReactorAdapter::from(lws* wsi)
{
    return **static_cast<LwsReactorAdapter**>(lws_evlib_wsi_to_evlib_pt(wsi));
}

int LwsReactorAdapter::add(lws* wsi)
{
    auto& self = from(wsi);
    int fd = lws_get_socket_fd(wsi);
    std::lock_guard<std::mutex> lock(self.watchesMutex_);
    if (!self.reactor_.addFd(fd, Reactor::Readable, &self, nullptr))
        return -1;
    self.watches_[fd] = Reactor::Readable;
    return 0;
}

int LwsReactorAdapter::remove(lws* wsi)
{
    auto& self = from(wsi);
    int fd = lws_get_socket_fd(wsi);
    std::lock_guard<std::mutex> lock(self.watchesMutex_);
    self.reactor_.delFd(fd, &self, nullptr);
    self.watches_.erase(fd);
    // Zero lets LWS free the socket synchronously; no outstanding watcher owns it.
    return 0;
}

void LwsReactorAdapter::io(lws* wsi, unsigned flags)
{
    auto& self = from(wsi);
    int fd = lws_get_socket_fd(wsi);
    std::unique_lock<std::mutex> lock(self.watchesMutex_);
    auto it = self.watches_.find(fd);
    if (it == self.watches_.end())
        return;
    uint32_t changed = ((flags & LWS_EV_READ) ? Reactor::Readable : 0) | ((flags & LWS_EV_WRITE) ? Reactor::Writable : 0);
    uint32_t events = (flags & LWS_EV_START) ? (it->second | changed) : (it->second & ~changed);
    if (events == it->second)
        return;
    bool ok = true;
    if (!events)
        self.reactor_.delFd(fd, &self, nullptr);
    else if (!it->second)
        ok = self.reactor_.addFd(fd, events, &self, nullptr);
    else
        ok = self.reactor_.updateFd(fd, events, &self, nullptr);
    if (ok)
        it->second = events;
    else {
        lock.unlock();
        lws_set_timeout(wsi, PENDING_TIMEOUT_CLOSE_SEND, LWS_TO_KILL_ASYNC);
    }
}

void LwsReactorAdapter::attach(lws_context* context)
{
    context_ = context;
    service();
}

void LwsReactorAdapter::detach()
{
    context_ = nullptr;
    reactor_.cancelTimerOnce(this);
    std::lock_guard<std::mutex> lock(watchesMutex_);
    for (auto& watch : watches_)
        reactor_.delFd(watch.first, this, nullptr);
    watches_.clear();
}

void LwsReactorAdapter::service()
{
    if (!context_)
        return;
    // This services ripe LWS scheduled timers and returns the next deadline.
    // A zero result may also mean TLS / rxflow has internally buffered input.
    int delayMs = lws_service_adjust_timeout(context_, 60000, tsi_);
    if (!delayMs) {
        _lws_plat_service_forced_tsi(context_, tsi_);
        delayMs = lws_service_adjust_timeout(context_, 60000, tsi_);
    }
    // Bound each service pass; a sub-ms deadline or remaining buffered work
    // gets another turn instead of starving fd readiness and application tasks.
    reactor_.setTimerOnce(static_cast<uint64_t>(std::max(1, delayMs)) * 1000, this, nullptr);
}

bool LwsReactorAdapter::onFdEvent(int fd, uint32_t events, void*)
{
    if (!context_)
        return true;
    lws_pollfd pfd{};
    pfd.fd = fd;
    {
        std::lock_guard<std::mutex> lock(watchesMutex_);
        auto it = watches_.find(fd);
        if (it == watches_.end())
            return true;
        pfd.events = ((it->second & Reactor::Readable) ? LWS_POLLIN : 0) | ((it->second & Reactor::Writable) ? LWS_POLLOUT : 0);
    }
    pfd.revents = ((events & Reactor::Readable) ? LWS_POLLIN : 0) | ((events & Reactor::Writable) ? LWS_POLLOUT : 0) |
                  ((events & Reactor::Error) ? POLLERR : 0) | ((events & Reactor::Hangup) ? LWS_POLLHUP : 0);
    lws_service_fd_tsi(context_, &pfd, tsi_);
    service();
    return true;
}

bool LwsReactorAdapter::onTimerOnce(uint64_t, void*)
{
    service();
    return true;
}
