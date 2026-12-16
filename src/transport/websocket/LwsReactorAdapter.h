// SPDX-License-Identifier: MIT
#pragma once
#include "transport/reactor/Reactor.h"
#include <libwebsockets.h>
#include <mutex>
#include <unordered_map>

// service runs on the owner. LWS may register a newly accepted fd from another
// service thread; protect the watch table without holding its lock inside LWS.
class LwsReactorAdapter final : public ReactorObserver {
public:
    explicit LwsReactorAdapter(Reactor& reactor, int tsi = 0) : reactor_(reactor), tsi_(tsi) {}
    ~LwsReactorAdapter() override;
    static const lws_plugin_evlib_t* eventLibrary();
    void attach(lws_context* context);
    void service();
    void detach();

private:
    static LwsReactorAdapter& from(lws* wsi);
    static int initThread(lws_context* context, void* loop, int tsi);
    static int add(lws* wsi);
    static int remove(lws* wsi);
    static void io(lws* wsi, unsigned flags);
    bool onFdEvent(int fd, uint32_t events, void*) override;
    bool onTimerOnce(uint64_t, void*) override;
    bool onTimeout(int) override
    {
        return true;
    }
    bool onQueueData(void*, void*) override
    {
        return true;
    }

    Reactor& reactor_;
    const int tsi_;
    lws_context* context_ = nullptr;
    std::mutex watchesMutex_;
    std::unordered_map<int, uint32_t> watches_;
};
