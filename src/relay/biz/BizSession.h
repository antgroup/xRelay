// SPDX-License-Identifier: MIT
#pragma once

#include "relay/biz/BizChannel.h"
#include <map>

class Session;

// Owns the Biz streams and their shared receive budget on one MoQ session.
class BizSession {
public:
    explicit BizSession(Session& session);

    void ensureChannel(StreamId streamId);
    void onStreamData(StreamId streamId, const uint8_t* data, size_t length, bool fin);
    void onStreamClose(StreamId streamId);
    void onSessionClosing();
    void onSessionDetached();

    size_t streamCount() const
    {
        return channels_.size();
    }
    bool isChannelReady(StreamId streamId) const;
    const std::string& member() const
    {
        return member_;
    }
    void sendData(StreamId streamId, const BizMessage& message);

private:
    friend class BizChannel;

    BidiErrorCode onBizOpen(BizChannel& channel, const FullTrackName& name);
    void onBizReady(const FullTrackName& name);
    BidiErrorCode onBizData(BizChannel& channel, const BizMessage& message);
    void onChannelClosing(BizChannel& channel);
    bool sendStream(StreamId streamId, const uint8_t* data, size_t length, bool fin);
    void resetChannel(BizChannel& channel);
    bool scheduleChannelTimeout(StreamId streamId, bool opening);
    void onChannelTimeout(StreamId streamId, bool opening);
    bool acquireReceiveBytes(size_t bytes);
    void releaseReceiveBytes(size_t bytes);

    static constexpr size_t kMaxReceiveBytes = 64 * 1024 * 1024;
    Session& session_;
    std::string member_;
    bool closing_ = false;
    size_t bufferedBytes_ = 0;
    // Channels return their receive budget when destroyed.
    std::map<StreamId, std::unique_ptr<BizChannel>> channels_;
};
