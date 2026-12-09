// SPDX-License-Identifier: MIT
#pragma once

#include "MoqBizChannel.h"
#include <map>

class MoqSession;

// Owns the Biz streams and their shared receive budget on one MoQ session.
class MoqBizSession {
public:
    explicit MoqBizSession(MoqSession& session);

    void handleStreamCreate(StreamId streamId);
    void handleStreamData(StreamId streamId, const uint8_t* data, size_t length, bool fin);
    void handleStreamClose(StreamId streamId);
    void onSessionClosing();
    void onDetached();

    size_t streamCount() const
    {
        return channels_.size();
    }
    bool isChannelReady(StreamId streamId) const;
    const std::string& member() const
    {
        return member_;
    }
    void sendData(StreamId streamId, const MoqBizMessage& message);

private:
    friend class MoqBizChannel;

    BidiErrorCode onBizOpen(MoqBizChannel& channel, const FullTrackName& name);
    void onBizReady(const FullTrackName& name);
    BidiErrorCode onBizData(MoqBizChannel& channel, const MoqBizMessage& message);
    void onChannelClosing(MoqBizChannel& channel);
    void resetChannel(MoqBizChannel& channel);
    bool scheduleChannelTimeout(StreamId streamId, bool opening);
    void onChannelTimeout(StreamId streamId, bool opening);
    bool acquireReceiveBytes(size_t bytes);
    void releaseReceiveBytes(size_t bytes);

    static constexpr size_t kMaxReceiveBytes = 64 * 1024 * 1024;
    MoqSession& session_;
    std::string member_;
    bool closing_ = false;
    size_t receiveBytes_ = 0;
    // Channels return their receive budget when destroyed.
    std::map<StreamId, std::unique_ptr<MoqBizChannel>> channels_;
};
