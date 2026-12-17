// SPDX-License-Identifier: MIT
#include "relay/biz/BizSession.h"
#include "relay/biz/BizTrackNameUtil.h"

#include "relay/Session.h"
#include "relay/biz/BizTrack.h"

BizSession::BizSession(Session& session) : session_(session) {}

void BizSession::ensureChannel(StreamId streamId)
{
    if (closing_ || channels_.count(streamId)) {
        return;
    }
    channels_.emplace(streamId, std::make_unique<BizChannel>(*this, streamId));
    if (!scheduleChannelTimeout(streamId, true)) {
        MOQ_LOG_WARN("{}[BizSession] OPEN timeout could not be scheduled streamId:{}", session_.logPrefix_, streamId);
    }
}

void BizSession::onStreamData(StreamId streamId, const uint8_t* data, size_t length, bool fin)
{
    const auto it = channels_.find(streamId);
    if (closing_ || it == channels_.end()) {
        return;
    }
    auto& channel = *it->second;
    const bool wasClosing = channel.isClosing();
    const auto result = channel.onStreamData(data, length, fin);
    if (result != ErrorCode::NO_ERROR) {
        resetChannel(channel);
    }
    else if (!wasClosing && channel.isClosing()) {
        onChannelClosing(channel);
        scheduleChannelTimeout(streamId, false);
    }
}

void BizSession::onStreamClose(StreamId streamId)
{
    auto entry = channels_.extract(streamId);
    if (!entry.empty()) {
        onChannelClosing(*entry.mapped());
    }
}

void BizSession::onSessionClosing()
{
    if (closing_) {
        return;
    }
    closing_ = true;
    for (auto& [streamId, channel] : channels_) {
        onChannelClosing(*channel);
    }
}

void BizSession::onSessionDetached()
{
    onSessionClosing();
    channels_.clear();
    member_.clear();
}

bool BizSession::isChannelReady(StreamId streamId) const
{
    const auto it = channels_.find(streamId);
    return !closing_ && it != channels_.end() && it->second->isReady();
}

void BizSession::sendData(StreamId streamId, const BizMessage& message)
{
    if (!isChannelReady(streamId) || session_.goingAway_ || !session_.hasConnection()) {
        return;
    }
    auto& channel = *channels_.at(streamId);
    if (channel.sendMessage(message, false)) {
        ++channel.sentMessageCount_;
    }
    else {
        resetChannel(channel);
    }
}

BidiErrorCode BizSession::onBizOpen(BizChannel& channel, const FullTrackName& name)
{
    if (!session_.isBidiChannelEnabled()) {
        return BidiErrorCode::UNSUPPORTED_VERSION;
    }
    if (closing_ || session_.goingAway_ || !session_.hasConnection() || !bizRoomPath(name)) {
        return BidiErrorCode::INVALID_OPEN;
    }
    const auto& member = name.trackNamespace.segments.back();
    if (member == "*" || member.size() > BIDI_MAX_IDENTITY_LENGTH || (!member_.empty() && member_ != member)) {
        return BidiErrorCode::INVALID_OPEN;
    }
    for (const auto& [id, existing] : channels_) {
        if (id != channel.streamId_ && existing->track_ && existing->fullTrackName_ == name) {
            return BidiErrorCode::ALREADY_EXISTS;
        }
    }
    if (!session_.signalObserver_) {
        return BidiErrorCode::INTERNAL;
    }
    return session_.signalObserver_->onBizOpen(&session_, channel.streamId_, name, channel.track_);
}

void BizSession::onBizReady(const FullTrackName& name)
{
    if (member_.empty()) {
        member_ = name.trackNamespace.segments.back();
    }
}

BidiErrorCode BizSession::onBizData(BizChannel& channel, const BizMessage& message)
{
    // A failed self-directed write can detach the channel during routing.
    const auto track = channel.track_;
    if (!track) {
        return BidiErrorCode::PROTOCOL_VIOLATION;
    }
    return track->relayData(session_, channel.streamId_, message);
}

void BizSession::onChannelClosing(BizChannel& channel)
{
    if (auto track = std::move(channel.track_); track && session_.signalObserver_) {
        session_.signalObserver_->onBizClose(&session_, channel.streamId_, *channel.fullTrackName_);
    }
}

void BizSession::resetChannel(BizChannel& channel)
{
    const auto id = channel.streamId_;
    channel.abort();
    onChannelClosing(channel);
    if (session_.connectionAlive_ && session_.transport_) {
        session_.transport_->closeStream(session_.connId_, id);
    }
}

bool BizSession::scheduleChannelTimeout(StreamId streamId, bool opening)
{
    if (!session_.requestScheduler_ || !session_.requestExecutor_) {
        return false;
    }
    constexpr auto timeout = std::chrono::seconds(5);
    const auto weakSession = session_.weak_from_this();
    return session_.requestScheduler_(timeout, [weakSession, streamId, opening]() {
        if (auto session = weakSession.lock()) {
            session->requestExecutor_([weakSession, streamId, opening]() {
                if (auto current = weakSession.lock()) {
                    current->bizSession().onChannelTimeout(streamId, opening);
                }
            });
        }
    });
}

void BizSession::onChannelTimeout(StreamId streamId, bool opening)
{
    const auto it = channels_.find(streamId);
    if (closing_ || it == channels_.end()) {
        return;
    }
    auto& channel = *it->second;
    if ((opening && channel.status_ != BizChannel::Status::CREATED) || (!opening && !channel.isClosing())) {
        return;
    }
    MOQ_LOG_WARN("{}[BizSession] {} timeout streamId:{}", session_.logPrefix_, opening ? "OPEN" : "CLOSE", streamId);
    resetChannel(channel);
}

bool BizSession::acquireReceiveBytes(size_t bytes)
{
    if (bytes > kMaxReceiveBytes - bufferedBytes_) {
        return false;
    }
    bufferedBytes_ += bytes;
    return true;
}

void BizSession::releaseReceiveBytes(size_t bytes)
{
    bufferedBytes_ -= bytes;
}
