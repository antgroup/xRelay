// SPDX-License-Identifier: MIT
#include "MoqBizSession.h"

#include "MoqBizTrack.h"
#include "MoqSession.h"
#include "MoqUtil.h"

MoqBizSession::MoqBizSession(MoqSession& session) : session_(session) {}

void MoqBizSession::handleStreamCreate(StreamId streamId)
{
    if (closing_ || channels_.count(streamId)) {
        return;
    }
    channels_.emplace(streamId, std::make_unique<MoqBizChannel>(*this, streamId));
    if (!scheduleChannelTimeout(streamId, true)) {
        MOQ_LOG_WARN("{}[BizSession] OPEN timeout could not be scheduled streamId:{}", session_.logPreffix_, streamId);
    }
}

void MoqBizSession::handleStreamData(StreamId streamId, const uint8_t* data, size_t length, bool fin)
{
    const auto it = channels_.find(streamId);
    if (closing_ || it == channels_.end()) {
        return;
    }
    auto& channel = *it->second;
    const bool wasClosing = channel.isClosing();
    const auto result = channel.process(data, length, fin);
    if (result != ErrorCode::NO_ERROR) {
        resetChannel(channel);
    }
    else if (!wasClosing && channel.isClosing()) {
        onChannelClosing(channel);
        scheduleChannelTimeout(streamId, false);
    }
}

void MoqBizSession::handleStreamClose(StreamId streamId)
{
    auto entry = channels_.extract(streamId);
    if (!entry.empty()) {
        onChannelClosing(*entry.mapped());
    }
}

void MoqBizSession::onSessionClosing()
{
    if (closing_) {
        return;
    }
    closing_ = true;
    for (auto& [streamId, channel] : channels_) {
        onChannelClosing(*channel);
    }
}

void MoqBizSession::onDetached()
{
    onSessionClosing();
    channels_.clear();
    member_.clear();
}

bool MoqBizSession::isChannelReady(StreamId streamId) const
{
    const auto it = channels_.find(streamId);
    return !closing_ && it != channels_.end() && it->second->isReady();
}

void MoqBizSession::sendData(StreamId streamId, const MoqBizMessage& message)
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

BidiErrorCode MoqBizSession::onBizOpen(MoqBizChannel& channel, const FullTrackName& name)
{
    if (!session_.isBidiChannelEnabled()) {
        return BidiErrorCode::UNSUPPORTED_VERSION;
    }
    if (closing_ || session_.goingAway_ || !session_.hasConnection() || !MoqUtil::bizRoomPath(name)) {
        return BidiErrorCode::INVALID_OPEN;
    }
    const auto& member = name.trackNamespace.trackNamespace.back();
    if (member == "*" || member.size() > BIDI_MAX_IDENTITY_LENGTH || (!member_.empty() && member_ != member)) {
        return BidiErrorCode::INVALID_OPEN;
    }
    for (const auto& [id, existing] : channels_) {
        if (id != channel.streamId_ && existing->track_ && existing->fullTrackName_ == name) {
            return BidiErrorCode::ALREADY_EXISTS;
        }
    }
    if (!session_.sObs_) {
        return BidiErrorCode::INTERNAL;
    }
    return session_.sObs_->onBizOpen(&session_, channel.streamId_, name, channel.track_);
}

void MoqBizSession::onBizReady(const FullTrackName& name)
{
    if (member_.empty()) {
        member_ = name.trackNamespace.trackNamespace.back();
    }
}

BidiErrorCode MoqBizSession::onBizData(MoqBizChannel& channel, const MoqBizMessage& message)
{
    // A failed self-directed write can detach the channel during routing.
    const auto track = channel.track_;
    if (!track) {
        return BidiErrorCode::PROTOCOL_VIOLATION;
    }
    return track->onBizData(session_, channel.streamId_, message);
}

void MoqBizSession::onChannelClosing(MoqBizChannel& channel)
{
    if (auto track = std::move(channel.track_); track && session_.sObs_) {
        session_.sObs_->onBizClose(&session_, channel.streamId_, *channel.fullTrackName_);
    }
}

void MoqBizSession::resetChannel(MoqBizChannel& channel)
{
    const auto id = channel.streamId_;
    channel.abort();
    onChannelClosing(channel);
    if (session_.connectionAlive_ && session_.qService_) {
        session_.qService_->closeStream(session_.connId_, id);
    }
}

bool MoqBizSession::scheduleChannelTimeout(StreamId streamId, bool opening)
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

void MoqBizSession::onChannelTimeout(StreamId streamId, bool opening)
{
    const auto it = channels_.find(streamId);
    if (closing_ || it == channels_.end()) {
        return;
    }
    auto& channel = *it->second;
    if ((opening && channel.status_ != MoqBizChannel::Status::CREATED) || (!opening && !channel.isClosing())) {
        return;
    }
    MOQ_LOG_WARN("{}[BizSession] {} timeout streamId:{}", session_.logPreffix_, opening ? "OPEN" : "CLOSE", streamId);
    resetChannel(channel);
}

bool MoqBizSession::acquireReceiveBytes(size_t bytes)
{
    if (bytes > kMaxReceiveBytes - receiveBytes_) {
        return false;
    }
    receiveBytes_ += bytes;
    return true;
}

void MoqBizSession::releaseReceiveBytes(size_t bytes)
{
    receiveBytes_ -= bytes;
}
