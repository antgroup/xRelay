// SPDX-License-Identifier: MIT
#include "MoqBizTrack.h"

#include "MoqSession.h"
#include <memory>
#include <vector>

void MoqBizTrack::addEndpoint(MoqSession& session, StreamId streamId)
{
    endpoints_.insert_or_assign(&session, streamId);
}

bool MoqBizTrack::removeEndpoint(MoqSession& session, StreamId streamId)
{
    const auto it = endpoints_.find(&session);
    if (it == endpoints_.end() || it->second != streamId) {
        return false;
    }
    endpoints_.erase(it);
    return true;
}

BidiErrorCode MoqBizTrack::onBizData(MoqSession& source, StreamId streamId, const MoqBizMessage& message)
{
    const auto sender = endpoints_.find(&source);
    const auto& from = source.bizSession().member();
    const bool broadcast = message.to == "*";
    if (sender == endpoints_.end() || sender->second != streamId || !source.bizSession().isChannelReady(streamId) || !source.hasConnection() ||
        !message.payload || message.payloadLength == 0 || message.payloadLength > BIDI_MAX_DATA_LENGTH || from.empty() || message.to.empty() ||
        message.to.size() > BIDI_MAX_IDENTITY_LENGTH || message.to.find('\0') != std::string::npos || message.to.find('/') != std::string::npos) {
        return BidiErrorCode::PROTOCOL_VIOLATION;
    }

    // A failed write can remove its endpoint, so finish selecting recipients before sending.
    std::vector<std::pair<std::shared_ptr<MoqSession>, StreamId>> targets;
    for (const auto& [session, targetStream] : endpoints_) {
        auto& target = session->bizSession();
        if ((broadcast ? target.member() == from : target.member() != message.to) || !target.isChannelReady(targetStream)) {
            continue;
        }
        if (auto live = session->weak_from_this().lock()) {
            targets.emplace_back(std::move(live), targetStream);
        }
    }

    MoqBizMessage forwarded = message;
    forwarded.from = from;
    for (const auto& [session, targetStream] : targets) {
        session->bizSession().sendData(targetStream, forwarded);
    }
    return BidiErrorCode::NO_ERROR;
}
