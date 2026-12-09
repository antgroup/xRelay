// SPDX-License-Identifier: MIT
#pragma once

#include "MStream.h"
#include "MoqMessage.h"
#include <unordered_map>

class MoqSession;

// A named Biz track within a room, accessed on the application reactor.
class MoqBizTrack {
public:
    void addEndpoint(MoqSession& session, StreamId streamId);
    bool removeEndpoint(MoqSession& session, StreamId streamId);
    bool empty() const
    {
        return endpoints_.empty();
    }

    BidiErrorCode onBizData(MoqSession& source, StreamId streamId, const MoqBizMessage& message);

private:
    std::unordered_map<MoqSession*, StreamId> endpoints_;
};
