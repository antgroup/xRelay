// SPDX-License-Identifier: MIT
#pragma once

#include "protocol/MoqTypes.h"
#include "transport/Stream.h"
#include <unordered_map>

class Session;

// A named Biz track within a room, accessed on the application reactor.
class BizTrack {
public:
    void addEndpoint(Session& session, StreamId streamId);
    bool removeEndpoint(Session& session, StreamId streamId);
    bool empty() const
    {
        return endpoints_.empty();
    }

    BidiErrorCode relayData(Session& source, StreamId streamId, const BizMessage& message);

private:
    std::unordered_map<Session*, StreamId> endpoints_;
};
