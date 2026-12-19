// SPDX-License-Identifier: MIT
#pragma once

#include "protocol/MoqCodec.h"
#include "relay/RelayTypes.h"
#include "transport/Stream.h"
#include <map>
#include <memory>
#include <optional>
#include <unordered_map>
#include <variant>
#include <vector>

// Owned by one Session on the application reactor. A successful initial
// response releases the pending context but keeps the request stream live.
class RequestManager {
public:
    struct SubscribeContext
    {
        static constexpr moq::Type type = moq::Type::SUBSCRIBE;
        moq::Subscribe subscribe;
        std::optional<uint64_t> replacedRequestId;
    };
    struct PublishContext
    {
        static constexpr moq::Type type = moq::Type::PUBLISH;
        moq::Publish publish;
        uint64_t subscribeTracksId;
        uint64_t seqTimestamp = 0;
        moq::Filters filters;
    };
    struct FetchRequestContext
    {
        static constexpr moq::Type type = moq::Type::FETCH;
        moq::Fetch fetch;
        // A relative start is resolved against the publisher when the FETCH is opened.
        AbsoluteLocation startLocation;
    };
    using RequestContext = std::variant<SubscribeContext, PublishContext, FetchRequestContext>;

    explicit RequestManager(uint64_t firstId = 0) : nextId_(firstId) {}
    std::optional<uint64_t> beginRequest(SubscribeContext context);
    std::optional<uint64_t> beginRequest(PublishContext context);
    uint64_t beginRequest(FetchRequestContext context);
    bool acceptRequest(uint64_t id);
    size_t peerRangeCount() const;
    size_t pendingCount() const;
    const RequestContext* findPending(uint64_t id) const;
    const PublishContext* pendingPublish(const FullTrackName& name, uint64_t subscribeTracksId) const;
    std::optional<TrackAlias> pendingPublishAlias(const FullTrackName& name, uint64_t seqTimestamp) const;
    std::optional<uint64_t> pendingSubscribe(const FullTrackName& name) const;

    bool bindStream(uint64_t id, StreamId stream, bool includeProperties = true);
    std::optional<StreamId> streamId(uint64_t id) const;
    std::optional<uint64_t> requestId(StreamId stream) const;
    bool includeProperties(uint64_t id) const;
    bool streamsEmpty() const;

    struct Followup
    {
        enum Kind { Signal, InitialResponse, UpdateResponse, UnexpectedResponse, MismatchedResponse };
        uint64_t requestId;
        Kind kind;
        // Initial responses borrow this context until acceptance or cancellation.
        const RequestContext* pending = nullptr;
    };
    // Match without consuming state. Session still has to validate the response body.
    std::optional<Followup> matchFollowup(StreamId stream, moq::Type type) const;
    template <typename T>
    std::optional<T> acceptResponse(uint64_t id)
    {
        auto it = pendingById_.find(id);
        if (it == pendingById_.end() || !std::holds_alternative<T>(it->second))
            return std::nullopt;
        return std::get<T>(extractPending(it));
    }

    struct Update
    {
        StreamId streamId;
        // No new ID when the change was merged into a queued update.
        std::optional<uint64_t> requestId;
    };
    std::optional<Update> beginUpdate(const SubscribeUpdate& update);
    void markUpdateSent(uint64_t id);
    std::optional<SubscribeUpdate> acceptUpdateResponse(uint64_t id);

    std::optional<StreamId> streamForGoAway(uint64_t id) const;
    void markGoAwaySent(uint64_t id);
    void markForReissue(uint64_t id);

    struct EndedRequest
    {
        uint64_t requestId;
        StreamId streamId;
        std::optional<RequestContext> pending;
        bool reissue;
    };
    std::optional<EndedRequest> cancelPending(uint64_t id);
    EndedRequest cancelRequest(uint64_t id);
    std::optional<EndedRequest> endRequest(StreamId stream);
    std::vector<SubscribeContext> clear();

private:
    struct Binding
    {
        StreamId streamId;
        bool includeProperties;
        bool sentGoAway = false;
        bool reissueOnClose = false;
        // Non-null while awaiting the update response. Later changes merge here.
        std::unique_ptr<SubscribeUpdate> pendingUpdate = nullptr;
    };
    using PendingMap = std::unordered_map<uint64_t, RequestContext>;
    uint64_t allocateId();
    RequestContext extractPending(PendingMap::iterator it);

    uint64_t nextId_;
    // Peer IDs may arrive out of order. Retain rejected and completed IDs until teardown.
    std::map<uint64_t, uint64_t> peerIdRanges_;
    PendingMap pendingById_;
    std::unordered_map<FullTrackName, uint64_t, FullTrackName::hash> pendingSubscribes_;
    std::map<std::pair<FullTrackName, uint64_t>, uint64_t> pendingPublishes_;
    std::unordered_map<uint64_t, Binding> bindingsById_;
    std::unordered_map<StreamId, uint64_t> requestIdByStream_;
};
