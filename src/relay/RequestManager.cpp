// SPDX-License-Identifier: MIT
#include "relay/RequestManager.h"
#include <utility>

std::optional<uint64_t> RequestManager::beginRequest(SubscribeContext context)
{
    if (!pendingSubscribes_.emplace(context.subscribe.fullTrackName, nextId_).second)
        return std::nullopt;
    const auto id = allocateId();
    context.subscribe.requestId = id;
    pendingById_.emplace(id, std::move(context));
    return id;
}

std::optional<uint64_t> RequestManager::beginRequest(PublishContext context)
{
    if (!pendingPublishes_.emplace(std::make_pair(context.publish.fullTrackName, context.subscribeTracksId), nextId_).second)
        return std::nullopt;
    const auto id = allocateId();
    context.publish.requestId = id;
    pendingById_.emplace(id, std::move(context));
    return id;
}

uint64_t RequestManager::beginRequest(FetchRequestContext context)
{
    // Multiple FETCH ranges on the same track are independent.
    const auto id = allocateId();
    context.fetch.requestId = id;
    pendingById_.emplace(id, std::move(context));
    return id;
}

bool RequestManager::acceptRequest(uint64_t id)
{
    const auto sequence = id >> 1;
    auto next = peerIdRanges_.upper_bound(sequence);
    auto prev = next == peerIdRanges_.begin() ? peerIdRanges_.end() : std::prev(next);
    if ((id & 1) || (prev != peerIdRanges_.end() && prev->second >= sequence))
        return false;
    uint64_t last = sequence;
    if (next != peerIdRanges_.end() && next->first == sequence + 1) {
        last = next->second;
        peerIdRanges_.erase(next);
    }
    if (prev != peerIdRanges_.end() && prev->second + 1 == sequence)
        prev->second = last;
    else
        peerIdRanges_.emplace(sequence, last);
    return true;
}

size_t RequestManager::peerRangeCount() const
{
    return peerIdRanges_.size();
}

size_t RequestManager::pendingCount() const
{
    return pendingById_.size();
}

const RequestManager::RequestContext* RequestManager::findPending(uint64_t id) const
{
    auto it = pendingById_.find(id);
    return it == pendingById_.end() ? nullptr : &it->second;
}

const RequestManager::PublishContext* RequestManager::pendingPublish(const FullTrackName& name, uint64_t subscribeTracksId) const
{
    auto it = pendingPublishes_.find({name, subscribeTracksId});
    return it == pendingPublishes_.end() ? nullptr : std::get_if<PublishContext>(findPending(it->second));
}

std::optional<TrackAlias> RequestManager::pendingPublishAlias(const FullTrackName& name, uint64_t seqTimestamp) const
{
    // A direct SUBSCRIBE can share the alias of one unambiguous offer from this publisher.
    std::optional<TrackAlias> alias;
    for (auto it = pendingPublishes_.lower_bound({name, 0}); it != pendingPublishes_.end() && it->first.first == name; ++it) {
        const auto& offer = std::get<PublishContext>(pendingById_.at(it->second));
        if (offer.seqTimestamp != seqTimestamp)
            continue;
        if (alias)
            return std::nullopt;
        alias = offer.publish.trackAlias;
    }
    return alias;
}

std::optional<uint64_t> RequestManager::pendingSubscribe(const FullTrackName& name) const
{
    auto it = pendingSubscribes_.find(name);
    return it == pendingSubscribes_.end() ? std::nullopt : std::optional<uint64_t>{it->second};
}

bool RequestManager::bindStream(uint64_t id, StreamId stream, bool includeProperties)
{
    if (!stream || requestIdByStream_.count(stream) || !bindingsById_.emplace(id, Binding{stream, includeProperties}).second)
        return false;
    requestIdByStream_.emplace(stream, id);
    return true;
}

std::optional<StreamId> RequestManager::streamId(uint64_t id) const
{
    auto it = bindingsById_.find(id);
    return it == bindingsById_.end() ? std::nullopt : std::optional<StreamId>{it->second.streamId};
}

std::optional<uint64_t> RequestManager::requestId(StreamId stream) const
{
    auto it = requestIdByStream_.find(stream);
    return it == requestIdByStream_.end() ? std::nullopt : std::optional<uint64_t>{it->second};
}

bool RequestManager::includeProperties(uint64_t id) const
{
    auto it = bindingsById_.find(id);
    return it == bindingsById_.end() || it->second.includeProperties;
}

bool RequestManager::streamsEmpty() const
{
    return bindingsById_.empty();
}

std::optional<RequestManager::Followup> RequestManager::matchFollowup(StreamId stream, moq::Type type) const
{
    using moq::Type;
    const auto id = requestId(stream);
    if (!id)
        return std::nullopt;
    const auto& binding = bindingsById_.at(*id);
    if (binding.reissueOnClose)
        return std::nullopt;
    if (!moq::isResponse(type))
        return Followup{*id, Followup::Signal};

    // An update may be sent before the initial response arrives. The initial
    // response always precedes acknowledgements on the same stream.
    const auto* pending = findPending(*id);
    if (!pending) {
        const bool ack = binding.pendingUpdate && moq::isResponseTo(Type::REQUEST_UPDATE, type);
        return Followup{*id, ack ? Followup::UpdateResponse : Followup::UnexpectedResponse};
    }
    const auto request = std::visit([](const auto& context) { return context.type; }, *pending);
    if (moq::isResponseTo(request, type))
        return Followup{*id, Followup::InitialResponse, pending};
    return Followup{*id, Followup::MismatchedResponse};
}

std::optional<RequestManager::Update> RequestManager::beginUpdate(const SubscribeUpdate& update)
{
    auto it = bindingsById_.find(update.subscriptionRequestId);
    if (it == bindingsById_.end())
        return std::nullopt;
    auto& binding = it->second;
    if (!binding.pendingUpdate)
        return Update{binding.streamId, nextId_};

    auto& next = *binding.pendingUpdate;
    if (update.forward)
        next.forward = update.forward;
    if (update.subscriberPriority)
        next.subscriberPriority = update.subscriberPriority;
    if (update.newGroup > next.newGroup)
        next.newGroup = update.newGroup;
    return Update{binding.streamId, std::nullopt};
}

void RequestManager::markUpdateSent(uint64_t id)
{
    auto it = bindingsById_.find(id);
    if (it == bindingsById_.end() || it->second.pendingUpdate)
        return;
    allocateId();
    it->second.pendingUpdate = std::make_unique<SubscribeUpdate>();
    it->second.pendingUpdate->subscriptionRequestId = id;
}

std::optional<SubscribeUpdate> RequestManager::acceptUpdateResponse(uint64_t id)
{
    auto it = bindingsById_.find(id);
    if (it == bindingsById_.end() || !it->second.pendingUpdate)
        return std::nullopt;
    auto next = std::move(it->second.pendingUpdate);
    if (!next->hasPublisherUpdate())
        return std::nullopt;
    return std::move(*next);
}

std::optional<StreamId> RequestManager::streamForGoAway(uint64_t id) const
{
    auto it = bindingsById_.find(id);
    if (it == bindingsById_.end() || it->second.sentGoAway)
        return std::nullopt;
    return it->second.streamId;
}

void RequestManager::markGoAwaySent(uint64_t id)
{
    if (auto it = bindingsById_.find(id); it != bindingsById_.end())
        it->second.sentGoAway = true;
}

void RequestManager::markForReissue(uint64_t id)
{
    if (auto it = bindingsById_.find(id); it != bindingsById_.end())
        it->second.reissueOnClose = true;
}

std::optional<RequestManager::EndedRequest> RequestManager::cancelPending(uint64_t id)
{
    // A timer may fire after acceptance. Never detach an active stream in that case.
    if (!findPending(id))
        return std::nullopt;
    return cancelRequest(id);
}

RequestManager::EndedRequest RequestManager::cancelRequest(uint64_t id)
{
    EndedRequest result{id, 0, std::nullopt, false};
    if (auto it = pendingById_.find(id); it != pendingById_.end())
        result.pending = extractPending(it);
    auto node = bindingsById_.extract(id);
    if (!node.empty()) {
        result.streamId = node.mapped().streamId;
        requestIdByStream_.erase(result.streamId);
    }
    return result;
}

std::optional<RequestManager::EndedRequest> RequestManager::endRequest(StreamId stream)
{
    const auto id = requestId(stream);
    if (!id)
        return std::nullopt;
    const auto& binding = bindingsById_.at(*id);
    const bool reissue = binding.reissueOnClose && !binding.sentGoAway;
    auto result = cancelRequest(*id);
    result.reissue = reissue;
    return result;
}

std::vector<RequestManager::SubscribeContext> RequestManager::clear()
{
    std::vector<SubscribeContext> subscriptions;
    for (auto& [id, context] : pendingById_) {
        if (auto* sub = std::get_if<SubscribeContext>(&context))
            subscriptions.push_back(std::move(*sub));
    }
    pendingById_.clear();
    pendingSubscribes_.clear();
    pendingPublishes_.clear();
    requestIdByStream_.clear();
    bindingsById_.clear();
    peerIdRanges_.clear();
    return subscriptions;
}

uint64_t RequestManager::allocateId()
{
    const auto id = nextId_;
    nextId_ += 2;
    return id;
}

RequestManager::RequestContext RequestManager::extractPending(PendingMap::iterator it)
{
    auto context = std::move(it->second);
    pendingById_.erase(it);
    if (auto* sub = std::get_if<SubscribeContext>(&context))
        pendingSubscribes_.erase(sub->subscribe.fullTrackName);
    else if (auto* pub = std::get_if<PublishContext>(&context))
        pendingPublishes_.erase({pub->publish.fullTrackName, pub->subscribeTracksId});
    return context;
}
