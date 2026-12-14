// SPDX-License-Identifier: MIT
#include "MoqSession.h"
#include <algorithm>
#include <string_view>

namespace {
using Type = moq::Type;
using P = moq::ParameterType;
using Error = moq::RequestErrorCode;

bool hasRangeFilter(const moq::Parameters& parameters)
{
    return std::any_of(parameters.begin(), parameters.end(), [](const auto& p) { return moq::isRangeFilter(p.type); });
}

bool unsupportedProperties(const moq::Properties& properties)
{
    return std::any_of(properties.begin(), properties.end(), [](const auto& p) { return p.type >= 0x4000 && p.type <= 0x7fff; });
}

}  // namespace

bool MoqSession::acceptPeerRequest(uint64_t id)
{
    if (!requestStreams_.rememberPeerId(id)) {
        closeConnection("invalid_request_id");
        return false;
    }
    if (requestStreams_.peerRangeCount() > static_cast<size_t>(config_.maxSessionResources_)) {
        closeConnection("resource_limit");
        return false;
    }
    return true;
}

bool MoqSession::bindRequest(uint64_t id, StreamId stream, bool withProperties)
{
    if (requestStreams_.bind(id, stream, withProperties))
        return true;
    closeConnection("duplicate_request_stream");
    return false;
}

bool MoqSession::openNativeRequest(uint64_t id, const moq::Message& message)
{
    const auto stream = hasConnection() && !goingAway_ && !peerGoingAway_ ? qService_->openStream(connId_, MCBidiStream) : 0;
    if (!stream || !sendNative(stream, message, false) || !bindRequest(id, stream)) {
        requests_.take(id);
        return false;
    }
    return true;
}

void MoqSession::abortNativeRequest(uint64_t id)
{
    if (auto request = requestStreams_.take(id); request && hasConnection())
        qService_->closeStream(connId_, request->streamId);
}

bool MoqSession::replyNative(uint64_t id, const moq::Message& message, bool fin)
{
    auto* request = requestStreams_.find(id);
    if (!request)
        return false;
    const bool sent = sendNative(request->streamId, message, fin);
    if (fin)
        requestStreams_.take(id);
    return sent;
}

void MoqSession::closeNativeRequest(StreamId stream)
{
    const auto request = requestStreams_.takeForStream(stream);
    if (!request)
        return;
    const auto id = request->requestId;
    const bool reissue = request->reissueOnClose && !request->sentGoAway;
    if (reissue && sObs_ && hasConnection() && !goingAway_ && !peerGoingAway_) {
        handleRequestGoAway(id, {});
        return;
    }
    if (requests_.find(id)) {
        onRequestError({id, RequestErrorCode::CANCELLED, "upstream request closed"});
        return;
    }
    if (auto pub = pubNamespaceMap_.find(id); pub != pubNamespaceMap_.end()) {
        if (sObs_)
            sObs_->onPublishNamespaceDone(this, pub->second.fullTrackName.trackNamespace, id);
        pubNamespaceMap_.erase(pub);
    }
    else if (auto sub = subNamespaceMap_.find(id); sub != subNamespaceMap_.end()) {
        auto prefix = sub->second.fullTrackName.trackNamespace;
        subNamespaceMap_.erase(sub);
        if (sObs_)
            sObs_->onUnSubscribeNamespace(this, prefix, id);
    }
    else if (subNodeMap_.count(id))
        onUnSubscribe(UnSubscribe{id});
    else if (auto fetch = fetches_.find(id); fetch != fetches_.end()) {
        if (fetch->second.direction == FetchDirection::Receive) {
            const auto name = fetch->second.fullTrackName;
            if (sObs_)
                sObs_->onFetchError(this, name, {id, RequestErrorCode::CANCELLED, "upstream FETCH closed"});
        }
        else
            onFetchCancel({id});
    }
    else if (pubNodeMap_.count(id)) {
        PublishDone done{};
        done.requestId = id;
        done.statusCode = PublishDoneStatusCode::INTERNAL_ERROR;
        done.reasonPhrase = "publisher stream closed";
        onPublishDone(std::move(done));
    }
}

void MoqSession::handleRequestGoAway(uint64_t id, const moq::GoAway& goAway)
{
    if (!sObs_ || goingAway_ || peerGoingAway_)
        return;
    if (auto pending = requests_.find(id)) {
        if (auto* sub = std::get_if<SubscribeContext>(&pending->context)) {
            requests_.take(id);
            if (!sendSubscribe(sub->subscribe, sub->replaces)) {
                if (sub->replaces)
                    onPublishDone({*sub->replaces, PublishDoneStatusCode::GOING_AWAY});
                else
                    sObs_->onSubscribeError(this, sub->subscribe.fullTrackName, RequestErrorCode::CANCELLED);
            }
            return;
        }
        if (auto* offer = std::get_if<PublishContext>(&pending->context)) {
            requests_.take(id);
            offer->publish.trackAlias = offer->sourceAlias;
            sendPublish(std::move(offer->publish));
            return;
        }
    }
    // Only the initiator can reissue a request. Peer-owned requests remain live until closed.
    if (auto pub = pubNodeMap_.find(id); pub != pubNodeMap_.end()) {
        const auto name = pub->second.fullTrackName;
        sObs_->onRequestGoAway(this, name, id, goAway.timeout);
    }
    else if (auto sub = subNodeMap_.find(id); sub != subNodeMap_.end() && !sub->second.passive) {
        const auto name = sub->second.fullTrackName;
        sObs_->onRequestGoAway(this, name, id, goAway.timeout);
    }
    else if (auto fetch = fetches_.find(id); fetch != fetches_.end() && fetch->second.direction == FetchDirection::Receive) {
        const auto name = fetch->second.fullTrackName;
        sObs_->onRequestGoAway(this, name, id, goAway.timeout);
    }
}

bool MoqSession::sendRequestGoAway(uint64_t id, const GoAway& goAway)
{
    auto request = requestStreams_.find(id);
    if (!hasConnection() || !request || request->sentGoAway || goAway.newSessionUri.size() > 8192)
        return false;
    const auto stream = request->streamId;
    if (!sendNative(stream, {moq::Type::GOAWAY, moq::GoAway{goAway.newSessionUri, goAway.timeoutMs}}, false))
        return false;
    request->sentGoAway = true;
    if (goAway.timeoutMs) {
        auto expire = [id, stream](MoqSession& session) {
            auto* current = session.requestStreams_.forStream(stream);
            if (!session.hasConnection() || !current || current->requestId != id)
                return;
            session.qService_->closeStream(session.connId_, stream, static_cast<uint64_t>(ResetStreamErrorCode::GOING_AWAY));
            session.closeNativeRequest(stream);
        };
        if (!scheduleOnReactor(std::chrono::milliseconds(std::min<uint64_t>(goAway.timeoutMs, UINT32_MAX)), expire))
            expire(*this);
    }
    return true;
}

bool MoqSession::checkTokens(const moq::Parameters& parameters, const RejectRequest& reject)
{
    std::vector<std::string_view> tokens;
    for (const auto& p : parameters)
        if (p.type == moq::ParameterType::AUTHORIZATION_TOKEN)
            tokens.emplace_back(std::get<std::string>(p.value));
    if (tokens.empty())
        return true;
    // Alias state is session-local, even for a request that routing subsequently rejects.
    const auto error = authTokens_.process(tokens, false);
    if (error == ErrorCode::NO_ERROR)
        return true;
    if (error == ErrorCode::MALFORMED_AUTH_TOKEN)
        reject(moq::RequestErrorCode::MALFORMED_AUTH_TOKEN);
    else
        closeConnection("invalid_auth_token", static_cast<uint16_t>(error));
    return false;
}

void MoqSession::handleNativeResponse(uint64_t id, const moq::Message& message)
{
    auto pending = requests_.find(id);
    if (!pending) {
        closeConnection("unexpected_response");
        return;
    }
    if ((message.type == Type::SUBSCRIBE_OK && unsupportedProperties(std::get<moq::SubscribeOk>(message.body).properties)) ||
        (message.type == Type::FETCH_OK && unsupportedProperties(std::get<moq::FetchOk>(message.body).properties))) {
        abortNativeRequest(id);
        onRequestError({id, RequestErrorCode::UNSUPPORTED_EXTENSION, "unsupported mandatory track property"});
        return;
    }
    if (message.type == Type::REQUEST_ERROR) {
        const auto& error = std::get<moq::RequestError>(message.body);
        auto code = RequestErrorCode::INTERNAL_ERROR;
        switch (error.code) {
            case moq::RequestErrorCode::UNSUPPORTED_EXTENSION:
                code = RequestErrorCode::UNSUPPORTED_EXTENSION;
                break;
            case moq::RequestErrorCode::DOES_NOT_EXIST:
                code = RequestErrorCode::TRACK_NOT_EXIST;
                break;
            case moq::RequestErrorCode::INVALID_RANGE:
                code = RequestErrorCode::INVALID_RANGE;
                break;
            case moq::RequestErrorCode::TIMEOUT:
                code = RequestErrorCode::TIMEOUT;
                break;
            case moq::RequestErrorCode::NOT_SUPPORTED:
                code = RequestErrorCode::NOT_SUPPORTED;
                break;
            default:
                break;
        }
        if (auto request = requestStreams_.take(id))
            qService_->sendStream(connId_, request->streamId, nullptr, 0, true);
        onRequestError({id, code, error.reason});
        return;
    }
    if (message.type == Type::SUBSCRIBE_OK && std::holds_alternative<SubscribeContext>(pending->context)) {
        const auto& wire = std::get<moq::SubscribeOk>(message.body);
        if (trackMap_.count(wire.alias.value)) {
            closeConnection("duplicate_track_alias");
            return;
        }
        SubscribeOk ok{};
        ok.requestId = id;
        ok.trackAlias = wire.alias;
        ok.properties = wire.properties;
        for (const auto& param : wire.parameters) {
            if (param.type == moq::ParameterType::LARGEST_OBJECT)
                ok.largest = std::get<AbsoluteLocation>(param.value);
        }
        onSubscribeOk(ok);
        if (!pubNodeMap_.count(id))
            abortNativeRequest(id);
        return;
    }
    if (message.type == Type::REQUEST_OK && std::holds_alternative<PublishContext>(pending->context)) {
        PublishOk ok{};
        ok.requestId = id;
        ok.forward = std::get<PublishContext>(pending->context).publish.forward;
        ok.subscriberPriority = 128;
        ok.groupOrder = GroupOrder::OldestFirst;
        ok.locType = LocationType::LargestObject;
        onPublishOk(ok);
        return;
    }
    if (message.type == Type::FETCH_OK && std::holds_alternative<FetchRequestContext>(pending->context)) {
        const auto& wire = std::get<moq::FetchOk>(message.body);
        FetchOk ok;
        ok.requestId = id;
        ok.endOfTrack = wire.endOfTrack;
        ok.endLocation = wire.end;
        ok.properties = wire.properties;
        const auto& range = std::get<FetchRequestContext>(pending->context).fetch.range;
        if (wire.end < range.startLocation) {
            closeConnection("invalid_fetch_end");
            return;
        }
        // FETCH_OK and the last data byte can arrive in either order.
        // Keep the request stream cancellable until Track releases the fetch.
        onFetchOk(ok);
        return;
    }
    closeConnection("mismatched_response");
}

bool MoqSession::overlapsNamespace(const TrackNamespace& prefix, bool discovery, uint64_t id) const
{
    for (const auto& [key, sub] : subNamespaceMap_) {
        const auto& existing = sub.fullTrackName.trackNamespace;
        if (key != id && sub.discoveryOnly == discovery && (prefix.startsWith(existing) || existing.startsWith(prefix)))
            return true;
    }
    return false;
}

void MoqSession::handleNativeFollowup(StreamId stream, const moq::Message& message)
{
    if (message.type == Type::REQUEST_UPDATE && !acceptPeerRequest(std::get<moq::Update>(message.body).requestId))
        return;
    const auto* request = requestStreams_.forStream(stream);
    if (!request || request->reissueOnClose)
        return;
    const auto id = request->requestId;
    const bool ack = message.type == Type::REQUEST_OK || message.type == Type::REQUEST_ERROR;
    // The response to the initial request precedes any acknowledgement of its updates.
    if (message.type == Type::SUBSCRIBE_OK || message.type == Type::FETCH_OK || (ack && (!request->pendingUpdate || requests_.find(id))))
        return handleNativeResponse(id, message);
    if (message.type == Type::PUBLISH_DONE) {
        const auto& wire = std::get<moq::PublishDone>(message.body);
        PublishDone done{};
        done.requestId = id;
        done.statusCode = static_cast<PublishDoneStatusCode>(wire.status);
        done.streamCount = wire.streamCount;
        done.reasonPhrase = wire.reason;
        requestStreams_.take(id);
        onPublishDone(std::move(done));
        if (qService_->sendStream(connId_, stream, nullptr, 0, true) < 0)
            qService_->closeStream(connId_, stream);
        return;
    }
    if (message.type == Type::REQUEST_ERROR) {
        qService_->closeStream(connId_, stream);
        closeNativeRequest(stream);
        return;
    }
    if (message.type == Type::PUBLISH_STATE_NOTIFY)
        return handlePublisherState(id, std::get<moq::Parameters>(message.body), false);
    if (message.type == Type::REQUEST_OK)
        return handlePublisherState(id, std::get<moq::RequestOk>(message.body).parameters, true);
    handleRequestUpdate(id, stream, std::get<moq::Update>(message.body));
}

void MoqSession::handlePublisherState(uint64_t id, const moq::Parameters& parameters, bool updateAccepted)
{
    if (auto pub = pubNodeMap_.find(id); pub != pubNodeMap_.end() && sObs_) {
        const auto name = pub->second.fullTrackName;
        for (const auto& p : parameters)
            if (p.type == P::LARGEST_OBJECT)
                sObs_->onPublisherLocation(this, name, id, std::get<AbsoluteLocation>(p.value));
    }
    if (!updateAccepted)
        return;
    auto* request = requestStreams_.find(id);
    if (!request || !request->pendingUpdate)
        return;
    auto next = std::move(request->pendingUpdate);
    // A notification or object may already have satisfied the queued request.
    if (auto pub = pubNodeMap_.find(id); next->newGroup.value_or(0) && pub != pubNodeMap_.end() && sObs_) {
        const auto status = sObs_->trackStatus(pub->second.fullTrackName);
        if (status && std::any_of(status->parameters.begin(), status->parameters.end(), [&](const auto& p) {
                return p.type == P::LARGEST_OBJECT && std::get<AbsoluteLocation>(p.value).group >= *next->newGroup;
            }))
            next->newGroup.reset();
    }
    if (next->forward || next->newGroup || next->subscriberPriority)
        sendRequestUpdate(std::move(*next));
}

bool MoqSession::sendRequestUpdate(SubscribeUpdate subscribeUpdate)
{
    const auto id = subscribeUpdate.subscriptionRequestId;
    if (!subscribeUpdate.forward && !subscribeUpdate.newGroup && !subscribeUpdate.subscriberPriority)
        return false;
    auto* request = requestStreams_.find(id);
    if (!request)
        return false;
    if (request->pendingUpdate) {
        auto& next = *request->pendingUpdate;
        next.subscriptionRequestId = id;
        if (subscribeUpdate.forward)
            next.forward = subscribeUpdate.forward;
        if (subscribeUpdate.subscriberPriority)
            next.subscriberPriority = subscribeUpdate.subscriberPriority;
        if (subscribeUpdate.newGroup > next.newGroup)
            next.newGroup = subscribeUpdate.newGroup;
        return true;
    }
    moq::Update update{requestId_, {}};
    if (subscribeUpdate.forward)
        update.parameters.push_back({moq::ParameterType::FORWARD, static_cast<uint64_t>(*subscribeUpdate.forward)});
    if (subscribeUpdate.subscriberPriority)
        update.parameters.push_back({moq::ParameterType::SUBSCRIBER_PRIORITY, uint64_t{*subscribeUpdate.subscriberPriority}});
    if (subscribeUpdate.newGroup)
        update.parameters.push_back({moq::ParameterType::NEW_GROUP_REQUEST, *subscribeUpdate.newGroup});
    if (!sendNative(request->streamId, {Type::REQUEST_UPDATE, std::move(update)}, false))
        return false;
    requestId_ += 2;
    request->pendingUpdate = std::make_unique<SubscribeUpdate>();
    return true;
}

struct MoqSession::TrackOptions
{
    bool withProperties = true;
    moq::Filters filters;
    std::optional<bool> forward;
    std::optional<uint8_t> priority;
    GroupOrder order = GroupOrder::Default;
    std::optional<AbsoluteLocation> largest;
    uint64_t rendezvousTimeoutMs = 0;
    std::optional<uint64_t> newGroup;
    std::optional<moq::Fill> fill;
    moq::DeliveryTimeouts timeouts;
    std::optional<uint64_t> fillTimeout;
    std::optional<moq::LocationFilter> filter;
};

bool MoqSession::readTrackOptions(Type type, const moq::Parameters& parameters, TrackOptions& options, const RejectRequest& reject)
{
    const bool update = type == Type::REQUEST_UPDATE;
    auto fail = [&](Error code) {
        reject(code);
        return false;
    };
    for (const auto& p : parameters) {
        if (p.type == P::AUTHORIZATION_TOKEN || (!update && p.type == P::INCLUDE_PROPERTIES) ||
            (moq::isRangeFilter(p.type) && (!update || p.type != P::TRACK_PROPERTY_FILTER)))
            continue;
        if (update && (p.type == P::FILL_TIMEOUT || p.type == P::GROUP_ORDER || p.type == P::LARGEST_OBJECT || p.type == P::RENDEZVOUS_TIMEOUT))
            return fail(hasRangeFilter(parameters) ? Error::INVALID_FILTER : Error::NOT_SUPPORTED);
        switch (p.type) {
            case P::OBJECT_DELIVERY_TIMEOUT:
                options.timeouts.object = std::get<uint64_t>(p.value);
                break;
            case P::SUBGROUP_DELIVERY_TIMEOUT:
                options.timeouts.subgroup = std::get<uint64_t>(p.value);
                break;
            case P::FILL_TIMEOUT:
                options.fillTimeout = std::get<uint64_t>(p.value);
                break;
            case P::FILL_PARAMETERS: {
                const auto result = moq::decodeFill(std::get<std::string>(p.value), options.filters, options.fill.emplace());
                if (result == moq::FillResult::Malformed) {
                    closeConnection("invalid_fill_parameters", static_cast<uint16_t>(ErrorCode::PROTOCOL_VIOLATION));
                    return false;
                }
                if (result == moq::FillResult::InvalidFilter)
                    return fail(Error::INVALID_FILTER);
                break;
            }
            case P::FORWARD:
                options.forward = std::get<uint64_t>(p.value) != 0;
                break;
            case P::SUBSCRIBER_PRIORITY:
                options.priority = std::get<uint64_t>(p.value);
                break;
            case P::GROUP_ORDER:
                options.order = static_cast<GroupOrder>(std::get<uint64_t>(p.value));
                break;
            case P::LARGEST_OBJECT:
                options.largest = std::get<AbsoluteLocation>(p.value);
                break;
            case P::RENDEZVOUS_TIMEOUT:
                options.rendezvousTimeoutMs = std::get<uint64_t>(p.value);
                break;
            case P::NEW_GROUP_REQUEST:
                options.newGroup = std::get<uint64_t>(p.value);
                break;
            case P::LOCATION_FILTER:
                if (options.filter)
                    return fail(Error::INVALID_FILTER);
                options.filter = std::get<moq::LocationFilter>(p.value);
                if (options.filter->kind == moq::LocationFilter::Kind::AbsoluteRange && options.filter->end < options.filter->start)
                    return fail(Error::INVALID_FILTER);
                if (type == Type::PUBLISH && options.filter->kind != moq::LocationFilter::Kind::None)
                    return fail(Error::NOT_SUPPORTED);
                break;
            default:
                return fail(update && hasRangeFilter(parameters) ? Error::INVALID_FILTER : Error::NOT_SUPPORTED);
        }
    }
    return true;
}

void MoqSession::handleRequestUpdate(uint64_t id, StreamId stream, const moq::Update& wire)
{
    auto sub = subNodeMap_.find(id);
    auto reject = [&](Error code) {
        replyNative(id, {Type::REQUEST_ERROR, moq::RequestError{code, 0, {}, std::nullopt}});
        if (sub != subNodeMap_.end()) {
            PublishDone done{};
            done.requestId = id;
            done.statusCode = PublishDoneStatusCode::UPDATE_FAILED;
            sendPublishDone(sub->second.fullTrackName, TrackAlias(0), done);
            onUnSubscribe(UnSubscribe{id});
        }
        else {
            qService_->sendStream(connId_, stream, nullptr, 0, true);
            closeNativeRequest(stream);
        }
    };
    if (!checkTokens(wire.parameters, reject))
        return;
    if (!wire.parameters.empty() &&
        std::all_of(wire.parameters.begin(), wire.parameters.end(), [](const auto& p) { return p.type == P::AUTHORIZATION_TOKEN; })) {
        replyNative(id, {Type::REQUEST_OK, moq::RequestOk{}});
        return;
    }
    if (sub != subNodeMap_.end())
        return updateSubscription(id, wire, sub->second, reject);
    if (auto fetch = fetches_.find(id); fetch != fetches_.end() && fetch->second.direction == FetchDirection::Send)
        return updateFetch(id, wire.parameters, fetch->second.fullTrackName, reject);
    if (auto ns = subNamespaceMap_.find(id); ns != subNamespaceMap_.end() && sObs_)
        return updateNamespace(id, wire.parameters, ns->second, reject);
    reject(Error::NOT_SUPPORTED);
}

void MoqSession::updateFetch(uint64_t id, const moq::Parameters& parameters, const FullTrackName& name, const RejectRequest& reject)
{
    std::optional<uint8_t> priority;
    for (const auto& p : parameters) {
        if (p.type == P::SUBSCRIBER_PRIORITY)
            priority = std::get<uint64_t>(p.value);
        else if (p.type != P::AUTHORIZATION_TOKEN) {
            reject(Error::NOT_SUPPORTED);
            return;
        }
    }
    if (priority && (!sObs_ || !sObs_->onFetchPriority(this, name, id, *priority))) {
        reject(Error::INTERNAL_ERROR);
        return;
    }
    replyNative(id, {Type::REQUEST_OK, moq::RequestOk{}});
}

void MoqSession::updateNamespace(uint64_t id, const moq::Parameters& parameters, PubSubInfo& state, const RejectRequest& reject)
{
    const auto oldPrefix = state.fullTrackName.trackNamespace;
    SubscribeNamespace next{id, oldPrefix, {}, state.discoveryOnly, state.forward, state.filters};
    for (const auto& p : parameters) {
        if (p.type == P::TRACK_NAMESPACE_PREFIX)
            next.trackNamespacePrefix = std::get<TrackNamespace>(p.value);
        else if (!state.discoveryOnly && p.type == P::FORWARD)
            next.forward = std::get<uint64_t>(p.value) != 0;
        else if (p.type != P::AUTHORIZATION_TOKEN && (state.discoveryOnly || p.type != P::TRACK_PROPERTY_FILTER)) {
            reject(Error::NOT_SUPPORTED);
            return;
        }
    }
    if (!moq::applyRangeFilters(parameters, next.filters, true)) {
        reject(Error::INVALID_FILTER);
        return;
    }
    const auto& prefix = next.trackNamespacePrefix;
    if (!(prefix == oldPrefix)) {
        if (prefix.size() && prefix[0] == ".session") {
            reject(Error::DOES_NOT_EXIST);
            return;
        }
        if (overlapsNamespace(prefix, state.discoveryOnly, id)) {
            reject(Error::PREFIX_OVERLAP);
            return;
        }
        // Reuse registration to acknowledge the update before replaying the new subtree.
        sObs_->onUnSubscribeNamespace(this, oldPrefix, id);
        subNamespaceMap_.erase(id);
        registerNamespaceSubscription(next);
        return;
    }
    state.forward = next.forward;
    state.filters = std::move(next.filters);
    replyNative(id, {Type::REQUEST_OK, moq::RequestOk{}});
}

void MoqSession::updateSubscription(uint64_t id, const moq::Update& wire, PubSubInfo& state, const RejectRequest& reject)
{
    TrackOptions options;
    options.filters = state.filters;
    if (!moq::applyRangeFilters(wire.parameters, options.filters, true))
        return reject(Error::INVALID_FILTER);
    if (!readTrackOptions(Type::REQUEST_UPDATE, wire.parameters, options, reject))
        return;
    if (options.fill && !admitResource())
        return;
    SubscribeUpdate update;
    update.requestId = wire.requestId;
    update.subscriptionRequestId = id;
    update.changeFilters = hasRangeFilter(wire.parameters);
    update.filters = options.filters;
    update.forward = options.forward;
    update.newGroup = options.newGroup;
    update.subscriberPriority = options.priority;
    update.filter = options.filter;
    update.fill = std::move(options.fill);
    update.timeouts = options.timeouts;
    state.filters = update.filters;
    onSubscribeUpdate(update);
    moq::RequestOk ok;
    if ((update.filter || update.fill) && sObs_) {
        auto current = subNodeMap_.find(id);
        if (current != subNodeMap_.end()) {
            if (auto status = sObs_->trackStatus(current->second.fullTrackName))
                ok.parameters = std::move(status->parameters);
        }
    }
    replyNative(id, {Type::REQUEST_OK, std::move(ok)});
}

void MoqSession::handleNativeRequest(StreamId stream, const moq::Message& message)
{
    const auto* publish = std::get_if<moq::Publish>(&message.body);
    const moq::TrackRequest* track = publish;
    if (!track)
        track = std::get_if<moq::TrackRequest>(&message.body);
    const auto id = track ? track->requestId : std::get<moq::NamespaceRequest>(message.body).requestId;
    if (!acceptPeerRequest(id))
        return;
    auto reject = [&](Error code) { sendNative(stream, {Type::REQUEST_ERROR, moq::RequestError{code, 0, {}, std::nullopt}}, true); };
    const auto& parameters = track ? track->parameters : std::get<moq::NamespaceRequest>(message.body).parameters;
    if (!checkTokens(parameters, reject))
        return;
    TrackOptions options;
    options.withProperties = std::none_of(parameters.begin(), parameters.end(),
                                          [](const auto& p) { return p.type == P::INCLUDE_PROPERTIES && std::get<uint64_t>(p.value) == 0; });
    if (publish && unsupportedProperties(publish->properties)) {
        reject(Error::UNSUPPORTED_EXTENSION);
        return;
    }
    if (!moq::applyRangeFilters(parameters, options.filters)) {
        reject(Error::INVALID_FILTER);
        return;
    }
    if (goingAway_ || peerGoingAway_) {
        reject(Error::GOING_AWAY);
        return;
    }
    if (track)
        return handleTrackRequest(stream, message.type, *track, publish, options, reject);
    handleNamespaceRequest(stream, message.type, std::get<moq::NamespaceRequest>(message.body), options, reject);
}

void MoqSession::handleNamespaceRequest(StreamId stream,
                                        Type type,
                                        const moq::NamespaceRequest& request,
                                        const TrackOptions& options,
                                        const RejectRequest& reject)
{
    const auto id = request.requestId;
    const auto& prefix = request.prefix;
    if (prefix.size() && prefix[0] == ".session") {
        reject(Error::DOES_NOT_EXIST);
        return;
    }
    bool forward = true;
    for (const auto& p : request.parameters) {
        if (p.type == P::AUTHORIZATION_TOKEN || p.type == P::INCLUDE_PROPERTIES || moq::isRangeFilter(p.type))
            continue;
        if (p.type != P::FORWARD) {
            reject(Error::NOT_SUPPORTED);
            return;
        }
        forward = std::get<uint64_t>(p.value) != 0;
    }
    const bool discovery = type == Type::SUBSCRIBE_NAMESPACE;
    if (type != Type::PUBLISH_NAMESPACE && overlapsNamespace(prefix, discovery, id)) {
        reject(Error::PREFIX_OVERLAP);
        return;
    }
    if (!bindRequest(id, stream, options.withProperties))
        return;
    if (type == Type::PUBLISH_NAMESPACE)
        onPublishNamespace({id, prefix, {}});
    else
        onSubscribeNamespace({id, prefix, {}, discovery, forward, options.filters});
}

void MoqSession::handleTrackRequest(StreamId stream,
                                    Type type,
                                    const moq::TrackRequest& wire,
                                    const moq::Publish* publish,
                                    TrackOptions& options,
                                    const RejectRequest& reject)
{
    const auto id = wire.requestId;
    const auto& ns = wire.name.trackNamespace.trackNamespace;
    if (!ns.empty() && ns.front() == ".session") {
        reject(Error::DOES_NOT_EXIST);
        return;
    }
    if (type == Type::TRACK_STATUS) {
        auto status = sObs_ ? sObs_->trackStatus(wire.name) : std::nullopt;
        if (status && !options.withProperties)
            status->properties.clear();
        if (status)
            sendNative(stream, {Type::REQUEST_OK, *status}, true);
        else
            reject(Error::DOES_NOT_EXIST);
        return;
    }
    if (publish && trackMap_.count(publish->alias.value)) {
        auto existing = pubNodeMap_.find(trackMap_.at(publish->alias.value).requestId);
        if (existing != pubNodeMap_.end() && existing->second.fullTrackName == wire.name)
            reject(Error::NOT_SUPPORTED);
        else
            closeConnection("duplicate_track_alias");
        return;
    }
    if (type == Type::SUBSCRIBE &&
        std::any_of(subNodeMap_.begin(), subNodeMap_.end(), [&](const auto& sub) { return sub.second.fullTrackName == wire.name; })) {
        reject(Error::NOT_SUPPORTED);
        return;
    }
    if (!readTrackOptions(type, wire.parameters, options, reject) || !bindRequest(id, stream, options.withProperties))
        return;

    if (type == Type::FETCH) {
        Fetch fetch;
        fetch.requestId = id;
        fetch.subscriberPriority = options.priority.value_or(128);
        fetch.groupOrder = options.order;
        const auto& filter = options.filter;
        fetch.range = {wire.name, {0, 0}, {UINT64_MAX, UINT64_MAX}, filter, options.filters, std::nullopt, options.fillTimeout};
        using Kind = moq::LocationFilter::Kind;
        if (filter && (filter->kind == Kind::AbsoluteRange || filter->kind == Kind::AbsoluteStart || filter->kind == Kind::GroupEnd)) {
            fetch.range.startLocation = filter->start;
            if (filter->kind == Kind::AbsoluteRange)
                fetch.range.endLocation = filter->end;
            if (filter->kind == Kind::GroupEnd)
                fetch.range.endLocation.group = filter->end.group;
        }
        onFetch(fetch);
    }
    else if (publish) {
        Publish pub;
        pub.requestId = id;
        pub.fullTrackName = wire.name;
        pub.trackAlias = publish->alias;
        pub.groupOrder = options.order;
        pub.forward = options.forward.value_or(true);
        pub.largest = options.largest;
        pub.timeouts = options.timeouts;
        pub.properties = publish->properties;
        onPublish(pub);
    }
    else {
        Subscribe sub{};
        sub.requestId = id;
        sub.fullTrackName = wire.name;
        sub.groupOrder = options.order;
        sub.priority = options.priority.value_or(128);
        sub.forward = options.forward.value_or(true);
        sub.locType = LocationType::LargestObject;
        sub.filters = options.filters;
        sub.timeouts = options.timeouts;
        sub.fill = std::move(options.fill);
        sub.rendezvousTimeoutMs = options.rendezvousTimeoutMs;
        sub.newGroup = options.newGroup;
        if (options.filter)
            sub.filter = *options.filter;
        onSubscribe(sub);
    }
}
