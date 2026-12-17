// SPDX-License-Identifier: MIT
#include "relay/Session.h"
#include "protocol/MediaCallback.h"
#include "protocol/MoqStream.h"
#include "relay/Relay.h"
#include "relay/RelayTypes.h"
#include "relay/Track.h"
#include "spdlog/spdlog.h"
#include "util/Logger.h"
#include "util/Util.h"
#include <CJsonObject.hpp>
#include <algorithm>
#include <arpa/inet.h>
#include <cctype>
#include <chrono>
#include <limits>
#include <string_view>
#include <type_traits>
#include <vector>

namespace {

constexpr auto kPublishResponseTimeout = std::chrono::seconds(60);
constexpr auto kSubscribeResponseTimeout = std::chrono::seconds(10);

bool validUriPart(std::string_view part, bool path)
{
    const std::string_view allowed = path ? "-._~!$&'()*+,;=:@/?" : "-._~!$&'()*+,;=";
    for (size_t i = 0; i < part.size(); ++i) {
        const unsigned char ch = part[i];
        if (std::isalnum(ch) || allowed.find(ch) != std::string_view::npos)
            continue;
        if (ch != '%' || i + 2 >= part.size() || !std::isxdigit(static_cast<unsigned char>(part[i + 1])) ||
            !std::isxdigit(static_cast<unsigned char>(part[i + 2])))
            return false;
        i += 2;
    }
    return true;
}

bool validAuthority(std::string_view authority)
{
    if (authority.empty())
        return false;
    if (authority.front() == '[') {
        const auto end = authority.find(']');
        in6_addr address{};
        if (end == std::string_view::npos || authority.find(char(0)) != std::string_view::npos ||
            inet_pton(AF_INET6, std::string(authority.substr(1, end - 1)).c_str(), &address) != 1)
            return false;
        authority.remove_prefix(end + 1);
    }
    else {
        auto host = authority.substr(0, authority.find(':'));
        if (host.empty() || !validUriPart(host, false))
            return false;
        authority.remove_prefix(host.size());
    }
    return authority.empty() || (authority.front() == ':' && authority.find_first_not_of("0123456789", 1) == std::string_view::npos);
}

}  // namespace

namespace {
using Type = moq::Type;
using P = moq::ParameterType;
using Error = moq::RequestErrorCode;

bool hasRangeFilter(const moq::Parameters& parameters)
{
    return std::any_of(parameters.begin(), parameters.end(), [](const auto& p) { return moq::isRangeFilter(p.type); });
}

bool includeProperties(const moq::Parameters& parameters)
{
    return std::none_of(parameters.begin(), parameters.end(),
                        [](const auto& p) { return p.type == P::INCLUDE_PROPERTIES && std::get<uint64_t>(p.value) == 0; });
}

bool validLocationFilters(const std::vector<moq::LocationFilter>& filters)
{
    return filters.empty() || (filters.size() == 1 && filters.front().validRange());
}

bool isSessionTrack(const FullTrackName& name)
{
    const auto& ns = name.trackNamespace.segments;
    return !ns.empty() && ns.front() == ".session";
}

bool unsupportedProperties(const moq::Properties& properties)
{
    return std::any_of(properties.begin(), properties.end(), [](const auto& p) { return p.type >= 0x4000 && p.type <= 0x7fff; });
}

}  // namespace

Session::Session(uint64_t sessionId,
                 size_t maxSessionResources,
                 SessionRole localRole,
                 RequestScheduler requestScheduler,
                 RequestExecutor requestExecutor)
    : localRole_(localRole), maxSessionResources_(maxSessionResources), requests_(localRole == SessionRole::Server ? 1 : 0),
      requestScheduler_(std::move(requestScheduler)), requestExecutor_(std::move(requestExecutor)), bizSession_(*this)
{
    sessionId_ = sessionId;

    updateLogPrefix();
    sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
}

Session::~Session()
{
    MOQ_LOG_INFO("{}[~Session] deconstructor begin", logPrefix_);
    signalObserver_ = nullptr;
    mediaStreams_.clear();

    // Connections are closed by the xquic onConnectionDestroy callback or an explicit session closeConnection call.
    connectionAlive_ = false;
    MOQ_LOG_INFO("{}[~Session] deconstructor end", logPrefix_);
}

void Session::updateLogPrefix()
{
    auto roleStr = [](SessionRole role) -> std::string {
        switch (role) {
            case SessionRole::Server:
                return "S";
            case SessionRole::SdkClient:
                return "C";
            default:
                return "?";
        }
    };
    logPrefix_ = "[S" + std::to_string(sessionId_) + "_" + roleStr(localRole_) + ":" + roleStr(remoteRole_) + "]";
}

void Session::setSignalObserver(SessionSignalObserver* obs)
{
    signalObserver_ = obs;
}

void Session::attachConnection(Transport* service, uint64_t connId, ConnectionType type)
{
    transport_ = service;
    connId_ = connId;
    connectionType_ = type;
    connectionAlive_ = true;
    status_ = SessionStatusConnected;
}

void Session::detachConnection()
{
    connectionAlive_ = false;
    status_ = SessionStatusClosed;
    sendControlStreamId_ = recvControlStreamId_ = 0;
    peerGoingAway_ = false;
    bizSession_.onSessionDetached();
    bidiChannelVersion_ = 0;
}

void Session::closeConnection(const std::string& reason, uint16_t closeCode)
{
    closeReasonCode_ = reason;
    status_ = SessionStatusClosed;
    bizSession_.onSessionClosing();
    MOQ_LOG_INFO("{}[closeConnection] reason={}", logPrefix_, reason);
    if (connectionAlive_) {
        transport_->closeConnection(connId_, closeCode);
        connectionAlive_ = false;
        MOQ_LOG_INFO("{}[closeConnection] close", logPrefix_);
    }
}

void Session::onMoqMessage(StreamId stream, const moq::Message& message)
{
    if (!connectionAlive_)
        return;
    using Type = moq::Type;
    switch (message.type) {
        case Type::SETUP:
            return handleSetup(stream, std::get<moq::Setup>(message.body));
        case Type::GOAWAY:
            return handleGoAway(stream, std::get<moq::GoAway>(message.body));
        case Type::SUBSCRIBE_OK:
        case Type::FETCH_OK:
        case Type::REQUEST_UPDATE:
        case Type::PUBLISH_DONE:
        case Type::REQUEST_OK:
        case Type::REQUEST_ERROR:
        case Type::PUBLISH_STATE_NOTIFY:
            return handleFollowup(stream, message);
        default:
            return handleRequest(stream, message);
    }
}

void Session::handleRequest(StreamId stream, const moq::Message& message)
{
    auto reject = [&](Error code) { sendMessage(stream, {Type::REQUEST_ERROR, moq::RequestError{code, 0, {}, std::nullopt}}, true); };
    const auto* publish = std::get_if<moq::Publish>(&message.body);
    moq::Filters filters;
    auto accept = [&](const auto& request) {
        if (!acceptPeerRequest(request.requestId) || !checkTokens(request.parameters, reject))
            return false;
        if (publish && unsupportedProperties(publish->properties)) {
            reject(Error::UNSUPPORTED_EXTENSION);
            return false;
        }
        if (!moq::applyRangeFilters(request.parameters, filters)) {
            reject(Error::INVALID_FILTER);
            return false;
        }
        if (goingAway_ || peerGoingAway_) {
            reject(Error::GOING_AWAY);
            return false;
        }
        return true;
    };
    if (const auto* sub = std::get_if<moq::Subscribe>(&message.body)) {
        if (accept(*sub))
            onSubscribe(stream, *sub, std::move(filters), reject);
        return;
    }
    if (publish) {
        if (accept(*publish))
            handlePublish(stream, *publish, reject);
        return;
    }
    if (const auto* fetch = std::get_if<moq::Fetch>(&message.body)) {
        if (!accept(*fetch))
            return;
        if (isSessionTrack(fetch->fullTrackName))
            return reject(Error::DOES_NOT_EXIST);
        if (!validLocationFilters(fetch->locationFilters))
            return reject(Error::INVALID_FILTER);
        if (bindRequest(fetch->requestId, stream, fetch->includeProperties))
            onFetch(*fetch, std::move(filters));
        return;
    }
    if (const auto* status = std::get_if<moq::TrackRequest>(&message.body)) {
        if (accept(*status))
            handleTrackStatus(stream, *status, reject);
        return;
    }
    if (const auto* ns = std::get_if<moq::NamespaceRequest>(&message.body)) {
        if (accept(*ns))
            handleNamespaceRequest(stream, message.type, *ns, std::move(filters), reject);
        return;
    }
    closeConnection("protocol_violation");
}

void Session::onSubscribe(StreamId stream, const moq::Subscribe& subscribe, moq::Filters filters, const RejectRequest& reject)
{
    const auto id = subscribe.requestId;
    const auto& name = subscribe.fullTrackName;
    if (isSessionTrack(name))
        return reject(Error::DOES_NOT_EXIST);
    if (std::any_of(subTracks_.begin(), subTracks_.end(), [&](const auto& sub) { return sub.second.fullTrackName == name; }))
        return reject(Error::NOT_SUPPORTED);
    if (!validLocationFilters(subscribe.locationFilters))
        return reject(Error::INVALID_FILTER);

    SubscribeExtInfo info;
    info.filters = std::move(filters);
    if (subscribe.fillParameters && !readFill(*subscribe.fillParameters, info.filters, info.fill.emplace(), reject))
        return;
    if (!bindRequest(id, stream, subscribe.includeProperties) || !admitResource(id))
        return;
    MOQ_LOG_INFO("{}[onSubscribe] requestId:{} ftn:{}", logPrefix_, id, name.describe());
    if (!isSetupOk() || !signalObserver_)
        return;

    info.seqTimestamp = relay::currentTimeMillis();
    TrackSubscription state{name, true, info.filters};
    state.waitingForPublisher = subscribe.rendezvousTimeoutMs > 0;
    subTracks_.insert_or_assign(id, std::move(state));
    const auto result = signalObserver_->onSubscribe(this, subscribe, info);
    if (result != RequestErrorCode::NO_ERROR)
        return rejectSubscribe(id, result);
    auto sub = subTracks_.find(id);
    if (sub != subTracks_.end() && sub->second.waitingForPublisher) {
        const auto limit = std::chrono::duration_cast<std::chrono::milliseconds>(kSubscribeResponseTimeout);
        const auto delay = std::chrono::milliseconds(std::min<uint64_t>(subscribe.rendezvousTimeoutMs, limit.count()));
        if (!scheduleRequestTimeout(id, delay))
            onRequestTimeout(id);
    }
}

void Session::handlePublish(StreamId stream, const moq::Publish& publish, const RejectRequest& reject)
{
    if (isSessionTrack(publish.fullTrackName))
        return reject(Error::DOES_NOT_EXIST);
    auto alias = pubByAlias_.find(publish.trackAlias.value);
    if (alias != pubByAlias_.end()) {
        auto existing = pubTracks_.find(alias->second.requestId);
        if (existing != pubTracks_.end() && existing->second.fullTrackName == publish.fullTrackName)
            return reject(Error::NOT_SUPPORTED);
        return closeConnection("duplicate_track_alias");
    }
    if (publish.expires)
        return reject(Error::NOT_SUPPORTED);
    if (publish.filter && !publish.filter->validRange())
        return reject(Error::INVALID_FILTER);
    if (publish.filter && publish.filter->kind != moq::LocationFilter::Kind::None)
        return reject(Error::NOT_SUPPORTED);
    if (bindRequest(publish.requestId, stream))
        onPublish(publish);
}

void Session::handleTrackStatus(StreamId stream, const moq::TrackRequest& request, const RejectRequest& reject)
{
    if (isSessionTrack(request.name))
        return reject(Error::DOES_NOT_EXIST);
    auto status = signalObserver_ ? signalObserver_->trackStatus(request.name) : std::nullopt;
    if (!status)
        return reject(Error::DOES_NOT_EXIST);
    if (!includeProperties(request.parameters))
        status->properties.clear();
    sendMessage(stream, {Type::REQUEST_OK, std::move(*status)}, true);
}

void Session::handleNamespaceRequest(StreamId stream,
                                     Type type,
                                     const moq::NamespaceRequest& request,
                                     moq::Filters filters,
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
    if (!bindRequest(id, stream, includeProperties(request.parameters)))
        return;
    if (type == Type::PUBLISH_NAMESPACE)
        onPublishNamespace({id, prefix, {}});
    else
        onSubscribeNamespace({id, prefix, {}, discovery, forward, std::move(filters)});
}

void Session::handleFollowup(StreamId stream, const moq::Message& message)
{
    if (message.type == Type::REQUEST_UPDATE && !acceptPeerRequest(std::get<moq::Update>(message.body).requestId))
        return;
    const auto followup = requests_.matchFollowup(stream, message.type);
    if (!followup)
        return;
    const auto id = followup->requestId;
    switch (followup->kind) {
        case RequestManager::Followup::UnexpectedResponse:
            return closeConnection("unexpected_response");
        case RequestManager::Followup::MismatchedResponse:
            return closeConnection("mismatched_response");
        case RequestManager::Followup::InitialResponse:
            return handleResponse(id, message, *followup->pending);
        case RequestManager::Followup::UpdateResponse:
            if (message.type == Type::REQUEST_ERROR) {
                transport_->closeStream(connId_, stream);
                return endRequest(stream);
            }
            return handlePublisherState(id, std::get<moq::RequestOk>(message.body).largest, true);
        case RequestManager::Followup::Signal:
            break;
    }
    if (message.type == Type::PUBLISH_DONE) {
        const auto& wire = std::get<moq::PublishDone>(message.body);
        PublishDone done{};
        done.requestId = id;
        done.statusCode = static_cast<PublishDoneStatusCode>(wire.status);
        done.streamCount = wire.streamCount;
        done.reasonPhrase = wire.reason;
        requests_.endRequest(stream);
        onPublishDone(std::move(done));
        if (transport_->sendStream(connId_, stream, nullptr, 0, true) < 0)
            transport_->closeStream(connId_, stream);
        return;
    }
    if (message.type == Type::PUBLISH_STATE_NOTIFY) {
        for (const auto& p : std::get<moq::Parameters>(message.body))
            if (p.type == P::LARGEST_OBJECT)
                return handlePublisherState(id, std::get<AbsoluteLocation>(p.value), false);
        return;
    }
    handleRequestUpdate(id, stream, std::get<moq::Update>(message.body));
}

void Session::handleResponse(uint64_t id, const moq::Message& message, const RequestManager::RequestContext& pending)
{
    if ((message.type == Type::SUBSCRIBE_OK && unsupportedProperties(std::get<moq::SubscribeOk>(message.body).properties)) ||
        (message.type == Type::FETCH_OK && unsupportedProperties(std::get<moq::FetchOk>(message.body).properties))) {
        auto failed = requests_.cancelRequest(id);
        if (failed.streamId && hasConnection())
            transport_->closeStream(connId_, failed.streamId);
        if (failed.pending)
            handleRequestError({id, RequestErrorCode::UNSUPPORTED_EXTENSION, "unsupported mandatory track property"}, *failed.pending);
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
        onRequestError({id, code, error.reason});
        return;
    }
    if (message.type == Type::SUBSCRIBE_OK) {
        const auto& ok = std::get<moq::SubscribeOk>(message.body);
        if (pubByAlias_.count(ok.trackAlias.value)) {
            closeConnection("duplicate_track_alias");
            return;
        }
        onSubscribeOk(id, ok);
        if (!pubTracks_.count(id))
            abortRequest(id);
        return;
    }
    if (message.type == Type::REQUEST_OK)
        return onPublishOk(id, std::get<moq::PublishOk>(message.body));
    if (message.type == Type::FETCH_OK) {
        const auto& ok = std::get<moq::FetchOk>(message.body);
        const auto& context = std::get<RequestManager::FetchRequestContext>(pending);
        if (ok.endLocation < context.startLocation) {
            closeConnection("invalid_fetch_end");
            return;
        }
        // FETCH_OK and the last data byte can arrive in either order.
        // Keep the request stream cancellable until Track releases the fetch.
        onFetchOk(id, ok);
        return;
    }
}

void Session::handlePublisherState(uint64_t id, const std::optional<AbsoluteLocation>& largest, bool updateAccepted)
{
    if (auto pub = pubTracks_.find(id); pub != pubTracks_.end() && signalObserver_ && largest) {
        const auto name = pub->second.fullTrackName;
        signalObserver_->onPublisherLocation(this, name, id, *largest);
    }
    if (!updateAccepted)
        return;
    auto next = requests_.acceptUpdateResponse(id);
    if (!next)
        return;
    // A notification or object may already have satisfied the queued request.
    if (auto pub = pubTracks_.find(id); next->newGroup.value_or(0) && pub != pubTracks_.end() && signalObserver_) {
        const auto status = signalObserver_->trackStatus(pub->second.fullTrackName);
        if (status && status->largest && status->largest->group >= *next->newGroup)
            next->newGroup.reset();
    }
    sendRequestUpdate(*next);
}

bool Session::readSubscriptionUpdate(const moq::Parameters& parameters, SubscribeUpdate& update, const RejectRequest& reject)
{
    if (!moq::applyRangeFilters(parameters, update.filters, true)) {
        reject(Error::INVALID_FILTER);
        return false;
    }
    update.changeFilters = hasRangeFilter(parameters);
    for (const auto& p : parameters) {
        if (p.type == P::AUTHORIZATION_TOKEN || (moq::isRangeFilter(p.type) && p.type != P::TRACK_PROPERTY_FILTER))
            continue;
        switch (p.type) {
            case P::OBJECT_DELIVERY_TIMEOUT:
                update.timeouts.object = std::get<uint64_t>(p.value);
                break;
            case P::SUBGROUP_DELIVERY_TIMEOUT:
                update.timeouts.subgroup = std::get<uint64_t>(p.value);
                break;
            case P::FILL_PARAMETERS:
                if (!readFill(std::get<std::string>(p.value), update.filters, update.fill.emplace(), reject))
                    return false;
                break;
            case P::FORWARD:
                update.forward = std::get<uint64_t>(p.value) != 0;
                break;
            case P::SUBSCRIBER_PRIORITY:
                update.subscriberPriority = std::get<uint64_t>(p.value);
                break;
            case P::NEW_GROUP_REQUEST:
                update.newGroup = std::get<uint64_t>(p.value);
                break;
            case P::LOCATION_FILTER:
                if (update.filter || !std::get<moq::LocationFilter>(p.value).validRange()) {
                    reject(Error::INVALID_FILTER);
                    return false;
                }
                update.filter = std::get<moq::LocationFilter>(p.value);
                break;
            default:
                reject(update.changeFilters ? Error::INVALID_FILTER : Error::NOT_SUPPORTED);
                return false;
        }
    }
    return true;
}

bool Session::readFill(const std::string& bytes, const moq::Filters& filters, moq::Fill& fill, const RejectRequest& reject)
{
    const auto result = moq::decodeFill(bytes, filters, fill);
    if (result == moq::FillResult::Malformed)
        closeConnection("invalid_fill_parameters", static_cast<uint16_t>(ErrorCode::PROTOCOL_VIOLATION));
    else if (result == moq::FillResult::InvalidFilter)
        reject(Error::INVALID_FILTER);
    return result == moq::FillResult::Ok;
}

bool Session::checkTokens(const moq::Parameters& parameters, const RejectRequest& reject)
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

void Session::onStreamOpenFailed(uint64_t, StreamId streamId, MCStreamType)
{
    if (!connectionAlive_)
        return;
    if (streamId == sendControlStreamId_)
        closeConnection("control_stream_open_failed");
    else
        endRequest(streamId, true);
}

void Session::onStreamClose(uint64_t, StreamId streamId, const StreamCloseStats&)
{
    if (streamId == sendControlStreamId_ || streamId == recvControlStreamId_) {
        if (connectionAlive_)
            closeConnection("control_stream_closed");
        return;
    }
    auto it = mediaStreams_.find(streamId);
    if (it != mediaStreams_.end()) {
        // A normal FIN already retired the stream. A reset can arrive without FIN.
        if (it->second.state == ReceivedMedia::State::Receiving)
            retireMediaStream(it->second);
        mediaStreams_.erase(it);
    }
    else {
        endRequest(streamId);
        bizSession_.onStreamClose(streamId);
    }
}

void Session::onStreamData(uint64_t, StreamId streamId, const uint8_t* data, size_t len, bool end, bool before)
{
    if (!acceptInput(before))
        return;
    if (!isSetupOk() || !isBidiChannelEnabled()) {
        transport_->closeStream(connId_, streamId);
        return;
    }
    bizSession_.ensureChannel(streamId);
    bizSession_.onStreamData(streamId, data, len, end);
}

void Session::onProtocolViolation(uint64_t, StreamId, bool, const char* reason, uint16_t code)
{
    if (connectionAlive_)
        closeConnection(reason, code);
}

bool Session::acceptInput(bool beforeSetup)
{
    if (!connectionAlive_)
        return false;
    if (connectionType_ == ConnectionType::WebSocket && beforeSetup) {
        closeConnection("websocket_before_setup", 4001);
        return false;
    }
    return true;
}

void Session::sendSetup()
{
    sendControlStreamId_ = transport_->openStream(connId_, MCUniStream);
    if (!sendControlStreamId_ || !sendMessage(sendControlStreamId_,
                                              {moq::Type::SETUP, moq::Setup{{{4, moq::AuthTokenCache::capacity},
                                                                             {6, moq::kMaxFilterRanges},
                                                                             {7, std::string("xRelay")},
                                                                             {PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION}}}},
                                              false))
        closeConnection("setup_send_failed");
}

void Session::handleSetup(StreamId stream, const moq::Setup& setup)
{
    if (isSetupOk()) {
        closeConnection("duplicate_setup");
        return;
    }
    std::vector<std::string_view> tokens;
    for (const auto& option : setup.options) {
        if (option.type == 1 || option.type == 5) {
            const bool path = option.type == 1;
            if (connectionType_ == ConnectionType::WebTransport) {
                closeConnection(path ? "invalid_path" : "invalid_authority",
                                static_cast<uint16_t>(path ? ErrorCode::INVALID_PATH : ErrorCode::INVALID_AUTHORITY));
                return;
            }
            const auto& text = std::get<std::string>(option.value);
            if (path ? ((!text.empty() && text.front() != '/' && text.front() != '?') || !validUriPart(text, true)) : !validAuthority(text)) {
                closeConnection(path ? "malformed_path" : "malformed_authority",
                                connectionType_ == ConnectionType::WebSocket ?
                                    4001 :
                                    static_cast<uint16_t>(path ? ErrorCode::MALFORMED_PATH : ErrorCode::MALFORMED_AUTHORITY));
                return;
            }
        }
        if (option.type == PARAM_KEY_AUTH_TOKEN)
            tokens.emplace_back(std::get<std::string>(option.value));
        if (option.type == PARAM_KEY_BIDI_CHANNEL && std::get<uint64_t>(option.value) == BIDI_CHANNEL_VERSION)
            bidiChannelVersion_ = BIDI_CHANNEL_VERSION;
    }
    if (auto error = authTokens_.process(tokens, true); error != ErrorCode::NO_ERROR) {
        closeConnection("invalid_setup_token", static_cast<uint16_t>(error));
        return;
    }
    recvControlStreamId_ = stream;
    status_ = SessionStatusSetupOk;
    transport_->setSessionReady(connId_);
    if (signalObserver_)
        signalObserver_->onClientSetup(this);
}

void Session::handleGoAway(StreamId stream, const moq::GoAway& goAway)
{
    if (stream == recvControlStreamId_) {
        peerGoingAway_ = true;
        return;
    }
    const auto request = requests_.requestId(stream);
    if (!request || goingAway_ || peerGoingAway_)
        return;
    const auto id = *request;
    // Wait for transport close before replacing a subscription or offer.
    if ((id & 1) && !findFetchContext(id, FetchDirection::Receive)) {
        requests_.markForReissue(id);
        transport_->closeStream(connId_, stream, static_cast<uint64_t>(ResetStreamErrorCode::CANCELLED));
        return;
    }
    handleRequestGoAway(id, goAway);
}

void Session::sendGoAway(const GoAway& goAway)
{
    if (goingAway_ || !hasConnection() || goAway.newSessionUri.size() > 8192)
        return;
    if (!sendMessage(sendControlStreamId_, {moq::Type::GOAWAY, moq::GoAway{goAway.newSessionUri, goAway.timeoutMs}}, false))
        return;
    goingAway_ = true;
    if (!goAway.timeoutMs)
        return;
    auto expire = [](Session& session) {
        if (session.goingAway_ && session.hasConnection() && !session.requests_.streamsEmpty())
            session.closeConnection("goaway_timeout", static_cast<uint16_t>(ErrorCode::GOAWAY_TIMEOUT));
    };
    if (!scheduleOnReactor(std::chrono::milliseconds(std::min<uint64_t>(goAway.timeoutMs, UINT32_MAX)), expire))
        expire(*this);
}

void Session::handleRequestGoAway(uint64_t id, const moq::GoAway& goAway, std::optional<RequestManager::RequestContext> pending)
{
    if (!signalObserver_ || goingAway_ || peerGoingAway_)
        return;
    if (pending) {
        if (auto* sub = std::get_if<RequestManager::SubscribeContext>(&*pending)) {
            if (!sendSubscribe(sub->subscribe, sub->replacedRequestId)) {
                if (sub->replacedRequestId)
                    onPublishDone({*sub->replacedRequestId, PublishDoneStatusCode::GOING_AWAY});
                else
                    signalObserver_->onSubscribeError(this, sub->subscribe.fullTrackName, RequestErrorCode::CANCELLED);
            }
            return;
        }
        if (auto* offer = std::get_if<RequestManager::PublishContext>(&*pending)) {
            offer->publish.trackAlias = offer->sourceAlias;
            sendPublish(std::move(offer->publish), offer->seqTimestamp);
            return;
        }
    }
    // Only the initiator can reissue a request. Peer-owned requests remain live until closed.
    if (auto pub = pubTracks_.find(id); pub != pubTracks_.end()) {
        const auto name = pub->second.fullTrackName;
        signalObserver_->onRequestGoAway(this, name, id, goAway.timeout);
    }
    else if (auto sub = subTracks_.find(id); sub != subTracks_.end() && !sub->second.passive) {
        const auto name = sub->second.fullTrackName;
        signalObserver_->onRequestGoAway(this, name, id, goAway.timeout);
    }
    else if (auto fetch = fetches_.find(id); fetch != fetches_.end() && fetch->second.direction == FetchDirection::Receive) {
        const auto name = fetch->second.fullTrackName;
        signalObserver_->onRequestGoAway(this, name, id, goAway.timeout);
    }
}

bool Session::sendRequestGoAway(uint64_t id, const GoAway& goAway)
{
    const auto stream = requests_.streamForGoAway(id);
    if (!hasConnection() || !stream || goAway.newSessionUri.size() > 8192)
        return false;
    if (!sendMessage(*stream, {moq::Type::GOAWAY, moq::GoAway{goAway.newSessionUri, goAway.timeoutMs}}, false))
        return false;
    requests_.markGoAwaySent(id);
    if (goAway.timeoutMs) {
        auto expire = [id, stream = *stream](Session& session) {
            if (!session.hasConnection() || session.requests_.requestId(stream) != id)
                return;
            session.transport_->closeStream(session.connId_, stream, static_cast<uint64_t>(ResetStreamErrorCode::GOING_AWAY));
            session.endRequest(stream);
        };
        if (!scheduleOnReactor(std::chrono::milliseconds(std::min<uint64_t>(goAway.timeoutMs, UINT32_MAX)), expire))
            expire(*this);
    }
    return true;
}

bool Session::admitResource(std::optional<uint64_t> requestId)
{
    const size_t resources =
        pubTracks_.size() + subTracks_.size() + pubNamespaces_.size() + subNamespaces_.size() + fetches_.size() + requests_.pendingCount();
    if (!isSetupOk())
        return false;
    if (requestId &&
        (pubTracks_.count(*requestId) || subTracks_.count(*requestId) || subNamespaces_.count(*requestId) || fetches_.count(*requestId))) {
        closeConnection("duplicate_request_id");
        return false;
    }
    if (resources >= maxSessionResources_) {
        closeConnection("resource_limit");
        return false;
    }
    return true;
}

bool Session::acceptPeerRequest(uint64_t id)
{
    if (!requests_.acceptRequest(id)) {
        closeConnection("invalid_request_id");
        return false;
    }
    if (requests_.peerRangeCount() > maxSessionResources_) {
        closeConnection("resource_limit");
        return false;
    }
    return true;
}

bool Session::openRequest(uint64_t id, const moq::Message& message, std::chrono::milliseconds timeout)
{
    if (!scheduleRequestTimeout(id, timeout)) {
        requests_.cancelRequest(id);
        MOQ_LOG_WARN("{}[openRequest] schedule timeout failed, requestId:{}", logPrefix_, id);
        return false;
    }
    const auto stream = hasConnection() && !goingAway_ && !peerGoingAway_ ? transport_->openStream(connId_, MCBidiStream) : 0;
    if (!stream || !sendMessage(stream, message, false) || !bindRequest(id, stream)) {
        requests_.cancelRequest(id);
        return false;
    }
    return true;
}

bool Session::bindRequest(uint64_t id, StreamId stream, bool withProperties)
{
    if (requests_.bindStream(id, stream, withProperties))
        return true;
    closeConnection("duplicate_request_stream");
    return false;
}

bool Session::sendMessage(StreamId stream, const moq::Message& message, bool fin)
{
    if (!hasConnection())
        return false;
    auto n = moq::encodeMessage(sendBuffer_.get(), sendBufferSize_, message);
    if (!n && sendBufferSize_ < UINT16_MAX + 11u) {
        sendBufferSize_ = UINT16_MAX + 11u;
        sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
        n = moq::encodeMessage(sendBuffer_.get(), sendBufferSize_, message);
    }
    if (n && transport_->sendStream(connId_, stream, sendBuffer_.get(), n, fin) == static_cast<ssize_t>(n))
        return true;
    transport_->closeStream(connId_, stream);
    return false;
}

bool Session::reply(uint64_t id, const moq::Message& message, bool fin)
{
    const auto stream = requests_.streamId(id);
    if (!stream)
        return false;
    const bool sent = sendMessage(*stream, message, fin);
    if (fin)
        requests_.endRequest(*stream);
    return sent;
}

void Session::onRequestError(const RequestError& error)
{
    auto failed = requests_.cancelPending(error.requestId);
    if (!failed)
        return;
    if (failed->streamId && hasConnection())
        transport_->sendStream(connId_, failed->streamId, nullptr, 0, true);
    handleRequestError(error, *failed->pending);
}

void Session::handleRequestError(const RequestError& error, const RequestManager::RequestContext& pending)
{
    if (const auto* context = std::get_if<RequestManager::PublishContext>(&pending)) {
        MOQ_LOG_INFO("{}[onRequestError] publish failed, requestId:{} ftn:{}", logPrefix_, error.requestId,
                     context->publish.fullTrackName.describe());
        return;
    }
    if (const auto* context = std::get_if<RequestManager::SubscribeContext>(&pending)) {
        MOQ_LOG_INFO("{}[onRequestError] subscribe failed, requestId:{} ftn:{}", logPrefix_, error.requestId,
                     context->subscribe.fullTrackName.describe());
        if (context->replacedRequestId)
            onPublishDone({*context->replacedRequestId, PublishDoneStatusCode::GOING_AWAY});
        else if (signalObserver_)
            signalObserver_->onSubscribeError(this, context->subscribe.fullTrackName, error.errorCode);
        return;
    }
    if (const auto* context = std::get_if<RequestManager::FetchRequestContext>(&pending)) {
        if (signalObserver_) {
            signalObserver_->onFetchError(this, context->fetch.fullTrackName, error);
        }
        return;
    }
}

void Session::sendRequestError(const RequestError& error)
{
    moq::RequestError response;
    response.reason = error.reasonPhrase;
    switch (error.errorCode) {
        case RequestErrorCode::UNSUPPORTED_EXTENSION:
            response.code = moq::RequestErrorCode::UNSUPPORTED_EXTENSION;
            break;
        case RequestErrorCode::INVALID_RANGE:
            response.code = moq::RequestErrorCode::INVALID_RANGE;
            break;
        case RequestErrorCode::NOT_SUPPORTED:
            response.code = moq::RequestErrorCode::NOT_SUPPORTED;
            break;
        case RequestErrorCode::TRACK_NOT_EXIST:
            response.code = moq::RequestErrorCode::DOES_NOT_EXIST;
            break;
        case RequestErrorCode::UNINTERESTED:
            response.code = moq::RequestErrorCode::UNINTERESTED;
            break;
        case RequestErrorCode::TIMEOUT:
            response.code = moq::RequestErrorCode::TIMEOUT;
            break;
        default:
            response.code = moq::RequestErrorCode::INTERNAL_ERROR;
            break;
    }
    reply(error.requestId, {moq::Type::REQUEST_ERROR, std::move(response)}, true);
}

bool Session::scheduleOnReactor(std::chrono::milliseconds delay, std::function<void(Session&)> callback)
{
    if (!requestScheduler_ || !requestExecutor_)
        return false;
    auto weak = weak_from_this();
    return requestScheduler_(delay, [weak, callback = std::move(callback)] {
        if (auto self = weak.lock())
            self->requestExecutor_([weak, callback] {
                if (auto session = weak.lock())
                    callback(*session);
            });
    });
}

bool Session::scheduleRequestTimeout(uint64_t requestId, std::chrono::milliseconds timeout)
{
    return scheduleOnReactor(timeout, [requestId](Session& session) { session.onRequestTimeout(requestId); });
}

void Session::onRequestTimeout(uint64_t requestId)
{
    if (auto sub = subTracks_.find(requestId); sub != subTracks_.end() && sub->second.waitingForPublisher) {
        sendRequestError({requestId, RequestErrorCode::TIMEOUT, "publisher wait expired"});
        onUnsubscribe(UnSubscribe{requestId});
        return;
    }
    auto timedOut = requests_.cancelPending(requestId);
    if (!timedOut)
        return;
    if (timedOut->streamId && hasConnection())
        transport_->closeStream(connId_, timedOut->streamId);
    MOQ_LOG_WARN("{}[onRequestTimeout] requestId:{}", logPrefix_, requestId);
    const bool fetch = std::holds_alternative<RequestManager::FetchRequestContext>(*timedOut->pending);
    handleRequestError({requestId, RequestErrorCode::TIMEOUT, fetch ? "upstream FETCH response timeout" : "upstream request timeout"},
                       *timedOut->pending);
}

void Session::abortRequest(uint64_t id)
{
    const auto request = requests_.cancelRequest(id);
    if (request.streamId && hasConnection())
        transport_->closeStream(connId_, request.streamId);
}

void Session::endRequest(StreamId stream, bool openFailed)
{
    auto request = requests_.endRequest(stream);
    if (!request)
        return;
    const auto id = request->requestId;
    if (openFailed && request->pending) {
        if (auto* offer = std::get_if<RequestManager::PublishContext>(&*request->pending))
            sendPublishSkipped(offer->publish.fullTrackName);
    }
    if (request->reissue && signalObserver_ && hasConnection() && !goingAway_ && !peerGoingAway_) {
        handleRequestGoAway(id, {}, std::move(request->pending));
        return;
    }
    if (request->pending) {
        handleRequestError({id, RequestErrorCode::CANCELLED, "upstream request closed"}, *request->pending);
        return;
    }
    if (auto pub = pubNamespaces_.find(id); pub != pubNamespaces_.end()) {
        if (signalObserver_)
            signalObserver_->onPublishNamespaceDone(this, pub->second.fullTrackName.trackNamespace, id);
        pubNamespaces_.erase(pub);
    }
    else if (auto sub = subNamespaces_.find(id); sub != subNamespaces_.end()) {
        auto prefix = sub->second.fullTrackName.trackNamespace;
        subNamespaces_.erase(sub);
        if (signalObserver_)
            signalObserver_->onUnsubscribeNamespace(this, prefix, id);
    }
    else if (subTracks_.count(id))
        onUnsubscribe(UnSubscribe{id});
    else if (auto fetch = fetches_.find(id); fetch != fetches_.end()) {
        if (fetch->second.direction == FetchDirection::Receive) {
            const auto name = fetch->second.fullTrackName;
            if (signalObserver_)
                signalObserver_->onFetchError(this, name, {id, RequestErrorCode::CANCELLED, "upstream FETCH closed"});
        }
        else
            onFetchCancel({id});
    }
    else if (pubTracks_.count(id)) {
        PublishDone done{};
        done.requestId = id;
        done.statusCode = PublishDoneStatusCode::INTERNAL_ERROR;
        done.reasonPhrase = "publisher stream closed";
        onPublishDone(std::move(done));
    }
}

void Session::onPublishNamespace(const PublishNamespace& publishNamespace)
{
    MOQ_LOG_INFO("{}[onPublishNamespace] ns:{}", logPrefix_, publishNamespace.trackNamespace.describe());
    if (!isSetupOk() || !signalObserver_) {
        return;
    }
    if (!admitResource(publishNamespace.requestId))
        return;
    const auto result = signalObserver_->onPublishNamespace(this, publishNamespace);
    if (result != RequestErrorCode::NO_ERROR) {
        RequestError error;
        error.requestId = publishNamespace.requestId;
        error.errorCode = result;
        error.reasonPhrase = "publish namespace register rejected";
        sendRequestError(error);
        return;
    }
    pubNamespaces_.insert_or_assign(publishNamespace.requestId, PubSubInfo{{publishNamespace.trackNamespace, ""}, false});
    if (!isSetupOk() || !hasConnection()) {
        return;
    }
    PublishNamespaceOk ok;
    ok.requestId = publishNamespace.requestId;
    sendPublishNamespaceOk(ok);
}

void Session::onPublishNamespaceDone(const PublishNamespaceDone& publishNamespaceDone)
{
    MOQ_LOG_INFO("{}[onPublishNamespaceDone] ns:{}", logPrefix_, publishNamespaceDone.trackNamespace.describe());
    if (!isSetupOk() || !signalObserver_) {
        return;
    }

    bool found = false;
    for (auto it = pubNamespaces_.begin(); it != pubNamespaces_.end();) {
        if (!(it->second.fullTrackName.trackNamespace == publishNamespaceDone.trackNamespace)) {
            ++it;
            continue;
        }

        found = true;
        const uint64_t requestId = it->first;
        signalObserver_->onPublishNamespaceDone(this, publishNamespaceDone.trackNamespace, requestId);
        it = pubNamespaces_.erase(it);
    }
    if (!found) {
        MOQ_LOG_WARN("{}[onPublishNamespaceDone] namespace was not published, ns:{}", logPrefix_, publishNamespaceDone.trackNamespace.describe());
    }
}

void Session::onSubscribeNamespace(const SubscribeNamespace& subscribeNamespace)
{
    if (!admitResource(subscribeNamespace.requestId))
        return;
    MOQ_LOG_INFO("{}[onSubscribeNamespace] ns:{}", logPrefix_, subscribeNamespace.trackNamespacePrefix.describe());
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeNamespace] status invalid", logPrefix_);
        return;
    }
    if (!signalObserver_) {
        return;
    }

    registerNamespaceSubscription(subscribeNamespace);
}

void Session::registerNamespaceSubscription(const SubscribeNamespace& subscribeNamespace)
{
    const auto result = signalObserver_->onSubscribeNamespace(this, subscribeNamespace);
    if (result != RequestErrorCode::NO_ERROR) {
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = subscribeNamespace.requestId;
        error.errorCode = result;
        error.reasonPhrase = "subscribe namespace register rejected";
        sendRequestError(error);
        return;
    }
    subNamespaces_.insert_or_assign(subscribeNamespace.requestId, PubSubInfo{{subscribeNamespace.trackNamespacePrefix, ""},
                                                                             true,
                                                                             subscribeNamespace.discoveryOnly,
                                                                             subscribeNamespace.filters,
                                                                             subscribeNamespace.forward});
    if (!isSetupOk() || !hasConnection())
        return;
    SubscribeNamespaceOk ok;
    ok.requestId = subscribeNamespace.requestId;
    sendSubscribeNamespaceOk(ok);
    signalObserver_->syncNamespace(this, subscribeNamespace);
}

bool Session::overlapsNamespace(const TrackNamespace& prefix, bool discovery, uint64_t id) const
{
    for (const auto& [key, sub] : subNamespaces_) {
        const auto& existing = sub.fullTrackName.trackNamespace;
        if (key != id && sub.discoveryOnly == discovery && (prefix.startsWith(existing) || existing.startsWith(prefix)))
            return true;
    }
    return false;
}

void Session::sendNamespace(uint64_t id, const TrackNamespace& suffix, bool done)
{
    reply(id, {done ? moq::Type::NAMESPACE_DONE : moq::Type::NAMESPACE, suffix});
}

void Session::sendSubscribeNamespaceOk(SubscribeNamespaceOk subscribeNamespaceOk)
{
    reply(subscribeNamespaceOk.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

void Session::sendPublishNamespaceOk(PublishNamespaceOk publishNamespaceOk)
{
    reply(publishNamespaceOk.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

void Session::onPublish(const moq::Publish& publish, uint64_t seqTimestamp)
{
    if (!admitResource(publish.requestId))
        return;
    MOQ_LOG_INFO("{}[onPublish] ftn:{} alias:{}", logPrefix_, publish.fullTrackName.describe(), publish.trackAlias.value);
    MOQ_LOG_DEBUG("[TRACE][ON_PUBLISH] session={} ftn:{} trackName:{} alias:{} — PUBLISH on session", logPrefix_, publish.fullTrackName.describe(),
                  publish.fullTrackName.trackName, publish.trackAlias.value);
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onPublish] status invalid", logPrefix_);
        return;
    }
    if (!signalObserver_) {
        return;
    }
    if (!seqTimestamp)
        seqTimestamp = relay::currentTimeMillis();
    auto track = signalObserver_->onPublish(this, publish, seqTimestamp);
    if (!track) {
        const auto errorCode = RequestErrorCode::UNINTERESTED;
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = publish.requestId;
        error.errorCode = errorCode;
        error.reasonPhrase = "publish register rejected";
        sendRequestError(error);
        return;
    }
    pubTracks_.insert_or_assign(publish.requestId, PubSubInfo{publish.fullTrackName, true});
    if (!isSetupOk() || !hasConnection())
        return;
    bindTrackAlias(publish.trackAlias, publish.requestId, track);
    reply(publish.requestId, {moq::Type::REQUEST_OK, moq::PublishOk{}});
    track->sendUpdateToPublisher();
}

void Session::sendPublishSkipped(const FullTrackName& name)
{
    for (const auto& [id, sub] : subNamespaces_) {
        const auto& prefix = sub.fullTrackName.trackNamespace;
        if (sub.discoveryOnly || !name.trackNamespace.startsWith(prefix))
            continue;
        const auto& path = name.trackNamespace.segments;
        FullTrackName suffix;
        suffix.trackNamespace.segments.assign(path.begin() + prefix.size(), path.end());
        suffix.trackName = name.trackName;
        reply(id, {moq::Type::PUBLISH_SKIPPED, std::move(suffix)});
        return;
    }
}

uint64_t Session::sendPublish(moq::Publish publish, uint64_t seqTimestamp)
{
    bool withProperties = true;
    moq::Filters filters;
    for (const auto& [id, sub] : subNamespaces_) {
        if (sub.discoveryOnly || !publish.fullTrackName.trackNamespace.startsWith(sub.fullTrackName.trackNamespace))
            continue;
        if (sub.filters && !sub.filters->matches(publish.properties))
            return 0;
        withProperties = requests_.includeProperties(id);
        filters = sub.filters;
        publish.forward = sub.forward;
        break;
    }
    std::optional<TrackAlias> existingAlias;
    for (const auto& [id, sub] : subTracks_) {
        if (!(sub.fullTrackName == publish.fullTrackName))
            continue;
        if (sub.passive)
            return 0;
        if (sub.seqTimestamp == seqTimestamp)
            existingAlias = sub.downstreamAlias;
    }
    auto skip = [this, name = publish.fullTrackName]() -> uint64_t {
        sendPublishSkipped(name);
        return 0;
    };
    if (!admitResource())
        return skip();
    const auto sourceAlias = publish.trackAlias;
    publish.trackAlias = existingAlias.value_or(TrackAlias(nextTrackAlias_));
    const auto id = requests_.beginRequest(RequestManager::PublishContext{publish, sourceAlias, seqTimestamp, std::move(filters)});
    if (!id)
        return 0;
    if (!existingAlias)
        ++nextTrackAlias_;
    publish.requestId = *id;
    if (!withProperties)
        publish.properties.clear();
    return openRequest(*id, {moq::Type::PUBLISH, std::move(publish)}, kPublishResponseTimeout) ? *id : skip();
}

void Session::onPublishOk(uint64_t requestId, const moq::PublishOk& ok)
{
    MOQ_LOG_INFO("{}[onPublishOk] requestId:{}", logPrefix_, requestId);
    if (!isSetupOk()) {
        return;
    }
    if (ok.largest || !ok.properties.empty())
        return closeConnection("invalid_publish_ok", static_cast<uint16_t>(ErrorCode::PROTOCOL_VIOLATION));
    auto context = requests_.acceptResponse<RequestManager::PublishContext>(requestId);
    if (!context) {
        MOQ_LOG_WARN("{}[onPublishOk] requestId:{} not found", logPrefix_, requestId);
        return;
    }

    const auto& publish = context->publish;
    // A namespace offer may be acknowledged after an explicit SUBSCRIBE for the same track.
    auto existing =
        std::find_if(subTracks_.begin(), subTracks_.end(), [&](const auto& entry) { return entry.second.fullTrackName == publish.fullTrackName; });
    if (existing != subTracks_.end()) {
        const auto& sub = existing->second;
        if (sub.passive || sub.downstreamAlias != publish.trackAlias) {
            PublishDone done{};
            done.requestId = requestId;
            done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
            done.reasonPhrase = sub.passive ? "track already subscribed" : "publisher changed before subscriber bind";
            sendPublishDone(publish.fullTrackName, done);
            return;
        }
        // A reissued offer takes over the same alias without releasing its streams.
        subTracks_.erase(existing);
    }
    TrackSubscription sub{publish.fullTrackName, false, context->filters};
    sub.downstreamAlias = publish.trackAlias;
    sub.seqTimestamp = context->seqTimestamp;
    subTracks_.insert_or_assign(requestId, std::move(sub));
    if (signalObserver_) {
        signalObserver_->onPublishOk(this, publish, SubscribeExtInfo{true, context->seqTimestamp, publish.trackAlias, context->filters});
    }
}

void Session::onPublishDone(PublishDone publishDone)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onPublishDone] status invalid", logPrefix_);
        return;
    }
    auto it = pubTracks_.find(publishDone.requestId);
    if (it == pubTracks_.end()) {
        return;
    }
    MOQ_LOG_INFO("{}[onPublishDone] ftn:{} status:{} reason:{}", logPrefix_, it->second.fullTrackName.describe(),
                 static_cast<int>(publishDone.statusCode), publishDone.reasonPhrase);

    if (!signalObserver_) {
        return;
    }
    for (auto& [alias, binding] : pubByAlias_) {
        if (binding.requestId != publishDone.requestId)
            continue;
        if (binding.publishDone)
            return;
        binding.publishDone = std::move(publishDone);
        auto drain = [alias = alias, publicationId = binding.publicationId](Session& session) { session.finishPublishIfReady(alias, publicationId); };
        if (binding.hasStartedAllStreams() || !scheduleOnReactor(std::chrono::seconds(2), drain))
            drain(*this);
        return;
    }
    RequestErrorCode code = signalObserver_->onPublishDone(this, it->second.fullTrackName, publishDone);
    if (code == RequestErrorCode::NO_ERROR) {
        clearPublication(publishDone.requestId);
    }
}

void Session::sendPublishDone(const FullTrackName& fullTrackName, PublishDone publishDone)
{
    MOQ_LOG_INFO("{}[sendPublishDone] begin send publishDone, code:{}, ftn:{}", logPrefix_, static_cast<int>(publishDone.statusCode),
                 fullTrackName.describe());
    if (!hasConnection()) {
        MOQ_LOG_INFO("{}[sendPublishDone] conn is nullptr, skip", logPrefix_);
        return;
    }

    publishDone.streamCount = 0;
    auto sub = subTracks_.find(publishDone.requestId);
    if (sub != subTracks_.end() && sub->second.downstreamAlias) {
        auto count = transport_->subgroupCount(connId_, sub->second.downstreamAlias->value);
        if (!count) {
            closeConnection("subgroup_count_unavailable");
            return;
        }
        publishDone.streamCount = *count;
    }

    moq::PublishDone done{static_cast<uint64_t>(publishDone.statusCode), publishDone.streamCount, publishDone.reasonPhrase};
    reply(publishDone.requestId, {moq::Type::PUBLISH_DONE, std::move(done)}, true);
}

std::optional<TrackAlias> Session::bindDownstreamAlias(uint64_t requestId, uint64_t seqTimestamp)
{
    auto it = subTracks_.find(requestId);
    if (it == subTracks_.end())
        return std::nullopt;
    auto& sub = it->second;
    if (sub.downstreamAlias)
        return sub.downstreamAlias;

    // An explicit SUBSCRIBE can arrive while a namespace PUBLISH is still pending.
    sub.seqTimestamp = seqTimestamp;
    if (const auto* offer = requests_.pendingPublish(sub.fullTrackName); offer && offer->seqTimestamp == seqTimestamp)
        sub.downstreamAlias = offer->publish.trackAlias;
    if (!sub.downstreamAlias)
        sub.downstreamAlias = TrackAlias(nextTrackAlias_++);
    return sub.downstreamAlias;
}

void Session::bindTrackAlias(TrackAlias alias, uint64_t requestId, std::shared_ptr<Track> track)
{
    const auto publicationId = ++nextInboundPublication_;
    pubByAlias_[alias.value] = {std::move(track), requestId, publicationId};
    transport_->bindInboundAlias(connId_, alias.value, publicationId);
}

void Session::unbindTrackAlias(TrackAlias alias, uint64_t requestId)
{
    auto it = pubByAlias_.find(alias.value);
    if (it == pubByAlias_.end() || it->second.requestId != requestId)
        return;
    if (connectionAlive_) {
        transport_->unbindInboundAlias(connId_, alias.value, it->second.publicationId);
        abortRequest(requestId);
    }
    pubByAlias_.erase(it);
}

void Session::rejectSubscribe(uint64_t requestId, RequestErrorCode errorCode)
{
    subTracks_.erase(requestId);
    if (!isSetupOk() || !hasConnection())
        return;
    RequestError error;
    error.requestId = requestId;
    error.errorCode = errorCode;
    error.reasonPhrase = "subscribe register rejected";
    sendRequestError(error);
}

bool Session::sendSubscribe(moq::Subscribe subscribe, std::optional<uint64_t> replacedRequestId)
{
    if (!isSetupOk() || !hasConnection()) {
        MOQ_LOG_WARN("{}[sendSubscribe] session is not writable, ftn:{}", logPrefix_, subscribe.fullTrackName.describe());
        return false;
    }
    if (!admitResource())
        return false;
    const auto id = requests_.beginRequest(RequestManager::SubscribeContext{subscribe, replacedRequestId});
    if (!id)
        return true;  // An equivalent SUBSCRIBE is already awaiting a response.
    subscribe.requestId = *id;
    return openRequest(*id, {moq::Type::SUBSCRIBE, std::move(subscribe)}, kSubscribeResponseTimeout);
}

void Session::onSubscribeOk(uint64_t requestId, const moq::SubscribeOk& subscribeOk)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeOk] status invalid", logPrefix_);
        return;
    }
    auto context = requests_.acceptResponse<RequestManager::SubscribeContext>(requestId);
    if (!context) {
        MOQ_LOG_WARN("{}[onSubscribeOk] requestId:{} not found", logPrefix_, requestId);
        return;
    }

    const FullTrackName& ftn = context->subscribe.fullTrackName;
    std::shared_ptr<Track> obs =
        signalObserver_ ? signalObserver_->onSubscribeOk(this, subscribeOk, context->subscribe, context->replacedRequestId) : nullptr;
    if (!obs) {
        MOQ_LOG_WARN("{}[onSubscribeOk] subscribe observer is null", logPrefix_);
        return;
    }
    bindTrackAlias(subscribeOk.trackAlias, requestId, std::move(obs));
    PubSubInfo binding{ftn, false};
    binding.groupOrder = context->subscribe.groupOrder;
    pubTracks_.insert_or_assign(requestId, std::move(binding));
    MOQ_LOG_INFO("{}[onSubscribeOk] requestId:{} ftn:{}", logPrefix_, requestId, ftn.describe());
}

void Session::sendSubscribeOk(uint64_t requestId, moq::SubscribeOk subscribeOk)
{
    if (auto sub = subTracks_.find(requestId); sub != subTracks_.end())
        sub->second.waitingForPublisher = false;
    if (!requests_.includeProperties(requestId))
        subscribeOk.properties.clear();
    reply(requestId, {moq::Type::SUBSCRIBE_OK, std::move(subscribeOk)});
}

void Session::onSubscribeUpdate(const SubscribeUpdate& subscribeUpdate)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{}[onSubscribeUpdate] status invalid", logPrefix_);
        return;
    }
    auto subscription = subTracks_.find(subscribeUpdate.subscriptionRequestId);
    if (subscription == subTracks_.end()) {
        MOQ_LOG_WARN("{}[onSubscribeUpdate] subscriptionRequestId:{} not found", logPrefix_, subscribeUpdate.subscriptionRequestId);
        closeConnection("protocol_violation");
        return;
    }
    MOQ_LOG_INFO("{}[onSubscribeUpdate] ftn:{} requestId:{} subscriptionRequestId:{} forward:{}", logPrefix_,
                 subscription->second.fullTrackName.describe(), subscribeUpdate.requestId, subscribeUpdate.subscriptionRequestId,
                 subscribeUpdate.forward.value_or(false));
    if (signalObserver_) {
        signalObserver_->onSubscribeUpdate(this, subscription->second.fullTrackName, subscribeUpdate);
    }
}

void Session::cancelPendingSubscribe(const FullTrackName& name)
{
    if (auto id = requests_.pendingSubscribe(name))
        abortRequest(*id);
}

void Session::onUnsubscribe(const UnSubscribe& unSubscribe)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onUnsubscribe] status invalid", logPrefix_);
        return;
    }
    auto it = subTracks_.find(unSubscribe.requestId);
    if (it == subTracks_.end()) {
        MOQ_LOG_INFO("{} [onUnsubscribe] requestId:{} not found", logPrefix_, unSubscribe.requestId);
        return;
    }
    const FullTrackName fullTrackName = it->second.fullTrackName;
    MOQ_LOG_INFO("{}[onUnsubscribe] unsubscribe ftn:{}", logPrefix_, fullTrackName.describe());
    RequestErrorCode code = signalObserver_->onUnsubscribe(this, fullTrackName, unSubscribe.requestId);
    if (code == RequestErrorCode::NO_ERROR) {
        clearSubscription(unSubscribe.requestId);
    }
}

void Session::sendUnSubscribe(const FullTrackName& fullTrackName, const UnSubscribe& unSubscribe)
{
    abortRequest(unSubscribe.requestId);
}

void Session::onFetch(const moq::Fetch& fetch, moq::Filters filters)
{
    if (!admitResource(fetch.requestId))
        return;
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{}[onFetch] status invalid", logPrefix_);
        return;
    }

    if (!signalObserver_) {
        sendRequestError({fetch.requestId, RequestErrorCode::INTERNAL_ERROR, "Fetch observer is unavailable"});
        return;
    }
    signalObserver_->onFetch(this, fetch, std::move(filters));
}

std::optional<uint64_t> Session::sendFetch(moq::Fetch fetch, AbsoluteLocation startLocation, std::weak_ptr<Track> track)
{
    if (!admitResource())
        return std::nullopt;
    if (!isSetupOk() || !hasConnection()) {
        return std::nullopt;
    }

    const auto requestId = requests_.beginRequest(RequestManager::FetchRequestContext{fetch, startLocation});
    fetch.requestId = requestId;
    const auto fullTrackName = fetch.fullTrackName;
    const bool descending = fetch.groupOrder == GroupOrder::NewestFirst;
    if (descending)
        transport_->setFetchDescending(connId_, requestId, true);
    if (!openRequest(requestId, {moq::Type::FETCH, std::move(fetch)}, kSubscribeResponseTimeout)) {
        if (descending)
            transport_->setFetchDescending(connId_, requestId, false);
        return std::nullopt;
    }
    if (!bindFetchTrack(requestId, fullTrackName, std::move(track), FetchDirection::Receive)) {
        abortRequest(requestId);
        if (descending)
            transport_->setFetchDescending(connId_, requestId, false);
        return std::nullopt;
    }
    return requestId;
}

void Session::onFetchOk(uint64_t requestId, const moq::FetchOk& fetchOk)
{
    if (!isSetupOk() || !findFetchContext(requestId, FetchDirection::Receive)) {
        return;
    }
    auto context = requests_.acceptResponse<RequestManager::FetchRequestContext>(requestId);
    if (!context) {
        MOQ_LOG_WARN("{}[onFetchOk] requestId:{} not found", logPrefix_, requestId);
        return;
    }
    if (signalObserver_) {
        signalObserver_->onFetchOk(this, context->fetch, fetchOk);
    }
}

bool Session::sendFetchOk(uint64_t requestId, moq::FetchOk fetchOk)
{
    if (!requests_.includeProperties(requestId))
        fetchOk.properties.clear();
    return reply(requestId, {moq::Type::FETCH_OK, std::move(fetchOk)}, false);
}

void Session::onFetchCancel(const FetchCancel& fetchCancel)
{
    if (!isSetupOk()) {
        return;
    }
    const auto* fetch = findFetchContext(fetchCancel.requestId, FetchDirection::Send);
    if (!fetch)
        return;
    const auto name = fetch->fullTrackName;
    clearFetchContext(fetchCancel.requestId, FetchDirection::Send);
    if (signalObserver_)
        signalObserver_->onFetchCancel(this, name, fetchCancel);
}

void Session::cancelFetch(const FetchCancel& fetchCancel)
{
    if (!findFetchContext(fetchCancel.requestId, FetchDirection::Receive))
        return;
    abortRequest(fetchCancel.requestId);
    clearFetchContext(fetchCancel.requestId, FetchDirection::Receive);
}

void Session::onTrackEmpty(const std::shared_ptr<Track>& track)
{
    if (signalObserver_)
        signalObserver_->onTrackEmpty(track);
}

bool Session::sendRequestUpdate(const SubscribeUpdate& subscribeUpdate)
{
    const auto id = subscribeUpdate.subscriptionRequestId;
    if (!subscribeUpdate.hasPublisherUpdate())
        return false;
    const auto pending = requests_.beginUpdate(subscribeUpdate);
    if (!pending)
        return false;
    if (!pending->requestId)
        return true;
    moq::Update update{*pending->requestId, {}};
    if (subscribeUpdate.forward)
        update.parameters.push_back({moq::ParameterType::FORWARD, static_cast<uint64_t>(*subscribeUpdate.forward)});
    if (subscribeUpdate.subscriberPriority)
        update.parameters.push_back({moq::ParameterType::SUBSCRIBER_PRIORITY, uint64_t{*subscribeUpdate.subscriberPriority}});
    if (subscribeUpdate.newGroup)
        update.parameters.push_back({moq::ParameterType::NEW_GROUP_REQUEST, *subscribeUpdate.newGroup});
    if (!sendMessage(pending->streamId, {Type::REQUEST_UPDATE, std::move(update)}, false))
        return false;
    requests_.markUpdateSent(id);
    return true;
}

void Session::handleRequestUpdate(uint64_t id, StreamId stream, const moq::Update& wire)
{
    auto sub = subTracks_.find(id);
    auto reject = [&](Error code) {
        reply(id, {Type::REQUEST_ERROR, moq::RequestError{code, 0, {}, std::nullopt}});
        if (sub != subTracks_.end()) {
            PublishDone done{};
            done.requestId = id;
            done.statusCode = PublishDoneStatusCode::UPDATE_FAILED;
            sendPublishDone(sub->second.fullTrackName, done);
            onUnsubscribe(UnSubscribe{id});
        }
        else {
            transport_->sendStream(connId_, stream, nullptr, 0, true);
            endRequest(stream);
        }
    };
    if (!checkTokens(wire.parameters, reject))
        return;
    if (!wire.parameters.empty() &&
        std::all_of(wire.parameters.begin(), wire.parameters.end(), [](const auto& p) { return p.type == P::AUTHORIZATION_TOKEN; })) {
        reply(id, {Type::REQUEST_OK, moq::RequestOk{}});
        return;
    }
    if (sub != subTracks_.end())
        return updateSubscription(id, wire, sub->second, reject);
    if (auto fetch = fetches_.find(id); fetch != fetches_.end() && fetch->second.direction == FetchDirection::Send)
        return updateFetch(id, wire.parameters, fetch->second.fullTrackName, reject);
    if (auto ns = subNamespaces_.find(id); ns != subNamespaces_.end() && signalObserver_)
        return updateNamespace(id, wire.parameters, ns->second, reject);
    reject(Error::NOT_SUPPORTED);
}

void Session::updateSubscription(uint64_t id, const moq::Update& wire, TrackSubscription& state, const RejectRequest& reject)
{
    SubscribeUpdate update;
    update.requestId = wire.requestId;
    update.subscriptionRequestId = id;
    update.filters = state.filters;
    if (!readSubscriptionUpdate(wire.parameters, update, reject))
        return;
    if (update.fill && !admitResource())
        return;
    state.filters = update.filters;
    onSubscribeUpdate(update);
    moq::RequestOk ok;
    if ((update.filter || update.fill) && signalObserver_) {
        auto current = subTracks_.find(id);
        if (current != subTracks_.end()) {
            if (auto status = signalObserver_->trackStatus(current->second.fullTrackName))
                ok.largest = status->largest;
        }
    }
    reply(id, {Type::REQUEST_OK, std::move(ok)});
}

void Session::updateNamespace(uint64_t id, const moq::Parameters& parameters, PubSubInfo& state, const RejectRequest& reject)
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
        signalObserver_->onUnsubscribeNamespace(this, oldPrefix, id);
        subNamespaces_.erase(id);
        registerNamespaceSubscription(next);
        return;
    }
    state.forward = next.forward;
    state.filters = std::move(next.filters);
    reply(id, {Type::REQUEST_OK, moq::RequestOk{}});
}

void Session::updateFetch(uint64_t id, const moq::Parameters& parameters, const FullTrackName& name, const RejectRequest& reject)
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
    if (priority && (!signalObserver_ || !signalObserver_->onFetchPriority(this, name, id, *priority))) {
        reject(Error::INTERNAL_ERROR);
        return;
    }
    reply(id, {Type::REQUEST_OK, moq::RequestOk{}});
}

/* ==================== media ==================== */

Session::ReceivedMedia* Session::acceptMediaStream(MediaStreamContext context)
{
    if (!acceptInput(context.beforeSetup))
        return nullptr;
    auto& stream = mediaStreams_[context.id];
    return stream.state == ReceivedMedia::State::Receiving ? &stream : nullptr;
}

Session::PublishAliasInstance* Session::findPublication(uint64_t alias, std::optional<uint64_t> publicationId)
{
    auto it = pubByAlias_.find(alias);
    if (it == pubByAlias_.end() || (publicationId && it->second.publicationId != *publicationId))
        return nullptr;
    return &it->second;
}

std::shared_ptr<Track> Session::findTrackByAlias(TrackAlias alias, const ReceivedMedia* stream)
{
    if (!stream || !stream->publicationId || stream->alias != alias.value)
        return nullptr;
    auto* binding = findPublication(alias.value, stream->publicationId);
    return binding ? binding->track : nullptr;
}

void Session::onSubgroupBegin(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupOptions& options, uint64_t publicationId)
{
    auto* stream = acceptMediaStream(context);
    if (!stream || stream->publicationId)
        return;
    const auto alias = subgroup.trackAlias.value;
    auto* binding = findPublication(alias, publicationId);
    if (!binding || binding->draining) {
        stream->state = ReceivedMedia::State::Ignored;
        return;
    }

    stream->alias = alias;
    stream->publicationId = publicationId;
    ++binding->startedStreamCount;
    ++binding->openStreamCount;
    MOQ_LOG_DEBUG("{}[onSubgroupBegin] {}", logPrefix_, subgroup.logString());
    const bool allStarted = binding->hasStartedAllStreams();
    binding->track->onSubgroupBegin(subgroup, options);
    if (allStarted)
        finishPublishIfReady(alias, publicationId);
}

void Session::onObjectHeader(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream))
        track->onObjectHeader(subgroup, object);
}

void Session::onObjectStatus(MediaStreamContext context, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream))
        track->onObjectStatus(subgroup, object);
}

void Session::onObjectPayload(MediaStreamContext context,
                              const SubgroupHeader& subgroup,
                              const SubgroupObjectHeader& object,
                              const uint8_t* data,
                              size_t size,
                              bool complete,
                              bool fin)
{
    const auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream))
        track->onObjectPayload(subgroup, object, data, size, complete, fin);
}

void Session::onEndOfStream(MediaStreamContext context, const SubgroupHeader& subgroup)
{
    auto* stream = acceptMediaStream(context);
    if (auto track = findTrackByAlias(subgroup.trackAlias, stream)) {
        stream->state = ReceivedMedia::State::Finished;
        const auto ended = *stream;
        track->onEndOfStream(subgroup);
        retireMediaStream(ended);
    }
}

void Session::onObjectDatagram(const DatagramObjectHeader& header,
                               const uint8_t* data,
                               size_t size,
                               std::optional<uint64_t> publicationId,
                               bool beforeSetup)
{
    if (!connectionAlive_)
        return;
    if (connectionType_ == ConnectionType::WebSocket && (beforeSetup || !isSetupOk())) {
        closeConnection("websocket_before_setup", 4001);
        return;
    }
    // A preceding PUBLISH may have bound the alias while this datagram was queued.
    if (auto* binding = findPublication(header.trackAlias.value, publicationId)) {
        MOQ_LOG_DEBUG("{}[onObjectDatagram] {} sz:{}", logPrefix_, header.logString(), size);
        binding->track->onDatagram(header, data, size);
    }
}

void Session::retireMediaStream(const ReceivedMedia& stream)
{
    if (!stream.publicationId)
        return;
    auto* binding = findPublication(stream.alias, stream.publicationId);
    if (!binding)
        return;
    --binding->openStreamCount;
    if (binding->canFinish())
        finishPublishIfReady(stream.alias, *stream.publicationId);
}

void Session::finishPublishIfReady(uint64_t alias, uint64_t publicationId)
{
    auto* binding = findPublication(alias, publicationId);
    if (!signalObserver_ || !binding || !binding->publishDone)
        return;
    auto pub = pubTracks_.find(binding->requestId);
    if (pub == pubTracks_.end())
        return;
    const auto done = *binding->publishDone;
    const auto name = pub->second.fullTrackName;
    if (!binding->draining) {
        binding->draining = true;
        signalObserver_->onPublishDraining(this, name, done);
        binding = findPublication(alias, publicationId);
    }
    if (binding && binding->canFinish() && signalObserver_->onPublishDone(this, name, done) == RequestErrorCode::NO_ERROR)
        clearPublication(done.requestId);
}

int Session::relaySubgroupBegin(const SubgroupHeader& subgroup)
{
    return hasConnection() ? std::max<ssize_t>(0, transport_->relaySubgroupBegin(connId_, subgroup)) : 0;
}

int Session::relayObjectHeader(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    return hasConnection() ? std::max<ssize_t>(0, transport_->relayObjectHeader(connId_, subgroup, object)) : 0;
}

int Session::relayObjectStatus(const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    return hasConnection() ? std::max<ssize_t>(0, transport_->relayObjectStatus(connId_, subgroup, object)) : 0;
}

int Session::relayObjectPayload(const SubgroupHeader& subgroup, const uint8_t* bytes, size_t size, bool fin)
{
    return hasConnection() ? std::max<ssize_t>(0, transport_->relayObjectPayload(connId_, subgroup, bytes, size, fin)) : 0;
}

int Session::relayEndOfStream(const SubgroupHeader& subgroup)
{
    if (!hasConnection())
        return 0;
    const auto sent = transport_->relayEndOfStream(connId_, subgroup);
    if (subgroup.deadline != moq::Clock::time_point::max()) {
        const auto delay = std::chrono::ceil<std::chrono::milliseconds>(subgroup.deadline - moq::Clock::now());
        const auto expire = [subgroup](Session& session) {
            if (session.hasConnection())
                session.transport_->expireSubgroup(session.connId_, subgroup);
        };
        if (delay.count() <= 0 || !scheduleOnReactor(delay, expire))
            expire(*this);
    }
    return std::max<ssize_t>(0, sent);
}

int Session::relayDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    return hasConnection() && transport_->relayDatagram(connId_, header, payload, size) > 0 ? size : 0;
}

bool Session::bindFetchTrack(uint64_t requestId, const FullTrackName& name, std::weak_ptr<Track> track, FetchDirection direction)
{
    if (track.expired())
        return false;
    return fetches_.try_emplace(requestId, FetchContext{name, std::move(track), direction}).second;
}

const Session::FetchContext* Session::findFetchContext(uint64_t requestId, FetchDirection direction) const
{
    auto it = fetches_.find(requestId);
    return it != fetches_.end() && it->second.direction == direction ? &it->second : nullptr;
}

std::shared_ptr<Track> Session::findTrackByFetchRequestId(uint64_t requestId, FetchDirection direction)
{
    const auto* fetch = findFetchContext(requestId, direction);
    if (!fetch)
        return {};
    auto track = fetch->track.lock();
    if (!track)
        clearFetchContext(requestId, direction);
    return track;
}

void Session::clearFetchContext(uint64_t requestId, FetchDirection direction)
{
    auto it = fetches_.find(requestId);
    if (it == fetches_.end() || it->second.direction != direction)
        return;
    if (direction == FetchDirection::Receive && hasConnection())
        transport_->setFetchDescending(connId_, requestId, false);
    fetches_.erase(it);
    // A Fill can share the live subscription's request stream.
    if (subTracks_.count(requestId))
        return;
    const auto request = requests_.cancelRequest(requestId);
    if (request.streamId && hasConnection() && transport_->sendStream(connId_, request.streamId, nullptr, 0, true) < 0)
        transport_->closeStream(connId_, request.streamId);
}

Session::ReceivedMedia* Session::acceptFetchStream(MediaStreamContext context)
{
    auto* stream = acceptMediaStream(context);
    return stream && !stream->publicationId ? stream : nullptr;
}

void Session::onFetchStreamBegin(MediaStreamContext context, uint64_t requestId)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->onFetchStreamBegin(this, requestId, context.id);
    else
        MOQ_LOG_WARN("{}[onFetchStreamBegin] requestId:{} has no Track route", logPrefix_, requestId);
}

void Session::onFetchObjectHeader(MediaStreamContext context, uint64_t requestId, const FetchObjectHeader& object)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->onFetchObjectHeader(this, requestId, context.id, object);
}

void Session::onFetchObjectStatus(MediaStreamContext context, uint64_t requestId, const FetchObjectHeader& object)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->onFetchObjectStatus(this, requestId, context.id, object);
}

void Session::onFetchObjectPayload(MediaStreamContext context,
                                   uint64_t requestId,
                                   const FetchObjectHeader& object,
                                   const uint8_t* data,
                                   size_t size,
                                   bool complete,
                                   bool fin)
{
    if (!acceptFetchStream(context))
        return;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->onFetchObjectPayload(this, requestId, context.id, object, data, size, complete, fin);
}

void Session::onFetchStreamEnd(MediaStreamContext context, uint64_t requestId)
{
    auto* stream = acceptFetchStream(context);
    if (!stream)
        return;
    stream->state = ReceivedMedia::State::Finished;
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Receive))
        track->onFetchStreamEnd(this, requestId, context.id);
}

void Session::onFetchStreamInterrupted(StreamId, uint64_t requestId)
{
    const auto* fetch = findFetchContext(requestId, FetchDirection::Receive);
    if (!connectionAlive_ || !signalObserver_ || !fetch)
        return;
    RequestError error;
    error.requestId = requestId;
    error.errorCode = RequestErrorCode::INTERNAL_ERROR;
    error.reasonPhrase = "Fetch response stream closed before FIN";
    // A reset can arrive either before or after FETCH_OK removed the pending request.
    const auto name = fetch->fullTrackName;
    clearFetchContext(requestId, FetchDirection::Receive);
    signalObserver_->onFetchError(this, name, error);
}

void Session::onFetchSendResult(uint64_t requestId, bool success)
{
    if (auto track = findTrackByFetchRequestId(requestId, FetchDirection::Send))
        track->onFetchSendResult(this, requestId, success);
}

bool Session::relayFetchStreamBegin(uint64_t requestId)
{
    return hasConnection() && findFetchContext(requestId, FetchDirection::Send) && transport_->relayFetchStreamBegin(connId_, requestId) > 0;
}

int Session::relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& objectHeader)
{
    return hasConnection() ? transport_->relayFetchObjectHeader(connId_, requestId, objectHeader) : -1;
}

int Session::relayFetchObjectStatus(uint64_t requestId, const FetchObjectHeader& objectHeader)
{
    return relayFetchObjectHeader(requestId, objectHeader);
}

int Session::relayFetchObjectPayload(uint64_t requestId, const FetchObjectHeader&, const uint8_t* payload, size_t size, bool, bool streamEof)
{
    return hasConnection() ? transport_->relayFetchObjectPayload(connId_, requestId, payload, size, streamEof) : -1;
}

bool Session::relayFetchStreamEnd(uint64_t requestId)
{
    return hasConnection() && transport_->relayFetchStreamEnd(connId_, requestId) > 0;
}

void Session::abortFetchStream(uint64_t requestId, ResetStreamErrorCode reason)
{
    if (connectionAlive_)
        transport_->relayFetchAbort(connId_, requestId, static_cast<uint64_t>(reason));
}

void Session::clearNamespaceSubscription(uint64_t requestId)
{
    subNamespaces_.erase(requestId);
}

void Session::clearPublication(uint64_t requestId)
{
    pubTracks_.erase(requestId);
}

void Session::clearSubscription(uint64_t requestId)
{
    requests_.cancelRequest(requestId);
    auto sub = subTracks_.find(requestId);
    if (sub == subTracks_.end())
        return;
    if (connectionAlive_ && sub->second.downstreamAlias)
        transport_->releaseSubgroups(connId_, sub->second.downstreamAlias->value);
    subTracks_.erase(sub);
}

void Session::clearResources()
{
    MOQ_LOG_INFO("{}[clearResources] start", logPrefix_);
    if (signalObserver_)
        signalObserver_->onSessionClosing(this);
    auto subscriptions = requests_.clear();
    if (signalObserver_) {
        for (const auto& pending : subscriptions)
            signalObserver_->onSubscribeError(this, pending.subscribe.fullTrackName, RequestErrorCode::TRACK_NOT_EXIST);
    }
    authTokens_ = {};
    pubTracks_.clear();
    subTracks_.clear();
    fetches_.clear();
    pubNamespaces_.clear();
    subNamespaces_.clear();
    MOQ_LOG_INFO("{}[clearResources] end", logPrefix_);
}
