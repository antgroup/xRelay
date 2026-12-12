// SPDX-License-Identifier: MIT
#include "MoqSession.h"
#include "CJsonObject.hpp"
#include "MoqCallback.h"
#include "MoqLogger.h"
#include "MoqMessage.h"
#include "MoqRelay.h"
#include "MoqStream.h"
#include "MoqTrack.h"
#include "MoqUtil.h"
#include "spdlog/spdlog.h"
#include "util/Util.h"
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

bool hasRangeFilter(const moq::Parameters& parameters)
{
    return std::any_of(parameters.begin(), parameters.end(), [](const auto& p) { return moq::isRangeFilter(p.type); });
}

bool unsupportedProperties(const moq::Properties& properties)
{
    return std::any_of(properties.begin(), properties.end(), [](const auto& p) { return p.type >= 0x4000 && p.type <= 0x7fff; });
}

}  // namespace

MoqSession::MoqSession(uint64_t sessionId,
                       const RelayConfig& c,
                       SessionRole localRole,
                       RequestScheduler requestScheduler,
                       RequestExecutor requestExecutor)
    : config_(c), requestId_(localRole == SessionRole::Server ? 1 : 0), requestScheduler_(std::move(requestScheduler)),
      requestExecutor_(std::move(requestExecutor)), localRole_(localRole), bizSession_(*this)
{
    msgWriter_ = std::make_unique<MoqMsgWriter>();
    sessionId_ = sessionId;

    updateLogPrefix();
    sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
}

MoqSession::~MoqSession()
{
    MOQ_LOG_INFO("{}[~MoqSession] deconstructor begin", logPreffix_);
    sObs_ = nullptr;
    channelMap_.clear();
    recvStreams_.clear();
    trackFetchMap_.clear();

    // Connections are closed by the xquic onConnectionDestroy callback or an explicit session closeConnection call.
    connectionAlive_ = false;
    MOQ_LOG_INFO("{}[~MoqSession] deconstructor end", logPreffix_);
}

void MoqSession::clearTrack()
{
    MOQ_LOG_INFO("{}[clearTrack] start", logPreffix_);
    if (sObs_) {
        sObs_->clearTrack(this);
        for (const auto& pending : requests_.takePendingIf([](const auto& context) { return std::holds_alternative<SubscribeContext>(context); })) {
            sObs_->onSubscribeError(this, std::get<SubscribeContext>(pending.context).subscribe.fullTrackName, RequestErrorCode::TRACK_NOT_EXIST);
        }
    }
    requestStreams_.clear();
    streamRequests_.clear();
    pendingUpdates_.clear();
    authTokens_ = {};
    peerRequestRanges_.clear();
    pubNodeMap_.clear();
    subNodeMap_.clear();
    fetchNodeMap_.clear();
    trackFetchMap_.clear();
    pubNamespaceMap_.clear();
    subNamespaceMap_.clear();
    MOQ_LOG_INFO("{}[clearTrack] end", logPreffix_);
}

void MoqSession::closeConnection(const std::string& reason, uint16_t closeCode)
{
    closeReasonCode_ = reason;
    status_ = SessionStatusClosed;
    bizSession_.onSessionClosing();
    MOQ_LOG_INFO("{}[closeConnection] reason={}", logPreffix_, reason);
    if (connectionAlive_) {
        qService_->closeConnection(connId_, closeCode);
        connectionAlive_ = false;
        MOQ_LOG_INFO("{}[closeConnection] close", logPreffix_);
    }
}

void MoqSession::attachConnection(QService* service, uint64_t connId, ConnectionType type)
{
    qService_ = service;
    connId_ = connId;
    connectionType_ = type;
    connectionAlive_ = true;
}

void MoqSession::detachConnection()
{
    connectionAlive_ = false;
    status_ = SessionStatusClosed;
    sendControlId_ = receiveControlId_ = 0;
    peerGoingAway_ = false;
    bizSession_.onDetached();
    bidiChannelVersion_ = 0;
}

void MoqSession::setSignalObserver(MoqSessionSignalObserver* obs)
{
    sObs_ = obs;
}

void MoqSession::sendSetup()
{
    sendControlId_ = qService_->openStream(connId_, MCUniStream);
    if (!sendControlId_ || !sendNative(sendControlId_,
                                       {moq::Type::SETUP, moq::Setup{{{4, moq::AuthTokenCache::capacity},
                                                                      {6, moq::kMaxFilterRanges},
                                                                      {7, std::string("xRelay")},
                                                                      {PARAM_KEY_BIDI_CHANNEL, BIDI_CHANNEL_VERSION}}}},
                                       false))
        closeConnection("setup_send_failed");
}

bool MoqSession::acceptPeerRequest(uint64_t requestId)
{
    // Independent QUIC streams can arrive out of order. Keep inclusive ranges
    // of client sequence numbers so completed IDs cannot be replayed.
    const uint64_t sequence = requestId >> 1;
    auto next = peerRequestRanges_.upper_bound(sequence);
    auto prev = next == peerRequestRanges_.begin() ? peerRequestRanges_.end() : std::prev(next);
    if ((requestId & 1) || (prev != peerRequestRanges_.end() && prev->second >= sequence)) {
        closeConnection("invalid_request_id");
        return false;
    }
    uint64_t last = sequence;
    if (next != peerRequestRanges_.end() && next->first == sequence + 1) {
        last = next->second;
        peerRequestRanges_.erase(next);
    }
    if (prev != peerRequestRanges_.end() && prev->second + 1 == sequence)
        prev->second = last;
    else
        peerRequestRanges_.emplace(sequence, last);
    if (peerRequestRanges_.size() > static_cast<size_t>(config_.maxSessionResources_)) {
        closeConnection("resource_limit");
        return false;
    }
    return true;
}

bool MoqSession::sendNative(StreamId stream, const moq::Message& message, bool fin)
{
    if (!hasConnection())
        return false;
    auto n = moq::encodeMessage(sendBuffer_.get(), sendBufferSize_, message);
    if (!n && sendBufferSize_ < UINT16_MAX + 11u) {
        sendBufferSize_ = UINT16_MAX + 11u;
        sendBuffer_ = std::make_unique<uint8_t[]>(sendBufferSize_);
        n = moq::encodeMessage(sendBuffer_.get(), sendBufferSize_, message);
    }
    if (n && qService_->sendStream(connId_, stream, sendBuffer_.get(), n, fin) == static_cast<ssize_t>(n))
        return true;
    qService_->closeStream(connId_, stream);
    return false;
}

bool MoqSession::includeProperties(uint64_t requestId) const
{
    auto it = requestStreams_.find(requestId);
    return it == requestStreams_.end() || it->second.includeProperties;
}

void MoqSession::forgetNative(uint64_t requestId)
{
    auto it = requestStreams_.find(requestId);
    if (it == requestStreams_.end())
        return;
    streamRequests_.erase(it->second.id);
    requestStreams_.erase(it);
    pendingUpdates_.erase(requestId);
}

bool MoqSession::openNativeRequest(uint64_t id, const moq::Message& message)
{
    const auto stream = hasConnection() && !goingAway_ && !peerGoingAway_ ? qService_->openStream(connId_, MCBidiStream) : 0;
    if (!stream || !sendNative(stream, message, false)) {
        requests_.take(id);
        return false;
    }
    requestStreams_.emplace(id, RequestStream{stream});
    streamRequests_.emplace(stream, id);
    return true;
}

void MoqSession::abortNativeRequest(uint64_t id)
{
    auto it = requestStreams_.find(id);
    if (it == requestStreams_.end())
        return;
    auto stream = it->second.id;
    forgetNative(id);
    if (hasConnection())
        qService_->closeStream(connId_, stream);
}

bool MoqSession::replyNative(uint64_t requestId, const moq::Message& message, bool fin)
{
    auto it = requestStreams_.find(requestId);
    if (it == requestStreams_.end())
        return false;
    const bool sent = sendNative(it->second.id, message, fin);
    if (fin)
        forgetNative(requestId);
    return sent;
}

void MoqSession::closeNativeRequest(StreamId stream)
{
    auto it = streamRequests_.find(stream);
    if (it == streamRequests_.end())
        return;
    const auto id = it->second;
    const auto request = requestStreams_.at(id);
    const bool reissue = request.reissueOnClose && !request.sentGoAway;
    forgetNative(id);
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
    else if (auto fetch = fetchNodeMap_.find(id); fetch != fetchNodeMap_.end()) {
        if (trackFetchMap_.count(id)) {
            const auto name = fetch->second;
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

bool MoqSession::checkTokens(const moq::Parameters& parameters, const std::function<void(moq::RequestErrorCode)>& reject)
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

void MoqSession::handleMoqMessage(StreamId stream, const moq::Message& message)
{
    if (!connectionAlive_)
        return;
    if (message.type == moq::Type::SETUP) {
        if (isSetupOk()) {
            closeConnection("duplicate_setup");
            return;
        }
        std::vector<std::string_view> tokens;
        for (const auto& option : std::get<moq::Setup>(message.body).options) {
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
        receiveControlId_ = stream;
        status_ = SessionStatusSetupOk;
        qService_->setSessionReady(connId_);
        if (sObs_)
            sObs_->onClientSetup(this);
        return;
    }
    if (message.type == moq::Type::GOAWAY) {
        if (stream == receiveControlId_)
            peerGoingAway_ = true;
        else if (auto it = streamRequests_.find(stream); it != streamRequests_.end() && !goingAway_ && !peerGoingAway_) {
            const auto id = it->second;
            // Reset and replacement can arrive out of order on independent streams.
            // Wait for the transport close before opening another subscription or offer.
            if ((id & 1) && !trackFetchMap_.count(id)) {
                requestStreams_.at(id).reissueOnClose = true;
                qService_->closeStream(connId_, stream, static_cast<uint64_t>(ResetStreamErrorCode::CANCELLED));
            }
            else
                handleRequestGoAway(id, std::get<moq::GoAway>(message.body));
        }
        return;
    }
    using Type = moq::Type;
    if (message.type == Type::SUBSCRIBE_OK || message.type == Type::FETCH_OK || message.type == Type::REQUEST_UPDATE ||
        message.type == Type::PUBLISH_DONE || message.type == Type::REQUEST_OK || message.type == Type::REQUEST_ERROR ||
        message.type == Type::PUBLISH_STATE_NOTIFY)
        handleNativeFollowup(stream, message);
    else
        handleNativeRequest(stream, message);
}

void MoqSession::handleNativeResponse(uint64_t id, const moq::Message& message)
{
    using Type = moq::Type;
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
        const auto stream = requestStreams_.at(id).id;
        forgetNative(id);
        qService_->sendStream(connId_, stream, nullptr, 0, true);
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
    using Type = moq::Type;
    using P = moq::ParameterType;
    const auto it = streamRequests_.find(stream);
    if (message.type == Type::REQUEST_UPDATE && !acceptPeerRequest(std::get<moq::Update>(message.body).requestId))
        return;
    if (it == streamRequests_.end() || requestStreams_.at(it->second).reissueOnClose)
        return;  // Already rejected, completed or being migrated.
    const auto id = it->second;
    if (message.type == Type::SUBSCRIBE_OK || message.type == Type::FETCH_OK ||
        ((message.type == Type::REQUEST_OK || message.type == Type::REQUEST_ERROR) && (!pendingUpdates_.count(id) || requests_.find(id)))) {
        handleNativeResponse(id, message);
        return;
    }
    if (message.type == Type::PUBLISH_DONE) {
        const auto& wire = std::get<moq::PublishDone>(message.body);
        PublishDone done{};
        done.requestId = id;
        done.statusCode = static_cast<PublishDoneStatusCode>(wire.status);
        done.streamCount = wire.streamCount;
        done.reasonPhrase = wire.reason;
        forgetNative(id);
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
    if (message.type == Type::PUBLISH_STATE_NOTIFY || message.type == Type::REQUEST_OK) {
        const auto& parameters =
            message.type == Type::REQUEST_OK ? std::get<moq::RequestOk>(message.body).parameters : std::get<moq::Parameters>(message.body);
        auto pub = pubNodeMap_.find(id);
        if (pub != pubNodeMap_.end() && sObs_) {
            for (const auto& p : parameters)
                if (p.type == P::LARGEST_OBJECT)
                    sObs_->onPublisherLocation(this, pub->second.fullTrackName, id, std::get<AbsoluteLocation>(p.value));
        }
        if (message.type != Type::REQUEST_OK)
            return;
        auto pending = pendingUpdates_.extract(id);
        if (pending.empty())
            return;
        auto& next = pending.mapped();
        // Objects or a publisher notification may have satisfied the queued request.
        if (next.newGroup.value_or(0) && pub != pubNodeMap_.end() && sObs_) {
            const auto status = sObs_->trackStatus(pub->second.fullTrackName);
            if (status && std::any_of(status->parameters.begin(), status->parameters.end(), [&](const auto& p) {
                    return p.type == P::LARGEST_OBJECT && std::get<AbsoluteLocation>(p.value).group >= *next.newGroup;
                }))
                next.newGroup.reset();
        }
        if (next.forward || next.newGroup || next.subscriberPriority)
            sendRequestUpdate(std::move(next));
        return;
    }

    const auto& wire = std::get<moq::Update>(message.body);
    auto sub = subNodeMap_.find(id);
    using Error = moq::RequestErrorCode;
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
    if (sub == subNodeMap_.end()) {
        if (auto fetch = fetchNodeMap_.find(id); fetch != fetchNodeMap_.end() && !trackFetchMap_.count(id)) {
            std::optional<uint8_t> priority;
            for (const auto& p : wire.parameters) {
                if (p.type == P::SUBSCRIBER_PRIORITY)
                    priority = std::get<uint64_t>(p.value);
                else if (p.type != P::AUTHORIZATION_TOKEN) {
                    reject(Error::NOT_SUPPORTED);
                    return;
                }
            }
            if (priority && (!sObs_ || !sObs_->onFetchPriority(this, fetch->second, id, *priority))) {
                reject(Error::INTERNAL_ERROR);
                return;
            }
            replyNative(id, {Type::REQUEST_OK, moq::RequestOk{}});
            return;
        }
        auto ns = subNamespaceMap_.find(id);
        if (ns == subNamespaceMap_.end() || !sObs_) {
            reject(Error::NOT_SUPPORTED);
            return;
        }
        auto& state = ns->second;
        const auto oldPrefix = state.fullTrackName.trackNamespace;
        SubscribeNamespace next{id, oldPrefix, {}, state.discoveryOnly, state.forward, state.filters};
        for (const auto& p : wire.parameters) {
            if (p.type == P::TRACK_NAMESPACE_PREFIX)
                next.trackNamespacePrefix = std::get<TrackNamespace>(p.value);
            else if (!state.discoveryOnly && p.type == P::FORWARD)
                next.forward = std::get<uint64_t>(p.value) != 0;
            else if (p.type != P::AUTHORIZATION_TOKEN && (state.discoveryOnly || p.type != P::TRACK_PROPERTY_FILTER)) {
                reject(Error::NOT_SUPPORTED);
                return;
            }
        }
        if (!moq::applyRangeFilters(wire.parameters, next.filters, true)) {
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
            sObs_->onSubscribeNamespace(this, next);
            return;
        }
        state.forward = next.forward;
        state.filters = std::move(next.filters);
        replyNative(id, {Type::REQUEST_OK, moq::RequestOk{}});
        return;
    }
    SubscribeUpdate update;
    update.requestId = wire.requestId;
    update.subscriptionRequestId = id;
    update.changeFilters = hasRangeFilter(wire.parameters);
    update.filters = sub->second.filters;
    if (!moq::applyRangeFilters(wire.parameters, update.filters, true)) {
        reject(Error::INVALID_FILTER);
        return;
    }
    for (const auto& p : wire.parameters) {
        if (p.type == P::AUTHORIZATION_TOKEN || (moq::isRangeFilter(p.type) && p.type != P::TRACK_PROPERTY_FILTER))
            continue;
        switch (p.type) {
            case P::OBJECT_DELIVERY_TIMEOUT:
                update.timeouts.object = std::get<uint64_t>(p.value);
                break;
            case P::SUBGROUP_DELIVERY_TIMEOUT:
                update.timeouts.subgroup = std::get<uint64_t>(p.value);
                break;
            case P::FILL_PARAMETERS: {
                const auto result = moq::decodeFill(std::get<std::string>(p.value), update.filters, update.fill.emplace());
                if (result == moq::FillResult::Malformed) {
                    closeConnection("invalid_fill_parameters", static_cast<uint16_t>(ErrorCode::PROTOCOL_VIOLATION));
                    return;
                }
                if (result == moq::FillResult::InvalidFilter) {
                    reject(Error::INVALID_FILTER);
                    return;
                }
                break;
            }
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
                if (update.filter) {
                    reject(Error::INVALID_FILTER);
                    return;
                }
                update.filter = std::get<moq::LocationFilter>(p.value);
                if (update.filter->kind == moq::LocationFilter::Kind::AbsoluteRange && update.filter->end < update.filter->start) {
                    reject(Error::INVALID_FILTER);
                    return;
                }
                break;
            default:
                reject(hasRangeFilter(wire.parameters) ? Error::INVALID_FILTER : Error::NOT_SUPPORTED);
                return;
        }
    }
    if (update.fill && !admitResource())
        return;
    sub->second.filters = update.filters;
    onSubscribeUpdate(update);
    moq::RequestOk ok;
    if ((update.filter || update.fill) && sObs_) {
        if (auto status = sObs_->trackStatus(sub->second.fullTrackName))
            ok.parameters = std::move(status->parameters);
    }
    replyNative(id, {Type::REQUEST_OK, std::move(ok)});
}

void MoqSession::handleNativeRequest(StreamId stream, const moq::Message& message)
{
    using Type = moq::Type;
    using P = moq::ParameterType;
    using Error = moq::RequestErrorCode;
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
    const bool withProperties = std::none_of(parameters.begin(), parameters.end(),
                                             [](const auto& p) { return p.type == P::INCLUDE_PROPERTIES && std::get<uint64_t>(p.value) == 0; });
    if (publish && unsupportedProperties(publish->properties)) {
        reject(Error::UNSUPPORTED_EXTENSION);
        return;
    }
    moq::Filters filters;
    if (!moq::applyRangeFilters(parameters, filters)) {
        reject(Error::INVALID_FILTER);
        return;
    }
    if (goingAway_ || peerGoingAway_) {
        reject(Error::GOING_AWAY);
        return;
    }
    if (const auto* request = std::get_if<moq::NamespaceRequest>(&message.body)) {
        const auto& prefix = request->prefix;
        if (prefix.size() && prefix[0] == ".session") {
            reject(Error::DOES_NOT_EXIST);
            return;
        }
        bool forward = true;
        for (const auto& p : request->parameters) {
            if (p.type == P::AUTHORIZATION_TOKEN || p.type == P::INCLUDE_PROPERTIES || moq::isRangeFilter(p.type))
                continue;
            if (p.type != P::FORWARD) {
                reject(Error::NOT_SUPPORTED);
                return;
            }
            forward = std::get<uint64_t>(p.value) != 0;
        }
        const bool discovery = message.type == Type::SUBSCRIBE_NAMESPACE;
        if (message.type != Type::PUBLISH_NAMESPACE && overlapsNamespace(prefix, discovery, id)) {
            reject(Error::PREFIX_OVERLAP);
            return;
        }
        requestStreams_.emplace(id, RequestStream{stream, withProperties});
        streamRequests_.emplace(stream, id);
        if (message.type == Type::PUBLISH_NAMESPACE)
            onPublishNamespace({id, prefix, {}});
        else
            onSubscribeNamespace({id, prefix, {}, discovery, forward, filters});
        return;
    }
    const auto& wire = *track;
    const auto& ns = wire.name.trackNamespace.trackNamespace;
    if (!ns.empty() && ns.front() == ".session") {
        reject(Error::DOES_NOT_EXIST);
        return;
    }
    if (message.type == Type::TRACK_STATUS) {
        auto status = sObs_ ? sObs_->trackStatus(wire.name) : std::nullopt;
        if (status && !withProperties)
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
    if (message.type == Type::SUBSCRIBE &&
        std::any_of(subNodeMap_.begin(), subNodeMap_.end(), [&](const auto& sub) { return sub.second.fullTrackName == wire.name; })) {
        reject(Error::NOT_SUPPORTED);
        return;
    }
    bool forward = true;
    uint8_t priority = 128;
    GroupOrder order = GroupOrder::Default;
    std::optional<AbsoluteLocation> largest;
    uint64_t rendezvousTimeoutMs = 0;
    std::optional<uint64_t> newGroup;
    std::optional<moq::Fill> fill;
    moq::DeliveryTimeouts timeouts;
    std::optional<uint64_t> fillTimeout;
    std::optional<moq::LocationFilter> filter;
    for (const auto& parameter : wire.parameters) {
        if (parameter.type == P::AUTHORIZATION_TOKEN || parameter.type == P::INCLUDE_PROPERTIES || moq::isRangeFilter(parameter.type))
            continue;
        switch (parameter.type) {
            case P::OBJECT_DELIVERY_TIMEOUT:
                timeouts.object = std::get<uint64_t>(parameter.value);
                break;
            case P::SUBGROUP_DELIVERY_TIMEOUT:
                timeouts.subgroup = std::get<uint64_t>(parameter.value);
                break;
            case P::FILL_TIMEOUT:
                fillTimeout = std::get<uint64_t>(parameter.value);
                break;
            case P::FILL_PARAMETERS: {
                const auto result = moq::decodeFill(std::get<std::string>(parameter.value), filters, fill.emplace());
                if (result == moq::FillResult::Malformed) {
                    closeConnection("invalid_fill_parameters", static_cast<uint16_t>(ErrorCode::PROTOCOL_VIOLATION));
                    return;
                }
                if (result == moq::FillResult::InvalidFilter) {
                    reject(Error::INVALID_FILTER);
                    return;
                }
                break;
            }
            case P::FORWARD:
                forward = std::get<uint64_t>(parameter.value) != 0;
                break;
            case P::SUBSCRIBER_PRIORITY:
                priority = std::get<uint64_t>(parameter.value);
                break;
            case P::GROUP_ORDER:
                order = static_cast<GroupOrder>(std::get<uint64_t>(parameter.value));
                break;
            case P::LARGEST_OBJECT:
                largest = std::get<AbsoluteLocation>(parameter.value);
                break;
            case P::RENDEZVOUS_TIMEOUT:
                rendezvousTimeoutMs = std::get<uint64_t>(parameter.value);
                break;
            case P::NEW_GROUP_REQUEST:
                newGroup = std::get<uint64_t>(parameter.value);
                break;
            case P::LOCATION_FILTER:
                if (filter) {
                    reject(Error::INVALID_FILTER);
                    return;
                }
                filter = std::get<moq::LocationFilter>(parameter.value);
                if (filter->kind == moq::LocationFilter::Kind::AbsoluteRange && filter->end < filter->start) {
                    reject(Error::INVALID_FILTER);
                    return;
                }
                if (publish && filter->kind != moq::LocationFilter::Kind::None) {
                    reject(Error::NOT_SUPPORTED);
                    return;
                }
                break;
            default:
                reject(Error::NOT_SUPPORTED);
                return;
        }
    }
    requestStreams_.emplace(id, RequestStream{stream, withProperties});
    streamRequests_.emplace(stream, id);
    if (message.type == Type::FETCH) {
        Fetch fetch;
        fetch.requestId = id;
        fetch.subscriberPriority = priority;
        fetch.groupOrder = order;
        fetch.range = {wire.name, {0, 0}, {UINT64_MAX, UINT64_MAX}, filter, filters, std::nullopt, fillTimeout};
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
        pub.groupOrder = order;
        pub.forward = forward;
        pub.largest = largest;
        pub.timeouts = timeouts;
        pub.properties = publish->properties;
        onPublish(pub);
    }
    else {
        Subscribe sub{};
        sub.requestId = id;
        sub.fullTrackName = wire.name;
        sub.groupOrder = order;
        sub.priority = priority;
        sub.forward = forward;
        sub.locType = LocationType::LargestObject;
        sub.filters = filters;
        sub.timeouts = timeouts;
        sub.fill = std::move(fill);
        sub.rendezvousTimeoutMs = rendezvousTimeoutMs;
        sub.newGroup = newGroup;
        if (filter)
            sub.filter = *filter;
        onSubscribe(sub);
    }
}

void MoqSession::handleStreamOpenFailed(StreamId streamId, MCStreamType)
{
    if (!connectionAlive_)
        return;
    if (streamId == sendControlId_)
        closeConnection("control_stream_open_failed");
    else {
        auto stream = streamRequests_.find(streamId);
        if (stream != streamRequests_.end()) {
            auto pending = requests_.find(stream->second);
            if (pending && std::holds_alternative<PublishContext>(pending->context))
                sendPublishSkipped(std::get<PublishContext>(pending->context).publish.fullTrackName);
        }
        closeNativeRequest(streamId);
    }
}

void MoqSession::handleStreamClose(StreamId streamId, const StreamCloseStats&)
{
    if (streamId == sendControlId_ || streamId == receiveControlId_) {
        if (connectionAlive_)
            closeConnection("control_stream_closed");
        return;
    }
    auto it = recvStreams_.find(streamId);
    if (it != recvStreams_.end()) {
        retireMediaStream(it->second);
        recvStreams_.erase(it);
    }
    else {
        closeNativeRequest(streamId);
        bizSession_.handleStreamClose(streamId);
    }
}

void MoqSession::handleFetchStreamInterruption(uint64_t requestId)
{
    auto fetch = fetchNodeMap_.find(requestId);
    if (!connectionAlive_ || !sObs_ || fetch == fetchNodeMap_.end())
        return;
    RequestError error;
    error.requestId = requestId;
    error.errorCode = RequestErrorCode::INTERNAL_ERROR;
    error.reasonPhrase = "Fetch response stream closed before FIN";
    if (requests_.find(requestId).has_value())
        onRequestError(error);
    else
        sObs_->onFetchError(this, fetch->second, error);
}

bool MoqSession::acceptInput(StreamId id, bool beforeSetup)
{
    if (!connectionAlive_)
        return false;
    if (connectionType_ == ConnectionType::WebSocket && beforeSetup) {
        closeConnection("websocket_before_setup", 4001);
        return false;
    }
    return true;
}

void MoqSession::handleBizData(StreamId streamId, const uint8_t* data, size_t len, bool end)
{
    if (!isSetupOk() || !isBidiChannelEnabled()) {
        qService_->closeStream(connId_, streamId);
        return;
    }
    bizSession_.handleStreamCreate(streamId);
    bizSession_.handleStreamData(streamId, data, len, end);
}

void MoqSession::handleMediaEvent(StreamId id, const std::function<void(MoqSession&)>& event)
{
    recvStreams_[id].id = id;
    auto it = recvStreams_.find(id);
    if (it == recvStreams_.end())
        return;
    auto& stream = it->second;
    if (stream.ignored || stream.finished)
        return;
    if (stream.publication && !ownsInboundAlias(stream.alias, *stream.publication))
        return;
    processingMedia_ = &stream;
    event(*this);
    processingMedia_ = nullptr;
    if (stream.publication) {
        if (stream.finished)
            retireMediaStream(stream);
        else
            advancePublication(stream.alias);
    }
}

MoqSession::RequestKey MoqSession::makeTrackRequestKey(const FullTrackName& fullTrackName)
{
    return "track:" + fullTrackName.describe();
}

MoqSession::RequestKey MoqSession::makeUserTrackRequestKey(const FullTrackName& fullTrackName)
{
    return "user:" + logPreffix_ + "|ftn:" + fullTrackName.describe();
}

MoqSession::RequestKey MoqSession::makeFetchRequestKey(uint64_t requestId) const
{
    return "fetch:" + std::to_string(requestId);
}

bool MoqSession::admitResource(std::optional<uint64_t> requestId)
{
    const size_t resources =
        pubNodeMap_.size() + subNodeMap_.size() + pubNamespaceMap_.size() + subNamespaceMap_.size() + fetchNodeMap_.size() + requests_.size();
    if (!isSetupOk())
        return false;
    if (requestId &&
        (pubNodeMap_.count(*requestId) || subNodeMap_.count(*requestId) || subNamespaceMap_.count(*requestId) || fetchNodeMap_.count(*requestId))) {
        closeConnection("duplicate_request_id");
        return false;
    }
    if (resources >= static_cast<size_t>(config_.maxSessionResources_)) {
        closeConnection("resource_limit");
        return false;
    }
    return true;
}

void MoqSession::onPublishNamespace(const PublishNamespace& publishNamespace)
{
    MOQ_LOG_INFO("{}[onPublishNamespace] ns:{}", logPreffix_, publishNamespace.trackNamespace.describe());
    if (!isSetupOk() || !sObs_) {
        return;
    }
    if (!admitResource(publishNamespace.requestId))
        return;
    onPublishNamespaceRestore(publishNamespace, sObs_->onPublishNamespace(this, publishNamespace));
}

void MoqSession::onPublishNamespaceRestore(const PublishNamespace& publishNamespace, RequestErrorCode result)
{
    if (result != RequestErrorCode::NO_ERROR) {
        RequestError error;
        error.requestId = publishNamespace.requestId;
        error.errorCode = result;
        error.reasonPhrase = "publish namespace register rejected";
        sendRequestError(error);
        return;
    }
    if (!isSetupOk() || !hasConnection()) {
        return;
    }
    pubNamespaceMap_.insert_or_assign(publishNamespace.requestId, PubSubInfo{{publishNamespace.trackNamespace, ""}, false});
    PublishNamespaceOk ok;
    ok.requestId = publishNamespace.requestId;
    sendPublishNamespaceOk(ok);
}

void MoqSession::onPublishNamespaceDone(const PublishNamespaceDone& publishNamespaceDone)
{
    MOQ_LOG_INFO("{}[onPublishNamespaceDone] ns:{}", logPreffix_, publishNamespaceDone.trackNamespace.describe());
    if (!isSetupOk() || !sObs_) {
        return;
    }

    bool found = false;
    for (auto it = pubNamespaceMap_.begin(); it != pubNamespaceMap_.end();) {
        if (!(it->second.fullTrackName.trackNamespace == publishNamespaceDone.trackNamespace)) {
            ++it;
            continue;
        }

        found = true;
        const uint64_t requestId = it->first;
        sObs_->onPublishNamespaceDone(this, publishNamespaceDone.trackNamespace, requestId);
        it = pubNamespaceMap_.erase(it);
    }
    if (!found) {
        MOQ_LOG_WARN("{}[onPublishNamespaceDone] namespace was not published, ns:{}", logPreffix_,
                     publishNamespaceDone.trackNamespace.describe());
    }
}

void MoqSession::onPublish(const Publish& publish)
{
    if (!admitResource(publish.requestId))
        return;
    MOQ_LOG_INFO("{}[onPublish] ftn:{} alias:{} tiid:{}", logPreffix_, publish.fullTrackName.describe(), publish.trackAlias.value, publish.tiid);
    MOQ_LOG_DEBUG("[TRACE][ON_PUBLISH] session={} ftn:{} trackName:{} alias:{} — PUBLISH on session", logPreffix_, publish.fullTrackName.describe(),
                  publish.fullTrackName.trackName, publish.trackAlias.value);
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onPublish] status invalid", logPreffix_);
        return;
    }
    if (!sObs_) {
        return;
    }
    Publish normalizedPublish = publish;
    if (!MoqUtil::extractSeqTimestamp(normalizedPublish.params).has_value()) {
        MoqUtil::upsertSeqTimestamp(normalizedPublish.params, MoqUtil::currentTimeMillis());
    }
    MOQ_LOG_INFO("{}[onPublish] calling sObs->onPublish", logPreffix_);
    sObs_->onPublish(this, normalizedPublish);
}

void MoqSession::onPublishRestore(const Publish& publish, RequestErrorCode result, std::shared_ptr<MediaCallback> obs)
{
    MOQ_LOG_INFO("{}[onPublishRestore] ftn:{} alias:{}", logPreffix_, publish.fullTrackName.describe(), publish.trackAlias.value);
    if (result != RequestErrorCode::NO_ERROR || !obs) {
        const RequestErrorCode errorCode = result == RequestErrorCode::NO_ERROR ? RequestErrorCode::INTERNAL_ERROR : result;
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = publish.requestId;
        error.errorCode = errorCode;
        error.reasonPhrase = "publish register rejected";
        sendRequestError(error);
        return;
    }
    if (!isSetupOk() || !hasConnection())
        return;

    const auto publication = ++nextInboundPublication_;
    trackMap_[publish.trackAlias.value] = {obs, publish.tiid, publish.requestId, publication};
    qService_->bindInboundAlias(connId_, publish.trackAlias.value, publication);
    pubNodeMap_.insert_or_assign(publish.requestId, PubSubInfo{publish.fullTrackName, true});

    replyNative(publish.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

TrackAlias MoqSession::downstreamAlias(const FullTrackName& name, uint64_t generation)
{
    auto channel = channelMap_.find(name.describe());
    if (channel != channelMap_.end() && channel->second.generation == generation)
        return channel->second.mockAlias;
    auto pending = requests_.findByKey(makeUserTrackRequestKey(name));
    if (pending) {
        auto* publish = std::get_if<PublishContext>(&pending->context);
        if (publish && publish->generation == generation)
            return publish->publish.trackAlias;
    }
    return TrackAlias(nextTrackAlias_++);
}

bool MoqSession::bindAliasChannel(const FullTrackName& fullTrackName,
                                  const TrackAlias& sourceAlias,
                                  const TrackAlias& mockAlias,
                                  uint64_t requestId,
                                  uint64_t generation)
{
    std::string channelKey = fullTrackName.describe();
    auto channelIt = channelMap_.find(channelKey);
    if (channelIt != channelMap_.end() && channelIt->second.mockAlias != mockAlias) {
        MOQ_LOG_WARN("{}[bindAliasChannel] keep stable alias ftn:{} sourceAlias:{} oldMockAlias:{} newMockAlias:{} requestId:{}", logPreffix_,
                     channelKey, sourceAlias.value, channelIt->second.mockAlias.value, mockAlias.value, requestId);
        return false;
    }

    if (channelIt == channelMap_.end()) {
        channelIt = channelMap_.emplace(channelKey, TrackChannel{}).first;
    }
    else if (channelIt->second.requestId != requestId) {
        subNodeMap_.erase(channelIt->second.requestId);
    }
    channelIt->second.generation = generation;
    channelIt->second.requestId = requestId;
    channelIt->second.mockAlias = mockAlias;
    channelIt->second.trackName = fullTrackName.trackName;
    channelIt->second.tiid = MoqUtil::hash6(channelKey);
    MOQ_LOG_INFO("{}[bindAliasChannel] ftn:{} sourceAlias:{} mockAlias:{} trackId:{} requestId:{} channelMap size:{}", logPreffix_, channelKey,
                 sourceAlias.value, mockAlias.value, fullTrackName.trackName, requestId, channelMap_.size());
    return true;
}

bool MoqSession::scheduleOnReactor(std::chrono::milliseconds delay, std::function<void(MoqSession&)> callback)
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

bool MoqSession::scheduleRequestTimeout(uint64_t requestId, std::chrono::milliseconds timeout)
{
    return scheduleOnReactor(timeout, [requestId](MoqSession& session) { session.onRequestTimeout(requestId); });
}

void MoqSession::onRequestTimeout(uint64_t requestId)
{
    if (auto sub = subNodeMap_.find(requestId); sub != subNodeMap_.end() && sub->second.waitingForPublisher) {
        sendRequestError({requestId, RequestErrorCode::TIMEOUT, "publisher wait expired"});
        onUnSubscribe(UnSubscribe{requestId});
        return;
    }
    auto timedOut = requests_.take(requestId);
    if (!timedOut) {
        return;
    }
    abortNativeRequest(requestId);
    MOQ_LOG_WARN("{}[onRequestTimeout] requestId:{} key:{}", logPreffix_, requestId, timedOut->dedupKey.value_or(""));
    if (const auto* subscribe = std::get_if<SubscribeContext>(&timedOut->context)) {
        if (subscribe->replaces)
            onPublishDone({*subscribe->replaces, PublishDoneStatusCode::GOING_AWAY});
        else if (sObs_)
            sObs_->onSubscribeError(this, subscribe->subscribe.fullTrackName, RequestErrorCode::TIMEOUT);
        return;
    }
    if (const auto* fetch = std::get_if<FetchRequestContext>(&timedOut->context)) {
        RequestError error;
        error.requestId = requestId;
        error.errorCode = RequestErrorCode::TIMEOUT;
        error.reasonPhrase = "upstream FETCH response timeout";
        if (sObs_) {
            sObs_->onFetchError(this, fetch->fetch.range.fullTrackName, error);
        }
        return;
    }
}

void MoqSession::sendPublishSkipped(const FullTrackName& name)
{
    for (const auto& [id, sub] : subNamespaceMap_) {
        const auto& prefix = sub.fullTrackName.trackNamespace;
        if (sub.discoveryOnly || !name.trackNamespace.startsWith(prefix))
            continue;
        const auto& path = name.trackNamespace.trackNamespace;
        FullTrackName suffix;
        suffix.trackNamespace.trackNamespace.assign(path.begin() + prefix.size(), path.end());
        suffix.trackName = name.trackName;
        replyNative(id, {moq::Type::PUBLISH_SKIPPED, std::move(suffix)});
        return;
    }
}

uint64_t MoqSession::sendPublish(Publish publish)
{
    bool withProperties = true;
    for (const auto& [id, sub] : subNamespaceMap_) {
        if (sub.discoveryOnly || !publish.fullTrackName.trackNamespace.startsWith(sub.fullTrackName.trackNamespace))
            continue;
        if (sub.filters && !sub.filters->matches(publish.properties))
            return 0;
        withProperties = includeProperties(id);
        publish.filters = sub.filters;
        publish.forward = sub.forward;
        break;
    }
    for (const auto& [id, sub] : subNodeMap_)
        if (sub.passive && sub.fullTrackName == publish.fullTrackName)
            return 0;
    auto skip = [&]() -> uint64_t {
        sendPublishSkipped(publish.fullTrackName);
        return 0;
    };
    if (!admitResource())
        return skip();
    RequestKey requestKey = makeUserTrackRequestKey(publish.fullTrackName);
    if (requests_.contains(requestKey)) {
        MOQ_LOG_INFO("{}[sendPublish] duplicate pending publish, skip, ftn:{}", logPreffix_, publish.fullTrackName.describe());
        return 0;
    }
    auto sourceSeqTimestampOpt = MoqUtil::extractSeqTimestamp(publish.params);
    uint64_t sourceSeqTimestamp = sourceSeqTimestampOpt.value_or(MoqUtil::currentTimeMillis());
    TrackAlias sourceAlias = publish.trackAlias;
    TrackAlias mockAlias = downstreamAlias(publish.fullTrackName, sourceSeqTimestamp);

    publish.requestId = requestId_;
    requestId_ += 2;
    publish.trackAlias = mockAlias;
    publish.groupOrder = GroupOrder::OldestFirst;
    const uint64_t requestId = publish.requestId;

    if (requests_.addPending(requestId, requestKey, PublishContext{publish, sourceAlias, sourceSeqTimestamp}) != Requests::AddResult::Added) {
        MOQ_LOG_INFO("{}[sendPublish] duplicate request, requestId:{} ftn:{}", logPreffix_, requestId, publish.fullTrackName.describe());
        return 0;
    }
    if (!scheduleRequestTimeout(requestId, kPublishResponseTimeout)) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendPublish] schedule timeout failed, requestId:{} ftn:{}", logPreffix_, requestId, publish.fullTrackName.describe());
        return skip();
    }

    moq::Publish wire;
    wire.requestId = requestId;
    wire.name = publish.fullTrackName;
    wire.alias = publish.trackAlias;
    if (withProperties)
        wire.properties = publish.properties;
    if (publish.largest)
        wire.parameters.push_back({moq::ParameterType::LARGEST_OBJECT, *publish.largest});
    if (!publish.forward)
        wire.parameters.push_back({moq::ParameterType::FORWARD, uint64_t{0}});
    return openNativeRequest(requestId, {moq::Type::PUBLISH, std::move(wire)}) ? requestId : skip();
}

void MoqSession::onPublishOk(const PublishOk& publishOk)
{
    MOQ_LOG_INFO("{}[onPublishOk] requestId:{}", logPreffix_, publishOk.requestId);
    auto completed = requests_.take(publishOk.requestId);
    if (!isSetupOk()) {
        return;
    }
    auto* context = completed ? std::get_if<PublishContext>(&completed->context) : nullptr;
    if (!context) {
        MOQ_LOG_WARN("{}[onPublishOk] requestId:{} not found", logPreffix_, publishOk.requestId);
        return;
    }

    const Publish& publish = context->publish;
    // A namespace offer may be acknowledged after an explicit SUBSCRIBE for the same track.
    const bool explicitlySubscribed = std::any_of(subNodeMap_.begin(), subNodeMap_.end(), [&](const auto& entry) {
        return entry.second.passive && entry.second.fullTrackName == publish.fullTrackName;
    });
    if (explicitlySubscribed ||
        !bindAliasChannel(publish.fullTrackName, context->sourceAlias, publish.trackAlias, publishOk.requestId, context->generation)) {
        PublishDone done{};
        done.requestId = publishOk.requestId;
        done.statusCode = PublishDoneStatusCode::TRACK_ENDED;
        done.reasonPhrase = explicitlySubscribed ? "track already subscribed" : "publisher changed before subscriber bind";
        sendPublishDone(publish.fullTrackName, publish.trackAlias, done);
        return;
    }
    auto existingIt = subNodeMap_.find(publishOk.requestId);
    if (existingIt != subNodeMap_.end()) {
        MOQ_LOG_WARN("{}[onPublishOk] overwrite publish context, requestId:{} old ftn:{} new ftn:{}", logPreffix_, publishOk.requestId,
                     existingIt->second.fullTrackName.describe(), publish.fullTrackName.describe());
    }
    subNodeMap_.insert_or_assign(publishOk.requestId, PubSubInfo{publish.fullTrackName, false, false, publish.filters});
    if (sObs_) {
        sObs_->onPublishOk(this, publish, publishOk);
    }
}

void MoqSession::onPublishDone(PublishDone publishDone)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onPublishDone] status invalid", logPreffix_);
        return;
    }
    auto it = pubNodeMap_.find(publishDone.requestId);
    if (it == pubNodeMap_.end()) {
        return;
    }
    publishDone.fullTrackName = it->second.fullTrackName;
    MOQ_LOG_INFO("{}[onPublishDone] ftn:{} status:{} reason:{}", logPreffix_, it->second.fullTrackName.describe(),
                 static_cast<int>(publishDone.statusCode), publishDone.reasonPhrase);

    if (!sObs_) {
        return;
    }
    for (auto& [alias, binding] : trackMap_) {
        if (binding.requestId != publishDone.requestId)
            continue;
        if (binding.done)
            return;
        binding.done = publishDone;
        bool timerArmed = false;
        if (binding.startedStreams < publishDone.streamCount && requestScheduler_ && requestExecutor_) {
            auto weak = weak_from_this();
            timerArmed = requestScheduler_(std::chrono::seconds(2), [weak, alias, publication = binding.publication] {
                if (auto session = weak.lock())
                    session->requestExecutor_([weak, alias, publication] {
                        if (auto session = weak.lock(); session && session->ownsInboundAlias(alias, publication))
                            session->advancePublication(alias, true);
                    });
            });
        }
        advancePublication(alias, !timerArmed);
        return;
    }
    RequestErrorCode code = sObs_->onPublishDone(this, it->second.fullTrackName, publishDone);
    if (code == RequestErrorCode::NO_ERROR) {
        pubNodeMap_.erase(publishDone.requestId);
    }
}

void MoqSession::retireMediaStream(const ReceivedMedia& stream)
{
    if (!stream.publication)
        return;
    const auto alias = stream.alias;
    auto it = trackMap_.find(alias);
    if (it == trackMap_.end() || it->second.publication != *stream.publication)
        return;
    it->second.openStreams.erase(stream.id);
    advancePublication(alias);
}

void MoqSession::advancePublication(uint64_t alias, bool expire)
{
    auto it = trackMap_.find(alias);
    if (!sObs_ || it == trackMap_.end() || !it->second.done)
        return;
    auto& binding = it->second;
    auto pub = pubNodeMap_.find(binding.requestId);
    if (pub == pubNodeMap_.end())
        return;
    if (!binding.notified && !expire && binding.startedStreams < binding.done->streamCount)
        return;
    const auto done = *binding.done;
    const auto name = pub->second.fullTrackName;
    if (!binding.notified) {
        binding.notified = true;
        sObs_->onPublishDraining(this, name, done);
    }
    if (binding.openStreams.empty() && sObs_->onPublishDone(this, name, done) == RequestErrorCode::NO_ERROR)
        pubNodeMap_.erase(done.requestId);
}

void MoqSession::sendPublishDone(const FullTrackName& fullTrackName, const TrackAlias& alias, PublishDone publishDone)
{
    MOQ_LOG_INFO("{}[sendPublishDone] begin send publishDone, code:{}, ftn:{}", logPreffix_, static_cast<int>(publishDone.statusCode),
                 fullTrackName.describe());
    if (!hasConnection()) {
        MOQ_LOG_INFO("{}[sendPublishDone] conn is nullptr, skip", logPreffix_);
        return;
    }

    auto ait = channelMap_.find(fullTrackName.describe());
    publishDone.streamCount = 0;
    if (ait != channelMap_.end() && ait->second.requestId == publishDone.requestId) {
        auto count = qService_->subgroupCount(connId_, ait->second.mockAlias.value);
        if (!count) {
            closeConnection("subgroup_count_unavailable");
            return;
        }
        publishDone.streamCount = *count;
    }

    moq::PublishDone done{static_cast<uint64_t>(publishDone.statusCode), publishDone.streamCount, publishDone.reasonPhrase};
    replyNative(publishDone.requestId, {moq::Type::PUBLISH_DONE, std::move(done)}, true);
}

void MoqSession::onSubscribe(const Subscribe& subscribe)
{
    if (!admitResource(subscribe.requestId))
        return;
    MOQ_LOG_INFO("{}[onSubscribe] ftn:{}, tiid:{}, subiid:{}", logPreffix_, subscribe.fullTrackName.describe(), subscribe.tiid, subscribe.subiid);
    MOQ_LOG_DEBUG("[TRACE][ON_SUBSCRIBE] session={} ftn:{} trackName:{} — SUBSCRIBE on session", logPreffix_, subscribe.fullTrackName.describe(),
                  subscribe.fullTrackName.trackName);
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribe] status invalid", logPreffix_);
        return;
    }
    if (sObs_) {
        Subscribe normalizedSubscribe = subscribe;
        if (!MoqUtil::extractSeqTimestamp(normalizedSubscribe.params).has_value()) {
            MoqUtil::upsertSeqTimestamp(normalizedSubscribe.params, MoqUtil::currentTimeMillis());
        }
        const auto id = subscribe.requestId;
        PubSubInfo info{normalizedSubscribe.fullTrackName, true};
        info.filters = subscribe.filters;
        info.waitingForPublisher = subscribe.rendezvousTimeoutMs > 0;
        subNodeMap_.insert_or_assign(id, std::move(info));
        sObs_->onSubscribe(this, normalizedSubscribe);
        auto sub = subNodeMap_.find(id);
        if (sub != subNodeMap_.end() && sub->second.waitingForPublisher) {
            const auto limit = std::chrono::duration_cast<std::chrono::milliseconds>(kSubscribeResponseTimeout);
            const auto delay = std::chrono::milliseconds(std::min<uint64_t>(subscribe.rendezvousTimeoutMs, limit.count()));
            if (!scheduleRequestTimeout(id, delay))
                onRequestTimeout(id);
        }
    }
}

void MoqSession::onSubscribeUpdate(const SubscribeUpdate& subscribeUpdate)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{}[onSubscribeUpdate] status invalid", logPreffix_);
        return;
    }
    auto subscription = subNodeMap_.find(subscribeUpdate.subscriptionRequestId);
    if (subscription == subNodeMap_.end()) {
        MOQ_LOG_WARN("{}[onSubscribeUpdate] subscriptionRequestId:{} not found", logPreffix_, subscribeUpdate.subscriptionRequestId);
        closeConnection("protocol_violation");
        return;
    }
    MOQ_LOG_INFO("{}[onSubscribeUpdate] ftn:{} requestId:{} subscriptionRequestId:{} forward:{}", logPreffix_,
                 subscription->second.fullTrackName.describe(), subscribeUpdate.requestId, subscribeUpdate.subscriptionRequestId,
                 subscribeUpdate.forward.value_or(false));
    if (sObs_) {
        sObs_->onSubscribeUpdate(this, subscription->second.fullTrackName, subscribeUpdate);
    }
}

void MoqSession::onFetch(const Fetch& fetch)
{
    if (!admitResource(fetch.requestId))
        return;
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{}[onFetch] status invalid", logPreffix_);
        return;
    }

    if (!sObs_) {
        sendRequestError({fetch.requestId, RequestErrorCode::INTERNAL_ERROR, "Fetch observer is unavailable"});
        return;
    }
    sObs_->onFetch(this, fetch);
}

void MoqSession::onSubscribeRestore(const Subscribe& subscribe, RequestErrorCode result)
{
    MOQ_LOG_INFO("{}[onSubscribe] ftn:{}", logPreffix_, subscribe.fullTrackName.describe());
    if (result != RequestErrorCode::NO_ERROR) {
        subNodeMap_.erase(subscribe.requestId);
        if (!isSetupOk() || !hasConnection())
            return;
        RequestError error;
        error.requestId = subscribe.requestId;
        error.errorCode = result;
        error.reasonPhrase = "subscribe register rejected";
        sendRequestError(error);
        return;
    }
    if (!isSetupOk() || !hasConnection())
        return;
    auto context = subNodeMap_.find(subscribe.requestId);
    if (context == subNodeMap_.end()) {
        subNodeMap_.emplace(subscribe.requestId, PubSubInfo{subscribe.fullTrackName, true});
    }
    else {
        context->second.fullTrackName = subscribe.fullTrackName;
        context->second.passive = true;
    }
}

void MoqSession::onSubscribeNamespace(const SubscribeNamespace& subscribeNamespace)
{
    if (!admitResource(subscribeNamespace.requestId))
        return;
    MOQ_LOG_INFO("{}[onSubscribeNamespace] ns:{}", logPreffix_, subscribeNamespace.trackNamespacePrefix.describe());
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeNamespace] status invalid", logPreffix_);
        return;
    }
    if (!sObs_) {
        return;
    }

    sObs_->onSubscribeNamespace(this, subscribeNamespace);
}

void MoqSession::onSubscribeNamespaceRestore(const SubscribeNamespace& subscribeNamespace, RequestErrorCode result)
{
    MOQ_LOG_INFO("{}[onSubscribeNamespace] ns:{}", logPreffix_, subscribeNamespace.trackNamespacePrefix.describe());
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
    if (!isSetupOk() || !hasConnection())
        return;
    subNamespaceMap_.insert_or_assign(subscribeNamespace.requestId, PubSubInfo{{subscribeNamespace.trackNamespacePrefix, ""},
                                                                               true,
                                                                               subscribeNamespace.discoveryOnly,
                                                                               subscribeNamespace.filters,
                                                                               subscribeNamespace.forward});
    SubscribeNamespaceOk ok;
    ok.requestId = subscribeNamespace.requestId;
    sendSubscribeNamespaceOk(ok);
}

bool MoqSession::sendSubscribe(Subscribe subscribe, std::optional<uint64_t> replaces)
{
    if (!isSetupOk() || !hasConnection()) {
        MOQ_LOG_WARN("{}[sendSubscribe] session is not writable, ftn:{}", logPreffix_, subscribe.fullTrackName.describe());
        return false;
    }
    if (!admitResource())
        return false;
    RequestKey requestKey = makeTrackRequestKey(subscribe.fullTrackName);
    if (requests_.contains(requestKey)) {
        MOQ_LOG_INFO("{}[sendSubscribe] duplicate pending subscribe, skip, ftn:{}", logPreffix_, subscribe.fullTrackName.describe());
        return true;
    }

    subscribe.requestId = requestId_;
    requestId_ += 2;
    const uint64_t requestId = subscribe.requestId;

    if (requests_.addPending(requestId, requestKey, SubscribeContext{subscribe, replaces}) != Requests::AddResult::Added) {
        MOQ_LOG_INFO("{}[sendSubscribe] duplicate request, requestId:{} ftn:{}", logPreffix_, requestId, subscribe.fullTrackName.describe());
        return false;
    }
    if (!scheduleRequestTimeout(requestId, kSubscribeResponseTimeout)) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendSubscribe] schedule timeout failed, requestId:{} ftn:{}", logPreffix_, requestId, subscribe.fullTrackName.describe());
        return false;
    }

    moq::TrackRequest wire{requestId, subscribe.fullTrackName, {}};
    if (!subscribe.forward)
        wire.parameters.push_back({moq::ParameterType::FORWARD, uint64_t{0}});
    if (subscribe.priority != 128)
        wire.parameters.push_back({moq::ParameterType::SUBSCRIBER_PRIORITY, uint64_t{subscribe.priority}});
    if (subscribe.groupOrder != GroupOrder::Default)
        wire.parameters.push_back({moq::ParameterType::GROUP_ORDER, static_cast<uint64_t>(subscribe.groupOrder)});
    if (subscribe.newGroup)
        wire.parameters.push_back({moq::ParameterType::NEW_GROUP_REQUEST, *subscribe.newGroup});
    return openNativeRequest(requestId, {moq::Type::SUBSCRIBE, std::move(wire)});
}

void MoqSession::cancelPendingSubscribe(const FullTrackName& name)
{
    const auto pending = requests_.findByKey(makeTrackRequestKey(name));
    if (pending && requests_.take(pending->requestId))
        abortNativeRequest(pending->requestId);
}

bool MoqSession::sendRequestUpdate(SubscribeUpdate subscribeUpdate)
{
    const auto id = subscribeUpdate.subscriptionRequestId;
    if (!subscribeUpdate.forward && !subscribeUpdate.newGroup && !subscribeUpdate.subscriberPriority)
        return false;
    if (auto pending = pendingUpdates_.find(id); pending != pendingUpdates_.end()) {
        auto& next = pending->second;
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
    if (!replyNative(id, {moq::Type::REQUEST_UPDATE, std::move(update)}))
        return false;
    requestId_ += 2;
    pendingUpdates_.try_emplace(id);
    return true;
}

std::optional<uint64_t> MoqSession::sendFetch(Fetch fetch)
{
    if (!admitResource())
        return std::nullopt;
    if (!isSetupOk() || !hasConnection()) {
        return std::nullopt;
    }

    fetch.requestId = requestId_;
    requestId_ += 2;
    const uint64_t requestId = fetch.requestId;
    const FullTrackName fullTrackName = fetch.range.fullTrackName;
    const RequestKey requestKey = makeFetchRequestKey(requestId);
    if (requests_.addPending(requestId, requestKey, FetchRequestContext{fetch}) != Requests::AddResult::Added) {
        MOQ_LOG_WARN("{}[sendFetch] duplicate request, requestId:{} ftn:{}", logPreffix_, requestId, fullTrackName.describe());
        return std::nullopt;
    }
    if (!scheduleRequestTimeout(requestId, kSubscribeResponseTimeout)) {
        requests_.take(requestId);
        MOQ_LOG_WARN("{}[sendFetch] schedule timeout failed, requestId:{} ftn:{}", logPreffix_, requestId, fullTrackName.describe());
        return std::nullopt;
    }

    moq::TrackRequest wire{requestId, fullTrackName, {}};
    if (fetch.range.timeout)
        wire.parameters.push_back({moq::ParameterType::FILL_TIMEOUT, *fetch.range.timeout});
    if (fetch.subscriberPriority != 128)
        wire.parameters.push_back({moq::ParameterType::SUBSCRIBER_PRIORITY, uint64_t{fetch.subscriberPriority}});
    if (fetch.range.filter)
        wire.parameters.push_back({moq::ParameterType::LOCATION_FILTER, *fetch.range.filter});
    if (fetch.groupOrder != GroupOrder::Default)
        wire.parameters.push_back({moq::ParameterType::GROUP_ORDER, static_cast<uint64_t>(fetch.groupOrder)});
    const bool descending = fetch.groupOrder == GroupOrder::NewestFirst;
    if (descending)
        qService_->setFetchDescending(connId_, requestId, true);
    if (!openNativeRequest(requestId, {moq::Type::FETCH, std::move(wire)})) {
        if (descending)
            qService_->setFetchDescending(connId_, requestId, false);
        return std::nullopt;
    }
    setFetchContext(requestId, fullTrackName);
    return requestId;
}

void MoqSession::onFetchOk(const FetchOk& fetchOk)
{
    if (!isSetupOk()) {
        return;
    }
    auto completed = requests_.take(fetchOk.requestId);
    auto* context = completed ? std::get_if<FetchRequestContext>(&completed->context) : nullptr;
    if (!context) {
        MOQ_LOG_WARN("{}[onFetchOk] requestId:{} not found", logPreffix_, fetchOk.requestId);
        return;
    }
    if (sObs_) {
        sObs_->onFetchOk(this, context->fetch.range.fullTrackName, fetchOk);
    }
}

void MoqSession::onFetchCancel(const FetchCancel& fetchCancel)
{
    if (!isSetupOk()) {
        return;
    }
    auto it = fetchNodeMap_.find(fetchCancel.requestId);
    if (it == fetchNodeMap_.end()) {
        MOQ_LOG_WARN("{}[onFetchCancel] requestId:{} not found", logPreffix_, fetchCancel.requestId);
        return;
    }
    const FullTrackName fullTrackName = it->second;
    if (sObs_) {
        sObs_->onFetchCancel(this, fullTrackName, fetchCancel);
    }
    clearFetchContext(fetchCancel.requestId);
}

void MoqSession::onSubscribeOk(const SubscribeOk& subscribeOk)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onSubscribeOk] status invalid", logPreffix_);
        return;
    }
    auto completed = requests_.take(subscribeOk.requestId);
    auto* context = completed ? std::get_if<SubscribeContext>(&completed->context) : nullptr;
    if (!context) {
        MOQ_LOG_WARN("{}[onSubscribeOk] requestId:{} not found", logPreffix_, subscribeOk.requestId);
        return;
    }

    const FullTrackName& ftn = context->subscribe.fullTrackName;
    std::shared_ptr<MediaCallback> obs = sObs_ ? sObs_->onSubscribeOk(this, subscribeOk, context->subscribe, context->replaces) : nullptr;
    if (!obs) {
        MOQ_LOG_WARN("{}[onSubscribeOk] subscribe observer is null", logPreffix_);
        return;
    }
    const auto publication = ++nextInboundPublication_;
    trackMap_[subscribeOk.trackAlias.value] = {obs, context->subscribe.tiid, subscribeOk.requestId, publication};
    qService_->bindInboundAlias(connId_, subscribeOk.trackAlias.value, publication);
    PubSubInfo binding{ftn, false};
    binding.groupOrder = context->subscribe.groupOrder;
    pubNodeMap_.insert_or_assign(subscribeOk.requestId, std::move(binding));
    MOQ_LOG_INFO("{}[onSubscribeOk] requestId:{} ftn:{} tiid:{}", logPreffix_, subscribeOk.requestId, ftn.describe(), context->subscribe.tiid);
}

void MoqSession::onUnSubscribe(const UnSubscribe& unSubscribe)
{
    if (!isSetupOk()) {
        MOQ_LOG_INFO("{} [onUnSubscribe] status invalid", logPreffix_);
        return;
    }
    auto it = subNodeMap_.find(unSubscribe.requestId);
    if (it == subNodeMap_.end()) {
        MOQ_LOG_INFO("{} [onUnSubscribe] requestId:{} not found", logPreffix_, unSubscribe.requestId);
        return;
    }
    const FullTrackName fullTrackName = it->second.fullTrackName;
    MOQ_LOG_INFO("{}[onUnSubscribe] unsubscribe ftn:{}", logPreffix_, fullTrackName.describe());
    RequestErrorCode code = sObs_->onUnSubscribe(this, fullTrackName, unSubscribe.requestId);
    if (code == RequestErrorCode::NO_ERROR) {
        clearSubContext(fullTrackName.describe(), unSubscribe.requestId);
    }
}

void MoqSession::onRequestError(const RequestError& error)
{
    MOQ_LOG_INFO("{}[onRequestError] requestId:{}", logPreffix_, error.requestId);
    auto failed = requests_.take(error.requestId);
    if (!failed) {
        MOQ_LOG_WARN("{}[onRequestError] requestId:{} not found", logPreffix_, error.requestId);
        return;
    }

    if (const auto* context = std::get_if<PublishContext>(&failed->context)) {
        MOQ_LOG_INFO("{}[onRequestError] publish failed, requestId:{} ftn:{}", logPreffix_, error.requestId,
                     context->publish.fullTrackName.describe());
        return;
    }
    if (const auto* context = std::get_if<SubscribeContext>(&failed->context)) {
        MOQ_LOG_INFO("{}[onRequestError] subscribe failed, requestId:{} ftn:{}", logPreffix_, error.requestId,
                     context->subscribe.fullTrackName.describe());
        if (context->replaces)
            onPublishDone({*context->replaces, PublishDoneStatusCode::GOING_AWAY});
        else if (sObs_)
            sObs_->onSubscribeError(this, context->subscribe.fullTrackName, error.errorCode);
        return;
    }
    if (const auto* context = std::get_if<FetchRequestContext>(&failed->context)) {
        if (sObs_) {
            sObs_->onFetchError(this, context->fetch.range.fullTrackName, error);
        }
        return;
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
    else if (auto fetch = fetchNodeMap_.find(id); fetch != fetchNodeMap_.end() && trackFetchMap_.count(id)) {
        const auto name = fetch->second;
        sObs_->onRequestGoAway(this, name, id, goAway.timeout);
    }
}

bool MoqSession::sendRequestGoAway(uint64_t id, const GoAway& goAway)
{
    auto request = requestStreams_.find(id);
    if (!hasConnection() || request == requestStreams_.end() || request->second.sentGoAway || goAway.newSessionUri.size() > 8192)
        return false;
    const auto stream = request->second.id;
    if (!sendNative(stream, {moq::Type::GOAWAY, moq::GoAway{goAway.newSessionUri, goAway.timeoutMs}}, false))
        return false;
    request->second.sentGoAway = true;
    if (goAway.timeoutMs) {
        auto expire = [id, stream](MoqSession& session) {
            auto it = session.streamRequests_.find(stream);
            if (!session.hasConnection() || it == session.streamRequests_.end() || it->second != id)
                return;
            session.qService_->closeStream(session.connId_, stream, static_cast<uint64_t>(ResetStreamErrorCode::GOING_AWAY));
            session.closeNativeRequest(stream);
        };
        if (!scheduleOnReactor(std::chrono::milliseconds(std::min<uint64_t>(goAway.timeoutMs, UINT32_MAX)), expire))
            expire(*this);
    }
    return true;
}

void MoqSession::sendGoAway(const GoAway& goAway)
{
    if (goingAway_ || !hasConnection() || goAway.newSessionUri.size() > 8192)
        return;
    if (!sendNative(sendControlId_, {moq::Type::GOAWAY, moq::GoAway{goAway.newSessionUri, goAway.timeoutMs}}, false))
        return;
    goingAway_ = true;
    if (!goAway.timeoutMs)
        return;
    auto expire = [](MoqSession& session) {
        if (session.goingAway_ && session.hasConnection() && !session.requestStreams_.empty())
            session.closeConnection("goaway_timeout", static_cast<uint16_t>(ErrorCode::GOAWAY_TIMEOUT));
    };
    if (!scheduleOnReactor(std::chrono::milliseconds(std::min<uint64_t>(goAway.timeoutMs, UINT32_MAX)), expire))
        expire(*this);
}

void MoqSession::sendUnSubscribe(const FullTrackName& fullTrackName, const UnSubscribe& unSubscribe)
{
    abortNativeRequest(unSubscribe.requestId);
}

void MoqSession::sendRequestError(const RequestError& error)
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
    replyNative(error.requestId, {moq::Type::REQUEST_ERROR, std::move(response)}, true);
}

bool MoqSession::sendFetchOk(const FetchOk& fetchOk)
{
    return replyNative(fetchOk.requestId,
                       {moq::Type::FETCH_OK, moq::FetchOk{static_cast<uint8_t>(fetchOk.endOfTrack), fetchOk.endLocation,
                                                          includeProperties(fetchOk.requestId) ? fetchOk.properties : moq::Properties{}}},
                       false);
}

void MoqSession::sendFetchCancel(const FetchCancel& fetchCancel)
{
    requests_.take(fetchCancel.requestId);
    abortNativeRequest(fetchCancel.requestId);
    clearFetchContext(fetchCancel.requestId);
}

void MoqSession::sendSubscribeOk(SubscribeOk subscribeOk)
{
    if (auto sub = subNodeMap_.find(subscribeOk.requestId); sub != subNodeMap_.end())
        sub->second.waitingForPublisher = false;
    moq::SubscribeOk response{subscribeOk.trackAlias, {}, {}};
    if (includeProperties(subscribeOk.requestId))
        response.properties = std::move(subscribeOk.properties);
    if (subscribeOk.largest)
        response.parameters.push_back({moq::ParameterType::LARGEST_OBJECT, *subscribeOk.largest});
    replyNative(subscribeOk.requestId, {moq::Type::SUBSCRIBE_OK, std::move(response)});
}

void MoqSession::sendNamespace(uint64_t id, const TrackNamespace& suffix, bool done)
{
    replyNative(id, {done ? moq::Type::NAMESPACE_DONE : moq::Type::NAMESPACE, suffix});
}

void MoqSession::sendSubscribeNamespaceOk(SubscribeNamespaceOk subscribeNamespaceOk)
{
    replyNative(subscribeNamespaceOk.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

void MoqSession::sendPublishNamespaceOk(PublishNamespaceOk publishNamespaceOk)
{
    replyNative(publishNamespaceOk.requestId, {moq::Type::REQUEST_OK, moq::RequestOk{}});
}

/* ==================== media ==================== */

void MoqSession::handleSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options, uint64_t publication)
{
    if (!ownsInboundAlias(header.trackAlias.value, publication)) {
        processingMedia_->ignored = true;
        return;
    }
    onSubgroupBegin(header, options);
}

void MoqSession::onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options)
{
    MOQ_LOG_DEBUG("{}[onSubgroupBegin] {}", logPreffix_, header.logString());
    auto it = trackMap_.find(header.trackAlias.value);
    if (it == trackMap_.end()) {
        if (processingMedia_)
            processingMedia_->ignored = true;
        MOQ_LOG_DEBUG("{}[onSubgroupBegin] no sink stream for trackAlias: {}", logPreffix_, header.trackAlias.value);
        return;
    }
    MOQ_LOG_DEBUG("{}[onSubgroupBegin] {},tiid: {}", logPreffix_, header.logString(), it->second.tiid);
    if (it->second.notified) {
        if (processingMedia_)
            processingMedia_->ignored = true;
        return;
    }
    ++it->second.startedStreams;
    if (processingMedia_) {
        processingMedia_->alias = header.trackAlias.value;
        processingMedia_->publication = it->second.publication;
        it->second.openStreams.insert(processingMedia_->id);
    }
    it->second.mediaCallback->onSubgroupBegin(header, options);
}

void MoqSession::onObjectHeader(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& header)
{
    MOQ_LOG_DEBUG("{}[onObjectHeader] {}", logPreffix_, subGroupHeader.logString());
    auto it = trackMap_.find(subGroupHeader.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onObjectHeader] {},tiid: {}", logPreffix_, subGroupHeader.logString(), it->second.tiid);
    it->second.mediaCallback->onObjectHeader(subGroupHeader, header);
}

void MoqSession::onObjectStatus(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& header)
{
    MOQ_LOG_DEBUG("{}[onObjectStatus] {}", logPreffix_, subGroupHeader.logString());
    auto it = trackMap_.find(subGroupHeader.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onObjectStatus] {},tiid: {}", logPreffix_, subGroupHeader.logString(), it->second.tiid);
    it->second.mediaCallback->onObjectStatus(subGroupHeader, header);
}

void MoqSession::onObjectPayload(const SubgroupHeader& subGroupHeader,
                                 const SubgroupObjectHeader& objectHeader,
                                 const uint8_t* payload,
                                 size_t size,
                                 bool objectComplete,
                                 bool streamEof)
{
    MOQ_LOG_DEBUG("{}[onObjectPayload] {} oid:{} sz:{}", logPreffix_, subGroupHeader.logString(), objectHeader.objectId, size);
    auto it = trackMap_.find(subGroupHeader.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onObjectPayload] {} oid:{} sz:{} tiid:{}", logPreffix_, subGroupHeader.logString(), objectHeader.objectId, size,
                  it->second.tiid);
    it->second.mediaCallback->onObjectPayload(subGroupHeader, objectHeader, payload, size, objectComplete, streamEof);
}

void MoqSession::onEndOfStream(const SubgroupHeader& subGroupHeader)
{
    if (processingMedia_)
        processingMedia_->finished = true;
    MOQ_LOG_DEBUG("{}[onEndOfStream] {}", logPreffix_, subGroupHeader.logString());
    auto it = trackMap_.find(subGroupHeader.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onEndOfStream] {} tiid:{}", logPreffix_, subGroupHeader.logString(), it->second.tiid);
    it->second.mediaCallback->onEndOfStream(subGroupHeader);
}

void MoqSession::onDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    MOQ_LOG_DEBUG("{}[onDatagram] {} sz:{}", logPreffix_, header.logString(), size);
    auto it = trackMap_.find(header.trackAlias.value);
    if (it == trackMap_.end()) {
        return;
    }
    MOQ_LOG_DEBUG("{}[onDatagram] {} sz:{} tiid:{}", logPreffix_, header.logString(), size, it->second.tiid);
    it->second.mediaCallback->onDatagram(header, payload, size);
}

void MoqSession::onFetchStreamBegin(uint64_t requestId, uint64_t streamId)
{
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        MOQ_LOG_WARN("{}[onFetchStreamBegin] requestId:{} has no Track route", logPreffix_, requestId);
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->receiveFetchStreamBegin(this, requestId, streamId);
}

void MoqSession::onFetchObjectHeader(uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->receiveFetchObjectHeader(this, requestId, streamId, header);
}

void MoqSession::onFetchObjectStatus(uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header)
{
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->receiveFetchObjectStatus(this, requestId, streamId, header);
}

void MoqSession::onFetchObjectPayload(uint64_t requestId,
                                      uint64_t streamId,
                                      const FetchObjectHeader& objectHeader,
                                      const uint8_t* payload,
                                      size_t size,
                                      bool objectComplete,
                                      bool streamEof)
{
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->receiveFetchObjectPayload(this, requestId, streamId, objectHeader, payload, size, objectComplete, streamEof);
}

void MoqSession::onFetchStreamEnd(uint64_t requestId, uint64_t streamId)
{
    if (processingMedia_)
        processingMedia_->finished = true;
    auto it = trackFetchMap_.find(requestId);
    if (it == trackFetchMap_.end()) {
        return;
    }
    auto track = it->second.lock();
    if (!track) {
        trackFetchMap_.erase(it);
        return;
    }
    track->receiveFetchStreamEnd(this, requestId, streamId);
}

bool MoqSession::relayFetchStreamBegin(uint64_t requestId)
{
    return hasConnection() && fetchNodeMap_.count(requestId) && qService_->relayFetchStreamBegin(connId_, requestId) > 0;
}

int MoqSession::relayFetchObjectHeader(uint64_t requestId, const FetchObjectHeader& objectHeader)
{
    return hasConnection() ? qService_->relayFetchObjectHeader(connId_, requestId, objectHeader) : -1;
}

int MoqSession::relayFetchObjectStatus(uint64_t requestId, const FetchObjectHeader& objectHeader)
{
    return relayFetchObjectHeader(requestId, objectHeader);
}

int MoqSession::relayFetchObjectPayload(uint64_t requestId, const FetchObjectHeader&, const uint8_t* payload, size_t size, bool, bool streamEof)
{
    return hasConnection() ? qService_->relayFetchObjectPayload(connId_, requestId, payload, size, streamEof) : -1;
}

bool MoqSession::relayFetchStreamEnd(uint64_t requestId)
{
    return hasConnection() && qService_->relayFetchStreamEnd(connId_, requestId) > 0;
}

void MoqSession::abortFetchStream(uint64_t requestId, ResetStreamErrorCode reason)
{
    if (connectionAlive_)
        qService_->relayFetchAbort(connId_, requestId, static_cast<uint64_t>(reason));
}

std::optional<SubgroupHeader> MoqSession::downstreamSubgroup(const std::string& name, SubgroupHeader subgroup)
{
    const auto channel = channelMap_.find(name);
    if (!hasConnection() || channel == channelMap_.end())
        return std::nullopt;
    subgroup.trackAlias = channel->second.mockAlias;
    return subgroup;
}

int MoqSession::relaySubgroupBegin(const std::string& name, const SubgroupHeader& subgroup, const SubgroupOptions&)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relaySubgroupBegin(connId_, *sink)) : 0;
}

int MoqSession::relayObjectHeader(const std::string& name, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relayObjectHeader(connId_, *sink, object)) : 0;
}

int MoqSession::relayObjectStatus(const std::string& name, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relayObjectStatus(connId_, *sink, object)) : 0;
}

int MoqSession::relayObjectPayload(const std::string& name,
                                   const SubgroupHeader& subgroup,
                                   const SubgroupObjectHeader&,
                                   const uint8_t* bytes,
                                   size_t size,
                                   bool,
                                   bool fin)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    return sink ? std::max<ssize_t>(0, qService_->relayObjectPayload(connId_, *sink, bytes, size, fin)) : 0;
}

int MoqSession::relayEndOfStream(const std::string& name, const SubgroupHeader& subgroup)
{
    const auto sink = downstreamSubgroup(name, subgroup);
    if (!sink)
        return 0;
    const auto sent = qService_->relayEndOfStream(connId_, *sink);
    if (sink->deadline != moq::Clock::time_point::max()) {
        const auto delay = std::chrono::ceil<std::chrono::milliseconds>(sink->deadline - moq::Clock::now());
        const auto expire = [group = *sink](MoqSession& session) {
            if (session.hasConnection())
                session.qService_->expireSubgroup(session.connId_, group);
        };
        if (delay.count() <= 0 || !scheduleOnReactor(delay, expire))
            expire(*this);
    }
    return std::max<ssize_t>(0, sent);
}

int MoqSession::relayDatagram(const std::string& fullTrackName, const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
{
    if (!hasConnection()) {
        return 0;
    }
    auto channel = channelMap_.find(fullTrackName);
    if (channel == channelMap_.end()) {
        MOQ_LOG_WARN("{}[relayDatagram] fullTrackName:{} not found in channelMap", logPreffix_, fullTrackName);
        return 0;
    }
    DatagramObjectHeader sinkHeader = header;
    sinkHeader.trackAlias = channel->second.mockAlias;
    return qService_->relayDatagram(connId_, sinkHeader, payload, size) > 0 ? size : 0;
}

void MoqSession::handleMaxStreamsUpdate(MCStreamType, uint64_t)
{
    // New streams are admitted by their transport owner.
}

bool MoqSession::ownsInboundAlias(uint64_t alias, uint64_t publication) const
{
    auto it = trackMap_.find(alias);
    return it != trackMap_.end() && it->second.publication == publication;
}

void MoqSession::clearMediaObs(TrackAlias alias, uint64_t requestId)
{
    auto it = trackMap_.find(alias.value);
    if (it == trackMap_.end() || it->second.requestId != requestId)
        return;
    if (connectionAlive_)
        qService_->unbindInboundAlias(connId_, alias.value, it->second.publication);
    if (connectionAlive_) {
        auto stream = requestStreams_.find(requestId);
        if (stream != requestStreams_.end()) {
            qService_->closeStream(connId_, stream->second.id);
            forgetNative(requestId);
        }
    }
    trackMap_.erase(it);
}

void MoqSession::clearSubContext(const std::string& fullTrackName, uint64_t requestId)
{
    MOQ_LOG_INFO("{}[clearSubContext] fullTrackName:{} requestId:{}", logPreffix_, fullTrackName, requestId);

    forgetNative(requestId);
    // Clear subNodeMap.
    auto subIt = subNodeMap_.find(requestId);
    if (subIt != subNodeMap_.end()) {
        subNodeMap_.erase(subIt);
        MOQ_LOG_INFO("{}[clearSubContext] subNodeMap after erase size:{}", logPreffix_, subNodeMap_.size());
    }

    for (auto ait = channelMap_.begin(); ait != channelMap_.end();) {
        if (ait->first == fullTrackName && ait->second.requestId == requestId) {
            if (connectionAlive_)
                qService_->releaseSubgroups(connId_, ait->second.mockAlias.value);
            ait = channelMap_.erase(ait);
            MOQ_LOG_INFO("{}[clearSubContext] channelMap after erase size:{}", logPreffix_, channelMap_.size());
        }
        else {
            ++ait;
        }
    }
}

void MoqSession::setFetchContext(uint64_t requestId, const FullTrackName& fullTrackName)
{
    fetchNodeMap_.insert_or_assign(requestId, fullTrackName);
    MOQ_LOG_INFO("{}[setFetchContext] requestId:{} ftn:{}", logPreffix_, requestId, fullTrackName.describe());
}

bool MoqSession::bindFetchTrack(uint64_t requestId, std::weak_ptr<Track> track)
{
    if (fetchNodeMap_.find(requestId) == fetchNodeMap_.end() || track.expired()) {
        return false;
    }
    trackFetchMap_.insert_or_assign(requestId, std::move(track));
    MOQ_LOG_INFO("{}[bindFetchTrack] requestId:{}", logPreffix_, requestId);
    return true;
}

void MoqSession::clearFetchContext(uint64_t requestId)
{
    if (hasConnection() && trackFetchMap_.count(requestId))
        qService_->setFetchDescending(connId_, requestId, false);
    trackFetchMap_.erase(requestId);
    auto it = fetchNodeMap_.find(requestId);
    if (it == fetchNodeMap_.end()) {
        return;
    }
    if (auto request = requestStreams_.find(requestId); request != requestStreams_.end() && !subNodeMap_.count(requestId)) {
        const auto stream = request->second.id;
        forgetNative(requestId);
        if (hasConnection() && qService_->sendStream(connId_, stream, nullptr, 0, true) < 0)
            qService_->closeStream(connId_, stream);
    }
    MOQ_LOG_INFO("{}[clearFetchContext] requestId:{} ftn:{}", logPreffix_, requestId, it->second.describe());
    fetchNodeMap_.erase(it);
}
