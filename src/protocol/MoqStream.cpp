// SPDX-License-Identifier: MIT
#include "protocol/MoqStream.h"
#include "protocol/MoqCodec.h"
#include "util/Logger.h"
#include <algorithm>
#include <cstdint>

MoqControlStream::Result MoqControlStream::process(const uint8_t* data, size_t size, bool fin, bool setupOnly, const MoqMessageCallback& deliver)
{
    if (fin)
        return Result::Closed;
    Result result = Result::Ok;
    const auto decoded = decoder_.process(data, size, false, [&](moq::Message&& message, size_t wireSize) {
        if (setupOnly && setupReceived) {
            result = Result::DataAfterSetup;
            return false;
        }
        if (!accept(message)) {
            result = Result::InvalidMessage;
            return false;
        }
        return deliver(std::move(message), wireSize);
    });
    if (setupOnly && setupReceived && decoder_.pending())
        return Result::DataAfterSetup;
    return decoded == moq::MessageDecoder::Result::ProtocolViolation ? Result::InvalidFrame : result;
}

bool MoqControlStream::accept(const moq::Message& message)
{
    using moq::Type;
    if (!setupReceived) {
        setupReceived = message.type == Type::SETUP;
        if (setupReceived) {
            for (const auto& option : std::get<moq::Setup>(message.body).options) {
                if (option.type == PARAM_KEY_BIDI_CHANNEL)
                    businessEnabled = std::get<uint64_t>(option.value) == BIDI_CHANNEL_VERSION;
            }
        }
        return setupReceived;
    }
    if (message.type != Type::GOAWAY || goAwayReceived_ || !std::get<moq::GoAway>(message.body).uri.empty())
        return false;
    goAwayReceived_ = true;
    return true;
}

MoqRequestStream::Result MoqRequestStream::process(const uint8_t* data, size_t size, bool fin, const MoqMessageCallback& deliver)
{
    Result result = Result::Ok;
    const auto decoded = decoder_.process(data, size, fin, [&](moq::Message&& message, size_t wireSize) {
        if (!accept(message)) {
            result = message.type == moq::Type::GOAWAY ? Result::InvalidGoAway : Result::InvalidMessage;
            return false;
        }
        return deliver(std::move(message), wireSize);
    });
    if (decoded == moq::MessageDecoder::Result::ProtocolViolation)
        return Result::InvalidFrame;
    if (!fin || decoded == moq::MessageDecoder::Result::Stopped)
        return result;
    // FIN ends only the peer's direction. Keep the send side available for the response.
    return phase_ == Phase::Initial || (peerPublishes() && phase_ == Phase::Active) ? Result::ResetStream : Result::Ok;
}

bool MoqRequestStream::accept(const moq::Message& message)
{
    using moq::Type;
    const auto type = message.type;
    if (phase_ == Phase::Terminal)
        return false;
    if (type == Type::GOAWAY && request_) {
        if (goAwayReceived_ || !std::get<moq::GoAway>(message.body).uri.empty())
            return false;
        goAwayReceived_ = true;
        return true;
    }
    if (locallyInitiated_ && phase_ == Phase::Initial) {
        if (!moq::isResponseTo(*request_, type))
            return false;
        phase_ = type == Type::REQUEST_ERROR ? Phase::Terminal : Phase::Active;
        return true;
    }
    if (type == Type::PUBLISH_DONE && peerPublishes()) {
        phase_ = Phase::Terminal;
        return true;
    }
    if (request_) {
        if (type == Type::REQUEST_UPDATE)
            return *request_ != Type::TRACK_STATUS && !(locallyInitiated_ && *request_ == Type::FETCH);
        if (moq::isResponseTo(Type::REQUEST_UPDATE, type))
            return peerPublishes() || (locallyInitiated_ && *request_ == Type::FETCH);
        return peerPublishes() && type == Type::PUBLISH_STATE_NOTIFY;
    }
    switch (type) {
        case Type::SUBSCRIBE:
        case Type::PUBLISH:
        case Type::FETCH:
        case Type::TRACK_STATUS:
        case Type::PUBLISH_NAMESPACE:
        case Type::SUBSCRIBE_NAMESPACE:
        case Type::SUBSCRIBE_TRACKS:
            request_ = type;
            phase_ = Phase::Active;
            return true;
        default:
            return false;
    }
}

MoqMediaStream::MoqMediaStream(moq::Codec codec, uint64_t streamId, uint64_t type, MediaCallback* cbk, const std::string& logPrefix)
    : logPrefix_(logPrefix), mediaObserver_(cbk), streamId_(streamId), subgroupDecoder_(codec), fetchDecoder_(codec)
{
    if (type == static_cast<uint64_t>(StreamType::FETCH_HEADER)) {
        streamType_ = StreamType::FETCH_HEADER;
        parseState_ = ParseState::FETCH_HEADER;
    }
    else {
        subgroupHeader_.type = type;
        subgroupOptions_ = moq::getSubgroupOptions(static_cast<StreamType>(type));
    }
    MOQ_LOG_DEBUG("{}[MoqMediaStream] construct", logPrefix_);
}

MoqMediaStream::~MoqMediaStream()
{
    MOQ_LOG_DEBUG("{}[~MoqMediaStream] destroy", logPrefix_);
}

ErrorCode MoqMediaStream::process(const uint8_t* data, size_t left, uint8_t fin)
{
    if ((!data && left) || left > PTRDIFF_MAX)
        return ErrorCode::INTERNAL_ERROR;

    finReceived_ |= fin == 1;
    const bool endOfStream = finReceived_;
    std::vector<uint8_t> replay;
    while (connError_ == ErrorCode::NO_ERROR && (left || parseState_ == ParseState::WAIT_ALIAS)) {
        switch (parseState_) {
            case ParseState::OBJECT_STREAM: {
                if (!readHeader(data, left))
                    break;
                parseState_ = ParseState::WAIT_ALIAS;
                break;
            }
            case ParseState::WAIT_ALIAS: {
                // An alias may arrive after FIN. Own the unread bytes until the binding is installed.
                const bool ready = !mediaObserver_ || mediaObserver_->canStartSubgroup(subgroupHeader_);
                if (!ready || !waitingData_.empty()) {
                    if (left > kMaxWaitingBytes - waitingData_.size())
                        return ErrorCode::INTERNAL_ERROR;
                    if (left)
                        waitingData_.insert(waitingData_.end(), data, data + left);
                    if (!ready)
                        return ErrorCode::NO_ERROR;
                    replay.swap(waitingData_);
                    data = replay.data();
                    left = replay.size();
                }
                parseState_ = ParseState::MULTI_OBJECT_HEADER;
                if (subgroupOptions_.subgroupIdFormat != SubgroupIDFormat::FirstObject) {
                    if (mediaObserver_) {
                        MOQ_LOG_DEBUG("{}[process] onSubgroupBegin {}", logPrefix_, subgroupHeader_.logString());
                        mediaObserver_->onSubgroupBegin(subgroupHeader_, subgroupOptions_);
                    }
                    subgroupBeginDelivered_ = true;
                }
                break;
            }
            case ParseState::MULTI_OBJECT_HEADER: {
                if (!readHeader(data, left))
                    break;
                if (streamType_ != StreamType::FETCH_HEADER) {
                    if (subgroupHeader_.receivedAt == moq::Clock::time_point{})
                        subgroupHeader_.firstObject.read(currentObjectHeader_.properties);
                    subgroupHeader_.receivedAt = moq::Clock::now();
                }
                if (streamType_ == StreamType::SUBGROUP_HEADER_SG && !subgroupBeginDelivered_ &&
                    subgroupOptions_.subgroupIdFormat == SubgroupIDFormat::FirstObject) {
                    subgroupHeader_.subgroupId = currentObjectHeader_.objectId;
                    if (mediaObserver_) {
                        MOQ_LOG_DEBUG("{}[process] onSubgroupBegin {} (subgroup from first object)", logPrefix_, subgroupHeader_.logString());
                        mediaObserver_->onSubgroupBegin(subgroupHeader_, subgroupOptions_);
                    }
                    subgroupBeginDelivered_ = true;
                }
                if (streamType_ == StreamType::FETCH_HEADER) {
                    currentFetchObjectHeader_.payloadLeft = currentFetchObjectHeader_.payloadLength;
                    if (mediaObserver_)
                        mediaObserver_->onFetchObjectHeader(fetchRequestId_, streamId_, currentFetchObjectHeader_);
                    if (currentFetchObjectHeader_.payloadLength)
                        parseState_ = ParseState::OBJECT_PAYLOAD;
                    break;
                }
                if (currentObjectHeader_.objectStatus != ObjectStatus::NORMAL) {
                    if (mediaObserver_)
                        mediaObserver_->onObjectStatus(subgroupHeader_, currentObjectHeader_);
                    break;
                }
                currentObjectHeader_.payloadLeft = currentObjectHeader_.payloadLength;
                // Include only the bytes already available, even if the first fragment is empty.
                [[fallthrough]];
            }
            case ParseState::OBJECT_PAYLOAD: {
                const bool begin = parseState_ == ParseState::MULTI_OBJECT_HEADER;
                const bool fetch = streamType_ == StreamType::FETCH_HEADER;
                auto& remaining = fetch ? currentFetchObjectHeader_.payloadLeft : currentObjectHeader_.payloadLeft;
                const size_t size = std::min<uint64_t>(left, remaining);
                remaining -= size;
                const bool complete = remaining == 0;
                const bool fin = endOfStream && complete && size == left;
                if (mediaObserver_) {
                    if (fetch)
                        mediaObserver_->onFetchObjectPayload(fetchRequestId_, streamId_, currentFetchObjectHeader_, data, size, complete, fin);
                    else if (begin)
                        mediaObserver_->onObjectBegin(subgroupHeader_, currentObjectHeader_, data, size, complete, fin);
                    else
                        mediaObserver_->onObjectPayload(subgroupHeader_, currentObjectHeader_, data, size, complete, fin);
                }
                data += size;
                left -= size;
                parseState_ = complete ? ParseState::MULTI_OBJECT_HEADER : ParseState::OBJECT_PAYLOAD;
                if (endOfStream && !complete)
                    connError_ = ErrorCode::PROTOCOL_VIOLATION;
                break;
            }
            case ParseState::STREAM_FIN_DELIVERED: {
                connError_ = ErrorCode::PROTOCOL_VIOLATION;
                break;
            }
            case ParseState::FETCH_HEADER: {
                if (!readHeader(data, left))
                    break;
                parseState_ = ParseState::MULTI_OBJECT_HEADER;
                if (mediaObserver_) {
                    mediaObserver_->onFetchStreamBegin(fetchRequestId_, streamId_);
                }
                break;
            }
        }
    }
    if (connError_ == ErrorCode::INTERNAL_ERROR)
        return connError_;
    if (connError_ == ErrorCode::PROTOCOL_VIOLATION) {
        MOQ_LOG_ERROR("{}[process] process fail", logPrefix_);
    }
    if (endOfStream && parseState_ != ParseState::STREAM_FIN_DELIVERED) {
        if (connError_ == ErrorCode::NO_ERROR && !left && partialHeader_.empty() && parseState_ == ParseState::MULTI_OBJECT_HEADER) {
            if (mediaObserver_) {
                if (streamType_ == StreamType::FETCH_HEADER) {
                    mediaObserver_->onFetchStreamEnd(fetchRequestId_, streamId_);
                }
                else {
                    subgroupHeader_.receivedAt = moq::Clock::now();
                    mediaObserver_->onEndOfStream(subgroupHeader_);
                }
            }
            parseState_ = ParseState::STREAM_FIN_DELIVERED;
        }
        else {
            MOQ_LOG_ERROR("{}[process] FIN before complete object boundary, state:{} unread:{} error:{}", logPrefix_, static_cast<int>(parseState_),
                          left + partialHeader_.size(), static_cast<int>(connError_));
            connError_ = ErrorCode::PROTOCOL_VIOLATION;
        }
    }
    if (!endOfStream && connError_ == ErrorCode::PARSE_UNDERFLOW) {
        connError_ = ErrorCode::NO_ERROR;
    }
    return connError_;
}

// Decode complete headers in place. For a split header, take only bytes known to belong to it.
// A properties block can be large, but its declared length lets us append it in one step.
bool MoqMediaStream::readHeader(const uint8_t*& data, size_t& size)
{
    if (partialHeader_.empty()) {
        const auto available = std::min(size, kMaxHeaderBytes);
        const auto n = decodeHeader(data, available);
        if (n > available) {
            connError_ = ErrorCode::INTERNAL_ERROR;
            return false;
        }
        if (n) {
            data += n;
            size -= n;
            return true;
        }
        if (connError_ != ErrorCode::PARSE_UNDERFLOW)
            return false;
        if (size >= kMaxHeaderBytes) {
            connError_ = ErrorCode::INTERNAL_ERROR;
            return false;
        }
        partialHeader_.assign(data, data + size);
        data += size;
        size = 0;
    }

    while (true) {
        if (missing_ > kMaxHeaderBytes - partialHeader_.size()) {
            connError_ = ErrorCode::INTERNAL_ERROR;
            return false;
        }
        if (!size)
            return false;
        const auto take = std::min<size_t>(size, missing_);
        if (partialHeader_.size() + take > kMaxHeaderBytes / 2)
            partialHeader_.reserve(kMaxHeaderBytes);
        partialHeader_.insert(partialHeader_.end(), data, data + take);
        data += take;
        size -= take;
        missing_ -= take;
        if (missing_) {
            connError_ = ErrorCode::PARSE_UNDERFLOW;
            return false;
        }
        const auto n = decodeHeader(partialHeader_.data(), partialHeader_.size());
        if (n) {
            if (n != partialHeader_.size()) {
                connError_ = ErrorCode::INTERNAL_ERROR;
                return false;
            }
            std::vector<uint8_t>().swap(partialHeader_);
            return true;
        }
        if (connError_ != ErrorCode::PARSE_UNDERFLOW)
            return false;
    }
}

size_t MoqMediaStream::decodeHeader(const uint8_t* data, size_t size)
{
    missing_ = 1;
    connError_ = ErrorCode::NO_ERROR;
    if (parseState_ == ParseState::OBJECT_STREAM)
        return subgroupDecoder_.parseSubgroupHeader(data, size, subgroupHeader_, subgroupOptions_, connError_);
    if (parseState_ == ParseState::FETCH_HEADER) {
        const auto n = moq::readVi64(data, size, fetchRequestId_);
        if (!n)
            connError_ = ErrorCode::PARSE_UNDERFLOW;
        return n;
    }
    if (streamType_ == StreamType::FETCH_HEADER)
        return fetchDecoder_.decode(data, size, currentFetchObjectHeader_, connError_, &missing_);
    currentObjectHeader_.properties.clear();
    return subgroupDecoder_.parseSubgroupObjectHeader(data, size, currentObjectHeader_, subgroupOptions_, connError_, &missing_);
}
