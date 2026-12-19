// SPDX-License-Identifier: MIT
#include "protocol/MoqStream.h"
#include "protocol/MoqCodec.h"
#include "util/Logger.h"
#include <algorithm>
#include <cstring>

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

ErrorCode MoqMediaStream::process(const uint8_t* buf, size_t bufLen, uint8_t fin)
{
    if ((!buf && bufLen > 0) || readPos_ > writePos_ || writePos_ > sizeof(buffer_)) {
        return ErrorCode::INTERNAL_ERROR;
    }
    const auto unread = writePos_ - readPos_;
    if (bufLen > sizeof(buffer_) - unread) {
        MOQ_LOG_ERROR("{}[process] exceed MEDIA_BUFFER_NAX_LEN", logPrefix_);
        return ErrorCode::INTERNAL_ERROR;
    }
    if (bufLen > sizeof(buffer_) - writePos_) {
        memmove(buffer_, buffer_ + readPos_, unread);
        writePos_ = unread;
        readPos_ = 0;
    }
    if (bufLen > 0) {
        memcpy(buffer_ + writePos_, buf, bufLen);
    }
    writePos_ += bufLen;
    finReceived_ |= fin == 1;
    const bool endOfStream = finReceived_;
    while (connError_ == ErrorCode::NO_ERROR && (readPos_ < writePos_ || parseState_ == ParseState::WAIT_ALIAS)) {
        const size_t available = writePos_ - readPos_;
        switch (parseState_) {
            case ParseState::OBJECT_STREAM: {
                const auto ret = subgroupDecoder_.parseSubgroupHeader(buffer_ + readPos_, available, subgroupHeader_, subgroupOptions_, connError_);
                if (ret <= 0) {
                    break;
                }
                if (static_cast<size_t>(ret) > available)
                    return ErrorCode::INTERNAL_ERROR;
                readPos_ += ret;
                parseState_ = ParseState::WAIT_ALIAS;
                break;
            }
            case ParseState::WAIT_ALIAS: {
                if (mediaObserver_ && !mediaObserver_->canStartSubgroup(subgroupHeader_))
                    return ErrorCode::NO_ERROR;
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
                size_t ret = 0;
                if (streamType_ == StreamType::FETCH_HEADER) {
                    ret = fetchDecoder_.decode(buffer_ + readPos_, available, currentFetchObjectHeader_, connError_);
                }
                else if (streamType_ == StreamType::SUBGROUP_HEADER_SG) {
                    currentObjectHeader_.properties.clear();
                    ret = subgroupDecoder_.parseSubgroupObjectHeader(buffer_ + readPos_, available, currentObjectHeader_, subgroupOptions_,
                                                                     connError_);
                }
                if (!ret) {
                    break;
                }
                if (ret > available)
                    return ErrorCode::INTERNAL_ERROR;
                readPos_ += ret;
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
                }
                else if (currentObjectHeader_.objectStatus == ObjectStatus::NORMAL) {
                    currentObjectHeader_.payloadLeft = currentObjectHeader_.payloadLength;
                    if (mediaObserver_) {
                        MOQ_LOG_DEBUG("{}[process] onObjectHeader {} {}", logPrefix_, subgroupHeader_.logString(), currentObjectHeader_.logString());
                        mediaObserver_->onObjectHeader(subgroupHeader_, currentObjectHeader_);
                    }
                    if (currentObjectHeader_.payloadLength == 0) {
                        if (mediaObserver_)
                            mediaObserver_->onObjectPayload(subgroupHeader_, currentObjectHeader_, buffer_ + readPos_, 0, true, false);
                    }
                    else {
                        parseState_ = ParseState::OBJECT_PAYLOAD;
                    }
                }
                else {
                    if (mediaObserver_) {
                        MOQ_LOG_DEBUG("{}[process] onObjectStatus {} {}", logPrefix_, subgroupHeader_.logString(), currentObjectHeader_.logString());
                        mediaObserver_->onObjectStatus(subgroupHeader_, currentObjectHeader_);
                    }
                }
                break;
            }
            case ParseState::OBJECT_PAYLOAD: {
                auto& payloadLeft =
                    streamType_ == StreamType::FETCH_HEADER ? currentFetchObjectHeader_.payloadLeft : currentObjectHeader_.payloadLeft;
                const size_t payloadSize = std::min<uint64_t>(available, payloadLeft);
                if (payloadSize > 0) {
                    payloadLeft -= payloadSize;
                    const bool endOfObject = payloadLeft == 0;
                    const bool streamEof = payloadSize == available && endOfObject && endOfStream;
                    if (mediaObserver_) {
                        if (streamType_ == StreamType::FETCH_HEADER) {
                            mediaObserver_->onFetchObjectPayload(fetchRequestId_, streamId_, currentFetchObjectHeader_, buffer_ + readPos_,
                                                                 payloadSize, endOfObject, streamEof);
                        }
                        else {
                            MOQ_LOG_DEBUG("{}[process] onObjectPayload {} {} size:{}", logPrefix_, subgroupHeader_.logString(),
                                          currentObjectHeader_.logString(), payloadSize);
                            mediaObserver_->onObjectPayload(subgroupHeader_, currentObjectHeader_, buffer_ + readPos_, payloadSize,
                                                            endOfObject, streamEof);
                        }
                    }
                    readPos_ += payloadSize;
                    if (endOfStream && !endOfObject) {
                        MOQ_LOG_ERROR("{}[process] End of stream before end of object", logPrefix_);
                        connError_ = ErrorCode::PROTOCOL_VIOLATION;
                        break;
                    }
                    if (endOfObject) {
                        parseState_ = ParseState::MULTI_OBJECT_HEADER;
                    }
                }
                else {
                    MOQ_LOG_INFO("{}[process] wait payloadSize", logPrefix_);
                    connError_ = ErrorCode::PARSE_UNDERFLOW;
                }
                break;
            }
            case ParseState::STREAM_FIN_DELIVERED: {
                // MOQ_LOG_INFO("{}[process] Bytes={} remaining in STREAM_FIN_DELIVERED", logPrefix_, readBuf_.size() - readBufProcessed_);
                connError_ = ErrorCode::PROTOCOL_VIOLATION;
                break;
            }
            case ParseState::FETCH_HEADER: {
                const auto ret = moq::readVi64(buffer_ + readPos_, available, fetchRequestId_);
                if (!ret) {
                    connError_ = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
                if (ret > available)
                    return ErrorCode::INTERNAL_ERROR;
                readPos_ += ret;
                parseState_ = ParseState::MULTI_OBJECT_HEADER;
                if (mediaObserver_) {
                    mediaObserver_->onFetchStreamBegin(fetchRequestId_, streamId_);
                }
                break;
            }
        }
    }
    if (connError_ == ErrorCode::PROTOCOL_VIOLATION) {
        MOQ_LOG_ERROR("{}[process] process fail", logPrefix_);
    }
    if (endOfStream && parseState_ != ParseState::STREAM_FIN_DELIVERED) {
        if (connError_ == ErrorCode::NO_ERROR && readPos_ == writePos_ && parseState_ == ParseState::MULTI_OBJECT_HEADER) {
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
                          writePos_ - readPos_, static_cast<int>(connError_));
            connError_ = ErrorCode::PROTOCOL_VIOLATION;
        }
    }
    if (!endOfStream && connError_ == ErrorCode::PARSE_UNDERFLOW) {
        connError_ = ErrorCode::NO_ERROR;
    }
    return connError_;
}
