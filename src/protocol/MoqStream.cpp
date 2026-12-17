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
    return !request_ || (peerPublishes() && !terminalReceived_) ? Result::ResetStream : Result::Ok;
}

bool MoqRequestStream::accept(const moq::Message& message)
{
    using moq::Type;
    const auto type = message.type;
    if (terminalReceived_)
        return false;
    if (type == Type::GOAWAY && (request_ || locallyInitiated)) {
        if (goAwayReceived_ || !std::get<moq::GoAway>(message.body).uri.empty())
            return false;
        goAwayReceived_ = true;
        return true;
    }
    if (locallyInitiated && !request_) {
        switch (type) {
            case Type::SUBSCRIBE_OK:
                request_ = Type::SUBSCRIBE;
                return true;
            case Type::FETCH_OK:
                request_ = Type::FETCH;
                return true;
            case Type::REQUEST_OK:
                request_ = Type::PUBLISH;
                return true;
            case Type::REQUEST_ERROR:
                request_ = type;
                terminalReceived_ = true;
                return true;
            default:
                return false;
        }
    }
    if (type == Type::PUBLISH_DONE && peerPublishes()) {
        terminalReceived_ = true;
        return true;
    }
    if (request_) {
        if (type == Type::REQUEST_UPDATE)
            return *request_ != Type::TRACK_STATUS && !(locallyInitiated && *request_ == Type::FETCH);
        if (type == Type::REQUEST_OK || type == Type::REQUEST_ERROR)
            return peerPublishes() || (locallyInitiated && *request_ == Type::FETCH);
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
            return true;
        default:
            return false;
    }
}

MoqMediaStream::MoqMediaStream(uint64_t streamId, uint64_t type, MediaCallback* cbk, const std::string& logPrefix)
    : logPrefix_(logPrefix), mediaObserver_(cbk), streamId_(streamId)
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
    if (!buf && bufLen > 0) {
        return ErrorCode::INTERNAL_ERROR;
    }
    if (writePos_ + bufLen > MEDIA_BUFFER_NAX_LEN) {
        memmove(buffer_, buffer_ + readPos_, writePos_ - readPos_);
        writePos_ = writePos_ - readPos_;
        readPos_ = 0;
    }
    if (writePos_ + bufLen > MEDIA_BUFFER_NAX_LEN) {
        MOQ_LOG_ERROR("{}[process] exceed MEDIA_BUFFER_NAX_LEN", logPrefix_);
        return ErrorCode::INTERNAL_ERROR;
    }
    if (bufLen > 0) {
        memcpy(buffer_ + writePos_, buf, bufLen);
    }
    writePos_ += bufLen;
    size_t left = writePos_ - readPos_;
    int ret = 0;
    finReceived_ |= fin == 1;
    const bool endOfStream = finReceived_;
    while (connError_ == ErrorCode::NO_ERROR && (writePos_ - readPos_ > 0 || parseState_ == ParseState::WAIT_ALIAS)) {
        switch (parseState_) {
            case ParseState::OBJECT_STREAM: {
                ret = subgroupDecoder_.parseSubgroupHeader(buffer_ + readPos_, writePos_ - readPos_, subgroupHeader_, subgroupOptions_, connError_);
                if (ret <= 0) {
                    break;
                }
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
                if (streamType_ == StreamType::FETCH_HEADER) {
                    ret = fetchDecoder_.decode(buffer_ + readPos_, writePos_ - readPos_, currentFetchObjectHeader_, connError_);
                }
                else if (streamType_ == StreamType::SUBGROUP_HEADER_SG) {
                    currentObjectHeader_.properties.clear();
                    ret = subgroupDecoder_.parseSubgroupObjectHeader(buffer_ + readPos_, writePos_ - readPos_, currentObjectHeader_, subgroupOptions_,
                                                                     connError_);
                }
                if (ret <= 0) {
                    break;
                }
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
                    if (currentFetchObjectHeader_.objectStatus.has_value()) {
                        if (mediaObserver_) {
                            mediaObserver_->onFetchObjectStatus(fetchRequestId_, streamId_, currentFetchObjectHeader_);
                        }
                    }
                    else {
                        if (mediaObserver_) {
                            mediaObserver_->onFetchObjectHeader(fetchRequestId_, streamId_, currentFetchObjectHeader_);
                        }
                        if (currentFetchObjectHeader_.payloadLength)
                            parseState_ = ParseState::OBJECT_PAYLOAD;
                    }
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
                left = writePos_ - readPos_;
                const uint64_t payloadLeft =
                    streamType_ == StreamType::FETCH_HEADER ? currentFetchObjectHeader_.payloadLeft : currentObjectHeader_.payloadLeft;
                int arrivedPaloadLength = static_cast<int>(std::min<uint64_t>(left, payloadLeft));
                if (arrivedPaloadLength > 0) {
                    if (streamType_ == StreamType::FETCH_HEADER) {
                        currentFetchObjectHeader_.payloadLeft -= arrivedPaloadLength;
                    }
                    else {
                        currentObjectHeader_.payloadLeft -= arrivedPaloadLength;
                    }
                    bool endOfObject =
                        streamType_ == StreamType::FETCH_HEADER ? currentFetchObjectHeader_.payloadLeft == 0 : currentObjectHeader_.payloadLeft == 0;
                    bool streamEof = static_cast<size_t>(arrivedPaloadLength) == left && endOfObject && endOfStream;
                    if (mediaObserver_) {
                        if (streamType_ == StreamType::FETCH_HEADER) {
                            mediaObserver_->onFetchObjectPayload(fetchRequestId_, streamId_, currentFetchObjectHeader_, buffer_ + readPos_,
                                                                 arrivedPaloadLength, endOfObject, streamEof);
                        }
                        else {
                            MOQ_LOG_DEBUG("{}[process] onObjectPayload {} {} size:{}", logPrefix_, subgroupHeader_.logString(),
                                          currentObjectHeader_.logString(), arrivedPaloadLength);
                            mediaObserver_->onObjectPayload(subgroupHeader_, currentObjectHeader_, buffer_ + readPos_, arrivedPaloadLength,
                                                            endOfObject, streamEof);
                        }
                    }
                    readPos_ += arrivedPaloadLength;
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
                    MOQ_LOG_INFO("{}[process] wait arrivedPaloadLength", logPrefix_);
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
                ret = moq::readVi64(buffer_ + readPos_, writePos_ - readPos_, fetchRequestId_);
                if (!ret) {
                    connError_ = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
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
