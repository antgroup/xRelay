// SPDX-License-Identifier: MIT
#include "protocol/MoqStream.h"
#include "protocol/MoqCodec.h"
#include "util/Logger.h"
#include <algorithm>
#include <cstring>

bool moq::ControlStream::accept(const Message& message)
{
    if (!setupReceived) {
        setupReceived = message.type == Type::SETUP;
        if (setupReceived) {
            for (const auto& option : std::get<Setup>(message.body).options) {
                if (option.type == PARAM_KEY_BIDI_CHANNEL)
                    businessEnabled = std::get<uint64_t>(option.value) == BIDI_CHANNEL_VERSION;
            }
        }
        return setupReceived;
    }
    if (message.type != Type::GOAWAY || goAwayReceived || !std::get<GoAway>(message.body).uri.empty())
        return false;
    goAwayReceived = true;
    return true;
}

bool MoqRequestStream::accept(const moq::Message& message)
{
    using moq::Type;
    const auto type = message.type;
    if (publishDone)
        return false;
    if (type == Type::GOAWAY && (request || locallyInitiated)) {
        if (goAwayReceived || !std::get<moq::GoAway>(message.body).uri.empty())
            return false;
        goAwayReceived = true;
        return true;
    }
    if (locallyInitiated && !request) {
        switch (type) {
            case Type::SUBSCRIBE_OK:
                request = Type::SUBSCRIBE;
                return true;
            case Type::FETCH_OK:
                request = Type::FETCH;
                return true;
            case Type::REQUEST_OK:
                request = Type::PUBLISH;
                return true;
            case Type::REQUEST_ERROR:
                request = type;
                publishDone = true;
                return true;
            default:
                return false;
        }
    }
    const bool peerPublishes = request == (locallyInitiated ? Type::SUBSCRIBE : Type::PUBLISH);
    if (type == Type::PUBLISH_DONE && peerPublishes) {
        publishDone = true;
        return true;
    }
    if (request) {
        if (type == Type::REQUEST_UPDATE)
            return *request != Type::TRACK_STATUS && !(locallyInitiated && *request == Type::FETCH);
        if (type == Type::REQUEST_OK || type == Type::REQUEST_ERROR)
            return peerPublishes || (locallyInitiated && *request == Type::FETCH);
        return peerPublishes && type == Type::PUBLISH_STATE_NOTIFY;
    }
    switch (type) {
        case Type::SUBSCRIBE:
        case Type::PUBLISH:
        case Type::FETCH:
        case Type::TRACK_STATUS:
        case Type::PUBLISH_NAMESPACE:
        case Type::SUBSCRIBE_NAMESPACE:
        case Type::SUBSCRIBE_TRACKS:
            request = type;
            return true;
        default:
            return false;
    }
}

MoqMediaStream::MoqMediaStream(uint64_t streamId, uint64_t type, MediaCallback* cbk, const std::string& logPrefix)
    : logPreffix_(logPrefix), mediaObs_(cbk), streamId_(streamId)
{
    if (type == static_cast<uint64_t>(StreamType::FETCH_HEADER)) {
        streamType_ = StreamType::FETCH_HEADER;
        parseState_ = ParseState::FETCH_HEADER;
    }
    else {
        subgroupHeader_.type = type;
        subgroupOptions_ = moq::getSubgroupOptions(static_cast<StreamType>(type));
    }
    MOQ_LOG_DEBUG("{}[MoqMediaStream] construct", logPreffix_);
}

MoqMediaStream::~MoqMediaStream()
{
    MOQ_LOG_DEBUG("{}[~MoqMediaStream] destroy", logPreffix_);
}

ErrorCode MoqMediaStream::process(const uint8_t* buf, size_t bufLen, uint8_t fin)
{
    if (!buf && bufLen > 0) {
        return ErrorCode::INTERNAL_ERROR;
    }
    if (wpos_ + bufLen > MEDIA_BUFFER_NAX_LEN) {
        memmove(buffer_, buffer_ + rpos_, wpos_ - rpos_);
        wpos_ = wpos_ - rpos_;
        rpos_ = 0;
    }
    if (wpos_ + bufLen > MEDIA_BUFFER_NAX_LEN) {
        MOQ_LOG_ERROR("{}[process] exceed MEDIA_BUFFER_NAX_LEN", logPreffix_);
        return ErrorCode::INTERNAL_ERROR;
    }
    if (bufLen > 0) {
        memcpy(buffer_ + wpos_, buf, bufLen);
    }
    wpos_ += bufLen;
    size_t left = wpos_ - rpos_;
    int ret = 0;
    finReceived_ |= fin == 1;
    const bool endOfStream = finReceived_;
    while (connError_ == ErrorCode::NO_ERROR && (wpos_ - rpos_ > 0 || parseState_ == ParseState::WAIT_ALIAS)) {
        switch (parseState_) {
            case ParseState::OBJECT_STREAM: {
                ret = parser_.parseSubgroupHeader(buffer_ + rpos_, wpos_ - rpos_, subgroupHeader_, subgroupOptions_, connError_);
                if (ret <= 0) {
                    break;
                }
                rpos_ += ret;
                parseState_ = ParseState::WAIT_ALIAS;
                break;
            }
            case ParseState::WAIT_ALIAS: {
                if (mediaObs_ && !mediaObs_->canStartSubgroup(subgroupHeader_))
                    return ErrorCode::NO_ERROR;
                parseState_ = ParseState::MULTI_OBJECT_HEADER;
                if (subgroupOptions_.subgroupIdFormat != SubgroupIDFormat::FirstObject) {
                    if (mediaObs_) {
                        MOQ_LOG_DEBUG("{}[process] onSubgroupBegin {}", logPreffix_, subgroupHeader_.logString());
                        mediaObs_->onSubgroupBegin(subgroupHeader_, subgroupOptions_);
                    }
                    subgroupBeginDelivered_ = true;
                }
                break;
            }
            case ParseState::MULTI_OBJECT_HEADER: {
                if (streamType_ == StreamType::FETCH_HEADER) {
                    ret = fetchDecoder_.decode(buffer_ + rpos_, wpos_ - rpos_, currentFetchObjectHeader_, connError_);
                }
                else if (streamType_ == StreamType::SUBGROUP_HEADER_SG) {
                    currentObjectHeader_.properties.clear();
                    ret = parser_.parseSubgroupObjectHeader(buffer_ + rpos_, wpos_ - rpos_, currentObjectHeader_, subgroupOptions_, connError_);
                }
                if (ret <= 0) {
                    break;
                }
                rpos_ += ret;
                if (streamType_ != StreamType::FETCH_HEADER) {
                    if (subgroupHeader_.receivedAt == moq::Clock::time_point{})
                        subgroupHeader_.firstObject.read(currentObjectHeader_.properties);
                    subgroupHeader_.receivedAt = moq::Clock::now();
                }
                if (streamType_ == StreamType::SUBGROUP_HEADER_SG && !subgroupBeginDelivered_ &&
                    subgroupOptions_.subgroupIdFormat == SubgroupIDFormat::FirstObject) {
                    subgroupHeader_.subGroupId = currentObjectHeader_.objectId;
                    if (mediaObs_) {
                        MOQ_LOG_DEBUG("{}[process] onSubgroupBegin {} (subgroup from first object)", logPreffix_, subgroupHeader_.logString());
                        mediaObs_->onSubgroupBegin(subgroupHeader_, subgroupOptions_);
                    }
                    subgroupBeginDelivered_ = true;
                }
                if (streamType_ == StreamType::FETCH_HEADER) {
                    currentFetchObjectHeader_.left = currentFetchObjectHeader_.payloadLength;
                    if (currentFetchObjectHeader_.objectStatus.has_value()) {
                        if (mediaObs_) {
                            mediaObs_->onFetchObjectStatus(fetchRequestId_, streamId_, currentFetchObjectHeader_);
                        }
                    }
                    else {
                        if (mediaObs_) {
                            mediaObs_->onFetchObjectHeader(fetchRequestId_, streamId_, currentFetchObjectHeader_);
                        }
                        if (currentFetchObjectHeader_.payloadLength)
                            parseState_ = ParseState::OBJECT_PAYLOAD;
                    }
                }
                else if (currentObjectHeader_.objectStatus == ObjectStatus::NORMAL) {
                    currentObjectHeader_.left = currentObjectHeader_.payloadLength;
                    if (mediaObs_) {
                        MOQ_LOG_DEBUG("{}[process] onObjectHeader {} {}", logPreffix_, subgroupHeader_.logString(), currentObjectHeader_.logString());
                        mediaObs_->onObjectHeader(subgroupHeader_, currentObjectHeader_);
                    }
                    if (currentObjectHeader_.payloadLength == 0) {
                        if (mediaObs_)
                            mediaObs_->onObjectPayload(subgroupHeader_, currentObjectHeader_, buffer_ + rpos_, 0, true, false);
                    }
                    else {
                        parseState_ = ParseState::OBJECT_PAYLOAD;
                    }
                }
                else {
                    if (mediaObs_) {
                        MOQ_LOG_DEBUG("{}[process] onObjectStatus {} {}", logPreffix_, subgroupHeader_.logString(), currentObjectHeader_.logString());
                        mediaObs_->onObjectStatus(subgroupHeader_, currentObjectHeader_);
                    }
                }
                break;
            }
            case ParseState::OBJECT_PAYLOAD: {
                left = wpos_ - rpos_;
                const uint64_t payloadLeft = streamType_ == StreamType::FETCH_HEADER ? currentFetchObjectHeader_.left : currentObjectHeader_.left;
                int arrivedPaloadLength = static_cast<int>(std::min<uint64_t>(left, payloadLeft));
                if (arrivedPaloadLength > 0) {
                    if (streamType_ == StreamType::FETCH_HEADER) {
                        currentFetchObjectHeader_.left -= arrivedPaloadLength;
                    }
                    else {
                        currentObjectHeader_.left -= arrivedPaloadLength;
                    }
                    bool endOfObject = streamType_ == StreamType::FETCH_HEADER ? currentFetchObjectHeader_.left == 0 : currentObjectHeader_.left == 0;
                    bool streamEof = static_cast<size_t>(arrivedPaloadLength) == left && endOfObject && endOfStream;
                    if (mediaObs_) {
                        if (streamType_ == StreamType::FETCH_HEADER) {
                            mediaObs_->onFetchObjectPayload(fetchRequestId_, streamId_, currentFetchObjectHeader_, buffer_ + rpos_,
                                                            arrivedPaloadLength, endOfObject, streamEof);
                        }
                        else {
                            MOQ_LOG_DEBUG("{}[process] onObjectPayload {} {} size:{}", logPreffix_, subgroupHeader_.logString(),
                                          currentObjectHeader_.logString(), arrivedPaloadLength);
                            mediaObs_->onObjectPayload(subgroupHeader_, currentObjectHeader_, buffer_ + rpos_, arrivedPaloadLength, endOfObject,
                                                       streamEof);
                        }
                    }
                    rpos_ += arrivedPaloadLength;
                    if (endOfStream && !endOfObject) {
                        MOQ_LOG_ERROR("{}[process] End of stream before end of object", logPreffix_);
                        connError_ = ErrorCode::PROTOCOL_VIOLATION;
                        break;
                    }
                    if (endOfObject) {
                        parseState_ = ParseState::MULTI_OBJECT_HEADER;
                    }
                }
                else {
                    MOQ_LOG_INFO("{}[process] wait arrivedPaloadLength", logPreffix_);
                    connError_ = ErrorCode::PARSE_UNDERFLOW;
                }
                break;
            }
            case ParseState::STREAM_FIN_DELIVERED: {
                // MOQ_LOG_INFO("{}[process] Bytes={} remaining in STREAM_FIN_DELIVERED", logPreffix_, readBuf_.size() - readBufProcessed_);
                connError_ = ErrorCode::PROTOCOL_VIOLATION;
                break;
            }
            case ParseState::FETCH_HEADER: {
                ret = moq::readVi64(buffer_ + rpos_, wpos_ - rpos_, fetchRequestId_);
                if (!ret) {
                    connError_ = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
                rpos_ += ret;
                parseState_ = ParseState::MULTI_OBJECT_HEADER;
                if (mediaObs_) {
                    mediaObs_->onFetchStreamBegin(fetchRequestId_, streamId_);
                }
                break;
            }
        }
    }
    if (connError_ == ErrorCode::PROTOCOL_VIOLATION) {
        MOQ_LOG_ERROR("{}[process] process fail", logPreffix_);
    }
    if (endOfStream && parseState_ != ParseState::STREAM_FIN_DELIVERED) {
        if (connError_ == ErrorCode::NO_ERROR && rpos_ == wpos_ && parseState_ == ParseState::MULTI_OBJECT_HEADER) {
            if (mediaObs_) {
                if (streamType_ == StreamType::FETCH_HEADER) {
                    mediaObs_->onFetchStreamEnd(fetchRequestId_, streamId_);
                }
                else {
                    subgroupHeader_.receivedAt = moq::Clock::now();
                    mediaObs_->onEndOfStream(subgroupHeader_);
                }
            }
            parseState_ = ParseState::STREAM_FIN_DELIVERED;
        }
        else {
            MOQ_LOG_ERROR("{}[process] FIN before complete object boundary, state:{} unread:{} error:{}", logPreffix_, static_cast<int>(parseState_),
                          wpos_ - rpos_, static_cast<int>(connError_));
            connError_ = ErrorCode::PROTOCOL_VIOLATION;
        }
    }
    if (!endOfStream && connError_ == ErrorCode::PARSE_UNDERFLOW) {
        connError_ = ErrorCode::NO_ERROR;
    }
    return connError_;
}
