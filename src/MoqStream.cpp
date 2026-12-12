// SPDX-License-Identifier: MIT
#include "MoqStream.h"
#include "MoqLogger.h"
#include "MoqUtil.h"
#include "QuicUtil.h"
#include "util/Util.h"
#include <cstring>

namespace {
constexpr size_t kControlBufferLimit = 10 * 1024;
}

bool moq::ControlStream::accept(const Message& message)
{
    if (!setupReceived) {
        setupReceived = message.type == Type::SETUP;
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
    if (request) {
        if (type == Type::GOAWAY) {
            if (goAwayReceived || !std::get<moq::GoAway>(message.body).uri.empty())
                return false;
            goAwayReceived = true;
            return true;
        }
        if (type == Type::REQUEST_UPDATE)
            return *request != Type::TRACK_STATUS;
        return *request == Type::PUBLISH && type == Type::PUBLISH_DONE;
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

MoqControlStream::MoqControlStream(uint64_t version) : buffer_(std::make_unique<uint8_t[]>(kControlBufferLimit))
{
    parser_.setVersion(version);
}

bool MoqControlStream::append(const uint8_t* data, size_t size)
{
    if (size == 0 || data == nullptr) {
        return true;
    }
    if (size > kControlBufferLimit - wpos_) {
        memmove(buffer_.get(), buffer_.get() + rpos_, wpos_ - rpos_);
        wpos_ -= rpos_;
        rpos_ = 0;
    }
    if (size > kControlBufferLimit - wpos_) {
        MOQ_LOG_ERROR("[MoqControlStream][append] control stream buffer limit exceeded");
        return false;
    }
    memcpy(buffer_.get() + wpos_, data, size);
    wpos_ += size;
    return true;
}

ErrorCode MoqControlStream::parseNextFrame()
{
    int ret = 0;
    bool parseContinue = true;
    while (parseContinue) {
        switch (parseState_) {
            case ParseState::MSG_TYPE: {
                ErrorCode code = ErrorCode::NO_ERROR;
                ret = parser_.parseMsgType(buffer_.get() + rpos_, wpos_ - rpos_, info_.type, code);
                if (ret == 0) {
                    parseContinue = false;
                    break;
                }
                rpos_ += ret;
                parseState_ = ParseState::MSG_LENGTH;
                MOQ_LOG_DEBUG("ParseState::MSG_TYPE : {}", (int)info_.type);
                // fall through to MSG_LENGTH
            }
            case ParseState::MSG_LENGTH: {
                if (wpos_ - rpos_ < 2) {
                    parseContinue = false;
                    break;
                }
                ret = QuicUtil::readVarintLength(buffer_.get() + rpos_, &info_.length);
                rpos_ += ret;
                if (info_.length == 0 || info_.length > kControlBufferLimit) {
                    return ErrorCode::PROTOCOL_VIOLATION;
                }
                parseState_ = ParseState::MSG_PAYLOAD;
                MOQ_LOG_DEBUG("ParseState::MSG_LENGTH : {}", info_.length);
                // fall through to MSG_PAYLOAD
            }
            case ParseState::MSG_PAYLOAD: {
                if (wpos_ - rpos_ < info_.length) {
                    parseContinue = false;
                    break;
                }
                ErrorCode code = ErrorCode::NO_ERROR;
                ret = parseMsg(buffer_.get() + rpos_, info_.length, info_.type, code);
                // The complete declared payload is already buffered. Underflow
                // here is a malformed frame, not a reason to await more bytes.
                if (ret <= 0 || static_cast<uint64_t>(ret) != info_.length || code != ErrorCode::NO_ERROR) {
                    return ErrorCode::PROTOCOL_VIOLATION;
                }
                rpos_ += ret;
                parseState_ = ParseState::MSG_TYPE;
                return ErrorCode::GETCOMPLETED_INFO;
            }
            default:
                break;
        }
    }
    return ErrorCode::NO_ERROR;
}

int MoqControlStream::parseMsg(const uint8_t* buf, size_t bufLen, MoqMsgType type, ErrorCode& code)
{
    int ret = 0;
    switch (type) {
        case MoqMsgType::SERVER_SETUP: {
            ServerSetup ss;
            ret = parser_.parseServerSetup(buf, bufLen, ss, code);
            info_.content = std::move(ss);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::CLIENT_SETUP: {
            ClientSetup cs;
            ret = parser_.parseClientSetup(buf, bufLen, cs, code);
            if (ret <= 0)
                return 0;
            info_.content = std::move(cs);
            break;
        }
        case MoqMsgType::PUBLISH_NAMESPACE: {
            PublishNamespace pubns;
            ret = parser_.parsePublishNamespace(buf, bufLen, pubns, code);
            if (pubns.trackNamespace.size() == 1) {
                pubns.trackNamespace.trackNamespace = Util::split(pubns.trackNamespace.trackNamespace[0], "/");
            }
            info_.content = std::move(pubns);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::PUBLISH_NAMESPACE_DONE: {
            PublishNamespaceDone done;
            ret = parser_.parsePublishNamespaceDone(buf, bufLen, done, code);
            if (done.trackNamespace.size() == 1) {
                done.trackNamespace.trackNamespace = Util::split(done.trackNamespace.trackNamespace[0], "/");
            }
            info_.content = std::move(done);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::SUBSCRIBE_NAMESPACE: {
            SubscribeNamespace subns;
            ret = parser_.parseSubscribeNamespace(buf, bufLen, subns, code);
            if (subns.trackNamespacePrefix.size() == 1) {
                subns.trackNamespacePrefix.trackNamespace = Util::split(subns.trackNamespacePrefix.trackNamespace[0], "/");
            }
            info_.content = std::move(subns);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::SUBSCRIBE_NAMESPACE_OK: {
            SubscribeNamespaceOk subnsOk;
            ret = parser_.parseSubscribeNamespaceOk(buf, bufLen, subnsOk, code);
            info_.content = std::move(subnsOk);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::UNSUBSCRIBE_NAMESPACE: {
            UnSubscribeNamespace unSubns;
            ret = parser_.parseUnSubscribeNamespace(buf, bufLen, unSubns, code);
            if (unSubns.trackNamespacePrefix.has_value() && unSubns.trackNamespacePrefix->size() == 1) {
                unSubns.trackNamespacePrefix->trackNamespace = Util::split(unSubns.trackNamespacePrefix->trackNamespace[0], "/");
            }
            info_.content = std::move(unSubns);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::PUBLISH: {
            Publish pub;
            ret = parser_.parsePublish(buf, bufLen, pub, code);

            if (pub.fullTrackName.trackNamespace.size() == 1) {
                pub.fullTrackName.trackNamespace.trackNamespace = Util::split(pub.fullTrackName.trackNamespace.trackNamespace[0], "/");
            }

            info_.content = std::move(pub);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::PUBLISH_OK: {
            PublishOk pubOk;
            ret = parser_.parsePublishOk(buf, bufLen, pubOk, code);
            info_.content = std::move(pubOk);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::PUBLISH_DONE: {
            PublishDone pubd;
            ret = parser_.parsePublishDone(buf, bufLen, pubd, code);
            info_.content = std::move(pubd);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::SUBSCRIBE: {
            Subscribe sub;
            ret = parser_.parseSubscribe(buf, bufLen, sub, code);

            if (sub.fullTrackName.trackNamespace.size() == 1) {
                sub.fullTrackName.trackNamespace.trackNamespace = Util::split(sub.fullTrackName.trackNamespace.trackNamespace[0], "/");
            }

            info_.content = std::move(sub);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::SUBSCRIBE_OK: {
            SubscribeOk subOk;
            ret = parser_.parseSubscribeOk(buf, bufLen, subOk, code);
            info_.content = std::move(subOk);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::UNSUBSCRIBE: {
            UnSubscribe unSub;
            ret = parser_.parseUnSubscribe(buf, bufLen, unSub, code);
            info_.content = std::move(unSub);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::SUBSCRIBE_UPDATE: {
            SubscribeUpdate subscribeUpdate;
            ret = parser_.parseSubscribeUpdate(buf, bufLen, subscribeUpdate, code);
            info_.content = std::move(subscribeUpdate);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::SUBSCRIBE_ERROR: {
            RequestError subErr;
            ret = parser_.parseRequestError(buf, bufLen, subErr, code);
            info_.content = std::move(subErr);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::FETCH: {
            Fetch fetch;
            ret = parser_.parseFetch(buf, bufLen, fetch, code);
            if (fetch.fetchType == FetchType::Standalone && fetch.standalone.has_value() &&
                fetch.standalone->fullTrackName.trackNamespace.size() == 1) {
                fetch.standalone->fullTrackName.trackNamespace.trackNamespace =
                    Util::split(fetch.standalone->fullTrackName.trackNamespace.trackNamespace[0], "/");
            }
            info_.content = std::move(fetch);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::PUBLISH_ERROR: {
            RequestError pubErr;
            ret = parser_.parseRequestError(buf, bufLen, pubErr, code);
            info_.content = std::move(pubErr);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::FETCH_OK: {
            FetchOk fetchOk;
            ret = parser_.parseFetchOk(buf, bufLen, fetchOk, code);
            info_.content = std::move(fetchOk);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::FETCH_CANCEL: {
            FetchCancel fetchCancel;
            ret = parser_.parseFetchCancel(buf, bufLen, fetchCancel, code);
            info_.content = std::move(fetchCancel);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::FETCH_ERROR: {
            RequestError fetchErr;
            ret = parser_.parseRequestError(buf, bufLen, fetchErr, code);
            info_.content = std::move(fetchErr);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::SUBSCRIBE_NAMESPACE_ERROR: {
            RequestError subnsErr;
            ret = parser_.parseRequestError(buf, bufLen, subnsErr, code);
            info_.content = std::move(subnsErr);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::GOAWAY: {
            GoAway goAway;
            ret = parser_.parseGoAway(buf, bufLen, goAway, code);
            info_.content = std::move(goAway);
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::MAX_REQUEST_ID: {
            MaxRequestId maxRequestId;
            ret = parser_.parseMaxRequestId(buf, bufLen, maxRequestId, code);
            info_.content = maxRequestId;
            if (ret <= 0)
                return 0;
            break;
        }
        case MoqMsgType::REQUESTS_BLOCKED: {
            RequestsBlocked requestsBlocked;
            ret = parser_.parseRequestsBlocked(buf, bufLen, requestsBlocked, code);
            info_.content = requestsBlocked;
            if (ret <= 0)
                return 0;
            break;
        }

        default: {
            MOQ_LOG_ERROR("[MoqControlStream][parseMsg] unsupported control message type:{}", static_cast<uint64_t>(type));
            code = ErrorCode::PROTOCOL_VIOLATION;
        }
    }
    return ret;
}

MoqMediaStream::MoqMediaStream(StreamId streamId, MediaCallback* cbk, const std::string& logPrefffix)
{
    streamId_ = streamId;
    logPreffix_ = logPrefffix;
    mediaObs_ = cbk;
    parser_ = std::make_unique<MoqMsgParser>();
    MOQ_LOG_DEBUG("{}[MoqMediaStream] construct", logPreffix_);
}

MoqMediaStream::~MoqMediaStream()
{
    MOQ_LOG_DEBUG("{}[~MoqMediaStream] destroy", logPreffix_);
}

void MoqMediaStream::startSubgroup(uint64_t type)
{
    setSelectVersion(kNativeMoqVersion);
    subgroupHeader_.type = type;
    subgroupOptions_ = MoqUtil::getSubgroupOptions(selectedVersion_, static_cast<StreamType>(type));
    streamType_ = StreamType::SUBGROUP_HEADER_SG;
    parseState_ = ParseState::OBJECT_STREAM;
}

void MoqMediaStream::setSelectVersion(const uint64_t version)
{
    selectedVersion_ = version;
    parser_->setVersion(version);
}

ErrorCode MoqMediaStream::process(const uint8_t* buf, size_t bufLen, uint8_t fin)
{
    if (!buf && bufLen > 0) {
        return ErrorCode::INTERNAL_ERROR;
    }
    if (bufLen > 0) {
        MoqUtil::printBinary(buf, bufLen);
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
    // MOQ_LOG_INFO("{}[process] wpos:{} rpos:{} buf size:{},fin:{}", logPreffix_, wpos, rpos, buf_len, fin);
    int ret = 0;
    finReceived_ |= fin == 1;
    const bool endOfStream = finReceived_;
    while (connError_ == ErrorCode::NO_ERROR && (wpos_ - rpos_ > 0 || parseState_ == ParseState::WAIT_ALIAS)) {
        switch (parseState_) {
            case ParseState::STREAM_HEADER_TYPE: {
                uint64_t type = 0;
                ret = QuicUtil::readVint(buffer_ + rpos_, buffer_ + wpos_, &type);
                if (ret <= 0) {
                    connError_ = ErrorCode::PARSE_UNDERFLOW;
                    break;
                }
                rpos_ += ret;
                streamType_ = StreamType(type);
                subgroupHeader_.type = static_cast<uint64_t>(streamType_);
                if (streamType_ == StreamType::FETCH_HEADER) {
                    parseState_ = ParseState::FETCH_HEADER;
                }
                else if (MoqUtil::isValidSubgroupType(selectedVersion_, static_cast<int>(streamType_))) {
                    parseState_ = ParseState::OBJECT_STREAM;
                    subgroupOptions_ = MoqUtil::getSubgroupOptions(selectedVersion_, streamType_);
                    streamType_ = StreamType::SUBGROUP_HEADER_SG;
                }
                else {
                    connError_ = ErrorCode::PROTOCOL_VIOLATION;
                    break;
                }
                break;
            }
            case ParseState::OBJECT_STREAM: {
                ret = parser_->parseSubgroupHeader(buffer_ + rpos_, wpos_ - rpos_, subgroupHeader_, subgroupOptions_, connError_);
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
                    currentFetchObjectHeader_.extensions.immutableExtensions_.clear();
                    currentFetchObjectHeader_.extensions.mutableExtensions_.clear();
                    ret = parser_->parseFetchObjectHeader(buffer_ + rpos_, wpos_ - rpos_, currentFetchObjectHeader_, connError_);
                }
                else if (streamType_ == StreamType::SUBGROUP_HEADER_SG) {
                    resetObjectHeader();
                    ret = parser_->parseSubgroupObjectHeader(buffer_ + rpos_, wpos_ - rpos_, currentObjectHeader_, subgroupOptions_, connError_);
                }
                if (ret <= 0) {
                    break;
                }
                rpos_ += ret;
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
                ret = parser_->parseFetchHeader(buffer_ + rpos_, wpos_ - rpos_, fetchRequestId_, connError_);
                if (ret <= 0) {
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

void MoqMediaStream::resetObjectHeader()
{
    currentObjectHeader_.extensions.immutableExtensions_.clear();
    currentObjectHeader_.extensions.mutableExtensions_.clear();
}
