// SPDX-License-Identifier: MIT
#include "MoqMessage.h"
#include "MoqLogger.h"
#include "MoqUtil.h"
#include "MoqWire.h"
#include "QuicUtil.h"
#include <cstring>

#define MOQ_MSG_LENGTH_FIXED_SIZE 2
constexpr uint64_t kMaxExtensionLength = 1024;
const uint64_t kImmutableExtensionType = 0xB;
const size_t kMaxNamespaceLength = 32;

namespace {

constexpr size_t kMaxBizNamespaceLength = 127;
constexpr size_t kMaxBizTrackNameLength = 31;
constexpr size_t kMaxBizReasonLength = 512;
constexpr uint64_t kMaxQuicVarint = (1ULL << 62) - 1;

bool isValidBizString(const std::string& value, size_t maxLength, bool allowEmpty = false)
{
    return (allowEmpty || !value.empty()) && value.size() <= maxLength && value.find('\0') == std::string::npos;
}

bool isValidBizNamespace(const TrackNamespace& trackNamespace)
{
    if (trackNamespace.empty()) {
        return false;
    }
    for (const auto& part : trackNamespace.trackNamespace) {
        if (!isValidBizString(part, kMaxBizNamespaceLength) || part.find('/') != std::string::npos) {
            return false;
        }
    }
    return isValidBizString(trackNamespace.describe(), kMaxBizNamespaceLength);
}

bool isValidBidiErrorCode(BidiErrorCode errorCode, bool allowNoError)
{
    const uint64_t value = static_cast<uint64_t>(errorCode);
    return (allowNoError || value != 0) && value <= static_cast<uint64_t>(BidiErrorCode::INTERNAL);
}

bool isValidBidiErrorValue(uint64_t value, bool allowNoError)
{
    return (allowNoError || value != 0) && value <= static_cast<uint64_t>(BidiErrorCode::INTERNAL);
}

bool parseBizNamespace(const std::string& value, TrackNamespace& trackNamespace)
{
    std::vector<std::string> parts;
    size_t begin = 0;
    while (begin < value.size()) {
        const size_t slash = value.find('/', begin);
        const size_t end = slash == std::string::npos ? value.size() : slash;
        if (end == begin) {
            return false;
        }
        parts.emplace_back(value.substr(begin, end - begin));
        if (slash == std::string::npos) {
            break;
        }
        begin = slash + 1;
    }
    if (parts.empty() || begin == value.size()) {
        return false;
    }
    trackNamespace = TrackNamespace(std::move(parts));
    return true;
}

uint8_t* writeBizHeader(uint8_t* buf, uint64_t bufLen, MoqBizMsgType type, uint64_t payloadLength)
{
    if (!buf || payloadLength > kMaxQuicVarint) {
        return nullptr;
    }
    const size_t headerLength = QuicUtil::getVarintLen(static_cast<uint64_t>(type)) + QuicUtil::getVarintLen(payloadLength);
    if (headerLength + payloadLength > bufLen) {
        return nullptr;
    }
    uint8_t* p = QuicUtil::writeVarint(buf, static_cast<uint64_t>(type));
    return p ? QuicUtil::writeVarint(p, payloadLength) : nullptr;
}

}  // namespace

inline DatagramType
getDatagramType(uint64_t version, bool status, bool includeExtensions, bool endOfGroup, bool isObjectIdZero, bool priorityPresent = true)
{
    auto majorVersion = MoqUtil::getDraftMajorVersion(version);
    if (status) {
        return DatagramType(DG_IS_STATUS | (includeExtensions ? DG_HAS_EXTENSIONS : 0) | (isObjectIdZero ? DG_OBJECT_ID_ZERO : 0) |
                            (majorVersion >= 15 && !priorityPresent ? DG_PRIORITY_NOT_PRESENT : 0));
    }
    else {
        return DatagramType((includeExtensions ? DG_HAS_EXTENSIONS : 0) | (endOfGroup ? DG_HAS_END_OF_GROUP : 0) |
                            (isObjectIdZero ? DG_OBJECT_ID_ZERO : 0) | (majorVersion >= 15 && !priorityPresent ? DG_PRIORITY_NOT_PRESENT : 0));
    }
}

MoqMsgParser::MoqMsgParser() {}

void MoqMsgParser::setVersion(uint64_t version)
{
    version_ = version;
}

int MoqMsgParser::parseBizOpen(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    uint64_t processed = 0;
    int ret = QuicUtil::readVint(buf, buf + bufLen, &message.version);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += static_cast<uint64_t>(ret);

    std::string trackNamespace;
    ret = parseFixedString(buf + processed, bufLen - processed, trackNamespace, code);
    if (ret <= 0) {
        return 0;
    }
    processed += static_cast<uint64_t>(ret);
    ret = parseFixedString(buf + processed, bufLen - processed, message.fullTrackName.trackName, code);
    if (ret <= 0) {
        return 0;
    }
    processed += static_cast<uint64_t>(ret);

    if (processed != bufLen || !isValidBizString(trackNamespace, kMaxBizNamespaceLength) ||
        !isValidBizString(message.fullTrackName.trackName, kMaxBizTrackNameLength) ||
        !parseBizNamespace(trackNamespace, message.fullTrackName.trackNamespace)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(processed);
}

int MoqMsgParser::parseBizOpenError(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code)
{
    uint64_t value = 0;
    int ret = buf ? QuicUtil::readVint(buf, buf + bufLen, &value) : 0;
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    uint64_t processed = static_cast<uint64_t>(ret);
    ret = parseFixedString(buf + processed, bufLen - processed, message.reason, code);
    if (ret <= 0) {
        return 0;
    }
    processed += static_cast<uint64_t>(ret);
    if (processed != bufLen || !isValidBidiErrorValue(value, false) || !isValidBizString(message.reason, kMaxBizReasonLength, true)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    message.errorCode = static_cast<BidiErrorCode>(value);
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(processed);
}

int MoqMsgParser::parseBizData(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }

    uint64_t processed = 0;
    int ret = parseFixedString(buf + processed, bufLen - processed, message.from, code);
    if (ret <= 0) {
        return 0;
    }
    processed += static_cast<uint64_t>(ret);

    ret = parseFixedString(buf + processed, bufLen - processed, message.to, code);
    if (ret <= 0) {
        return 0;
    }
    processed += static_cast<uint64_t>(ret);

    const uint64_t dataLength = bufLen - processed;
    if (!isValidBizString(message.from, BIDI_MAX_IDENTITY_LENGTH, true) || !isValidBizString(message.to, BIDI_MAX_IDENTITY_LENGTH, true) ||
        dataLength == 0 || dataLength > BIDI_MAX_DATA_LENGTH) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    message.payload = std::shared_ptr<uint8_t[]>(new uint8_t[dataLength], std::default_delete<uint8_t[]>());
    std::memcpy(message.payload.get(), buf + processed, static_cast<size_t>(dataLength));
    message.payloadLength = static_cast<size_t>(dataLength);
    processed += dataLength;
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(processed);
}

int MoqMsgParser::parseBizClose(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    uint64_t processed = 0;
    uint64_t errorValue = 0;
    int ret = QuicUtil::readVint(buf, buf + bufLen, &errorValue);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += static_cast<uint64_t>(ret);
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &message.finalMessageCount);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += static_cast<uint64_t>(ret);
    ret = parseFixedString(buf + processed, bufLen - processed, message.reason, code);
    if (ret <= 0) {
        return 0;
    }
    processed += static_cast<uint64_t>(ret);

    if (processed != bufLen || !isValidBidiErrorValue(errorValue, true) || !isValidBizString(message.reason, kMaxBizReasonLength, true)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    message.errorCode = static_cast<BidiErrorCode>(errorValue);
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(processed);
}

int MoqMsgParser::parseBizCloseOk(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code)
{
    const int ret = buf ? QuicUtil::readVint(buf, buf + bufLen, &message.finalMessageCount) : 0;
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    if (static_cast<uint64_t>(ret) != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    return ret;
}

int MoqMsgParser::parseClientSetup(const uint8_t* buf, uint64_t bufLen, ClientSetup& setup, ErrorCode& code)
{
    uint64_t processed = 0;
    int ret = 0;

    uint64_t numVersions = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numVersions);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    for (auto i = 0ul; i < numVersions; i++) {
        uint64_t version = 0;
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &version);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        setup.supportedVersions.push_back(version);
    }

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, setup.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    return processed;
}

int MoqMsgParser::parseServerSetup(const uint8_t* buf, uint64_t bufLen, ServerSetup& setup, ErrorCode& code)
{
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &setup.selectedVersion);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, setup.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    return processed;
}

int MoqMsgParser::parsePublishNamespace(const uint8_t* buf, uint64_t bufLen, PublishNamespace& publishNamespace, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &publishNamespace.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    std::vector<std::string> tuple;
    ret = parseFixedTuple(buf + processed, bufLen - processed, tuple, code);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    publishNamespace.trackNamespace = TrackNamespace(std::move(tuple));

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, publishNamespace.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    return processed;
}

int MoqMsgParser::parsePublishNamespaceOk(const uint8_t* buf, uint64_t bufLen, PublishNamespaceOk& requestOk, ErrorCode& code)
{
    return parseRequestOk(buf, bufLen, requestOk, code);
}

int MoqMsgParser::parsePublishNamespaceDone(const uint8_t* buf,
                                            uint64_t bufLen,
                                            PublishNamespaceDone& publishNamespaceDone,
                                            ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }

    const int processed = parseFixedTuple(buf, bufLen, publishNamespaceDone.trackNamespace.trackNamespace, code);
    if (processed <= 0) {
        return 0;
    }
    if (static_cast<uint64_t>(processed) != bufLen || publishNamespaceDone.trackNamespace.empty()) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    code = ErrorCode::NO_ERROR;
    return processed;
}

int MoqMsgParser::parsePublishNamespaceCancel(const uint8_t* buf, uint64_t bufLen, PublishNamespaceCancel& publishNamespaceCancel, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = parseFixedTuple(buf + processed, bufLen - processed, publishNamespaceCancel.trackNamespace.trackNamespace, code);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    uint64_t errorCode;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &errorCode);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    publishNamespaceCancel.errorCode = RequestErrorCode(errorCode);
    processed += ret;

    ret = parseFixedString(buf + processed, bufLen - processed, publishNamespaceCancel.reasonPhrase, code);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;

    return processed;
}

int MoqMsgParser::parseSubscribeNamespace(const uint8_t* buf, uint64_t bufLen, SubscribeNamespace& subscribeNamespace, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    int ret = 0;

    PublishNamespace res;
    ret = parsePublishNamespace(buf, bufLen, res, code);
    subscribeNamespace.requestId = res.requestId;
    subscribeNamespace.trackNamespacePrefix = std::move(res.trackNamespace);
    subscribeNamespace.params = std::move(res.params);
    return ret;
}

int MoqMsgParser::parseSubscribeNamespaceOk(const uint8_t* buf, uint64_t bufLen, SubscribeNamespaceOk& requestOk, ErrorCode& code)
{
    return parseRequestOk(buf, bufLen, requestOk, code);
}

int MoqMsgParser::parseUnSubscribeNamespace(const uint8_t* buf, uint64_t bufLen, UnSubscribeNamespace& unSubscribeNamespace, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    if (MoqUtil::getDraftMajorVersion(*version_) >= 15) {
    }
    else {
        std::vector<std::string> tuples;
        ret = parseFixedTuple(buf + processed, bufLen - processed, tuples, code);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        unSubscribeNamespace.trackNamespacePrefix = TrackNamespace(std::move(tuples));
    }

    return processed;
}

int MoqMsgParser::parsePublish(const uint8_t* buf, uint64_t bufLen, Publish& request, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &request.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = parseFullTrackName(buf + processed, bufLen - processed, request.fullTrackName, code);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &request.trackAlias.value);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    uint8_t order = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &order);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    request.groupOrder = static_cast<GroupOrder>(order);

    uint8_t contentExists = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &contentExists);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    if (contentExists > 1) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    else if (contentExists == 1) {
        request.largest.emplace();
        ret = parseAbsoluteLocation(buf + processed, bufLen - processed, *request.largest, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }
    else {
        request.largest.reset();
    }

    uint8_t forwardFlag = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &forwardFlag);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    if (forwardFlag != 0 && forwardFlag != 1) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    processed += ret;
    request.forward = forwardFlag;

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, request.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    return processed;
}

int MoqMsgParser::parsePublishOk(const uint8_t* buf, uint64_t bufLen, PublishOk& publishOk, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &publishOk.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (MoqUtil::getDraftMajorVersion(*version_) < 15) {
        if (processed >= bufLen) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        uint8_t forwardFlag = 0;
        ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &forwardFlag);
        if (forwardFlag > 1) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        publishOk.forward = (forwardFlag == 1);
        processed += ret;

        if (processed >= bufLen) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &publishOk.subscriberPriority);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
    }
    else {
    }

    if (MoqUtil::getDraftMajorVersion(*version_) < 15) {
        uint8_t order = 0;
        ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &order);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        if (!isValidGroupOrder(order)) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        processed += ret;
        publishOk.groupOrder = static_cast<GroupOrder>(order);
    }

    if (MoqUtil::getDraftMajorVersion(*version_) < 15) {
        uint64_t locType = 0;
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &locType);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        publishOk.locType = static_cast<LocationType>(locType);
        switch (publishOk.locType) {
            case LocationType::NextGroupStart:
            case LocationType::LargestObject:
            case LocationType::AbsoluteStart:
            case LocationType::AbsoluteRange:
            case LocationType::LargestGroup:
                break;
            default:
                code = ErrorCode::PROTOCOL_VIOLATION;
                return 0;
        }

        if (publishOk.locType == LocationType::AbsoluteStart || publishOk.locType == LocationType::AbsoluteRange) {
            AbsoluteLocation location;
            ret = parseAbsoluteLocation(buf + processed, bufLen - processed, location, code);
            if (ret <= 0) {
                return 0;
            }
            processed += ret;
            publishOk.start = location;
        }

        publishOk.endGroup = std::nullopt;
        if (publishOk.locType == LocationType::AbsoluteRange) {
            uint64_t endGroup;
            ret = QuicUtil::readVint(buf + processed, buf + bufLen, &endGroup);
            if (ret <= 0) {
                code = ErrorCode::PARSE_UNDERFLOW;
                return 0;
            }
            processed += ret;
            publishOk.endGroup = endGroup;
        }
    }

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, publishOk.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    return processed;
}

int MoqMsgParser::parsePublishDone(const uint8_t* buf, uint64_t bufLen, PublishDone& publishDone, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &publishDone.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    uint64_t statusCode = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &statusCode);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    publishDone.statusCode = static_cast<PublishDoneStatusCode>(statusCode);

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &publishDone.streamCount);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = parseFixedString(buf + processed, bufLen - processed, publishDone.reasonPhrase, code);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;

    return processed;
}

int MoqMsgParser::parseSubscribe(const uint8_t* buf, uint64_t bufLen, Subscribe& request, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &request.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = parseFullTrackName(buf + processed, bufLen - processed, request.fullTrackName, code);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;

    uint8_t priority = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &priority);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    request.priority = priority;

    uint8_t order = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &order);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    request.groupOrder = static_cast<GroupOrder>(order);

    uint8_t forwardFlag = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &forwardFlag);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    if (forwardFlag != 0 && forwardFlag != 1) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    processed += ret;
    request.forward = forwardFlag;

    uint64_t locType = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &locType);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    request.locType = static_cast<LocationType>(locType);
    switch (request.locType) {
        case LocationType::NextGroupStart:
        case LocationType::LargestObject:
        case LocationType::AbsoluteStart:
        case LocationType::AbsoluteRange:
        case LocationType::LargestGroup:
            break;
        default:
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
    }

    if (request.locType == LocationType::AbsoluteStart || request.locType == LocationType::AbsoluteRange) {
        ret = parseAbsoluteLocation(buf + processed, bufLen - processed, *request.start, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (request.locType == LocationType::AbsoluteRange) {
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &request.endGroup);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
    }

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, request.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    return processed;
}

int MoqMsgParser::parseSubscribeOk(const uint8_t* buf, uint64_t bufLen, SubscribeOk& subscribeOk, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &subscribeOk.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &subscribeOk.trackAlias.value);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (MoqUtil::getDraftMajorVersion(*version_) < 15) {
        uint64_t expires = 0;
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &expires);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        subscribeOk.expires = std::chrono::milliseconds(expires);

        if (processed >= bufLen) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }

        memcpy(&subscribeOk.groupOrder, buf + processed, 1);
        processed += 1;
    }

    if (processed >= bufLen) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    uint8_t contentExists;
    memcpy(&contentExists, buf + processed, 1);
    processed += 1;

    if (contentExists) {
        subscribeOk.largest.emplace();
        ret = parseAbsoluteLocation(buf + processed, bufLen - processed, *subscribeOk.largest, code);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
    }

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, subscribeOk.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    return processed;
}

int MoqMsgParser::parseSubscribeUpdate(const uint8_t* buf, uint64_t bufLen, SubscribeUpdate& subscribeUpdate, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &subscribeUpdate.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (MoqUtil::getDraftMajorVersion(*version_) >= 14) {
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &subscribeUpdate.subscriptionRequestId);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
    }

    if (MoqUtil::getDraftMajorVersion(*version_) < 15) {
        AbsoluteLocation location;
        ret = parseAbsoluteLocation(buf + processed, bufLen - processed, location, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
        subscribeUpdate.start = location;

        uint64_t endGroup;
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &endGroup);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        subscribeUpdate.endGroup = endGroup;

        if (processed >= bufLen) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &subscribeUpdate.priority);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;

        if (processed >= bufLen) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        uint8_t forwardFlag;
        ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &forwardFlag);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        if (forwardFlag > 1) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        subscribeUpdate.forward = (forwardFlag == 1);
        processed += ret;
    }
    else {
    }

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, subscribeUpdate.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    return processed;
}

int MoqMsgParser::parseUnSubscribe(const uint8_t* buf, uint64_t bufLen, UnSubscribe& unsubscribe, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &unsubscribe.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    return processed;
}

int MoqMsgParser::parseGoAway(const uint8_t* buf, uint64_t bufLen, GoAway& goAway, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = parseFixedString(buf + processed, bufLen - processed, goAway.newSessionUri, code);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;

    return processed;
}

int MoqMsgParser::parseFetch(const uint8_t* buf, uint64_t bufLen, Fetch& fetch, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &fetch.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &fetch.subscriberPriority);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    uint8_t order = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &order);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    if (!isValidGroupOrder(order)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    fetch.groupOrder = static_cast<GroupOrder>(order);
    processed += ret;

    uint64_t fetchType = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &fetchType);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    fetch.fetchType = static_cast<FetchType>(fetchType);
    processed += ret;

    switch (fetch.fetchType) {
        case FetchType::Standalone: {
            FetchStandalone standalone;
            ret = parseFullTrackName(buf + processed, bufLen - processed, standalone.fullTrackName, code);
            if (ret <= 0) {
                return 0;
            }
            processed += ret;

            ret = parseAbsoluteLocation(buf + processed, bufLen - processed, standalone.startLocation, code);
            if (ret <= 0) {
                return 0;
            }
            processed += ret;

            ret = parseAbsoluteLocation(buf + processed, bufLen - processed, standalone.endLocation, code);
            if (ret <= 0) {
                return 0;
            }
            processed += ret;
            fetch.standalone = std::move(standalone);
            fetch.joining = std::nullopt;
            break;
        }
        case FetchType::RelativeJoining:
        case FetchType::AbsoluteJoining: {
            FetchJoining joining;
            ret = QuicUtil::readVint(buf + processed, buf + bufLen, &joining.joiningRequestId);
            if (ret <= 0) {
                code = ErrorCode::PARSE_UNDERFLOW;
                return 0;
            }
            processed += ret;

            ret = QuicUtil::readVint(buf + processed, buf + bufLen, &joining.joiningStart);
            if (ret <= 0) {
                code = ErrorCode::PARSE_UNDERFLOW;
                return 0;
            }
            processed += ret;
            fetch.joining = joining;
            fetch.standalone = std::nullopt;
            break;
        }
        default:
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
    }

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, fetch.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    return processed;
}

int MoqMsgParser::parseFetchOk(const uint8_t* buf, uint64_t bufLen, FetchOk& fetchOk, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &fetchOk.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    uint8_t order = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &order);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    if (order != static_cast<uint8_t>(GroupOrder::OldestFirst) && order != static_cast<uint8_t>(GroupOrder::NewestFirst)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    fetchOk.groupOrder = static_cast<GroupOrder>(order);
    processed += ret;

    uint8_t endOfTrack = 0;
    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &endOfTrack);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    if (endOfTrack > 1) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    fetchOk.endOfTrack = (endOfTrack == 1);
    processed += ret;

    ret = parseAbsoluteLocation(buf + processed, bufLen - processed, fetchOk.endLocation, code);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;

    uint64_t numParams = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &numParams);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (numParams > 0) {
        ret = parseParameters(buf + processed, bufLen - processed, numParams, fetchOk.params, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    return processed;
}

int MoqMsgParser::parseFetchCancel(const uint8_t* buf, uint64_t bufLen, FetchCancel& fetchCancel, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = QuicUtil::readVint(buf + processed, buf + bufLen, &fetchCancel.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    if (processed != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    return processed;
}

int MoqMsgParser::parseRequestOk(const uint8_t* buf, uint64_t bufLen, RequestOk& requestOk, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &requestOk.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    return processed;
}

int MoqMsgParser::parseMaxRequestId(const uint8_t* buf, uint64_t bufLen, MaxRequestId& maxRequestId, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }

    const int processed = QuicUtil::readVint(buf, buf + bufLen, &maxRequestId.requestId);
    if (processed <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    if (static_cast<uint64_t>(processed) != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    code = ErrorCode::NO_ERROR;
    return processed;
}

int MoqMsgParser::parseRequestsBlocked(const uint8_t* buf, uint64_t bufLen, RequestsBlocked& requestsBlocked, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }

    const int processed = QuicUtil::readVint(buf, buf + bufLen, &requestsBlocked.maxRequestId);
    if (processed <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    if (static_cast<uint64_t>(processed) != bufLen) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    code = ErrorCode::NO_ERROR;
    return processed;
}

int MoqMsgParser::parseRequestError(const uint8_t* buf, uint64_t bufLen, RequestError& requestError, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &requestError.requestId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    uint64_t errorCode;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &errorCode);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    requestError.errorCode = RequestErrorCode(errorCode);
    processed += ret;

    ret = parseFixedString(buf + processed, bufLen - processed, requestError.reasonPhrase, code);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;

    return processed;
}

int MoqMsgParser::readObjectInteger(const uint8_t* data, size_t size, uint64_t& value) const
{
    return version_ == kNativeMoqVersion ? moq::readVi64(data, size, value) : QuicUtil::readVint(data, data + size, &value);
}

int MoqMsgParser::parseSubgroupHeader(const uint8_t* buf,
                                      uint64_t bufLen,
                                      SubgroupHeader& subgroupHeader,
                                      const SubgroupOptions& options,
                                      ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    // ObjectHeader& objectHeader = subgroupHeader.objectHeader;
    // objectHeader.group = std::numeric_limits<uint64_t>::max();  // unset
    // objectHeader.id = std::numeric_limits<uint64_t>::max();     // unset

    ret = readObjectInteger(buf + processed, bufLen - processed, subgroupHeader.trackAlias.value);
    if (ret <= 0) {
        MOQ_LOG_INFO("[MoqMsgParser][ParseSubgroupHeader] UNDERFLOW on trackAlias");
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = readObjectInteger(buf + processed, bufLen - processed, subgroupHeader.groupId);
    if (ret <= 0) {
        MOQ_LOG_INFO("[MoqMsgParser][ParseSubgroupHeader] UNDERFLOW on group");
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (options.subgroupIdFormat == SubgroupIDFormat::Present) {
        ret = readObjectInteger(buf + processed, bufLen - processed, subgroupHeader.subGroupId);
        if (ret <= 0) {
            MOQ_LOG_INFO("[MoqMsgParser][ParseSubgroupHeader] UNDERFLOW on subgroup");
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
    }
    else {
        // The field is omitted on the wire. Zero-format streams use subgroup
        // 0; FirstObject streams are updated after parsing their first object.
        subgroupHeader.subGroupId = 0;
    }

    if (options.priorityPresent) {
        uint8_t priority = 0;
        ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &priority);
        if (ret <= 0) {
            MOQ_LOG_INFO("[MoqMsgParser][ParseSubgroupHeader] UNDERFLOW on priority");
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        subgroupHeader.priority = priority;
    }
    else {
        subgroupHeader.priority = std::nullopt;
    }
    return processed;
}

// SUBGROUP_HEADER {
//   Type (i) = 0x10..0x1D,
//   Track Alias (i),
//   Group ID (i),
//   [Subgroup ID (i),]     // Presence depends on Type.
//   Publisher Priority (8),
// }

int MoqMsgParser::parseSubgroupObjectHeader(const uint8_t* buf,
                                            uint64_t bufLen,
                                            SubgroupObjectHeader& objectHeader,
                                            const SubgroupOptions& options,
                                            ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    uint64_t processed = 0;
    int ret = 0;

    ret = readObjectInteger(buf + processed, bufLen - processed, objectHeader.objectIdDelta);
    if (ret <= 0) {
        MOQ_LOG_INFO("[MoqMsgParser][ParseSubgroupObjectHeader] UNDERFLOW on id");
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    if (previousObjectID_.has_value()) {
        const uint64_t maxId = version_ == kNativeMoqVersion ? UINT64_MAX : (uint64_t{1} << 62) - 1;
        if (objectHeader.objectIdDelta >= maxId - *previousObjectID_) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        objectHeader.objectId = *previousObjectID_ + objectHeader.objectIdDelta + 1;
    }
    else {
        objectHeader.objectId = objectHeader.objectIdDelta;
    }
    if (options.hasExtensions) {
        uint64_t extLen = 0;
        ret = parseExtensions(buf + processed, bufLen - processed, objectHeader.extensions, code, extLen);
        if (ret <= 0) {
            return 0;
        }
        objectHeader.extentionLength = extLen;
        processed += ret;
    }
    ret = parseObjectStatusAndLength(buf + processed, bufLen - processed, objectHeader, code);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;
    previousObjectID_ = objectHeader.objectId;
    return processed;
}

int MoqMsgParser::parseObjectStatusAndLength(const uint8_t* buf, uint64_t bufLen, SubgroupObjectHeader& objectHeader, ErrorCode& code)
{
    uint64_t processed = 0;
    int ret = 0;

    ret = readObjectInteger(buf + processed, bufLen - processed, objectHeader.payloadLength);
    if (ret <= 0) {
        MOQ_LOG_INFO("[MoqMsgParser][ParseObjectStatusAndLength] UNDERFLOW on payloadLength");
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (objectHeader.payloadLength == 0) {
        uint64_t objectStatus = 0;
        ret = readObjectInteger(buf + processed, bufLen - processed, objectStatus);
        if (ret <= 0) {
            MOQ_LOG_INFO("[MoqMsgParser][ParseObjectStatusAndLength] UNDERFLOW on objectStatus");
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        if (objectStatus > static_cast<uint64_t>(ObjectStatus::END_OF_TRACK)) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        objectHeader.objectStatus = ObjectStatus(objectStatus);
    }
    else {
        objectHeader.objectStatus = ObjectStatus::NORMAL;
    }
    return processed;
}

int MoqMsgParser::parseDatagramObjectHeader(const uint8_t* buf,
                                            uint64_t bufLen,
                                            DatagramType datagramType,
                                            DatagramObjectHeader& objectHeader,
                                            ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }

    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &objectHeader.trackAlias.value);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &objectHeader.groupId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (!(static_cast<int>(datagramType) & DG_OBJECT_ID_ZERO)) {  // Datagram types 0x0, 0x1, 0x2 and 0x3 carry an object ID.
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &objectHeader.objectId);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
    }
    else {
        objectHeader.objectId = 0;
    }

    if ((MoqUtil::getDraftMajorVersion(*version_) < 15) || !(static_cast<int>(datagramType) & DG_PRIORITY_NOT_PRESENT)) {
        if (processed >= bufLen) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        uint8_t priority;
        ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &priority);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        objectHeader.priority = priority;
        processed += ret;
    }
    else {
        objectHeader.priority = std::nullopt;
    }

    if (static_cast<int>(datagramType) & DG_HAS_EXTENSIONS) {
        uint64_t len = 0;
        ret = parseExtensions(buf + processed, bufLen - processed, objectHeader.extensions, code, len);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
    }

    if (static_cast<int>(datagramType) & DG_IS_STATUS) {
        uint64_t status;
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &status);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        if (status > 4) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        objectHeader.objectStatus = static_cast<ObjectStatus>(status);
        objectHeader.length = 0;
    }
    else {
        objectHeader.objectStatus = ObjectStatus::NORMAL;
        objectHeader.length = bufLen - processed;
    }
    return processed;
}

int MoqMsgParser::parseFetchHeader(const uint8_t* buf, uint64_t bufLen, uint64_t& requestID, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = QuicUtil::readVint(buf + processed, buf + bufLen, &requestID);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    return processed;
}

int MoqMsgParser::parseFetchObjectHeader(const uint8_t* buf, uint64_t bufLen, FetchObjectHeader& objectHeader, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    uint64_t processed = 0;
    int ret = 0;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &objectHeader.groupId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &objectHeader.subGroupId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &objectHeader.objectId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readUint8be(buf + processed, buf + bufLen, &objectHeader.priority);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    uint64_t extensionLength = 0;
    ret = parseExtensions(buf + processed, bufLen - processed, objectHeader.extensions, code, extensionLength);
    if (ret <= 0) {
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &objectHeader.payloadLength);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (objectHeader.payloadLength == 0) {
        uint64_t objectStatus = 0;
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &objectStatus);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        if (objectStatus > static_cast<uint64_t>(ObjectStatus::END_OF_TRACK)) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        objectHeader.objectStatus = static_cast<ObjectStatus>(objectStatus);
        processed += ret;
    }
    else {
        objectHeader.objectStatus = std::nullopt;
    }
    objectHeader.left = objectHeader.payloadLength;
    return processed;
}

int MoqMsgParser::parseExtensions(const uint8_t* buf, uint64_t bufLen, Extensions& extensions, ErrorCode& code, uint64_t& len)
{
    uint64_t processed = 0;
    int ret = 0;

    uint64_t extLen = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &extLen);
    if (ret <= 0) {
        MOQ_LOG_INFO("[MoqMsgParser][ParseExtensions] UNDERFLOW on extLen");
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    len = extLen;
    processed += ret;
    if (extLen > bufLen - processed) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }

    if (extLen == 0) {
        code = ErrorCode::NO_ERROR;
        return processed;
    }

    code = ErrorCode::NO_ERROR;
    ret = parseExtensionKvPairs(buf + processed, extLen, extensions, extLen, true, code);
    if (static_cast<uint64_t>(ret) != extLen || code != ErrorCode::NO_ERROR) {
        MOQ_LOG_INFO("[MoqMsgParser][ParseExtensions] error");
        if (code == ErrorCode::PARSE_UNDERFLOW) {
            code = ErrorCode::PROTOCOL_VIOLATION;
        }
        return 0;
    }
    processed += ret;
    return processed;
}

int MoqMsgParser::parseExtensionKvPairs(const uint8_t* buf,
                                        uint64_t bufLen,
                                        Extensions& extensions,
                                        size_t extensionBlockLength,
                                        bool allowImmutable,
                                        ErrorCode& code)
{
    uint64_t processed = 0;
    int ret = 0;
    while (extensionBlockLength > 0) {
        ret = parseExtension(buf + processed, bufLen - processed, extensions, extensionBlockLength, allowImmutable, code);
        if (ret <= 0) {
            MOQ_LOG_INFO("[MoqMsgParser][ParseExtensionKvPairs] error");
            return 0;
        }
        processed += ret;
    }
    return processed;
}

int MoqMsgParser::parseExtension(const uint8_t* buf,
                                 uint64_t bufLen,
                                 Extensions& extensions,
                                 size_t& extensionBlockLength,
                                 bool allowImmutable,
                                 ErrorCode& code)
{
    uint64_t processed = 0;
    int ret = 0;
    const uint64_t kImmutableExtensionType = 0xB;

    uint64_t type = 0;
    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &type);
    if (ret <= 0) {
        MOQ_LOG_INFO("[MoqMsgParser][ParseExtension] UNDERFLOW on type");
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    extensionBlockLength -= ret;

    if (!allowImmutable && MoqUtil::getDraftMajorVersion(*version_) >= 14 && type == kImmutableExtensionType) {
        MOQ_LOG_INFO("[MoqMsgParser][ParseExtension] Immutable extension encountered when not allowed");
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    Extension ext;
    ext.type = type;

    const bool isImmutableContainer = (MoqUtil::getDraftMajorVersion(*version_) >= 14 && ext.type == kImmutableExtensionType);
    const bool inImmutableContext = (MoqUtil::getDraftMajorVersion(*version_) >= 14 && !allowImmutable);

    if (ext.type & 0x1) {
        uint64_t extLen = 0;
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &extLen);
        if (ret <= 0) {
            MOQ_LOG_INFO("[MoqMsgParser][ParseExtension] UNDERFLOW on type");
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        extensionBlockLength -= ret;

        if (extLen > bufLen - processed) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        if (extLen > kMaxExtensionLength) {
            MOQ_LOG_INFO("[MoqMsgParser][ParseExtension] extLen too big:{}", extLen);
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }

        if (isImmutableContainer) {
            ret = parseExtensionKvPairs(buf + processed, extLen, extensions, extLen, false, code);
            if (static_cast<uint64_t>(ret) != extLen || code != ErrorCode::NO_ERROR) {
                MOQ_LOG_INFO("[MoqMsgParser][ParseExtension] error in ParseExtensionKvPairs (immutable)");
                if (code == ErrorCode::PARSE_UNDERFLOW) {
                    code = ErrorCode::PROTOCOL_VIOLATION;
                }
                return 0;
            }
            processed += ret;
            extensionBlockLength -= ret;
            return processed;
        }
        ext.arrayValue.insert(ext.arrayValue.end(), buf + processed, buf + processed + extLen);
        processed += extLen;
        extensionBlockLength -= extLen;
    }
    else {
        ret = QuicUtil::readVint(buf + processed, buf + bufLen, &ext.intValue);
        if (ret <= 0) {
            MOQ_LOG_INFO("[MoqMsgParser][ParseExtension] UNDERFLOW on type");
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        extensionBlockLength -= ret;
    }

    if (inImmutableContext) {
        extensions.immutableExtensions_.emplace_back(std::move(ext));
    }
    else {
        extensions.mutableExtensions_.emplace_back(std::move(ext));
    }
    return processed;
}

int MoqMsgParser::parseMsgType(const uint8_t* buf, uint64_t bufLen, MoqMsgType& type, ErrorCode& code)
{
    type = MoqMsgType::UNKNOWN;
    uint64_t val;
    uint64_t processed = 0;
    int ret = QuicUtil::readVint(buf, buf + bufLen, &val);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    type = static_cast<MoqMsgType>(val);
    return processed;
}

int MoqMsgParser::parseFixedString(const uint8_t* buf, uint64_t bufLen, std::string& item, ErrorCode& code)
{
    uint64_t processed = 0;
    uint64_t strLength = 0;
    int ret = QuicUtil::readVint(buf + processed, buf + bufLen, &strLength);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    if (strLength > bufLen - processed) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    std::string valueStr(reinterpret_cast<const char*>(buf + processed), strLength);
    item = valueStr;
    processed += strLength;
    return processed;
}

int MoqMsgParser::parseFixedTuple(const uint8_t* buf, uint64_t bufLen, std::vector<std::string>& tuples, ErrorCode& code)
{
    uint64_t processed = 0;

    uint64_t itemCount = 0;
    int ret = QuicUtil::readVint(buf + processed, buf + bufLen, &itemCount);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (itemCount > kMaxNamespaceLength) {
        MOQ_LOG_INFO("[MoqMsgUtil][parseFixedTuple] itemCount:{} larger than {}", itemCount, kMaxNamespaceLength);
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    tuples.reserve(itemCount);
    for (auto i = 0u; i < itemCount; i++) {
        std::string item;
        ret = parseFixedString(buf + processed, bufLen - processed, item, code);
        if (ret <= 0) {
            return 0;
        }
        processed += ret;
        tuples.emplace_back(std::move(item));
    }
    return processed;
}

int MoqMsgParser::parseFullTrackName(const uint8_t* buf, uint64_t bufLen, FullTrackName& fullTrackName, ErrorCode& code)
{
    uint64_t processed = 0;
    int ret = 0;

    std::vector<std::string> tuple;
    ret = parseFixedTuple(buf + processed, bufLen - processed, tuple, code);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    fullTrackName.trackNamespace = TrackNamespace(std::move(tuple));
    ret = parseFixedString(buf + processed, bufLen - processed, fullTrackName.trackName, code);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    return processed;
}

int MoqMsgParser::parseAbsoluteLocation(const uint8_t* buf, uint64_t bufLen, AbsoluteLocation& location, ErrorCode& code)
{
    uint64_t processed = 0;
    int ret = QuicUtil::readVint(buf + processed, buf + bufLen, &location.group);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = QuicUtil::readVint(buf + processed, buf + bufLen, &location.object);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    return processed;
}

int MoqMsgParser::parseParameters(const uint8_t* buf, uint64_t bufLen, int numParams, Parameters& parameters, ErrorCode& code)
{
    uint64_t processed = 0;
    for (int i = 0; i < numParams; i++) {
        Parameter param;
        int ret = QuicUtil::readVint(buf + processed, buf + bufLen, &param.key);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        if (param.key & 0x1) {
            uint64_t strLength = 0;
            ret = QuicUtil::readVint(buf + processed, buf + bufLen, &strLength);
            if (ret <= 0) {
                code = ErrorCode::PARSE_UNDERFLOW;
                return 0;
            }
            processed += ret;

            if (processed + strLength > bufLen) {
                code = ErrorCode::PARSE_UNDERFLOW;
                return 0;  // Insufficient data.
            }

            std::string valueStr(reinterpret_cast<const char*>(buf + processed), strLength);
            param.asString = valueStr;
            processed += strLength;
        }
        else {
            ret = QuicUtil::readVint(buf + processed, buf + bufLen, &param.asUint64);
            if (ret <= 0) {
                code = ErrorCode::PARSE_UNDERFLOW;
                return 0;
            }
            processed += ret;
        }
        parameters.insertParam(std::move(param));
    }
    return processed;
}

MoqMsgWriter::MoqMsgWriter() {}

void MoqMsgWriter::setVersion(uint64_t version)
{
    version_ = version;
}

int MoqMsgWriter::writeBizOpen(uint8_t* buf, uint64_t bufLen, const FullTrackName& fullTrackName, ErrorCode& code)
{
    const std::string trackNamespace = fullTrackName.trackNamespace.describe();
    if (!isValidBizNamespace(fullTrackName.trackNamespace) || !isValidBizString(fullTrackName.trackName, kMaxBizTrackNameLength)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    const uint64_t payloadLength = QuicUtil::getVarintLen(BIDI_CHANNEL_VERSION) + QuicUtil::getVarintLen(trackNamespace.size()) +
                                   trackNamespace.size() + QuicUtil::getVarintLen(fullTrackName.trackName.size()) + fullTrackName.trackName.size();
    uint8_t* p = writeBizHeader(buf, bufLen, MoqBizMsgType::OPEN, payloadLength);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicUtil::writeVarint(p, BIDI_CHANNEL_VERSION);
    p = QuicUtil::writeVarint(p, trackNamespace.size());
    std::memcpy(p, trackNamespace.data(), trackNamespace.size());
    p += trackNamespace.size();
    p = QuicUtil::writeVarint(p, fullTrackName.trackName.size());
    std::memcpy(p, fullTrackName.trackName.data(), fullTrackName.trackName.size());
    p += fullTrackName.trackName.size();
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int MoqMsgWriter::writeBizOpenOk(uint8_t* buf, uint64_t bufLen, ErrorCode& code)
{
    uint8_t* p = writeBizHeader(buf, bufLen, MoqBizMsgType::OPEN_OK, 0);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int MoqMsgWriter::writeBizOpenError(uint8_t* buf, uint64_t bufLen, BidiErrorCode errorCode, const std::string& reason, ErrorCode& code)
{
    if (!isValidBidiErrorCode(errorCode, false) || !isValidBizString(reason, kMaxBizReasonLength, true)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    const uint64_t value = static_cast<uint64_t>(errorCode);
    const uint64_t payloadLength = QuicUtil::getVarintLen(value) + QuicUtil::getVarintLen(reason.size()) + reason.size();
    uint8_t* p = writeBizHeader(buf, bufLen, MoqBizMsgType::OPEN_ERROR, payloadLength);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicUtil::writeVarint(p, value);
    p = QuicUtil::writeVarint(p, reason.size());
    if (!reason.empty()) {
        std::memcpy(p, reason.data(), reason.size());
        p += reason.size();
    }
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int MoqMsgWriter::writeBizData(uint8_t* buf,
                               uint64_t bufLen,
                               const std::string& from,
                               const std::string& to,
                               const uint8_t* payload,
                               uint64_t payloadLen,
                               ErrorCode& code)
{
    if (!isValidBizString(from, BIDI_MAX_IDENTITY_LENGTH, true) || !isValidBizString(to, BIDI_MAX_IDENTITY_LENGTH, true) || !payload ||
        payloadLen == 0 || payloadLen > BIDI_MAX_DATA_LENGTH) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    const uint64_t messagePayloadLength =
        QuicUtil::getVarintLen(from.size()) + from.size() + QuicUtil::getVarintLen(to.size()) + to.size() + payloadLen;
    uint8_t* p = writeBizHeader(buf, bufLen, MoqBizMsgType::DATA, messagePayloadLength);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicUtil::writeVarint(p, from.size());
    if (!from.empty()) {
        std::memcpy(p, from.data(), from.size());
        p += from.size();
    }
    p = QuicUtil::writeVarint(p, to.size());
    if (!to.empty()) {
        std::memcpy(p, to.data(), to.size());
        p += to.size();
    }
    std::memcpy(p, payload, static_cast<size_t>(payloadLen));
    p += payloadLen;
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int MoqMsgWriter::writeBizClose(uint8_t* buf,
                                uint64_t bufLen,
                                BidiErrorCode errorCode,
                                uint64_t finalMessageCount,
                                const std::string& reason,
                                ErrorCode& code)
{
    if (!isValidBidiErrorCode(errorCode, true) || finalMessageCount > kMaxQuicVarint || !isValidBizString(reason, kMaxBizReasonLength, true)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    const uint64_t errorValue = static_cast<uint64_t>(errorCode);
    const uint64_t payloadLength =
        QuicUtil::getVarintLen(errorValue) + QuicUtil::getVarintLen(finalMessageCount) + QuicUtil::getVarintLen(reason.size()) + reason.size();
    uint8_t* p = writeBizHeader(buf, bufLen, MoqBizMsgType::CLOSE, payloadLength);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicUtil::writeVarint(p, errorValue);
    p = QuicUtil::writeVarint(p, finalMessageCount);
    p = QuicUtil::writeVarint(p, reason.size());
    if (!reason.empty()) {
        std::memcpy(p, reason.data(), reason.size());
        p += reason.size();
    }
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int MoqMsgWriter::writeBizCloseOk(uint8_t* buf, uint64_t bufLen, uint64_t finalMessageCount, ErrorCode& code)
{
    if (finalMessageCount > kMaxQuicVarint) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    uint8_t* p = writeBizHeader(buf, bufLen, MoqBizMsgType::CLOSE_OK, QuicUtil::getVarintLen(finalMessageCount));
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicUtil::writeVarint(p, finalMessageCount);
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int MoqMsgWriter::writeClientSetup(uint8_t* buf, uint64_t bufLen, const ClientSetup& clientSetup, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::CLIENT_SETUP));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, clientSetup.supportedVersions.size());
    for (const auto& version : clientSetup.supportedVersions) {
        p = QuicUtil::writeVarint(p, version);
    }
    int ret = writeParameters(p, buf + bufLen - p, clientSetup.params);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeServerSetup(uint8_t* buf, uint64_t bufLen, const ServerSetup& serverSetup, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::SERVER_SETUP));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    p = QuicUtil::writeVarint(p, serverSetup.selectedVersion);
    int ret = writeParameters(p, buf + bufLen - p, serverSetup.params);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;
    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writePublishNamespace(uint8_t* buf, uint64_t bufLen, const PublishNamespace& publishNamespace, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::PUBLISH_NAMESPACE));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    p = QuicUtil::writeVarint(p, publishNamespace.requestId);
    int ret = writeTrackNamespace(p, buf + bufLen - p, publishNamespace.trackNamespace, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    ret = writeParameters(p, buf + bufLen - p, publishNamespace.params);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writePublishNamespaceOk(uint8_t* buf, uint64_t bufLen, const PublishNamespaceOk& requestOk, ErrorCode& code)
{
    return writeRequestOk(buf, bufLen, requestOk, MoqMsgType::PUBLISH_NAMESPACE_OK, code);
}

int MoqMsgWriter::writePublishNamespaceDone(uint8_t* buf,
                                            uint64_t bufLen,
                                            const PublishNamespaceDone& publishNamespaceDone,
                                            ErrorCode& code)
{
    if (publishNamespaceDone.trackNamespace.empty()) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }

    uint8_t* sizePtr = QuicUtil::writeVarint(buf, static_cast<uint64_t>(MoqMsgType::PUBLISH_NAMESPACE_DONE));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    const int payloadLength = writeTrackNamespace(payloadPtr, buf + bufLen - payloadPtr, publishNamespaceDone.trackNamespace, code);
    if (payloadLength <= 0) {
        return 0;
    }

    QuicUtil::writeVarintLength(sizePtr, payloadLength);
    return payloadPtr + payloadLength - buf;
}

int MoqMsgWriter::writePublishNamespaceCancel(uint8_t* buf, uint64_t bufLen, const PublishNamespaceCancel& publishNamespaceCancel, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::PUBLISH_NAMESPACE_CANCEL));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    int ret = writeTrackNamespace(p, buf + bufLen - p, publishNamespaceCancel.trackNamespace, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;
    p = QuicUtil::writeVarint(p, static_cast<uint64_t>(publishNamespaceCancel.errorCode));
    ret = writeFixedString(p, buf + bufLen - p, publishNamespaceCancel.reasonPhrase, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeSubscribeNamespace(uint8_t* buf, uint64_t bufLen, const SubscribeNamespace& subscribeNamespace, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::SUBSCRIBE_NAMESPACE));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    p = QuicUtil::writeVarint(p, subscribeNamespace.requestId);
    int ret = writeTrackNamespace(p, buf + bufLen - p, subscribeNamespace.trackNamespacePrefix, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    ret = writeParameters(p, buf + bufLen - p, subscribeNamespace.params);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeSubscribeNamespaceOk(uint8_t* buf, uint64_t bufLen, const SubscribeNamespaceOk& requestOk, ErrorCode& code)
{
    return writeRequestOk(buf, bufLen, requestOk, MoqMsgType::SUBSCRIBE_NAMESPACE_OK, code);
}

int MoqMsgWriter::writeUnSubscribeNamespace(uint8_t* buf, uint64_t bufLen, const UnSubscribeNamespace& unSubscribeNamespace, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::UNSUBSCRIBE_NAMESPACE));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    if (MoqUtil::getDraftMajorVersion(*version_) >= 15) {
        if (!unSubscribeNamespace.requestId.has_value()) {
            code = ErrorCode::INTERNAL_ERROR;
            return 0;
        }
        p = QuicUtil::writeVarint(p, *unSubscribeNamespace.requestId);
    }
    else {
        if (!unSubscribeNamespace.trackNamespacePrefix.has_value()) {
            code = ErrorCode::INTERNAL_ERROR;
            return 0;
        }
        int ret = writeTrackNamespace(p, buf + bufLen - p, *unSubscribeNamespace.trackNamespacePrefix, code);
        if (ret <= 0) {
            code = ErrorCode::INTERNAL_ERROR;
            return 0;
        }
        p += ret;
    }

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writePublish(uint8_t* buf, uint64_t bufLen, const Publish& publish, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::PUBLISH));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    p = QuicUtil::writeVarint(p, publish.requestId);
    int ret = writeFullTrackName(p, buf + bufLen - p, publish.fullTrackName, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;
    p = QuicUtil::writeVarint(p, publish.trackAlias.value);
    p = QuicUtil::writeUint8be(p, static_cast<uint8_t>(publish.groupOrder));
    uint8_t contentExists = publish.largest.has_value() ? 1 : 0;
    p = QuicUtil::writeUint8be(p, contentExists);
    if (publish.largest.has_value()) {
        p = QuicUtil::writeVarint(p, publish.largest->group);
        p = QuicUtil::writeVarint(p, publish.largest->object);
    }
    p = QuicUtil::writeUint8be(p, publish.forward ? 1 : 0);
    ret = writeParameters(p, buf + bufLen - p, publish.params);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writePublishOk(uint8_t* buf, uint64_t bufLen, const PublishOk& publishOk, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::PUBLISH_OK));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, publishOk.requestId);
    if (MoqUtil::getDraftMajorVersion(*version_) < 15) {
        uint8_t forwardFlag = publishOk.forward ? 1 : 0;
        p = QuicUtil::writeUint8be(p, forwardFlag);
        p = QuicUtil::writeUint8be(p, publishOk.subscriberPriority);
        p = QuicUtil::writeUint8be(p, static_cast<uint8_t>(publishOk.groupOrder));
    }
    if (MoqUtil::getDraftMajorVersion(*version_) >= 15) {
    }
    else {
        uint64_t val = static_cast<uint64_t>(publishOk.locType);
        p = QuicUtil::writeVarint(p, val);

        switch (publishOk.locType) {
            case LocationType::AbsoluteStart: {
                if (publishOk.start.has_value()) {
                    p = QuicUtil::writeVarint(p, publishOk.start->group);
                    p = QuicUtil::writeVarint(p, publishOk.start->object);
                }
                break;
            }
            case LocationType::AbsoluteRange: {
                if (publishOk.start.has_value()) {
                    p = QuicUtil::writeVarint(p, publishOk.start->group);
                    p = QuicUtil::writeVarint(p, publishOk.start->object);
                }
                if (publishOk.endGroup.has_value()) {
                    p = QuicUtil::writeVarint(p, *publishOk.endGroup);
                }
                break;
            }
            default:
                break;
        }
    }
    int ret = writeParameters(p, buf + bufLen - p, publishOk.params);
    if (ret <= 0) {
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writePublishDone(uint8_t* buf, uint64_t bufLen, const PublishDone& publishDone, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::PUBLISH_DONE));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, publishDone.requestId);
    p = QuicUtil::writeVarint(p, static_cast<uint64_t>(publishDone.statusCode));
    p = QuicUtil::writeVarint(p, publishDone.streamCount);
    int ret = writeFixedString(p, buf + bufLen - p, publishDone.reasonPhrase, code);
    if (ret <= 0) {
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeFetch(uint8_t* buf, uint64_t bufLen, const Fetch& fetch, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::FETCH));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    p = QuicUtil::writeVarint(p, fetch.requestId);
    p = QuicUtil::writeUint8be(p, fetch.subscriberPriority);
    p = QuicUtil::writeUint8be(p, static_cast<uint8_t>(fetch.groupOrder));
    p = QuicUtil::writeVarint(p, static_cast<uint64_t>(fetch.fetchType));

    switch (fetch.fetchType) {
        case FetchType::Standalone: {
            if (!fetch.standalone.has_value()) {
                code = ErrorCode::PROTOCOL_VIOLATION;
                return 0;
            }
            int ret = writeFullTrackName(p, buf + bufLen - p, fetch.standalone->fullTrackName, code);
            if (ret <= 0) {
                return 0;
            }
            p += ret;
            p = QuicUtil::writeVarint(p, fetch.standalone->startLocation.group);
            p = QuicUtil::writeVarint(p, fetch.standalone->startLocation.object);
            p = QuicUtil::writeVarint(p, fetch.standalone->endLocation.group);
            p = QuicUtil::writeVarint(p, fetch.standalone->endLocation.object);
            break;
        }
        case FetchType::RelativeJoining:
        case FetchType::AbsoluteJoining: {
            if (!fetch.joining.has_value()) {
                code = ErrorCode::PROTOCOL_VIOLATION;
                return 0;
            }
            p = QuicUtil::writeVarint(p, fetch.joining->joiningRequestId);
            p = QuicUtil::writeVarint(p, fetch.joining->joiningStart);
            break;
        }
        default:
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
    }

    int ret = writeParameters(p, buf + bufLen - p, fetch.params);
    if (ret <= 0) {
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeFetchOk(uint8_t* buf, uint64_t bufLen, const FetchOk& fetchOk, ErrorCode& code)
{
    if (fetchOk.groupOrder != GroupOrder::OldestFirst && fetchOk.groupOrder != GroupOrder::NewestFirst) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::FETCH_OK));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    p = QuicUtil::writeVarint(p, fetchOk.requestId);
    p = QuicUtil::writeUint8be(p, static_cast<uint8_t>(fetchOk.groupOrder));
    p = QuicUtil::writeUint8be(p, fetchOk.endOfTrack ? 1 : 0);
    p = QuicUtil::writeVarint(p, fetchOk.endLocation.group);
    p = QuicUtil::writeVarint(p, fetchOk.endLocation.object);

    int ret = writeParameters(p, buf + bufLen - p, fetchOk.params);
    if (ret <= 0) {
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeFetchCancel(uint8_t* buf, uint64_t bufLen, const FetchCancel& fetchCancel, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::FETCH_CANCEL));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, fetchCancel.requestId);

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeRequestOk(uint8_t* buf, uint64_t bufLen, const RequestOk& requestOk, MoqMsgType type, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(type));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, requestOk.requestId);

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeRequestError(uint8_t* buf, uint64_t bufLen, const RequestError& requestError, MoqMsgType type, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(type));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, requestError.requestId);
    p = QuicUtil::writeVarint(p, (uint64_t)requestError.errorCode);
    int ret = writeFixedString(p, buf + bufLen - p, requestError.reasonPhrase, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeSubscribe(uint8_t* buf, uint64_t bufLen, const Subscribe& subscribeRequest, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::SUBSCRIBE));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, subscribeRequest.requestId);
    int ret = writeFullTrackName(p, buf + bufLen - p, subscribeRequest.fullTrackName, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    memcpy(p, &subscribeRequest.priority, 1);
    p += 1;

    memcpy(p, &subscribeRequest.groupOrder, 1);
    p += 1;

    uint8_t forwardFlag = (subscribeRequest.forward) ? 1 : 0;
    memcpy(p, &forwardFlag, 1);
    p += 1;

    uint64_t locType = static_cast<uint64_t>(subscribeRequest.locType);
    p = QuicUtil::writeVarint(p, locType);

    switch (subscribeRequest.locType) {
        case LocationType::AbsoluteStart: {
            p = QuicUtil::writeVarint(p, subscribeRequest.start->group);
            p = QuicUtil::writeVarint(p, subscribeRequest.start->object);
            break;
        }

        case LocationType::AbsoluteRange: {
            p = QuicUtil::writeVarint(p, subscribeRequest.start->group);
            p = QuicUtil::writeVarint(p, subscribeRequest.start->object);
            p = QuicUtil::writeVarint(p, subscribeRequest.endGroup);
            break;
        }

        default: {
            break;
        }
    }

    ret = writeParameters(p, buf + bufLen - p, subscribeRequest.params);
    if (ret <= 0) {
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeSubscribeOk(uint8_t* buf, uint64_t bufLen, const SubscribeOk& subscribeOk, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::SUBSCRIBE_OK));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, subscribeOk.requestId);
    p = QuicUtil::writeVarint(p, subscribeOk.trackAlias.value);
    if (MoqUtil::getDraftMajorVersion(*version_) < 15) {
        p = QuicUtil::writeVarint(p, subscribeOk.expires.count());
        memcpy(p, &subscribeOk.groupOrder, 1);
        p += 1;
    }
    uint8_t contentExists = (subscribeOk.largest) ? 1 : 0;
    memcpy(p, &contentExists, 1);
    p += 1;
    if (subscribeOk.largest) {
        p = QuicUtil::writeVarint(p, subscribeOk.largest->group);
        p = QuicUtil::writeVarint(p, subscribeOk.largest->object);
    }
    if (MoqUtil::getDraftMajorVersion(*version_) >= 15) {
    }
    int ret = writeParameters(p, buf + bufLen - p, subscribeOk.params);
    if (ret <= 0) {
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeGoAway(uint8_t* buf, uint64_t bufLen, const GoAway& goAway, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::GOAWAY));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;

    int ret = writeFixedString(p, buf + bufLen - p, goAway.newSessionUri, code);
    if (ret <= 0) {
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeUnSubscribe(uint8_t* buf, uint64_t bufLen, const UnSubscribe& unsubscribe, ErrorCode& code)
{
    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::UNSUBSCRIBE));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, unsubscribe.requestId);

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

int MoqMsgWriter::writeFullTrackName(uint8_t* buf, uint64_t bufLen, const FullTrackName& fullTrackName, ErrorCode& code)
{
    uint8_t* p = buf;
    int ret = writeTrackNamespace(p, buf + bufLen - p, fullTrackName.trackNamespace, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;
    ret = writeFixedString(p, buf + bufLen - p, fullTrackName.trackName, code);
    if (ret <= 0) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p += ret;

    return p - buf;
}

int MoqMsgWriter::writeTrackNamespace(uint8_t* buf, uint64_t bufLen, const TrackNamespace& trackNamespace, ErrorCode& code)
{
    uint8_t* p = buf;
    int ret = writeFixedTuple(p, buf + bufLen - p, trackNamespace.trackNamespace, code);
    if (ret <= 0) {
        return 0;
    }
    p += ret;
    return p - buf;
}

int MoqMsgWriter::writeFixedTuple(uint8_t* buf, uint64_t bufLen, const std::vector<std::string>& tuples, ErrorCode& code)
{
    uint8_t* p = buf;
    p = QuicUtil::writeVarint(p, tuples.size());
    for (auto& str : tuples) {
        int ret = writeFixedString(p, buf + bufLen - p, str, code);
        if (ret <= 0) {
            return 0;
        }
        p += ret;
    }
    return p - buf;
}

int MoqMsgWriter::writeSubscribeUpdate(uint8_t* buf, uint64_t bufLen, const SubscribeUpdate& subscribeUpdate, ErrorCode& code)
{
    code = ErrorCode::NO_ERROR;
    if (!buf || !subscribeUpdate.start.has_value() || !subscribeUpdate.endGroup.has_value() || !subscribeUpdate.forward.has_value()) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }

    const uint64_t required = QuicUtil::getVarintLen(static_cast<uint64_t>(MoqMsgType::SUBSCRIBE_UPDATE)) + MOQ_MSG_LENGTH_FIXED_SIZE +
                              QuicUtil::getVarintLen(subscribeUpdate.requestId) + QuicUtil::getVarintLen(subscribeUpdate.subscriptionRequestId) +
                              QuicUtil::getVarintLen(subscribeUpdate.start->group) + QuicUtil::getVarintLen(subscribeUpdate.start->object) +
                              QuicUtil::getVarintLen(*subscribeUpdate.endGroup) + 2 + subscribeUpdate.params.byteSize();
    if (bufLen < required) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }

    uint8_t* headerPtr = buf;
    uint8_t* sizePtr = QuicUtil::writeVarint(headerPtr, static_cast<uint64_t>(MoqMsgType::SUBSCRIBE_UPDATE));
    uint8_t* payloadPtr = sizePtr + MOQ_MSG_LENGTH_FIXED_SIZE;
    uint8_t* p = payloadPtr;
    p = QuicUtil::writeVarint(p, subscribeUpdate.requestId);
    p = QuicUtil::writeVarint(p, subscribeUpdate.subscriptionRequestId);
    p = QuicUtil::writeVarint(p, subscribeUpdate.start->group);
    p = QuicUtil::writeVarint(p, subscribeUpdate.start->object);
    p = QuicUtil::writeVarint(p, *subscribeUpdate.endGroup);

    p = QuicUtil::writeUint8be(p, subscribeUpdate.priority);
    p = QuicUtil::writeUint8be(p, *subscribeUpdate.forward ? 1 : 0);

    int ret = writeParameters(p, buf + bufLen - p, subscribeUpdate.params);
    if (ret <= 0) {
        return 0;
    }
    p += ret;

    QuicUtil::writeVarintLength(sizePtr, p - payloadPtr);
    return p - buf;
}

/// @brief The message is already known to be a subgroup.

// SUBGROUP_HEADER {
//   Type (i) = 0x10..0x1D,
//   Track Alias (i),
//   Group ID (i),
//   [Subgroup ID (i),]     // Presence depends on Type.
//   Publisher Priority (8),
// }

int MoqMsgWriter::writeSubgroupHeader(uint8_t* buf, uint64_t bufLen, const SubgroupHeader& header)
{
    uint8_t* p = buf;
    p = QuicUtil::writeVarint(p, header.type);
    p = QuicUtil::writeVarint(p, header.trackAlias.value);
    p = QuicUtil::writeVarint(p, header.groupId);
    const SubgroupOptions options = MoqUtil::getSubgroupOptions(*version_, static_cast<StreamType>(header.type));
    if (options.subgroupIdFormat == SubgroupIDFormat::Present) {
        p = QuicUtil::writeVarint(p, header.subGroupId);
    }
    if (options.priorityPresent) {
        p = QuicUtil::writeUint8be(p, header.priority.value_or(128));
    }
    return p - buf;
}

// {
//   Object ID Delta (i),
//   [Extension Headers Length (i),
//    Extension headers (...)],
//   Object Payload Length (i),
//   [Object Status (i)],     // Present only when Object Payload Length == 0.
//   Object Payload (..),     // Present only for the implicit Normal status.
// }

int MoqMsgWriter::writeSubgroupObjectHeader(uint8_t* buf,
                                            uint64_t bufLen,
                                            const SubgroupHeader& subGroupHeader,
                                            const SubgroupObjectHeader& objectHeader)
{
    if (bufLen < QuicUtil::getVarintLen(objectHeader.objectIdDelta))
        return 0;
    uint8_t* fields = QuicUtil::writeVarint(buf, objectHeader.objectIdDelta);
    const int size = writeSubgroupObjectFields(fields, bufLen - (fields - buf), subGroupHeader, objectHeader);
    return size > 0 ? (fields - buf) + size : 0;
}

int MoqMsgWriter::writeSubgroupObjectFields(uint8_t* buf,
                                            uint64_t bufLen,
                                            const SubgroupHeader& subGroupHeader,
                                            const SubgroupObjectHeader& objectHeader)
{
    int ret = 0;
    uint8_t* p = buf;
    bool shouldWriteExtensions = static_cast<int>(subGroupHeader.type) & 0x1;
    if (!objectHeader.payloadLength && !objectHeader.objectStatus)
        return 0;
    const auto tail = QuicUtil::getVarintLen(objectHeader.payloadLength) +
                      (objectHeader.payloadLength ? 0 : QuicUtil::getVarintLen(static_cast<uint64_t>(*objectHeader.objectStatus)));
    if (tail > bufLen)
        return 0;
    if (shouldWriteExtensions) {
        ret = writeExtension(p, bufLen - tail, objectHeader.extensions);
        if (ret <= 0) {
            return 0;
        }
        p += ret;
    }
    if (objectHeader.payloadLength > 0) {
        p = QuicUtil::writeVarint(p, objectHeader.payloadLength);
    }
    else {
        p = QuicUtil::writeVarint(p, 0);
        p = QuicUtil::writeVarint(p, static_cast<uint64_t>(objectHeader.objectStatus.value()));
    }
    return p - buf;
}

int MoqMsgWriter::writeDatagramObject(uint8_t* buf,
                                      uint64_t bufLen,
                                      const DatagramObjectHeader& objectHeader,
                                      const uint8_t* payload,
                                      uint64_t payloadLen)
{
    int ret = 0;
    uint8_t* p = buf;
    bool hasLength = objectHeader.length && *objectHeader.length > 0;
    bool hasExtensions = !objectHeader.extensions.empty();
    bool priorityPresent = objectHeader.priority.has_value();
    bool isObjectIdZero = (objectHeader.objectId == 0 && (MoqUtil::getDraftMajorVersion(version_.value()) >= 14));
    if (MoqUtil::getDraftMajorVersion(*version_) < 15 && !objectHeader.priority.has_value()) {
        return 0;
    }
    bool writeStatus = (objectHeader.objectStatus != ObjectStatus::NORMAL || !hasLength);
    if (hasLength && objectHeader.objectStatus != ObjectStatus::NORMAL) {
        return 0;
    }
    if (writeStatus && payloadLen > 0) {
        return 0;
    }
    DatagramType type = getDatagramType(*version_, writeStatus, hasExtensions, false, isObjectIdZero, priorityPresent);
    const size_t prefix = QuicUtil::getVarintLen(static_cast<uint64_t>(type)) + QuicUtil::getVarintLen(objectHeader.trackAlias.value) +
                          QuicUtil::getVarintLen(objectHeader.groupId) + (isObjectIdZero ? 0 : QuicUtil::getVarintLen(objectHeader.objectId)) +
                          (priorityPresent ? 1 : 0);
    const size_t tail = writeStatus ? QuicUtil::getVarintLen(static_cast<uint64_t>(objectHeader.objectStatus)) : payloadLen;
    if (prefix > bufLen || tail > bufLen - prefix || (!payload && payloadLen))
        return 0;
    p = QuicUtil::writeVarint(p, static_cast<uint64_t>(type));
    p = QuicUtil::writeVarint(p, objectHeader.trackAlias.value);
    p = QuicUtil::writeVarint(p, objectHeader.groupId);
    if (!isObjectIdZero) {
        p = QuicUtil::writeVarint(p, objectHeader.objectId);
    }
    if (priorityPresent) {
        p = QuicUtil::writeUint8be(p, objectHeader.priority.value_or(128));
    }
    if (hasExtensions) {
        ret = writeExtension(p, bufLen - prefix - tail, objectHeader.extensions);
        if (ret <= 0) {
            return 0;
        }
        p += ret;
    }
    if (writeStatus) {
        p = QuicUtil::writeVarint(p, static_cast<uint64_t>(objectHeader.objectStatus));
    }
    else {
        memcpy(p, payload, payloadLen);
        p += payloadLen;
    }
    return p - buf;
}

int MoqMsgWriter::writeFetchHeader(uint8_t* buf, uint64_t bufLen, uint64_t requestID)
{
    uint8_t* p = buf;
    p = QuicUtil::writeVarint(p, static_cast<uint64_t>(StreamType::FETCH_HEADER));
    p = QuicUtil::writeVarint(p, requestID);
    return p - buf;
}

int MoqMsgWriter::writeFetchObjectHeader(uint8_t* buf, uint64_t bufLen, const FetchObjectHeader& objectHeader)
{
    if (!objectHeader.payloadLength && !objectHeader.objectStatus)
        return 0;
    const size_t prefix = QuicUtil::getVarintLen(objectHeader.groupId) + QuicUtil::getVarintLen(objectHeader.subGroupId) +
                          QuicUtil::getVarintLen(objectHeader.objectId) + 1;
    const size_t tail = QuicUtil::getVarintLen(objectHeader.payloadLength) +
                        (objectHeader.payloadLength ? 0 : QuicUtil::getVarintLen(static_cast<uint64_t>(*objectHeader.objectStatus)));
    if (prefix + tail > bufLen)
        return 0;

    uint8_t* p = buf;
    p = QuicUtil::writeVarint(p, objectHeader.groupId);
    p = QuicUtil::writeVarint(p, objectHeader.subGroupId);
    p = QuicUtil::writeVarint(p, objectHeader.objectId);
    p = QuicUtil::writeUint8be(p, objectHeader.priority);
    const int extensions = writeExtension(p, bufLen - prefix - tail, objectHeader.extensions);
    if (extensions <= 0)
        return 0;
    p += extensions;
    p = QuicUtil::writeVarint(p, objectHeader.payloadLength);
    if (!objectHeader.payloadLength)
        p = QuicUtil::writeVarint(p, static_cast<uint64_t>(*objectHeader.objectStatus));
    return p - buf;
}

int MoqMsgWriter::writeExtension(uint8_t* buf, uint64_t bufLen, const Extensions& extensions)
{
    bool error = false;
    int mutableExtLen = calculateExtensionVectorSize(extensions.mutableExtensions_, error);
    if (error) {
        return 0;
    }
    int immutableBlobLen = 0;
    int immutableExtensionsSize = 0;
    if (MoqUtil::getDraftMajorVersion(*version_) >= 14 && !extensions.immutableExtensions_.empty()) {
        immutableExtensionsSize = calculateExtensionVectorSize(extensions.immutableExtensions_, error);
        if (error) {
            return 0;
        }
        immutableBlobLen += QuicUtil::getVarintLen(kImmutableExtensionType);
        immutableBlobLen += QuicUtil::getVarintLen(immutableExtensionsSize);
        immutableBlobLen += immutableExtensionsSize;
    }

    const size_t totalExtLen = static_cast<size_t>(mutableExtLen) + immutableBlobLen;
    if (totalExtLen + QuicUtil::getVarintLen(totalExtLen) > bufLen)
        return 0;
    uint8_t* p = buf;
    int ret = 0;
    p = QuicUtil::writeVarint(p, totalExtLen);
    if (!extensions.mutableExtensions_.empty()) {
        ret = writeKeyValuePairs(p, buf + bufLen - p, extensions.mutableExtensions_);
        if (ret <= 0) {
            return 0;
        }
        p += ret;
    }
    if (MoqUtil::getDraftMajorVersion(*version_) >= 14 && !extensions.immutableExtensions_.empty()) {
        p = QuicUtil::writeVarint(p, kImmutableExtensionType);
        p = QuicUtil::writeVarint(p, immutableExtensionsSize);
        ret = writeKeyValuePairs(p, buf + bufLen - p, extensions.immutableExtensions_);
        if (ret <= 0) {
            return 0;
        }
        p += ret;
    }
    return p - buf;
}

int MoqMsgWriter::writeKeyValuePairs(uint8_t* buf, uint64_t bufLen, const std::vector<Extension>& extensions)
{
    uint8_t* p = buf;
    for (const auto& ext : extensions) {
        p = QuicUtil::writeVarint(p, ext.type);

        if (ext.type & 0x1) {
            // odd = length prefix
            p = QuicUtil::writeVarint(p, ext.arrayValue.size());
            memcpy(p, ext.arrayValue.data(), ext.arrayValue.size());
            p += ext.arrayValue.size();
        }
        else {
            // even = single varint
            p = QuicUtil::writeVarint(p, ext.intValue);
        }
    }
    return p - buf;
}

int MoqMsgWriter::calculateExtensionVectorSize(const std::vector<Extension>& extensions, bool& error)
{
    size_t size = 0;
    if (error) {
        return 0;
    }
    for (const auto& ext : extensions) {
        auto maybeTypeSize = QuicUtil::getVarintLen(ext.type);
        size += maybeTypeSize;
        if (ext.type & 0x1) {
            // odd = length prefix
            auto dataLen = ext.arrayValue.size();
            auto maybeDataLengthSize = QuicUtil::getVarintLen(dataLen);
            size += maybeDataLengthSize;
            size += dataLen;
        }
        else {
            // even = single varint
            auto maybeValueSize = QuicUtil::getVarintLen(ext.intValue);
            size += maybeValueSize;
        }
    }
    return size;
}

int MoqMsgWriter::writeParameters(uint8_t* buf, uint64_t bufLen, const Parameters& parameters)
{
    uint8_t* p = buf;
    p = QuicUtil::writeVarint(p, parameters.size());
    for (const auto& param : parameters) {
        p = QuicUtil::writeVarint(p, param.key);
        if (param.key & 0x1) {
            p = QuicUtil::writeVarint(p, param.asString.size());
            memcpy(p, param.asString.data(), param.asString.size());
            p += param.asString.size();
        }
        else {
            p = QuicUtil::writeVarint(p, param.asUint64);
        }
    }
    return p - buf;
}

int MoqMsgWriter::writeFixedString(uint8_t* buf, uint64_t bufLen, const std::string& item, ErrorCode& code)
{
    uint8_t* p = buf;
    p = QuicUtil::writeVarint(p, item.size());
    if (bufLen < p - buf + item.size()) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    memcpy(p, item.data(), item.size());
    p += item.size();
    return p - buf;
}
