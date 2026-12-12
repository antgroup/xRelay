// SPDX-License-Identifier: MIT
#include "MoqMessage.h"
#include "MoqWire.h"
#include "QuicUtil.h"
#include <cstring>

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

    ret = moq::readVi64(buf + processed, bufLen - processed, subgroupHeader.trackAlias.value);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    ret = moq::readVi64(buf + processed, bufLen - processed, subgroupHeader.groupId);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (options.subgroupIdFormat == SubgroupIDFormat::Present) {
        ret = moq::readVi64(buf + processed, bufLen - processed, subgroupHeader.subGroupId);
        if (ret <= 0) {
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

    ret = moq::readVi64(buf + processed, bufLen - processed, objectHeader.objectIdDelta);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;
    if (previousObjectID_.has_value()) {
        if (objectHeader.objectIdDelta >= UINT64_MAX - *previousObjectID_) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        objectHeader.objectId = *previousObjectID_ + objectHeader.objectIdDelta + 1;
    }
    else {
        objectHeader.objectId = objectHeader.objectIdDelta;
    }
    if (options.hasProperties) {
        ret = moq::decodeProperties(buf + processed, bufLen - processed, objectHeader.properties, code);
        if (ret <= 0) {
            return 0;
        }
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

    ret = moq::readVi64(buf + processed, bufLen - processed, objectHeader.payloadLength);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += ret;

    if (objectHeader.payloadLength == 0) {
        uint64_t objectStatus = 0;
        ret = moq::readVi64(buf + processed, bufLen - processed, objectStatus);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
        if (objectStatus > static_cast<uint64_t>(ObjectStatus::END_OF_TRACK) ||
            (objectStatus && (objectStatus < 3 || !objectHeader.properties.empty()))) {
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
