// SPDX-License-Identifier: MIT
#include "relay/biz/BizCodec.h"
#include "relay/biz/QuicVarint.h"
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

uint8_t* writeBizHeader(uint8_t* buf, uint64_t bufLen, BizMsgType type, uint64_t payloadLength)
{
    if (!buf || payloadLength > kMaxQuicVarint) {
        return nullptr;
    }
    const size_t headerLength = QuicVarint::getVarintLen(static_cast<uint64_t>(type)) + QuicVarint::getVarintLen(payloadLength);
    if (headerLength + payloadLength > bufLen) {
        return nullptr;
    }
    uint8_t* p = QuicVarint::writeVarint(buf, static_cast<uint64_t>(type));
    return p ? QuicVarint::writeVarint(p, payloadLength) : nullptr;
}

}  // namespace

int BizCodec::parseBizOpen(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    uint64_t processed = 0;
    int ret = QuicVarint::readVint(buf, buf + bufLen, &message.version);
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

int BizCodec::parseBizOpenError(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code)
{
    uint64_t value = 0;
    int ret = buf ? QuicVarint::readVint(buf, buf + bufLen, &value) : 0;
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

int BizCodec::parseBizData(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code)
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

int BizCodec::parseBizClose(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code)
{
    if (!buf || bufLen == 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    uint64_t processed = 0;
    uint64_t errorValue = 0;
    int ret = QuicVarint::readVint(buf, buf + bufLen, &errorValue);
    if (ret <= 0) {
        code = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    processed += static_cast<uint64_t>(ret);
    ret = QuicVarint::readVint(buf + processed, buf + bufLen, &message.finalMessageCount);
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

int BizCodec::parseBizCloseOk(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code)
{
    const int ret = buf ? QuicVarint::readVint(buf, buf + bufLen, &message.finalMessageCount) : 0;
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

int BizCodec::parseFixedString(const uint8_t* buf, uint64_t bufLen, std::string& item, ErrorCode& code)
{
    uint64_t processed = 0;
    uint64_t strLength = 0;
    int ret = QuicVarint::readVint(buf + processed, buf + bufLen, &strLength);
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

int BizCodec::writeBizOpen(uint8_t* buf, uint64_t bufLen, const FullTrackName& fullTrackName, ErrorCode& code)
{
    const std::string trackNamespace = fullTrackName.trackNamespace.describe();
    if (!isValidBizNamespace(fullTrackName.trackNamespace) || !isValidBizString(fullTrackName.trackName, kMaxBizTrackNameLength)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }

    const uint64_t payloadLength = QuicVarint::getVarintLen(BIDI_CHANNEL_VERSION) + QuicVarint::getVarintLen(trackNamespace.size()) +
                                   trackNamespace.size() + QuicVarint::getVarintLen(fullTrackName.trackName.size()) + fullTrackName.trackName.size();
    uint8_t* p = writeBizHeader(buf, bufLen, BizMsgType::OPEN, payloadLength);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicVarint::writeVarint(p, BIDI_CHANNEL_VERSION);
    p = QuicVarint::writeVarint(p, trackNamespace.size());
    std::memcpy(p, trackNamespace.data(), trackNamespace.size());
    p += trackNamespace.size();
    p = QuicVarint::writeVarint(p, fullTrackName.trackName.size());
    std::memcpy(p, fullTrackName.trackName.data(), fullTrackName.trackName.size());
    p += fullTrackName.trackName.size();
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int BizCodec::writeBizOpenOk(uint8_t* buf, uint64_t bufLen, ErrorCode& code)
{
    uint8_t* p = writeBizHeader(buf, bufLen, BizMsgType::OPEN_OK, 0);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int BizCodec::writeBizOpenError(uint8_t* buf, uint64_t bufLen, BidiErrorCode errorCode, const std::string& reason, ErrorCode& code)
{
    if (!isValidBidiErrorCode(errorCode, false) || !isValidBizString(reason, kMaxBizReasonLength, true)) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    const uint64_t value = static_cast<uint64_t>(errorCode);
    const uint64_t payloadLength = QuicVarint::getVarintLen(value) + QuicVarint::getVarintLen(reason.size()) + reason.size();
    uint8_t* p = writeBizHeader(buf, bufLen, BizMsgType::OPEN_ERROR, payloadLength);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicVarint::writeVarint(p, value);
    p = QuicVarint::writeVarint(p, reason.size());
    if (!reason.empty()) {
        std::memcpy(p, reason.data(), reason.size());
        p += reason.size();
    }
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int BizCodec::writeBizData(uint8_t* buf,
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
        QuicVarint::getVarintLen(from.size()) + from.size() + QuicVarint::getVarintLen(to.size()) + to.size() + payloadLen;
    uint8_t* p = writeBizHeader(buf, bufLen, BizMsgType::DATA, messagePayloadLength);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicVarint::writeVarint(p, from.size());
    if (!from.empty()) {
        std::memcpy(p, from.data(), from.size());
        p += from.size();
    }
    p = QuicVarint::writeVarint(p, to.size());
    if (!to.empty()) {
        std::memcpy(p, to.data(), to.size());
        p += to.size();
    }
    std::memcpy(p, payload, static_cast<size_t>(payloadLen));
    p += payloadLen;
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int BizCodec::writeBizClose(uint8_t* buf,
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
        QuicVarint::getVarintLen(errorValue) + QuicVarint::getVarintLen(finalMessageCount) + QuicVarint::getVarintLen(reason.size()) + reason.size();
    uint8_t* p = writeBizHeader(buf, bufLen, BizMsgType::CLOSE, payloadLength);
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicVarint::writeVarint(p, errorValue);
    p = QuicVarint::writeVarint(p, finalMessageCount);
    p = QuicVarint::writeVarint(p, reason.size());
    if (!reason.empty()) {
        std::memcpy(p, reason.data(), reason.size());
        p += reason.size();
    }
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

int BizCodec::writeBizCloseOk(uint8_t* buf, uint64_t bufLen, uint64_t finalMessageCount, ErrorCode& code)
{
    if (finalMessageCount > kMaxQuicVarint) {
        code = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    uint8_t* p = writeBizHeader(buf, bufLen, BizMsgType::CLOSE_OK, QuicVarint::getVarintLen(finalMessageCount));
    if (!p) {
        code = ErrorCode::INTERNAL_ERROR;
        return 0;
    }
    p = QuicVarint::writeVarint(p, finalMessageCount);
    code = ErrorCode::NO_ERROR;
    return static_cast<int>(p - buf);
}

ErrorCode BizCodec::parseMessage(BizMsgType type, const uint8_t* payload, size_t payloadLength, BizMessage& message)
{
    message = BizMessage{};
    message.type = type;

    ErrorCode code = ErrorCode::NO_ERROR;
    int processed = 0;
    switch (type) {
        case BizMsgType::OPEN:
            processed = parseBizOpen(payload, payloadLength, message, code);
            break;
        case BizMsgType::OPEN_OK:
            return payloadLength == 0 ? ErrorCode::NO_ERROR : ErrorCode::PROTOCOL_VIOLATION;
        case BizMsgType::OPEN_ERROR:
            processed = parseBizOpenError(payload, payloadLength, message, code);
            break;
        case BizMsgType::DATA:
            processed = parseBizData(payload, payloadLength, message, code);
            break;
        case BizMsgType::CLOSE:
            processed = parseBizClose(payload, payloadLength, message, code);
            break;
        case BizMsgType::CLOSE_OK:
            processed = parseBizCloseOk(payload, payloadLength, message, code);
            break;
        case BizMsgType::UNKNOWN:
            return ErrorCode::PROTOCOL_VIOLATION;
    }
    if (processed <= 0 || static_cast<size_t>(processed) != payloadLength) {
        return code == ErrorCode::NO_ERROR ? ErrorCode::PROTOCOL_VIOLATION : code;
    }
    return code;
}
