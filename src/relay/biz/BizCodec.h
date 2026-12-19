// SPDX-License-Identifier: MIT
#pragma once

#include "protocol/MoqTypes.h"

class BizCodec {
public:
    ErrorCode parseMessage(BizMsgType type, const uint8_t* payload, size_t payloadLength, BizMessage& message);
    int writeBizOpen(uint8_t* buf, uint64_t bufLen, const FullTrackName& fullTrackName, ErrorCode& code);
    int writeBizOpenOk(uint8_t* buf, uint64_t bufLen, ErrorCode& code);
    int writeBizOpenError(uint8_t* buf, uint64_t bufLen, BidiErrorCode errorCode, const std::string& reason, ErrorCode& code);
    int writeBizData(uint8_t* buf,
                     uint64_t bufLen,
                     const std::string& from,
                     const std::string& to,
                     const uint8_t* payload,
                     uint64_t payloadLen,
                     ErrorCode& code);
    int writeBizClose(uint8_t* buf, uint64_t bufLen, BidiErrorCode errorCode, uint64_t finalMessageCount, const std::string& reason, ErrorCode& code);
    int writeBizCloseOk(uint8_t* buf, uint64_t bufLen, uint64_t finalMessageCount, ErrorCode& code);

private:
    int parseBizOpen(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code);
    int parseBizOpenError(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code);
    int parseBizData(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code);
    int parseBizClose(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code);
    int parseBizCloseOk(const uint8_t* buf, uint64_t bufLen, BizMessage& message, ErrorCode& code);
    int parseFixedString(const uint8_t* buf, uint64_t bufLen, std::string& item, ErrorCode& code);
};
