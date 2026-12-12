// SPDX-License-Identifier: MIT
#ifndef MOQ_MESSAGE_H
#define MOQ_MESSAGE_H

#include "MoqCode.h"
#include "MoqMessageDef.h"

class MoqMsgParser {
public:
    // BIDI business channel messages
    int parseBizOpen(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    int parseBizOpenError(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    int parseBizData(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    int parseBizClose(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    int parseBizCloseOk(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);

    // media
    int parseSubgroupHeader(const uint8_t* buf, uint64_t bufLen, SubgroupHeader& subgroupHeader, const SubgroupOptions& options, ErrorCode& code);
    int parseSubgroupObjectHeader(const uint8_t* buf,
                                  uint64_t bufLen,
                                  SubgroupObjectHeader& objectHeader,
                                  const SubgroupOptions& options,
                                  ErrorCode& code);

private:
    int parseObjectStatusAndLength(const uint8_t* buf, uint64_t bufLen, SubgroupObjectHeader& objectHeader, ErrorCode& code);
    int parseFixedString(const uint8_t* buf, uint64_t bufLen, std::string& item, ErrorCode& code);
    std::optional<uint64_t> previousObjectID_;
};

class MoqMsgWriter {
public:
    // BIDI business channel messages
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
};

#endif
