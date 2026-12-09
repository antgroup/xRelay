// SPDX-License-Identifier: MIT
#include "MoqBizParser.h"

ErrorCode MoqBizParser::parseMessage(MoqBizMsgType type, const uint8_t* payload, size_t payloadLength, MoqBizMessage& message)
{
    message = MoqBizMessage{};
    message.type = type;

    ErrorCode code = ErrorCode::NO_ERROR;
    int processed = 0;
    switch (type) {
        case MoqBizMsgType::OPEN:
            processed = parser_.parseBizOpen(payload, payloadLength, message, code);
            break;
        case MoqBizMsgType::OPEN_OK:
            return payloadLength == 0 ? ErrorCode::NO_ERROR : ErrorCode::PROTOCOL_VIOLATION;
        case MoqBizMsgType::OPEN_ERROR:
            processed = parser_.parseBizOpenError(payload, payloadLength, message, code);
            break;
        case MoqBizMsgType::DATA:
            processed = parser_.parseBizData(payload, payloadLength, message, code);
            break;
        case MoqBizMsgType::CLOSE:
            processed = parser_.parseBizClose(payload, payloadLength, message, code);
            break;
        case MoqBizMsgType::CLOSE_OK:
            processed = parser_.parseBizCloseOk(payload, payloadLength, message, code);
            break;
        case MoqBizMsgType::UNKNOWN:
            return ErrorCode::PROTOCOL_VIOLATION;
    }
    if (processed <= 0 || static_cast<size_t>(processed) != payloadLength) {
        return code == ErrorCode::NO_ERROR ? ErrorCode::PROTOCOL_VIOLATION : code;
    }
    return code;
}
