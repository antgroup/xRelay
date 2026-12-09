// SPDX-License-Identifier: MIT
#pragma once

#include "MoqMessage.h"
#include <cstddef>

// Parses complete BIDI v3 messages.
// Stream reassembly and message framing are owned by MoqBizChannel.
class MoqBizParser {
public:
    ErrorCode parseMessage(MoqBizMsgType type, const uint8_t* payload, size_t payloadLength, MoqBizMessage& message);

private:
    MoqMsgParser parser_;
};
