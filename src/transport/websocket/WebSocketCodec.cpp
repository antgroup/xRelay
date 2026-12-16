// SPDX-License-Identifier: MIT
#include "transport/websocket/WebSocketCodec.h"
#include <algorithm>

namespace WebSocketCodec {
namespace {

    bool readVarint(const uint8_t* data, size_t size, size_t& offset, uint64_t& value)
    {
        if (offset >= size)
            return false;
        const size_t length = size_t{1} << (data[offset] >> 6);
        if (length > size - offset)
            return false;
        value = data[offset] & 0x3f;
        for (size_t i = 1; i < length; ++i)
            value = (value << 8) | data[offset + i];
        offset += length;
        return value <= kMaxVarint;
    }

    void writeVarint(uint8_t* out, uint64_t value)
    {
        const size_t length = varintSize(value);
        for (size_t i = length; i > 0; --i) {
            out[i - 1] = static_cast<uint8_t>(value);
            value >>= 8;
        }
        const uint8_t prefix = length == 1 ? 0 : length == 2 ? 0x40 : length == 4 ? 0x80 : 0xc0;
        out[0] |= prefix;
    }

    bool ValidType(Type type)
    {
        return isStream(type) || type == Type::Reset || type == Type::Datagram || type == Type::Ping || type == Type::Pong;
    }

}  // namespace

size_t varintSize(uint64_t value)
{
    return value > kMaxVarint ? 0 : value < 64 ? 1 : value < 16384 ? 2 : value < (uint64_t{1} << 30) ? 4 : 8;
}

Error decode(const uint8_t* data, size_t size, Envelope& envelope, size_t maxMessageBytes)
{
    if (size > maxMessageBytes)
        return Error::TooLarge;
    if (!data || !size)
        return Error::Protocol;
    Envelope parsed;
    parsed.type = static_cast<Type>(data[0]);
    if (!ValidType(parsed.type))
        return Error::Protocol;
    if (parsed.type == Type::Ping || parsed.type == Type::Pong) {
        size_t offset = 1;
        if (!readVarint(data, size, offset, parsed.timestamp) || offset != size)
            return Error::Protocol;
        envelope = parsed;
        return Error::None;
    }
    size_t offset = 1;
    if (parsed.type != Type::Datagram) {
        if (!readVarint(data, size, offset, parsed.streamId))
            return Error::Protocol;
    }
    if (parsed.type == Type::Reset) {
        if (!readVarint(data, size, offset, parsed.reason) || offset != size)
            return Error::Protocol;
    }
    else {
        parsed.payload = data + offset;
        parsed.payloadSize = size - offset;
        if (parsed.type == Type::Datagram && !parsed.payloadSize)
            return Error::Protocol;
    }
    envelope = parsed;
    return Error::None;
}

Error encode(const Envelope& envelope, std::vector<uint8_t>& bytes, size_t maxMessageBytes)
{
    if (!ValidType(envelope.type) || (envelope.payloadSize && !envelope.payload))
        return Error::Protocol;
    size_t length = 1;
    if (envelope.type == Type::Ping || envelope.type == Type::Pong) {
        if (envelope.streamId || envelope.reason || envelope.payloadSize)
            return Error::Protocol;
        const size_t timestampSize = varintSize(envelope.timestamp);
        if (!timestampSize)
            return Error::Protocol;
        if (1 + timestampSize > maxMessageBytes)
            return Error::TooLarge;
        bytes.resize(1 + timestampSize);
        bytes[0] = static_cast<uint8_t>(envelope.type);
        writeVarint(bytes.data() + 1, envelope.timestamp);
        return Error::None;
    }
    if (envelope.timestamp)
        return Error::Protocol;
    if (envelope.type == Type::Datagram) {
        if (envelope.streamId || envelope.reason || !envelope.payloadSize)
            return Error::Protocol;
    }
    else {
        const size_t idSize = varintSize(envelope.streamId);
        if (!idSize)
            return Error::Protocol;
        length += idSize;
    }
    if (envelope.type == Type::Reset) {
        const size_t reasonSize = varintSize(envelope.reason);
        if (!reasonSize || envelope.payloadSize)
            return Error::Protocol;
        length += reasonSize;
    }
    else if (envelope.reason) {
        return Error::Protocol;
    }
    if (length > maxMessageBytes || envelope.payloadSize > maxMessageBytes - length)
        return Error::TooLarge;
    length += envelope.payloadSize;
    bytes.resize(length);
    bytes[0] = static_cast<uint8_t>(envelope.type);
    size_t offset = 1;
    if (envelope.type != Type::Datagram) {
        writeVarint(bytes.data() + offset, envelope.streamId);
        offset += varintSize(envelope.streamId);
    }
    if (envelope.type == Type::Reset)
        writeVarint(bytes.data() + offset, envelope.reason);
    else if (envelope.payloadSize)
        std::copy(envelope.payload, envelope.payload + envelope.payloadSize, bytes.begin() + offset);
    return Error::None;
}

}  // namespace WebSocketCodec
