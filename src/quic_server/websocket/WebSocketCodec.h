// SPDX-License-Identifier: MIT
#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace WebSocketCodec {

constexpr size_t kDefaultMaxMessageBytes = 1024 * 1024;
constexpr size_t kStreamChunkBytes = 16384;
constexpr uint64_t kMaxVarint = (uint64_t{1} << 53) - 1;

enum class Type : uint8_t { Ping = 0x01, Pong = 0x02, Reset = 0x04, Stream = 0x08, StreamFin = 0x09, Datagram = 0x30 };
inline bool isStream(Type type)
{
    return type == Type::Stream || type == Type::StreamFin;
}
enum class Error { None, Protocol, TooLarge };

// A borrowed view; payload remains valid only while the input message is alive.
struct Envelope
{
    Type type = Type::Stream;
    uint64_t streamId = 0;
    uint64_t reason = 0;
    const uint8_t* payload = nullptr;
    size_t payloadSize = 0;
    uint64_t timestamp = 0;  // PING/PONG: sender-local monotonic microseconds.
};

size_t varintSize(uint64_t value);
Error decode(const uint8_t* data, size_t size, Envelope& envelope, size_t maxMessageBytes = kDefaultMaxMessageBytes);
Error encode(const Envelope& envelope, std::vector<uint8_t>& bytes, size_t maxMessageBytes = kDefaultMaxMessageBytes);

}  // namespace WebSocketCodec
