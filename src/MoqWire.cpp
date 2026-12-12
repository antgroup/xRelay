// SPDX-License-Identifier: MIT
#include "MoqWire.h"
#include <algorithm>
#include <cstring>
#include <type_traits>

namespace moq {

size_t readVi64(const uint8_t* data, size_t size, uint64_t& value)
{
    if (!data || !size)
        return 0;
    size_t width = 1;
    for (unsigned bit = 0x80; data[0] & bit; bit >>= 1)
        ++width;
    if (size < width)
        return 0;
    uint64_t result = data[0] & (0xffu >> width);
    for (size_t i = 1; i < width; ++i)
        result = (result << 8) | data[i];
    value = result;
    return width;
}

size_t writeVi64(uint8_t* data, size_t capacity, uint64_t value)
{
    size_t width = 1;
    while (width <= 8 && value >= (uint64_t{1} << (7 * width)))
        ++width;
    if (!data || capacity < width)
        return 0;
    for (size_t i = width - 1; i > 0; --i) {
        data[i] = static_cast<uint8_t>(value);
        value >>= 8;
    }
    data[0] = static_cast<uint8_t>((0xffu << (9 - width)) | value);
    return width;
}

namespace {
    constexpr size_t kNameLimit = 4096;
    constexpr size_t kNamespaceFields = 32;
    constexpr size_t kReasonLimit = 1024;

    // A reader is always bounded by the declared body length. Running out of
    // bytes here is a malformed message, even when another frame follows it.
    struct Reader
    {
        const uint8_t* data;
        size_t left;

        bool number(uint64_t& v)
        {
            const size_t n = readVi64(data, left, v);
            data += n;
            left -= n;
            return n != 0;
        }

        bool byte(uint8_t& v)
        {
            if (!left)
                return false;
            v = *data++;
            --left;
            return true;
        }

        bool bytes(std::string& value, size_t limit = UINT16_MAX)
        {
            uint64_t n;
            if (!number(n) || n > limit || n > left)
                return false;
            value.assign(reinterpret_cast<const char*>(data), n);
            data += n;
            left -= n;
            return true;
        }

        bool delta(uint64_t& value, uint64_t previous)
        {
            uint64_t diff;
            if (!number(diff) || diff > UINT64_MAX - previous)
                return false;
            value = previous + diff;
            return true;
        }

        template <class T>
        bool counted(std::vector<T>& items, size_t limit)
        {
            uint64_t count;
            if (!number(count) || count > limit || count > left / 2)
                return false;
            items.resize(count);
            return true;
        }

        template <class T, class V>
        T* field(V& value)
        {
            return &value.template emplace<T>();
        }
    };

    struct Writer
    {
        uint8_t* data;
        size_t left;

        bool number(uint64_t v)
        {
            const size_t n = writeVi64(data, left, v);
            data += n;
            left -= n;
            return n != 0;
        }

        bool byte(uint8_t v)
        {
            if (!left)
                return false;
            *data++ = v;
            --left;
            return true;
        }

        bool bytes(const std::string& value, size_t limit = UINT16_MAX)
        {
            if (value.size() > limit || !number(value.size()) || value.size() > left)
                return false;
            std::memcpy(data, value.data(), value.size());
            data += value.size();
            left -= value.size();
            return true;
        }

        bool delta(uint64_t value, uint64_t previous)
        {
            return value >= previous && number(value - previous);
        }

        template <class T>
        bool counted(const std::vector<T>& items, size_t limit)
        {
            return items.size() <= limit && number(items.size());
        }

        template <class T, class V>
        const T* field(const V& value)
        {
            return std::get_if<T>(&value);
        }
    };

    template <class IO, class Location>
    bool location(IO& io, Location& loc)
    {
        return io.number(loc.group) && io.number(loc.object);
    }

    template <class IO, class Namespace>
    bool trackNamespace(IO& io, Namespace& ns, size_t& remaining)
    {
        if (!io.counted(ns.trackNamespace, kNamespaceFields))
            return false;
        for (auto& part : ns.trackNamespace) {
            if (!io.bytes(part, remaining) || part.empty())
                return false;
            remaining -= part.size();
        }
        return true;
    }

    template <class IO, class Name>
    bool trackName(IO& io, Name& name)
    {
        size_t remaining = kNameLimit;
        return trackNamespace(io, name.trackNamespace, remaining) && io.bytes(name.trackName, remaining);
    }

    template <class IO, class Pair>
    bool keyValue(IO& io, Pair& pair, uint64_t& previous)
    {
        if (!io.delta(pair.type, previous))
            return false;
        previous = pair.type;
        if (pair.type & 1) {
            auto* value = io.template field<std::string>(pair.value);
            return value && io.bytes(*value);
        }
        auto* value = io.template field<uint64_t>(pair.value);
        return value && io.number(*value);
    }

    bool pairs(Reader& reader, Properties& items)
    {
        uint64_t previous = 0;
        while (reader.left) {
            if (!keyValue(reader, items.emplace_back(), previous))
                return false;
        }
        return true;
    }

    bool pairs(Writer& writer, const Properties& items)
    {
        uint64_t previous = 0;
        for (const auto& pair : items) {
            if (!keyValue(writer, pair, previous))
                return false;
        }
        return true;
    }

    template <class IO, class Filter>
    bool locationFilter(IO& io, Filter& filter)
    {
        using Kind = LocationFilter::Kind;
        uint64_t kind = static_cast<uint64_t>(filter.kind);
        if (!io.number(kind))
            return false;
        if constexpr (std::is_same_v<IO, Reader>)
            filter.kind = static_cast<Kind>(kind);
        switch (filter.kind) {
            case Kind::None:
            case Kind::NextObject:
                return true;
            case Kind::RelativeStart:
                return io.number(filter.start.group);
            case Kind::AbsoluteStart:
                return location(io, filter.start);
            case Kind::GroupEnd:
            case Kind::AbsoluteRange:
                return location(io, filter.start) && io.delta(filter.end.group, filter.start.group) &&
                       (filter.kind == Kind::GroupEnd || io.number(filter.end.object));
            default:
                return false;
        }
    }

    // Message parameters have type-specific encodings, unlike SETUP and Properties.
    template <class IO, class Param>
    bool parameterValue(IO& io, Param& param)
    {
        using P = ParameterType;
        switch (param.type) {
            case P::OBJECT_DELIVERY_TIMEOUT:
            case P::RENDEZVOUS_TIMEOUT:
            case P::SUBGROUP_DELIVERY_TIMEOUT:
            case P::EXPIRES:
            case P::FILL_TIMEOUT:
            case P::NEW_GROUP_REQUEST: {
                auto* value = io.template field<uint64_t>(param.value);
                return value && io.number(*value);
            }
            case P::FORWARD:
            case P::INCLUDE_PROPERTIES:
            case P::GROUP_ORDER:
            case P::SUBSCRIBER_PRIORITY: {
                auto* value = io.template field<uint64_t>(param.value);
                if (!value || *value > UINT8_MAX)
                    return false;
                uint8_t byte = static_cast<uint8_t>(*value);
                if (!io.byte(byte))
                    return false;
                if constexpr (std::is_same_v<IO, Reader>)
                    *value = byte;
                if (param.type == P::GROUP_ORDER)
                    return byte == 1 || byte == 2;
                return param.type == P::SUBSCRIBER_PRIORITY || byte <= 1;
            }
            case P::LARGEST_OBJECT: {
                auto* value = io.template field<AbsoluteLocation>(param.value);
                return value && location(io, *value);
            }
            case P::LOCATION_FILTER: {
                auto* value = io.template field<LocationFilter>(param.value);
                return value && locationFilter(io, *value);
            }
            case P::TRACK_NAMESPACE_PREFIX: {
                auto* value = io.template field<TrackNamespace>(param.value);
                size_t remaining = kNameLimit;
                return value && trackNamespace(io, *value, remaining);
            }
            case P::AUTHORIZATION_TOKEN:
            case P::FILL_PARAMETERS:
            case P::SUBGROUP_FILTER:
            case P::OBJECTID_FILTER:
            case P::PRIORITY_FILTER:
            case P::OBJECT_PROPERTY_FILTER:
            case P::TRACK_PROPERTY_FILTER: {
                auto* value = io.template field<std::string>(param.value);
                return value && io.bytes(*value);
            }
        }
        return false;
    }

    // REQUEST_OK and REQUEST_UPDATE share wire types across requests.
    // The owning request stream further restricts them using its initial request.
    bool allowed(Type type, ParameterType key, bool repeated)
    {
        using P = ParameterType;
        const bool range = key >= P::SUBGROUP_FILTER && key <= P::OBJECT_PROPERTY_FILTER;
        const bool filter = range || key == P::LOCATION_FILTER || key == P::TRACK_PROPERTY_FILTER;
        if (repeated &&
            (!filter || (type != Type::SUBSCRIBE && type != Type::FETCH && type != Type::SUBSCRIBE_TRACKS && type != Type::REQUEST_UPDATE)))
            return false;
        const bool auth = key == P::AUTHORIZATION_TOKEN;
        const bool delivery = key == P::OBJECT_DELIVERY_TIMEOUT || key == P::SUBGROUP_DELIVERY_TIMEOUT;
        const bool subscription = auth || delivery || key == P::FORWARD || key == P::SUBSCRIBER_PRIORITY || key == P::LOCATION_FILTER;
        switch (type) {
            case Type::PUBLISH_NAMESPACE:
            case Type::SUBSCRIBE_NAMESPACE:
                return auth;
            case Type::TRACK_STATUS:
                return auth || key == P::INCLUDE_PROPERTIES;
            case Type::SUBSCRIBE:
                return subscription || range || key == P::RENDEZVOUS_TIMEOUT || key == P::GROUP_ORDER || key == P::FILL_PARAMETERS ||
                       key == P::NEW_GROUP_REQUEST || key == P::INCLUDE_PROPERTIES;
            case Type::PUBLISH:
                return subscription || key == P::GROUP_ORDER || key == P::EXPIRES || key == P::LARGEST_OBJECT;
            case Type::REQUEST_UPDATE:
                return subscription || filter || key == P::FILL_PARAMETERS || key == P::NEW_GROUP_REQUEST || key == P::TRACK_NAMESPACE_PREFIX;
            case Type::SUBSCRIBE_TRACKS:
                return auth || range || key == P::FORWARD || key == P::GROUP_ORDER || key == P::TRACK_PROPERTY_FILTER || key == P::INCLUDE_PROPERTIES;
            case Type::FETCH:
                return auth || range || key == P::FILL_TIMEOUT || key == P::SUBSCRIBER_PRIORITY || key == P::LOCATION_FILTER ||
                       key == P::GROUP_ORDER || key == P::INCLUDE_PROPERTIES;
            case Type::PUBLISH_STATE_NOTIFY:
                return key == P::LARGEST_OBJECT || key == P::FORWARD || key == P::LOCATION_FILTER;
            case Type::SUBSCRIBE_OK:
            case Type::REQUEST_OK:
                return key == P::EXPIRES || key == P::LARGEST_OBJECT;
            default:
                return false;
        }
    }

    template <class IO, class List>
    bool parameters(IO& io, Type messageType, List& items)
    {
        if (!io.counted(items, UINT16_MAX))
            return false;
        uint64_t previous = 0;
        for (auto& param : items) {
            uint64_t type = static_cast<uint64_t>(param.type);
            if (!io.delta(type, previous))
                return false;
            if constexpr (std::is_same_v<IO, Reader>)
                param.type = static_cast<ParameterType>(type);
            if (!allowed(messageType, param.type, type == previous) || !parameterValue(io, param))
                return false;
            previous = type;
        }
        return true;
    }

    template <class IO, class Body>
    bool messageBody(IO& io, Type type, Body& body)
    {
        size_t remaining = kNameLimit;
        switch (type) {
            case Type::SETUP: {
                auto* m = io.template field<Setup>(body);
                if (!m || !pairs(io, m->options))
                    return false;
                for (size_t i = 1; i < m->options.size(); ++i) {
                    const auto option = m->options[i].type;
                    if (option == m->options[i - 1].type && (option == 1 || (option >= 4 && option <= 8)))
                        return false;
                }
                return true;
            }
            case Type::GOAWAY: {
                auto* m = io.template field<GoAway>(body);
                return m && io.bytes(m->uri) && io.number(m->timeout);
            }
            case Type::PUBLISH: {
                auto* m = io.template field<Publish>(body);
                return m && io.number(m->requestId) && trackName(io, m->name) && io.number(m->alias.value) && parameters(io, type, m->parameters) &&
                       pairs(io, m->properties);
            }
            case Type::SUBSCRIBE:
            case Type::FETCH:
            case Type::TRACK_STATUS: {
                auto* m = io.template field<TrackRequest>(body);
                return m && io.number(m->requestId) && trackName(io, m->name) && parameters(io, type, m->parameters);
            }
            case Type::PUBLISH_NAMESPACE:
            case Type::SUBSCRIBE_NAMESPACE:
            case Type::SUBSCRIBE_TRACKS: {
                auto* m = io.template field<NamespaceRequest>(body);
                return m && io.number(m->requestId) && trackNamespace(io, m->prefix, remaining) && parameters(io, type, m->parameters);
            }
            case Type::NAMESPACE:
            case Type::NAMESPACE_DONE: {
                auto* ns = io.template field<TrackNamespace>(body);
                return ns && trackNamespace(io, *ns, remaining);
            }
            case Type::PUBLISH_SKIPPED: {
                auto* name = io.template field<FullTrackName>(body);
                return name && trackName(io, *name);
            }
            case Type::SUBSCRIBE_OK: {
                auto* m = io.template field<SubscribeOk>(body);
                return m && io.number(m->alias.value) && parameters(io, type, m->parameters) && pairs(io, m->properties);
            }
            case Type::REQUEST_OK: {
                auto* m = io.template field<RequestOk>(body);
                return m && parameters(io, type, m->parameters) && pairs(io, m->properties);
            }
            case Type::FETCH_OK: {
                auto* m = io.template field<FetchOk>(body);
                uint64_t count = 0;
                return m && io.byte(m->endOfTrack) && m->endOfTrack <= 1 && location(io, m->end) && io.number(count) && count == 0 &&
                       pairs(io, m->properties);
            }
            case Type::REQUEST_UPDATE: {
                auto* m = io.template field<Update>(body);
                return m && io.number(m->requestId) && parameters(io, type, m->parameters);
            }
            case Type::PUBLISH_STATE_NOTIFY: {
                auto* params = io.template field<Parameters>(body);
                return params && parameters(io, type, *params);
            }
            case Type::PUBLISH_DONE: {
                auto* m = io.template field<PublishDone>(body);
                return m && io.number(m->status) && io.number(m->streamCount) && io.bytes(m->reason, kReasonLimit);
            }
            case Type::REQUEST_ERROR: {
                auto* m = io.template field<RequestError>(body);
                if (!m)
                    return false;
                uint64_t code = static_cast<uint64_t>(m->code);
                if (!io.number(code) || !io.number(m->retryInterval) || !io.bytes(m->reason, kReasonLimit))
                    return false;
                if constexpr (std::is_same_v<IO, Reader>) {
                    m->code = static_cast<RequestErrorCode>(code);
                    if (m->code == RequestErrorCode::REDIRECT)
                        m->redirect.emplace();
                }
                if (m->code != RequestErrorCode::REDIRECT)
                    return !m->redirect;
                return m->redirect && io.bytes(m->redirect->uri) && trackName(io, m->redirect->name);
            }
        }
        return false;
    }
    // Return how many bytes are needed for the header or, once it is
    // complete, the entire frame. No allocation is based on a partial vi64.
    size_t frameSize(const uint8_t* data, size_t size)
    {
        uint64_t type;
        const auto n = readVi64(data, size, type);
        if (!n)
            return size + 1;
        if (size < n + 2)
            return n + 2;
        return n + 2 + (static_cast<size_t>(data[n]) << 8) + data[n + 1];
    }
}  // namespace

size_t encodeMessage(uint8_t* data, size_t capacity, const Message& message)
{
    const size_t n = writeVi64(data, capacity, static_cast<uint64_t>(message.type));
    if (!n || capacity - n < 2)
        return 0;
    const size_t limit = std::min<size_t>(UINT16_MAX, capacity - n - 2);
    Writer writer{data + n + 2, limit};
    if (!messageBody(writer, message.type, message.body))
        return 0;
    const size_t length = limit - writer.left;
    data[n] = static_cast<uint8_t>(length >> 8);
    data[n + 1] = static_cast<uint8_t>(length);
    return n + 2 + length;
}

ErrorCode decodeMessage(const uint8_t* data, size_t size, Message& message, size_t& consumed)
{
    consumed = 0;
    if (!data || !size)
        return ErrorCode::PARSE_UNDERFLOW;
    const size_t total = frameSize(data, size);
    if (size < total)
        return ErrorCode::PARSE_UNDERFLOW;
    uint64_t type;
    const size_t header = readVi64(data, size, type) + 2;
    Reader reader{data + header, total - header};
    Message result{static_cast<Type>(type), Setup{}};
    if (!messageBody(reader, result.type, result.body) || reader.left)
        return ErrorCode::PROTOCOL_VIOLATION;
    message = std::move(result);
    consumed = total;
    return ErrorCode::NO_ERROR;
}

ErrorCode MessageDecoder::next(const uint8_t*& data, size_t& size, Message& message, size_t& wireSize)
{
    if (partial_.empty()) {
        const auto code = decodeMessage(data, size, message, wireSize);
        if (code == ErrorCode::PARSE_UNDERFLOW) {
            partial_.assign(data, data + size);
            size = 0;
        }
        else if (code == ErrorCode::NO_ERROR) {
            data += wireSize;
            size -= wireSize;
        }
        return code;
    }
    while (true) {
        const auto total = frameSize(partial_.data(), partial_.size());
        if (total == partial_.size())
            break;
        if (!size)
            return ErrorCode::PARSE_UNDERFLOW;
        const auto take = std::min(size, total - partial_.size());
        partial_.insert(partial_.end(), data, data + take);
        data += take;
        size -= take;
    }
    const auto code = decodeMessage(partial_.data(), partial_.size(), message, wireSize);
    partial_.clear();
    return code;
}
}  // namespace moq
