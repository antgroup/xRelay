// SPDX-License-Identifier: MIT
#include "protocol/MoqCodec.h"
#include <algorithm>
#include <cstring>
#include <set>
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
    constexpr size_t kMaxTypeSize = 9;
    constexpr size_t kLengthSize = 2;
    constexpr size_t kMaxBodySize = UINT16_MAX;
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
        if (!io.counted(ns.segments, kNamespaceFields))
            return false;
        for (auto& part : ns.segments) {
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

    template <class IO, class Items>
    bool trackProperties(IO& io, Items& items)
    {
        return pairs(io, items) && std::none_of(items.begin(), items.end(), [](const auto& p) {
                   return (p.type == kDynamicGroups && std::get<uint64_t>(p.value) > 1) ||
                          (p.type == kDefaultPublisherPriority && std::get<uint64_t>(p.value) > 255);
               });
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
        if (repeated && key != P::AUTHORIZATION_TOKEN &&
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

    // Parameters are delta-encoded in key order. Read them in that same order
    // so each message needs only one list of fields for both directions.
    template <class IO>
    struct ParameterFields
    {
        using P = ParameterType;
        static constexpr bool reading = std::is_same_v<IO, Reader>;
        Parameters items;
        size_t next = 0;
        size_t extraCount = 0;

        bool at(P key) const
        {
            return next < items.size() && items[next].type == key;
        }

        template <class T>
        void value(P key, T& field, std::remove_const_t<T> defaultValue)
        {
            if constexpr (reading)
                field = at(key) ? static_cast<T>(std::get<uint64_t>(items[next++].value)) : defaultValue;
            else if (field != defaultValue)
                items.push_back({key, static_cast<uint64_t>(field)});
        }

        template <class Optional>
        void optional(P key, Optional& field)
        {
            if constexpr (reading) {
                if (at(key))
                    field = std::get<typename Optional::value_type>(std::move(items[next++].value));
            }
            else if (field)
                items.push_back({key, *field});
        }

        template <class List>
        void repeated(P key, List& fields)
        {
            if constexpr (reading) {
                while (at(key))
                    fields.push_back(std::get<typename List::value_type>(std::move(items[next++].value)));
            }
            else {
                for (const auto& field : fields)
                    items.push_back({key, field});
            }
        }

        template <class List, class Match>
        void extra(List& fields, Match matches)
        {
            if constexpr (reading) {
                while (next < items.size() && matches(items[next].type))
                    fields.push_back(std::move(items[next++]));
            }
            else {
                for (const auto& field : fields)
                    if (matches(field.type)) {
                        items.push_back(field);
                        ++extraCount;
                    }
            }
        }
    };

    template <class IO, class Map>
    bool mapParameters(IO& io, Type type, size_t extraCount, Map map)
    {
        ParameterFields<IO> fields;
        if constexpr (fields.reading) {
            if (!parameters(io, type, fields.items))
                return false;
        }
        map(fields);
        if constexpr (fields.reading)
            return fields.next == fields.items.size();
        else
            // Reject extra keys that would bypass or duplicate a typed field.
            return fields.extraCount == extraCount && parameters(io, type, fields.items);
    }

    bool isToken(ParameterType key)
    {
        return key == ParameterType::AUTHORIZATION_TOKEN;
    }

    template <class IO, class Sub>
    bool subscribeParameters(IO& io, Sub& sub)
    {
        using P = ParameterType;
        return mapParameters(io, Type::SUBSCRIBE, sub.parameters.size(), [&](auto& fields) {
            fields.optional(P::OBJECT_DELIVERY_TIMEOUT, sub.timeouts.object);
            fields.extra(sub.parameters, isToken);
            fields.value(P::RENDEZVOUS_TIMEOUT, sub.rendezvousTimeoutMs, 0);
            fields.optional(P::SUBGROUP_DELIVERY_TIMEOUT, sub.timeouts.subgroup);
            fields.value(P::FORWARD, sub.forward, true);
            fields.value(P::SUBSCRIBER_PRIORITY, sub.priority, 128);
            fields.repeated(P::LOCATION_FILTER, sub.locationFilters);
            fields.value(P::GROUP_ORDER, sub.groupOrder, GroupOrder::Default);
            fields.optional(P::FILL_PARAMETERS, sub.fillParameters);
            fields.extra(sub.parameters, isRangeFilter);
            fields.optional(P::NEW_GROUP_REQUEST, sub.newGroup);
            fields.value(P::INCLUDE_PROPERTIES, sub.includeProperties, true);
        });
    }

    template <class IO, class Pub>
    bool publishParameters(IO& io, Pub& pub)
    {
        using P = ParameterType;
        return mapParameters(io, Type::PUBLISH, pub.parameters.size(), [&](auto& fields) {
            fields.optional(P::OBJECT_DELIVERY_TIMEOUT, pub.timeouts.object);
            fields.extra(pub.parameters, isToken);
            fields.optional(P::SUBGROUP_DELIVERY_TIMEOUT, pub.timeouts.subgroup);
            fields.optional(P::EXPIRES, pub.expires);
            fields.optional(P::LARGEST_OBJECT, pub.largest);
            fields.value(P::FORWARD, pub.forward, true);
            fields.value(P::SUBSCRIBER_PRIORITY, pub.priority, 128);
            fields.optional(P::LOCATION_FILTER, pub.filter);
            fields.value(P::GROUP_ORDER, pub.groupOrder, GroupOrder::Default);
        });
    }

    template <class IO, class Request>
    bool fetchParameters(IO& io, Request& fetch)
    {
        using P = ParameterType;
        return mapParameters(io, Type::FETCH, fetch.parameters.size(), [&](auto& fields) {
            fields.extra(fetch.parameters, isToken);
            fields.optional(P::FILL_TIMEOUT, fetch.fillTimeout);
            fields.value(P::SUBSCRIBER_PRIORITY, fetch.priority, 128);
            fields.repeated(P::LOCATION_FILTER, fetch.locationFilters);
            fields.value(P::GROUP_ORDER, fetch.groupOrder, GroupOrder::Default);
            fields.extra(fetch.parameters, isRangeFilter);
            fields.value(P::INCLUDE_PROPERTIES, fetch.includeProperties, true);
        });
    }

    template <class IO, class Response>
    bool responseParameters(IO& io, Type type, Response& ok)
    {
        return mapParameters(io, type, 0, [&](auto& fields) {
            fields.optional(ParameterType::EXPIRES, ok.expires);
            fields.optional(ParameterType::LARGEST_OBJECT, ok.largest);
        });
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
                return m && io.bytes(m->uri, 8192) && io.number(m->timeout);
            }
            case Type::PUBLISH: {
                auto* m = io.template field<Publish>(body);
                return m && io.number(m->requestId) && trackName(io, m->fullTrackName) && io.number(m->trackAlias.value) &&
                       publishParameters(io, *m) && trackProperties(io, m->properties);
            }
            case Type::SUBSCRIBE: {
                auto* m = io.template field<Subscribe>(body);
                return m && io.number(m->requestId) && trackName(io, m->fullTrackName) && subscribeParameters(io, *m);
            }
            case Type::FETCH: {
                auto* m = io.template field<Fetch>(body);
                return m && io.number(m->requestId) && trackName(io, m->fullTrackName) && fetchParameters(io, *m);
            }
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
                return m && io.number(m->trackAlias.value) && responseParameters(io, type, *m) && trackProperties(io, m->properties);
            }
            case Type::REQUEST_OK: {
                auto* m = io.template field<RequestOk>(body);
                return m && responseParameters(io, type, *m) && trackProperties(io, m->properties);
            }
            case Type::FETCH_OK: {
                auto* m = io.template field<FetchOk>(body);
                uint64_t count = 0;
                return m && io.byte(m->endOfTrack) && m->endOfTrack <= 1 && location(io, m->endLocation) && io.number(count) && count == 0 &&
                       trackProperties(io, m->properties);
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

    bool writeProperties(Writer& writer, const Properties& properties)
    {
        // The length covers only the delta-encoded pairs. Leave one byte for
        // the common case and shift once if the length needs a wider vi64.
        if (!writer.byte(0))
            return false;
        auto* start = writer.data;
        if (!pairs(writer, properties))
            return false;
        const size_t length = writer.data - start;
        uint8_t prefix[9];
        const size_t width = writeVi64(prefix, sizeof(prefix), length);
        if (width - 1 > writer.left)
            return false;
        if (width > 1)
            std::memmove(start + width - 1, start, length);
        std::memcpy(start - 1, prefix, width);
        writer.data += width - 1;
        writer.left -= width - 1;
        return true;
    }
}  // namespace

ErrorCode AuthTokenCache::process(const std::vector<std::string_view>& tokens, bool setup)
{
    std::set<Token> resolved;
    bool duplicate = false;
    for (const auto bytes : tokens) {
        Reader in{reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()};
        uint64_t action, alias = 0, type;
        if (!in.number(action) || action > 3 || (action != 3 && !in.number(alias)))
            return ErrorCode::KEY_VALUE_FORMATTING_ERROR;
        if (action == 0 || action == 2) {
            if (in.left)
                return ErrorCode::KEY_VALUE_FORMATTING_ERROR;
            if (setup)
                return ErrorCode::PROTOCOL_VIOLATION;
            auto it = aliases_.find(alias);
            if (it == aliases_.end())
                return ErrorCode::UNKNOWN_AUTH_TOKEN_ALIAS;
            if (action == 0) {
                used_ -= 16 + it->second.second.size();
                aliases_.erase(it);
            }
            else if (!resolved.insert(it->second).second)
                duplicate = true;
            continue;
        }
        if (!in.number(type))
            return ErrorCode::KEY_VALUE_FORMATTING_ERROR;
        auto entry = resolved.emplace(type, std::string(reinterpret_cast<const char*>(in.data), in.left));
        if (!entry.second)
            duplicate = true;
        if (action == 3)
            continue;
        if (aliases_.count(alias))
            return ErrorCode::DUPLICATE_AUTH_TOKEN_ALIAS;
        const size_t charge = 16 + in.left;
        if (charge > capacity - used_) {
            if (setup)
                continue;  // SETUP may precede receipt of the peer's cache limit.
            return ErrorCode::AUTH_TOKEN_CACHE_OVERFLOW;
        }
        aliases_.emplace(alias, *entry.first);
        used_ += charge;
    }
    return duplicate ? ErrorCode::MALFORMED_AUTH_TOKEN : ErrorCode::NO_ERROR;
}

bool applyRangeFilters(const Parameters& parameters, Filters& filters, bool update)
{
    using P = ParameterType;
    auto selected = [](const auto& p) { return isRangeFilter(p.type); };
    if (std::none_of(parameters.begin(), parameters.end(), selected))
        return true;
    auto next = std::make_shared<RangeFilters>();
    if (filters)
        next->rules = filters->rules;
    std::vector<RangeFilters::Rule> changes;
    std::vector<P> clear;
    size_t count = 0;
    for (const auto& p : parameters) {
        if (!selected(p))
            continue;
        const auto& bytes = std::get<std::string>(p.value);
        if (std::find(clear.begin(), clear.end(), p.type) != clear.end())
            return false;
        if (bytes.empty()) {
            if (!update || std::any_of(changes.begin(), changes.end(), [&](const auto& rule) { return rule.type == p.type; }))
                return false;
            clear.push_back(p.type);
            continue;
        }
        Reader in{reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()};
        RangeFilters::Rule rule{p.type, 0, 0, {}};
        if (!in.byte(rule.set))
            return false;
        if ((p.type == P::TRACK_PROPERTY_FILTER || p.type == P::OBJECT_PROPERTY_FILTER) && (!in.number(rule.property) || (rule.property & 1)))
            return false;
        const auto same = [&](const auto& r) { return r.type == p.type && r.set == rule.set && r.property == rule.property; };
        if (!in.left || std::any_of(changes.begin(), changes.end(), same))
            return false;
        uint64_t previous = 0;
        while (in.left) {
            uint64_t start, end = p.type == P::PRIORITY_FILTER ? 255 : UINT64_MAX;
            if (++count > kMaxFilterRanges || !in.delta(start, previous) || (in.left && !in.delta(end, start)) || start > end ||
                (p.type == P::PRIORITY_FILTER && end > 255))
                return false;
            rule.ranges.emplace_back(start, end);
            previous = end;
        }
        next->rules.erase(std::remove_if(next->rules.begin(), next->rules.end(), same), next->rules.end());
        changes.push_back(std::move(rule));
    }
    auto& rules = next->rules;
    rules.erase(
        std::remove_if(rules.begin(), rules.end(), [&](const auto& rule) { return std::find(clear.begin(), clear.end(), rule.type) != clear.end(); }),
        rules.end());
    for (const auto& rule : rules)
        count += rule.ranges.size();
    if (count > kMaxFilterRanges)
        return false;
    for (auto& rule : changes)
        rules.push_back(std::move(rule));
    std::sort(rules.begin(), rules.end(), [](const auto& a, const auto& b) { return a.set < b.set; });
    filters = rules.empty() ? nullptr : std::move(next);
    return true;
}

bool RangeFilters::matches(const Properties& track,
                           const Properties* object,
                           std::optional<uint64_t> subgroup,
                           uint64_t objectId,
                           uint64_t priority) const
{
    using P = ParameterType;
    // Check only track predicates when deciding whether to offer a PUBLISH.
    for (size_t i = 0; i < rules.size();) {
        const auto set = rules[i].set;
        bool pass = true;
        do {
            const auto& rule = rules[i++];
            if (!pass || (!object && rule.type != P::TRACK_PROPERTY_FILTER))
                continue;
            auto contains = [&](uint64_t value) {
                return std::any_of(rule.ranges.begin(), rule.ranges.end(), [&](auto range) { return value >= range.first && value <= range.second; });
            };
            switch (rule.type) {
                case P::SUBGROUP_FILTER:
                    pass = subgroup && contains(*subgroup);
                    break;
                case P::OBJECTID_FILTER:
                    pass = contains(objectId);
                    break;
                case P::PRIORITY_FILTER:
                    pass = contains(priority);
                    break;
                default: {
                    const auto& values = rule.type == P::TRACK_PROPERTY_FILTER ? track : *object;
                    pass = std::any_of(values.begin(), values.end(), [&](const auto& p) {
                        const auto* value = std::get_if<uint64_t>(&p.value);
                        return p.type == rule.property && value && contains(*value);
                    });
                }
            }
        } while (i < rules.size() && rules[i].set == set);
        if (pass)
            return true;
    }
    return rules.empty();
}

bool Codec::hasUnsupportedTrackProperties(const Properties& properties) const
{
    return std::any_of(properties.begin(), properties.end(), [](const auto& p) { return p.type >= 0x4000 && p.type <= 0x7fff; });
}

size_t Codec::maxMessageSize() const
{
    return kMaxTypeSize + kLengthSize + kMaxBodySize;
}

Codec::FrameHeader Codec::readFrameHeader(const uint8_t* data, size_t size) const
{
    uint64_t type;
    const size_t n = readVi64(data, size, type);
    if (!n)
        return {size + 1};
    const size_t header = n + kLengthSize;
    if (size < header)
        return {header};
    const size_t length = (static_cast<size_t>(data[n]) << 8) | data[n + 1];
    return {header + length, header, static_cast<Type>(type)};
}

size_t Codec::encodeMessage(uint8_t* data, size_t capacity, const Message& message) const
{
    const size_t n = writeVi64(data, capacity, static_cast<uint64_t>(message.type));
    const size_t header = n + kLengthSize;
    if (!n || capacity < header)
        return 0;
    const size_t limit = std::min(kMaxBodySize, capacity - header);
    Writer writer{data + header, limit};
    if (!messageBody(writer, message.type, message.body))
        return 0;
    const size_t length = limit - writer.left;
    data[n] = static_cast<uint8_t>(length >> 8);
    data[n + 1] = static_cast<uint8_t>(length);
    return header + length;
}

ErrorCode Codec::decodeMessage(const uint8_t* data, size_t size, Message& message, size_t& consumed) const
{
    consumed = 0;
    if (!data || !size)
        return ErrorCode::PARSE_UNDERFLOW;
    const auto frame = readFrameHeader(data, size);
    if (size < frame.required)
        return ErrorCode::PARSE_UNDERFLOW;
    Reader reader{data + frame.bodyOffset, frame.required - frame.bodyOffset};
    Message result{frame.type, Setup{}};
    if (!messageBody(reader, result.type, result.body) || reader.left)
        return ErrorCode::PROTOCOL_VIOLATION;
    message = std::move(result);
    consumed = frame.required;
    return ErrorCode::NO_ERROR;
}

FillResult Codec::decodeFill(const std::string& bytes, Filters inherited, Fill& fill) const
{
    using P = ParameterType;
    Reader in{reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()};
    Parameters values;
    if (!parameters(in, Type::FETCH, values) || in.left)
        return FillResult::Malformed;
    fill = {};
    for (const auto& p : values) {
        if (isRangeFilter(p.type))
            continue;
        switch (p.type) {
            case P::FILL_TIMEOUT:
                fill.timeout = std::get<uint64_t>(p.value);
                break;
            case P::GROUP_ORDER:
                fill.order = static_cast<GroupOrder>(std::get<uint64_t>(p.value));
                break;
            case P::SUBSCRIBER_PRIORITY:
                fill.priority = std::get<uint64_t>(p.value);
                break;
            case P::LOCATION_FILTER:
                if (fill.location)
                    return FillResult::InvalidFilter;
                fill.location = std::get<LocationFilter>(p.value);
                if (!fill.location->validRange())
                    return FillResult::InvalidFilter;
                break;
            default:
                return FillResult::Malformed;
        }
    }
    fill.filters = std::move(inherited);
    return applyRangeFilters(values, fill.filters) ? FillResult::Ok : FillResult::InvalidFilter;
}

ErrorCode MessageDecoder::next(const uint8_t*& data, size_t& size, Message& message, size_t& wireSize)
{
    if (partial_.empty()) {
        const auto code = codec_.decodeMessage(data, size, message, wireSize);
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
        const auto total = codec_.readFrameHeader(partial_.data(), partial_.size()).required;
        if (total == partial_.size())
            break;
        if (!size)
            return ErrorCode::PARSE_UNDERFLOW;
        const auto take = std::min(size, total - partial_.size());
        partial_.insert(partial_.end(), data, data + take);
        data += take;
        size -= take;
    }
    const auto code = codec_.decodeMessage(partial_.data(), partial_.size(), message, wireSize);
    partial_.clear();
    return code;
}

size_t Codec::encodeSubgroupHeader(uint8_t* data, size_t capacity, const SubgroupHeader& header) const
{
    Writer out{data, capacity};
    if (!out.number(header.type) || !out.number(header.trackAlias.value) || !out.number(header.groupId) ||
        ((header.type & 4) && !out.number(header.subgroupId)) || (!(header.type & 0x20) && !out.byte(header.priority.value_or(128))))
        return 0;
    return capacity - out.left;
}

size_t Codec::encodeObjectHeader(uint8_t* data, size_t capacity, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object) const
{
    Writer out{data, capacity};
    if (!out.number(object.objectIdDelta) || ((subgroup.type & 1) && !writeProperties(out, object.properties)) || !out.number(object.payloadLength) ||
        (!object.payloadLength && (!object.objectStatus || !out.number(static_cast<uint64_t>(*object.objectStatus)))))
        return 0;
    return capacity - out.left;
}

int SubgroupDecoder::parseSubgroupHeader(const uint8_t* buf,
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
        ret = moq::readVi64(buf + processed, bufLen - processed, subgroupHeader.subgroupId);
        if (ret <= 0) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        processed += ret;
    }
    else {
        // The field is omitted on the wire. Zero-format streams use subgroup
        // 0; FirstObject streams are updated after parsing their first object.
        subgroupHeader.subgroupId = 0;
    }

    if (options.priorityPresent) {
        if (processed >= bufLen) {
            code = ErrorCode::PARSE_UNDERFLOW;
            return 0;
        }
        subgroupHeader.priority = buf[processed++];
    }
    else {
        subgroupHeader.priority = std::nullopt;
    }
    return processed;
}

int SubgroupDecoder::parseSubgroupObjectHeader(const uint8_t* buf,
                                               uint64_t bufLen,
                                               SubgroupObjectHeader& objectHeader,
                                               const SubgroupOptions& options,
                                               ErrorCode& code,
                                               uint64_t* missing)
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
    if (previousObjectId_.has_value()) {
        if (objectHeader.objectIdDelta >= UINT64_MAX - *previousObjectId_) {
            code = ErrorCode::PROTOCOL_VIOLATION;
            return 0;
        }
        objectHeader.objectId = *previousObjectId_ + objectHeader.objectIdDelta + 1;
    }
    else {
        objectHeader.objectId = objectHeader.objectIdDelta;
    }
    if (options.hasProperties) {
        ret = codec_.decodeProperties(buf + processed, bufLen - processed, objectHeader.properties, code, missing);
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
    previousObjectId_ = objectHeader.objectId;
    return processed;
}

int SubgroupDecoder::parseObjectStatusAndLength(const uint8_t* buf, uint64_t bufLen, SubgroupObjectHeader& objectHeader, ErrorCode& code)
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

size_t Codec::encodeDatagram(uint8_t* data, size_t capacity, const DatagramObjectHeader& header, const uint8_t* payload, size_t size) const
{
    const bool status = header.objectStatus != ObjectStatus::NORMAL;
    if ((status && (size || header.endOfGroup || !header.properties.empty())) || (size && !payload))
        return 0;
    const uint8_t flags = (!header.properties.empty() ? 1 : 0) | (header.endOfGroup ? 2 : 0) | (!header.objectId ? 4 : 0) |
                          (!header.priority ? 8 : 0) | (status ? 0x20 : 0);
    Writer out{data, capacity};
    if (!out.byte(flags) || !out.number(header.trackAlias.value) || !out.number(header.groupId) ||
        (header.objectId && !out.number(header.objectId)) || (header.priority && !out.byte(*header.priority)) ||
        (!header.properties.empty() && !writeProperties(out, header.properties)) ||
        (status && !out.number(static_cast<uint64_t>(header.objectStatus))) || size > out.left)
        return 0;
    if (size)
        std::memcpy(out.data, payload, size);
    return capacity - out.left + size;
}

size_t Codec::decodeDatagram(const uint8_t* data, size_t size, DatagramObjectHeader& header) const
{
    Reader in{data, size};
    uint64_t flags;
    if (!in.number(flags) || (flags & ~uint64_t{0x2f}) || (flags & 0x22) == 0x22 || !in.number(header.trackAlias.value) || !in.number(header.groupId))
        return 0;
    header.endOfGroup = flags & 2;
    header.objectId = 0;
    if (!(flags & 4) && !in.number(header.objectId))
        return 0;
    header.priority.reset();
    if (!(flags & 8)) {
        uint8_t priority;
        if (!in.byte(priority))
            return 0;
        header.priority = priority;
    }
    header.properties.clear();
    if (flags & 1) {
        ErrorCode error = ErrorCode::NO_ERROR;
        auto n = decodeProperties(in.data, in.left, header.properties, error);
        if (!n || header.properties.empty())
            return 0;
        in.data += n;
        in.left -= n;
    }
    header.objectStatus = ObjectStatus::NORMAL;
    if (flags & 0x20) {
        uint64_t status;
        if (!in.number(status) || in.left || (status && (flags & 1)) || (status && status != 3 && status != 4))
            return 0;
        header.objectStatus = static_cast<ObjectStatus>(status);
    }
    header.length = in.left;
    return size - in.left;
}

void FetchHistory::record(const FetchObjectHeader& object)
{
    location = AbsoluteLocation{object.groupId, object.objectId};
    // A range end only advances the location. A datagram has no subgroup.
    if (object.isRangeEnd())
        return;
    priority = object.priority;
    subgroupId = object.type == FetchObjectHeader::Type::Datagram ? std::nullopt : std::optional<uint64_t>{object.subgroupId};
}

namespace {
    constexpr uint64_t kEndOfNonExistentRange = 0x8c;
    constexpr uint64_t kEndOfUnknownRange = 0x10c;
    constexpr uint64_t kEndOfTimedOutRange = 0x20c;
}  // namespace

size_t FetchDecoder::decode(const uint8_t* data, size_t size, FetchObjectHeader& object, ErrorCode& error, uint64_t* missing)
{
    Reader in{data, size};
    error = ErrorCode::PARSE_UNDERFLOW;
    uint64_t flags;
    if (!in.number(flags))
        return 0;
    auto invalid = [&]() -> size_t {
        error = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    };
    using Type = FetchObjectHeader::Type;
    FetchObjectHeader next;
    if (flags == kEndOfNonExistentRange)
        next.type = Type::EndOfNonExistentRange;
    else if (flags == kEndOfUnknownRange)
        next.type = Type::EndOfUnknownRange;
    else if (flags == kEndOfTimedOutRange)
        next.type = Type::EndOfTimedOutRange;
    else if (flags >= 128)
        return invalid();
    else if (flags & 0x40)
        next.type = Type::Datagram;

    const bool marker = next.isRangeEnd();
    const bool datagram = next.type == Type::Datagram;
    const auto subgroup = datagram ? 0 : flags & 3;
    if ((!previous_.location && (flags & 12) != 12) || (!marker && !previous_.priority && !(flags & 16)) ||
        (!previous_.subgroupId && (subgroup == 1 || subgroup == 2)))
        return invalid();

    const auto prior = previous_.location.value_or(AbsoluteLocation{});
    next.groupId = prior.group;
    next.priority = previous_.priority.value_or(128);
    next.subgroupId = previous_.subgroupId.value_or(0);
    if (flags & 8) {
        uint64_t delta;
        if (!in.number(delta))
            return 0;
        if (!previous_.location)
            next.groupId = delta;
        else {
            if (delta >= (descending ? prior.group : UINT64_MAX - prior.group))
                return invalid();
            next.groupId = descending ? prior.group - delta - 1 : prior.group + delta + 1;
        }
    }
    if (!marker && !datagram) {
        if (!subgroup)
            next.subgroupId = 0;
        else if (subgroup == 2) {
            if (next.subgroupId == UINT64_MAX)
                return invalid();
            ++next.subgroupId;
        }
        else if (subgroup == 3 && !in.number(next.subgroupId))
            return 0;
    }
    uint64_t delta = 1;
    if ((flags & 4) && !in.number(delta))
        return 0;
    const uint64_t base = (flags & 12) == 12 ? 0 : prior.object;
    if (delta > UINT64_MAX - base)
        return invalid();
    next.objectId = base + delta;
    if ((flags & 16) && !in.byte(next.priority))
        return 0;
    if (flags & 32) {
        auto n = codec_.decodeProperties(in.data, in.left, next.properties, error, missing);
        if (!n)
            return 0;
        in.left -= n;
        in.data += n;
    }
    if (!marker && !in.number(next.payloadLength))
        return 0;
    previous_.record(next);
    object = std::move(next);
    error = ErrorCode::NO_ERROR;
    return size - in.left;
}

size_t Codec::encodeFetchHeader(uint8_t* data, size_t capacity, uint64_t requestId) const
{
    Writer out{data, capacity};
    if (!out.number(static_cast<uint64_t>(StreamType::FETCH_HEADER)) || !out.number(requestId))
        return 0;
    return capacity - out.left;
}

size_t
Codec::encodeFetchObjectHeader(uint8_t* data, size_t capacity, const FetchObjectHeader& object, const FetchHistory& previous, GroupOrder order) const
{
    const auto& location = previous.location;
    const bool newGroup = !location || location->group != object.groupId;
    uint64_t group = object.groupId;
    uint64_t id = object.objectId;
    if (location && newGroup) {
        const bool descending = order == GroupOrder::NewestFirst;
        if (descending != (group < location->group))
            return 0;
        group = descending ? location->group - group - 1 : group - location->group - 1;
    }
    else if (location) {
        if (id < location->object)
            return 0;
        id -= location->object;
    }

    Writer out{data, capacity};
    using Type = FetchObjectHeader::Type;
    if (object.isRangeEnd()) {
        if (!canEncodeFetchRangeEnd(location, object.groupId) || object.payloadLength || !object.properties.empty())
            return 0;
        uint64_t marker = kEndOfNonExistentRange;
        if (object.type == Type::EndOfUnknownRange)
            marker = kEndOfUnknownRange;
        else if (object.type == Type::EndOfTimedOutRange)
            marker = kEndOfTimedOutRange;
        if (!out.number(marker) || !out.number(group) || !out.number(id))
            return 0;
        return capacity - out.left;
    }

    // Only reference fields that were actually sent on this stream.
    uint64_t flags = 0;
    if (object.type == Type::Datagram)
        flags = 0x40;
    else if (object.subgroupId)
        flags = previous.subgroupId == object.subgroupId ? 1 : 3;
    const bool includeSubgroup = flags == 3;
    const bool includeId = newGroup || id != 1;
    const bool includePriority = previous.priority != object.priority;
    flags |= (includeId ? 4 : 0) | (newGroup ? 8 : 0) | (includePriority ? 0x10 : 0) | (object.properties.empty() ? 0 : 0x20);
    if (!out.number(flags) || (newGroup && !out.number(group)) || (includeSubgroup && !out.number(object.subgroupId)) ||
        (includeId && !out.number(id)) || (includePriority && !out.byte(object.priority)) ||
        (!object.properties.empty() && !writeProperties(out, object.properties)) || !out.number(object.payloadLength))
        return 0;
    return capacity - out.left;
}

size_t Codec::decodeProperties(const uint8_t* data, size_t size, Properties& properties, ErrorCode& error, uint64_t* missing) const
{
    uint64_t length;
    const auto prefix = readVi64(data, size, length);
    if (!prefix || length > size - prefix) {
        if (prefix && missing)
            *missing = length - (size - prefix);
        error = ErrorCode::PARSE_UNDERFLOW;
        return 0;
    }
    Reader reader{data + prefix, static_cast<size_t>(length)};
    properties.clear();
    if (!pairs(reader, properties)) {
        error = ErrorCode::PROTOCOL_VIOLATION;
        return 0;
    }
    return prefix + length;
}

}  // namespace moq
