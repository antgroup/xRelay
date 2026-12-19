// SPDX-License-Identifier: MIT
#include "RelayConfig.h"
#include "libconfig.h++"
#include <limits>
#include <stdexcept>
#include <string_view>

extern const char* relay_build_version;
extern const char* relay_build_git_sha;
extern const char* relay_build_git_time;

RelayConfig::RelayConfig(const std::string& configFile) : filename_(configFile) {}

namespace {
using Setting = libconfig::Setting;

[[noreturn]] void invalid(const Setting& field, const std::string& reason)
{
    throw std::invalid_argument(field.getPath() + " (line " + std::to_string(field.getSourceLine()) + "): " + reason);
}

void requireType(const Setting& field, Setting::Type type, const char* expected)
{
    if (field.getType() != type)
        invalid(field, std::string("expected ") + expected);
}

int integer(const Setting& field, int min, int max = std::numeric_limits<int>::max())
{
    requireType(field, Setting::TypeInt, "an integer");
    const int value = field;
    if (value < min || value > max)
        invalid(field, "got " + std::to_string(value) + ", expected " + std::to_string(min) + ".." + std::to_string(max));
    return value;
}

std::string text(const Setting& field)
{
    requireType(field, Setting::TypeString, "a string");
    return static_cast<const char*>(field);
}

void parseWebSocket(const Setting& section, WebSocketConfig& out)
{
    requireType(section, Setting::TypeGroup, "a group");
    for (int i = 0; i < section.getLength(); ++i) {
        const auto& field = section[i];
        const std::string_view key(field.getName());
        if (key == "listenPort")
            out.listenPort = integer(field, 0, 65535);
        else if (key == "listenAddress")
            out.listenAddr = text(field);
        else if (key == "path") {
            out.path = text(field);
            if (out.path.empty() || out.path.front() != '/')
                invalid(field, "path must start with /");
        }
        else if (key == "tls") {
            requireType(field, Setting::TypeBoolean, "true or false");
            out.tls = static_cast<bool>(field);
        }
        else if (key == "threads")
            out.serviceThreads = integer(field, 0, 32);
        else if (key == "maxConnections")
            out.maxConnections = integer(field, 1, 1023);
        else if (key == "maxMessageBytes")
            out.maxMessageBytes = integer(field, 10);
        else if (key == "maxPendingBytes")
            out.maxPendingBytes = integer(field, 1);
        else if (key == "maxPendingMessages")
            out.maxPendingMessages = integer(field, 2);
        else if (key == "maxStreams")
            out.maxStreams = integer(field, 1);
        else if (key == "maxStreamPendingBytes")
            out.maxStreamPendingBytes = integer(field, 1);
        else if (key == "timeoutSecs")
            out.timeoutSecs = integer(field, 1, 3600);
        else if (key == "allowedOrigins") {
            if (!field.isArray() && !field.isList())
                invalid(field, "expected a list of origin strings");
            out.allowedOrigins.clear();
            for (int j = 0; j < field.getLength(); ++j)
                out.allowedOrigins.push_back(text(field[j]));
        }
        else
            invalid(field, "unknown setting");
    }
    if (out.maxPendingBytes < out.maxMessageBytes)
        invalid(section, "maxPendingBytes must be at least maxMessageBytes");
}

void parseQuic(const Setting& section, TransportConfig& out)
{
    requireType(section, Setting::TypeGroup, "a group");
    for (int i = 0; i < section.getLength(); ++i) {
        const auto& field = section[i];
        const std::string_view key(field.getName());
        if (key == "listenPort")
            out.listenPort = integer(field, 0, 65535);
        else if (key == "listenAddress")
            out.listenAddr = text(field);
        else if (key == "threads")
            out.quicThreads = integer(field, 0, 16);
        else
            invalid(field, "unknown setting");
    }
}

void parseTransport(const Setting& section, TransportConfig& out)
{
    requireType(section, Setting::TypeGroup, "a group");
    if (!section.exists("Quic"))
        throw std::invalid_argument("missing required section Transport.Quic");
    for (int i = 0; i < section.getLength(); ++i) {
        const auto& field = section[i];
        const std::string_view key(field.getName());
        if (key == "certFile")
            out.certFile = text(field);
        else if (key == "certKey")
            out.certKeyFile = text(field);
        else if (key == "Quic")
            parseQuic(field, out);
        else if (key == "WebSocket")
            parseWebSocket(field, out.websocket);
        else
            invalid(field, "unknown setting");
    }
}

void parseLog(const Setting& section, RelayConfig::LogConfig& out)
{
    requireType(section, Setting::TypeGroup, "a group");
    for (int i = 0; i < section.getLength(); ++i) {
        const auto& field = section[i];
        const std::string_view key(field.getName());
        if (key == "dir")
            out.dir = text(field);
        else if (key == "keepDays")
            out.keepDays = integer(field, 0);
        else if (key == "maxFiles")
            out.maxFiles = integer(field, 1);
        else if (key == "relayLevel")
            out.relayLevel = integer(field, 0, 6);
        else if (key == "xquicLevel")
            out.xquicLevel = integer(field, 1, 5);
        else
            invalid(field, "unknown setting");
    }
}
}  // namespace

bool RelayConfig::parse()
{
    buildVersion_ = relay_build_version;
    buildGitSha_ = relay_build_git_sha;
    buildGitTime_ = relay_build_git_time;
    error_.clear();
    libconfig::Config cfg;
    try {
        cfg.readFile(filename_.c_str());
        const auto& root = cfg.getRoot();
        if (!root.exists("Relay"))
            throw std::invalid_argument("missing required section Relay");
        if (!root.exists("Transport"))
            throw std::invalid_argument("missing required section Transport");
        for (int i = 0; i < root.getLength(); ++i) {
            const auto& section = root[i];
            const std::string_view name(section.getName());
            if (name == "Transport")
                parseTransport(section, transport_);
            else if (name == "Log")
                parseLog(section, log_);
            else if (name != "Relay")
                invalid(section, "unknown section");
        }
        const auto& relay = root["Relay"];
        requireType(relay, Setting::TypeGroup, "a group");
        for (int i = 0; i < relay.getLength(); ++i) {
            const auto& field = relay[i];
            const std::string_view key(field.getName());
            if (key == "id")
                relayId_ = text(field);
            else if (key == "maxConnections")
                maxConnections_ = integer(field, 1);
            else if (key == "maxSessionResources")
                maxSessionResources_ = integer(field, 1);
            else
                invalid(field, "unknown setting");
        }
        return true;
    }
    catch (const libconfig::FileIOException&) {
        error_ = "cannot read configuration file";
    }
    catch (const libconfig::ParseException& ex) {
        error_ = "line " + std::to_string(ex.getLine()) + ": " + ex.getError();
    }
    catch (const std::exception& ex) {
        error_ = ex.what();
    }
    return false;
}
