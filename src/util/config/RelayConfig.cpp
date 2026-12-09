// SPDX-License-Identifier: MIT
#include "RelayConfig.h"
#include "libconfig.h++"

extern const char* relay_build_version;
extern const char* relay_build_git_sha;
extern const char* relay_build_git_time;

RelayConfig::RelayConfig(const std::string& configFile) : filename_(configFile) {}

RelayConfig::~RelayConfig() {}

bool RelayConfig::parse()
{
    buildVersion_ = relay_build_version;
    buildGitSha_ = relay_build_git_sha;
    buildGitTime_ = relay_build_git_time;
    libconfig::Config cfg;
    try {
        cfg.readFile(filename_.c_str());
        const libconfig::Setting& root = cfg.getRoot();
        const libconfig::Setting& config = root["QServer"];
        const libconfig::Setting& relayconfig = root["Relay"];
        if (config.exists("certFile"))
            config.lookupValue("certFile", qconfig_.certFile);
        if (config.exists("certKey"))
            config.lookupValue("certKey", qconfig_.certKeyFile);
        if (config.exists("listenAddress"))
            config.lookupValue("listenAddress", qconfig_.listenAddr);
        if (config.exists("listenPort") && !config.lookupValue("listenPort", qconfig_.listenPort))
            return false;
        if (qconfig_.listenPort < 0 || qconfig_.listenPort > 65535)
            return false;
        if (config.exists("quicThreads") && !config.lookupValue("quicThreads", qconfig_.quicThreads))
            return false;
        if (qconfig_.quicThreads < 0 || qconfig_.quicThreads > 16)
            return false;
        if (root.exists("WebSocket")) {
            const auto& ws = root["WebSocket"];
            auto& out = qconfig_.websocket;
            if (ws.exists("listenPort") && !ws.lookupValue("listenPort", out.listenPort)) return false;
            if (ws.exists("listenAddress") && !ws.lookupValue("listenAddress", out.listenAddr)) return false;
            if (ws.exists("path") && !ws.lookupValue("path", out.path)) return false;
            if (ws.exists("tls") && !ws.lookupValue("tls", out.tls)) return false;
            if (ws.exists("serviceThreads") && !ws.lookupValue("serviceThreads", out.serviceThreads)) return false;
            if (ws.exists("maxConnections") && !ws.lookupValue("maxConnections", out.maxConnections)) return false;
            if (ws.exists("maxMessageBytes") && !ws.lookupValue("maxMessageBytes", out.maxMessageBytes)) return false;
            if (ws.exists("maxPendingBytes") && !ws.lookupValue("maxPendingBytes", out.maxPendingBytes)) return false;
            if (ws.exists("maxPendingMessages") && !ws.lookupValue("maxPendingMessages", out.maxPendingMessages)) return false;
            if (ws.exists("maxStreams") && !ws.lookupValue("maxStreams", out.maxStreams)) return false;
            if (ws.exists("maxStreamPendingBytes") && !ws.lookupValue("maxStreamPendingBytes", out.maxStreamPendingBytes)) return false;
            if (ws.exists("timeoutSecs") && !ws.lookupValue("timeoutSecs", out.timeoutSecs)) return false;
            if (ws.exists("allowedOrigins")) {
                const auto& origins = ws["allowedOrigins"];
                if (!origins.isArray() && !origins.isList()) return false;
                out.allowedOrigins.clear();
                for (int i = 0; i < origins.getLength(); ++i) {
                    if (origins[i].getType() != libconfig::Setting::TypeString) return false;
                    out.allowedOrigins.emplace_back(static_cast<const char*>(origins[i]));
                }
            }
            if (out.listenPort < 0 || out.listenPort > 65535 || out.path.empty() || out.path[0] != '/' ||
                out.serviceThreads < 0 || out.serviceThreads > 32 || out.maxConnections <= 0 || out.maxConnections > 1023 ||
                out.maxMessageBytes <= 0 || out.maxPendingBytes <= 0 || out.maxPendingMessages <= 0 ||
                out.maxStreams <= 0 || out.maxStreamPendingBytes <= 0 || out.timeoutSecs <= 0)
                return false;
        }
        if (relayconfig.exists("logDir"))
            relayconfig.lookupValue("logDir", logDir_);
        if (relayconfig.exists("logKeepTime"))
            relayconfig.lookupValue("logKeepTime", logKeepTime_);
        if (relayconfig.exists("logMaxCount"))
            relayconfig.lookupValue("logMaxCount", logMaxCount_);
        if (relayconfig.exists("logRelayLevel"))
            relayconfig.lookupValue("logRelayLevel", logRelayLevel_);
        if (relayconfig.exists("logXquicLevel"))
            relayconfig.lookupValue("logXquicLevel", logXquicLevel_);
        if (relayconfig.exists("relayId"))
            relayconfig.lookupValue("relayId", relayId_);
        if (relayconfig.exists("maxConnections") && !relayconfig.lookupValue("maxConnections", maxConnections_))
            return false;
        if (relayconfig.exists("maxSessionResources") && !relayconfig.lookupValue("maxSessionResources", maxSessionResources_))
            return false;
        if (maxConnections_ <= 0 || maxSessionResources_ <= 0)
            return false;
    }
    catch (const libconfig::FileIOException& fioex) {
        return false;
    }
    catch (const libconfig::ParseException& pex) {
        return false;
    }
    catch (const std::exception& ex) {
        return false;
    }
    return true;
}
