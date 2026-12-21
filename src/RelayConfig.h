// SPDX-License-Identifier: MIT
#ifndef _RELAY_CONFIG_
#define _RELAY_CONFIG_

#include "transport/Transport.h"
#include <string>

class RelayConfig {
public:
    RelayConfig(const std::string& configFile);
    const std::string& error() const
    {
        return error_;
    }
    bool parse();

public:
    struct LogConfig
    {
        std::string dir = "../log";
        int keepDays = 15;
        int maxFiles = 35;
        int relayLevel = 2;
        int xquicLevel = 5;
    };

    std::string relayId_ = "standalone";
    int maxConnections_ = 256;
    int maxSessionResources_ = 256;

    TransportConfig transport_;
    LogConfig log_;

    std::string buildVersion_;
    std::string buildGitSha_;
    std::string buildGitTime_;

private:
    std::string filename_;
    std::string error_;
};

#endif  //_RELAY_CONFIG_
