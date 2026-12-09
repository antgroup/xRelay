// SPDX-License-Identifier: MIT
#ifndef _RELAY_CONFIG_
#define _RELAY_CONFIG_

#include "QService.h"
#include <string>

class RelayConfig {
public:
    RelayConfig(const std::string& configFile);
    virtual ~RelayConfig();
    bool parse();

public:
    QServiceConfig qconfig_;
    std::string logDir_ = "../log";
    int logKeepTime_ = 15;
    int logMaxCount_ = 35;
    int logRelayLevel_ = 2;
    int logXquicLevel_ = 5;
    std::string relayId_ = "standalone";
    std::string buildVersion_;
    std::string buildGitSha_;
    std::string buildGitTime_;
    int maxConnections_ = 256;
    int maxSessionResources_ = 256;

private:
    std::string filename_;
};

#endif  //_RELAY_CONFIG_
