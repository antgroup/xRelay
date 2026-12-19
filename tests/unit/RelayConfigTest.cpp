// SPDX-License-Identifier: MIT
#include "RelayConfig.h"
#include <gtest/gtest.h>

#include <fstream>
#include <unistd.h>

namespace {
class RelayConfigTest : public testing::Test {
protected:
    char path[64] = "/tmp/xrelay-config-XXXXXX";
    void SetUp() override
    {
        int fd = mkstemp(path);
        ASSERT_GE(fd, 0);
        close(fd);
    }
    void TearDown() override
    {
        unlink(path);
    }
    void writeConfig(const char* text)
    {
        std::ofstream out(path);
        ASSERT_TRUE(out << text);
    }
};

TEST_F(RelayConfigTest, SeparatesLimitsThreadsAndLogSettings)
{
    writeConfig(R"(
        Relay = { id = "east"; maxConnections = 50; maxSessionResources = 25; };
        Transport = {
            certFile = "test.pem"; certKey = "test.key";
            Quic = { listenPort = 9000; threads = 3; };
            WebSocket = { listenPort = 9001; threads = 2; maxConnections = 12;
                allowedOrigins = ("https://example.org"); maxStreams = 7; };
        };
        Log = { dir = "logs"; keepDays = 2; maxFiles = 9; relayLevel = 1; xquicLevel = 3; };
    )");
    RelayConfig cfg(path);
    ASSERT_TRUE(cfg.parse());
    EXPECT_EQ("east", cfg.relayId_);
    EXPECT_EQ(50, cfg.maxConnections_);
    EXPECT_EQ(25, cfg.maxSessionResources_);
    const auto& transport = cfg.transport_;
    EXPECT_EQ("test.pem", transport.certFile);
    EXPECT_EQ("test.key", transport.certKeyFile);
    EXPECT_EQ(9000, transport.listenPort);
    EXPECT_EQ(3, transport.quicThreads);
    EXPECT_EQ(9001, transport.websocket.listenPort);
    EXPECT_EQ(2, transport.websocket.serviceThreads);
    EXPECT_EQ(12, transport.websocket.maxConnections);
    EXPECT_EQ(7, transport.websocket.maxStreams);
    EXPECT_EQ(std::vector<std::string>{"https://example.org"}, transport.websocket.allowedOrigins);
    EXPECT_EQ("logs", cfg.log_.dir);
    EXPECT_EQ(2, cfg.log_.keepDays);
    EXPECT_EQ(9, cfg.log_.maxFiles);
    EXPECT_EQ(1, cfg.log_.relayLevel);
    EXPECT_EQ(3, cfg.log_.xquicLevel);
}

TEST_F(RelayConfigTest, OptionalSectionsKeepDefaults)
{
    writeConfig("Relay = {}; Transport = { Quic = {}; };");
    RelayConfig cfg(path);
    ASSERT_TRUE(cfg.parse());
    EXPECT_EQ("standalone", cfg.relayId_);
    EXPECT_EQ(0, cfg.transport_.websocket.listenPort);
    EXPECT_EQ(15, cfg.log_.keepDays);
    EXPECT_EQ("127.0.0.1", cfg.transport_.websocket.listenAddr);
    EXPECT_EQ("/ws", cfg.transport_.websocket.path);
}

TEST_F(RelayConfigTest, RejectsOldLayoutAndInvalidSettings)
{
    for (const auto* text : {"Relay = {}; QServer = {}; WebSocket = {};", "Relay = {}; Transport = { Quic = { threads = 17; }; };",
                             "Relay = {}; Transport = { Quic = {}; WebSocket = { threads = 33; }; };",
                             "Relay = {}; Transport = { Quic = {}; }; Log = { keepDays = false; };"}) {
        writeConfig(text);
        EXPECT_FALSE(RelayConfig(path).parse()) << text;
    }
}
TEST_F(RelayConfigTest, ReportsInvalidSettingPath)
{
    struct Case
    {
        const char* config;
        const char* field;
    };
    const Case cases[] = {
        {"Relay={}; Transport={Quic={};}; Logs={};", "Logs"},
        {"Relay={idd=1;}; Transport={Quic={};};", "Relay.idd"},
        {"Relay={}; Transport={Quic={}; Ws={};};", "Transport.Ws"},
        {"Relay={}; Transport={Quic={thread=1;};};", "Transport.Quic.thread"},
        {"Relay={}; Transport={Quic={threads=true;};};", "Transport.Quic.threads"},
        {"Relay={}; Transport={Quic={}; WebSocket={listenPoort=0;};};", "Transport.WebSocket.listenPoort"},
        {"Relay={}; Transport={Quic={}; WebSocket={allowedOrigins=(1);};};", "Transport.WebSocket.allowedOrigins"},
        {"Relay={}; Transport={Quic={};}; Log={level=1;};", "Log.level"},
        {"Relay={}; Transport={};", "Transport.Quic"},
        {"Relay={};\nTransport=;", "line 2"},
    };
    for (const auto& item : cases) {
        SCOPED_TRACE(item.config);
        writeConfig(item.config);
        RelayConfig cfg(path);
        EXPECT_FALSE(cfg.parse());
        EXPECT_NE(std::string::npos, cfg.error().find(item.field)) << cfg.error();
    }
}

TEST_F(RelayConfigTest, ValidatesLogLimits)
{
    for (const auto* settings : {"keepDays=0;maxFiles=1;relayLevel=0;xquicLevel=1;", "relayLevel=6;xquicLevel=5;"}) {
        const std::string input = std::string("Relay={}; Transport={Quic={};}; Log={") + settings + "};";
        writeConfig(input.c_str());
        RelayConfig cfg(path);
        EXPECT_TRUE(cfg.parse()) << cfg.error();
    }
    for (const std::string setting : {"keepDays=-1", "maxFiles=0", "relayLevel=-1", "relayLevel=7", "xquicLevel=0", "xquicLevel=6"}) {
        SCOPED_TRACE(setting);
        const auto input = "Relay={}; Transport={Quic={};}; Log={" + setting + ";};";
        writeConfig(input.c_str());
        RelayConfig cfg(path);
        EXPECT_FALSE(cfg.parse());
        EXPECT_NE(std::string::npos, cfg.error().find("Log." + setting.substr(0, setting.find('=')))) << cfg.error();
    }
}

}  // namespace
