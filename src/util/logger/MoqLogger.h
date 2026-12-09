// SPDX-License-Identifier: MIT
#ifndef MOQ_LOGGER_H
#define MOQ_LOGGER_H

#include "spdlog/fmt/fmt.h"
#include "spdlog/spdlog.h"
#include <cstdint>
#include <memory>
#include <string>

// #define MOQ_LOG_DEBUG(...) SPDLOG_LOGGER_CALL(MoqLogger::instance().get("moq"), spdlog::level::debug, __VA_ARGS__) // Evaluates arguments before
// checking the log level.
#define MOQ_LOG_DEBUG(...)                                                                                                                           \
    do {                                                                                                                                             \
        auto logger = MoqLogger::instance().get("moq");                                                                                              \
        if (logger && logger->should_log(spdlog::level::debug)) {                                                                                    \
            logger->log(spdlog::source_loc{__FILE__, __LINE__, SPDLOG_FUNCTION}, spdlog::level::debug, __VA_ARGS__);                                 \
        }                                                                                                                                            \
    } while (0)
#define MOQ_LOG_INFO(...) SPDLOG_LOGGER_CALL(MoqLogger::instance().get("moq"), spdlog::level::info, __VA_ARGS__)
#define MOQ_LOG_WARN(...) SPDLOG_LOGGER_CALL(MoqLogger::instance().get("moq"), spdlog::level::warn, __VA_ARGS__)
#define MOQ_LOG_ERROR(...) SPDLOG_LOGGER_CALL(MoqLogger::instance().get("moq"), spdlog::level::err, __VA_ARGS__)

#define MOQ_LOG_STDOUT(...)                                                                                                                          \
    do {                                                                                                                                             \
        spdlog::fmt_lib::print(stdout, __VA_ARGS__);                                                                                                 \
        spdlog::fmt_lib::print(stdout, "\n");                                                                                                        \
        fflush(stdout);                                                                                                                              \
    } while (0)

// #define QUIC_LOG_DEBUG(...) SPDLOG_LOGGER_DEBUG(MoqLogger::instance().get("quic"), __VA_ARGS__)
#define QUIC_LOG_DEBUG(...)                                                                                                                          \
    do {                                                                                                                                             \
        auto logger = MoqLogger::instance().get("quic");                                                                                             \
        if (logger && logger->should_log(spdlog::level::debug)) {                                                                                    \
            logger->log(spdlog::source_loc{__FILE__, __LINE__, SPDLOG_FUNCTION}, spdlog::level::debug, __VA_ARGS__);                                 \
        }                                                                                                                                            \
    } while (0)
#define QUIC_LOG_INFO(...) SPDLOG_LOGGER_INFO(MoqLogger::instance().get("quic"), __VA_ARGS__)
#define QUIC_LOG_WARN(...) SPDLOG_LOGGER_WARN(MoqLogger::instance().get("quic"), __VA_ARGS__)
#define QUIC_LOG_ERROR(...) SPDLOG_LOGGER_ERROR(MoqLogger::instance().get("quic"), __VA_ARGS__)

class MoqLogger {
public:
    static MoqLogger& instance()
    {
        static MoqLogger instance;
        return instance;
    }

    // Initialize the primary loggers (multiple loggers are supported).
    // file_size: maximum size of each log file in bytes; defaults to 10MB.
    bool init(int logLevel, std::string tag, const std::string& baseDir = "../log", size_t fileSize = 1024 * 1024 * 10);

    // Get an existing logger.
    std::shared_ptr<spdlog::logger> get(const std::string& name);

    // Remove expired log files.
    // keep_days: number of recent days to retain; defaults to 15.
    // Return the number of deleted files, or -1 on failure.
    int cleanupOldLogs(int keepDays = 15);

    // Remove log files exceeding the file count limit.
    // max_count: maximum log file count; delete the oldest files when exceeded.
    // Return the number of deleted files, or -1 on failure.
    int cleanupExcessLogs(int maxCount = 35);

    bool setLogLevel(const std::string& logName, int logLevel);

private:
    MoqLogger() = default;
    ~MoqLogger() {}

    std::string baseDir_;
    std::string tag_;
};

#endif
