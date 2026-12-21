// SPDX-License-Identifier: MIT
#include "util/Logger.h"
#include <algorithm>
#include <chrono>
#include <dirent.h>
#include <errno.h>
#include <iomanip>
#include <iostream>
#include <regex>
#include <sstream>
#include <sys/stat.h>
#include <vector>

#ifdef _WIN32
#include <direct.h>
#include <windows.h>
#else
#include <sys/types.h>
#include <unistd.h>
#endif

#include <pthread.h>
#include <spdlog/async.h>
#include <spdlog/async_logger.h>
#include <spdlog/details/file_helper.h>
#include <spdlog/details/null_mutex.h>
#include <spdlog/sinks/base_sink.h>

static bool createDirectory(const std::string& path)
{
#ifdef _WIN32
    // Windows implementation.
    return (_mkdir(path.c_str()) == 0) || (GetLastError() == ERROR_ALREADY_EXISTS);
#else
    // Linux/Unix implementation.
    struct stat st;

    // Check whether the directory already exists.
    if (stat(path.c_str(), &st) == 0) {
        // It exists; check whether it is a directory.
        return S_ISDIR(st.st_mode);
    }

    // The directory does not exist; try to create it.
    const char* pathCstr = path.c_str();
    char* pathCopy = strdup(pathCstr);  // Make a mutable copy.
    char* p = pathCopy;

    // Create each directory level.
    while (*p != '\0') {
        // Skip the leading slash.
        if (*p == '/') {
            p++;
            continue;
        }

        // Find the next slash.
        while (*p != '\0' && *p != '/') {
            p++;
        }

        // Save the current character.
        char saved = *p;
        *p = '\0';  // Temporarily terminate the string.

        // Create the current directory level.
        if (mkdir(pathCopy, 0755) != 0 && errno != EEXIST) {
            free(pathCopy);
            return false;
        }

        // Restore the string.
        *p = saved;
        if (*p != '\0') {
            p++;
        }
    }

    free(pathCopy);
    return true;
#endif
}

// Check whether a file exists.
static bool fileExists(const std::string& path)
{
    struct stat st;
    return (stat(path.c_str(), &st) == 0);
}

static std::string getCurrentTimestamp()
{
    auto now = std::chrono::system_clock::now();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()) % 1000;
    auto timeTNow = std::chrono::system_clock::to_time_t(now);

    std::tm tmNow;
    localtime_r(&timeTNow, &tmNow);

    std::ostringstream oss;
    oss << std::put_time(&tmNow, "%Y%m%d%H%M%S") << std::setfill('0') << std::setw(3) << ms.count();
    return oss.str();
}

static std::string generateFilenameWithTimestamp(const std::string& prefix, const std::string& baseDir)
{
    std::string timestamp = getCurrentTimestamp();
    std::string filename = prefix + "_" + timestamp + ".log";
    std::string fullPath = baseDir + "/" + filename;

    if (fileExists(fullPath)) {
        int suffix = 1;
        while (true) {
            std::ostringstream oss;
            oss << prefix << "_" << timestamp << "_" << suffix << ".log";
            std::string newPath = baseDir + "/" + oss.str();
            if (!fileExists(newPath)) {
                return oss.str();
            }
            ++suffix;
        }
    }
    return filename;
}

template <typename Mutex>
class time_rotating_file_sink final : public spdlog::sinks::base_sink<Mutex> {
public:
    time_rotating_file_sink(const std::string& baseDir, const std::string& prefix, size_t maxSize)
        : baseDir_(baseDir), prefix_(prefix), maxSize_(maxSize)
    {
        rotate();
    }

protected:
    void sink_it_(const spdlog::details::log_msg& msg) override
    {
        if (fileHelper_.size() > maxSize_) {
            rotate();
        }
        spdlog::memory_buf_t formatted;
        spdlog::sinks::base_sink<Mutex>::formatter_->format(msg, formatted);
        fileHelper_.write(formatted);
    }

    void flush_() override
    {
        fileHelper_.flush();
    }

private:
    void rotate()
    {
        std::string filename = generateFilenameWithTimestamp(prefix_, baseDir_);
        std::string fullPath = baseDir_ + "/" + filename;
        fileHelper_.open(fullPath, true);
    }

    std::string baseDir_;
    std::string prefix_;
    size_t maxSize_;
    spdlog::details::file_helper fileHelper_;
};

using time_rotating_sink_mt = time_rotating_file_sink<std::mutex>;
using time_rotating_sink_st = time_rotating_file_sink<spdlog::details::null_mutex>;

bool Logger::init(int logLevel, std::string tag, const std::string& baseDir, size_t fileSize)
{
    baseDir_ = baseDir;
    tag_ = tag;

    if (!createDirectory(baseDir_)) {
        std::cout << "Failed to create log directory: " << baseDir_ << std::endl;
        return false;
    }

    std::string moqPattern = "[%Y-%m-%d %H:%M:%S.%e][%t][%s:%#][%l] %v";
    std::string quicPattern = "[%Y-%m-%d %H:%M:%S.%e][%t][%s:%#][%l] %v";

    try {
        static bool threadPoolInited = false;
        if (!threadPoolInited) {
            spdlog::init_thread_pool(8192, 1, [] { pthread_setname_np(pthread_self(), "log"); });
            threadPoolInited = true;
        }

        std::string moqName = "moq" + tag_;
        std::string quicName = "quic" + tag_;

        spdlog::drop(moqName);
        spdlog::drop(quicName);

        std::string moqFilename = generateFilenameWithTimestamp(moqName, baseDir_);
        std::string quicFilename = generateFilenameWithTimestamp(quicName, baseDir_);

        auto level = static_cast<spdlog::level::level_enum>(logLevel);

        auto moqSink = std::make_shared<time_rotating_sink_mt>(baseDir_, moqName, fileSize);

        auto moqLogger = std::make_shared<spdlog::async_logger>(moqName, moqSink, spdlog::thread_pool(), spdlog::async_overflow_policy::block);

        moqLogger->set_level(level);
        moqLogger->flush_on(spdlog::level::err);
        moqLogger->set_pattern(moqPattern, spdlog::pattern_time_type::local);
        spdlog::register_logger(moqLogger);

        auto quicSink = std::make_shared<time_rotating_sink_mt>(baseDir_, quicName, fileSize);

        auto quicLogger = std::make_shared<spdlog::async_logger>(quicName, quicSink, spdlog::thread_pool(), spdlog::async_overflow_policy::block);

        quicLogger->set_level(spdlog::level::info);
        quicLogger->flush_on(spdlog::level::err);
        quicLogger->set_pattern(quicPattern, spdlog::pattern_time_type::local);
        spdlog::register_logger(quicLogger);

        spdlog::flush_every(std::chrono::seconds(3));

        SPDLOG_LOGGER_INFO(Logger::instance().get("moq"), "Logger initialized: {}, moq: {}, quic: {}", baseDir, moqFilename, quicFilename);
        return true;
    }
    catch (const spdlog::spdlog_ex& ex) {
        printf("Log init failed: %s\n", ex.what());
        return false;
    }
}

std::shared_ptr<spdlog::logger> Logger::get(const std::string& name)
{
    return spdlog::get(name + tag_);
}

int Logger::cleanupOldLogs(int keepDays)
{
    if (baseDir_.empty()) {
        std::cerr << "Logger not initialized" << std::endl;
        return -1;
    }

    if (keepDays < 0) {
        std::cerr << "Invalid keep_days: " << keepDays << std::endl;
        return -1;
    }

    // Zero disables age-based cleanup. The independent file-count limit still applies.
    if (keepDays == 0)
        return 0;
    const auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    const auto cutoffTimeT = static_cast<int64_t>(now) - static_cast<int64_t>(keepDays) * 86400;

    DIR* dir = opendir(baseDir_.c_str());
    if (dir == nullptr) {
        std::cerr << "Failed to open log directory: " << baseDir_ << std::endl;
        return -1;
    }

    int deletedCount = 0;
    struct dirent* entry;
    std::regex logPattern(R"((moq|quic)_\d{17}(_\d+)?\.log)");

    while ((entry = readdir(dir)) != nullptr) {
        // Skip . and ..
        if (entry->d_name[0] == '.') {
            continue;
        }

        std::string filename = entry->d_name;

        // Match log files named moq_YYYYMMDDHHMMSSMMM.log or quic_YYYYMMDDHHMMSSMMM.log.
        if (!std::regex_match(filename, logPattern)) {
            continue;
        }

        std::string fullPath = baseDir_ + "/" + filename;
        struct stat st;
        if (stat(fullPath.c_str(), &st) != 0) {
            continue;
        }

        // Process regular files only.
        if (!S_ISREG(st.st_mode)) {
            continue;
        }

        // Check whether the file modification time predates the retention cutoff.
        if (st.st_mtime < cutoffTimeT) {
            if (unlink(fullPath.c_str()) == 0) {
                ++deletedCount;
                SPDLOG_LOGGER_INFO(Logger::instance().get("moq"), "Deleted old log file: {}", filename);
            }
            else {
                SPDLOG_LOGGER_ERROR(Logger::instance().get("moq"), "Failed to delete old log file: {}, error: {}", filename, strerror(errno));
            }
        }
    }

    closedir(dir);

    if (deletedCount > 0) {
        SPDLOG_LOGGER_INFO(Logger::instance().get("moq"), "Cleanup completed, deleted {} old log files", deletedCount);
    }

    return deletedCount;
}

int Logger::cleanupExcessLogs(int maxCount)
{
    if (baseDir_.empty()) {
        std::cerr << "Logger not initialized" << std::endl;
        return -1;
    }

    if (maxCount <= 0) {
        return 0;
    }

    DIR* dir = opendir(baseDir_.c_str());
    if (dir == nullptr) {
        std::cerr << "Failed to open log directory: " << baseDir_ << std::endl;
        return -1;
    }

    std::regex logPattern(R"((moq|quic)_\d{17}(_\d+)?\.log)");

    // Collect all log files and their modification times.
    struct LogFile
    {
        std::string name;
        time_t mtime;
    };
    std::vector<LogFile> logFiles;

    struct dirent* entry;
    while ((entry = readdir(dir)) != nullptr) {
        if (entry->d_name[0] == '.') {
            continue;
        }
        std::string filename = entry->d_name;
        if (!std::regex_match(filename, logPattern)) {
            continue;
        }
        std::string fullPath = baseDir_ + "/" + filename;
        struct stat st;
        if (stat(fullPath.c_str(), &st) != 0 || !S_ISREG(st.st_mode)) {
            continue;
        }
        logFiles.push_back({filename, st.st_mtime});
    }
    closedir(dir);

    if (static_cast<int>(logFiles.size()) <= maxCount) {
        return 0;
    }

    // Sort by modification time, oldest first.
    std::sort(logFiles.begin(), logFiles.end(), [](const LogFile& a, const LogFile& b) { return a.mtime < b.mtime; });

    int toDelete = static_cast<int>(logFiles.size()) - maxCount;
    int deletedCount = 0;
    for (int i = 0; i < toDelete; ++i) {
        std::string fullPath = baseDir_ + "/" + logFiles[i].name;
        if (unlink(fullPath.c_str()) == 0) {
            ++deletedCount;
            auto logger = Logger::instance().get("moq");
            if (logger) {
                SPDLOG_LOGGER_INFO(logger, "Deleted excess log file: {}", logFiles[i].name);
            }
        }
        else {
            auto logger = Logger::instance().get("moq");
            if (logger) {
                SPDLOG_LOGGER_ERROR(logger, "Failed to delete excess log file: {}, error: {}", logFiles[i].name, strerror(errno));
            }
        }
    }

    if (deletedCount > 0) {
        auto logger = Logger::instance().get("moq");
        if (logger) {
            SPDLOG_LOGGER_INFO(logger, "Excess cleanup completed, deleted {} log files (limit: {})", deletedCount, maxCount);
        }
    }

    return deletedCount;
}

bool Logger::setLogLevel(const std::string& logName, int logLevel)
{
    if (logName != "moq" && logName != "quic") {
        return false;
    }
    if (logLevel < SPDLOG_LEVEL_TRACE || logLevel > SPDLOG_LEVEL_OFF) {
        return false;
    }
    auto logger = Logger::instance().get(logName);
    if (!logger) {
        return false;
    }
    auto level = static_cast<spdlog::level::level_enum>(logLevel);
    logger->set_level(level);
    return true;
}
