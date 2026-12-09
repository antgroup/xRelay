// SPDX-License-Identifier: MIT
#ifndef QS_LOGGER_H
#define QS_LOGGER_H

#include <cstdio>

struct QS_Logger
{
    static void defaultLog(int, const char*, ...) {}
    static inline void (*logFn_)(int, const char*, ...) = defaultLog;
};

inline void qsSetLogger(void (*fn)(int, const char*, ...))
{
    QS_Logger::logFn_ = fn ? fn : QS_Logger::defaultLog;
}

#define QS_LOG_DEBUG(fmt, ...) QS_Logger::logFn_(0, fmt, ##__VA_ARGS__)
#define QS_LOG_INFO(fmt, ...) QS_Logger::logFn_(1, fmt, ##__VA_ARGS__)
#define QS_LOG_WARN(fmt, ...) QS_Logger::logFn_(2, fmt, ##__VA_ARGS__)
#define QS_LOG_ERROR(fmt, ...) QS_Logger::logFn_(3, fmt, ##__VA_ARGS__)

#endif
