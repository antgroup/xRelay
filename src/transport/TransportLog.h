// SPDX-License-Identifier: MIT
#ifndef TRANSPORT_LOGGER_H
#define TRANSPORT_LOGGER_H

#include <cstdio>

struct TransportLog
{
    static void defaultLog(int, const char*, ...) {}
    static inline void (*logFn_)(int, const char*, ...) = defaultLog;
};

inline void setTransportLogger(void (*fn)(int, const char*, ...))
{
    TransportLog::logFn_ = fn ? fn : TransportLog::defaultLog;
}

#define TRANSPORT_LOG_DEBUG(fmt, ...) TransportLog::logFn_(0, fmt, ##__VA_ARGS__)
#define TRANSPORT_LOG_INFO(fmt, ...) TransportLog::logFn_(1, fmt, ##__VA_ARGS__)
#define TRANSPORT_LOG_WARN(fmt, ...) TransportLog::logFn_(2, fmt, ##__VA_ARGS__)
#define TRANSPORT_LOG_ERROR(fmt, ...) TransportLog::logFn_(3, fmt, ##__VA_ARGS__)

#endif
