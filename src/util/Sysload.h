// SPDX-License-Identifier: MIT
#ifndef _SYS_LOAD_H_
#define _SYS_LOAD_H_

#include <cstdint>
#include <string>

class Sysload {
public:
    Sysload() {}
    virtual ~Sysload() {}
    virtual float getCpuLoad() = 0;
    virtual float getMemoryLoad() = 0;
    virtual uint64_t getNetWorkLoad(const std::string& name) = 0;
    virtual float getQuicThreadLoad() = 0;
    static Sysload* create();
};

#endif /*_SYS_LOAD_H_*/