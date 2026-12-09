// SPDX-License-Identifier: MIT
#include "Sysload.h"
#include <chrono>
#include <cmath>
#include <cstdint>
#include <dirent.h>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/sysinfo.h>
#include <unistd.h>
#include <vector>

typedef enum {
    TCK_USER = 0,
    TCK_NICE,
    TCK_SYSTEM,
    TCK_IDLE,
    TCK_IOWAIT,
    TCK_IRQ,
    TCK_SOFTIRQ,
    TCK_STEAL,
    TCK_GUEST,
    TCK_GUEST_NICE,
    NUM_TCK_TYPES
} cpu_tck_type;

typedef struct
{
    char name[16];
    uint64_t tcks[NUM_TCK_TYPES];
} cpu_tck_t;

uint64_t getHighResMilliseconds()
{
    auto now = std::chrono::high_resolution_clock::now();
    auto duration = now.time_since_epoch();
    return std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
}

std::vector<std::string> splitStringBySpaces(const std::string& str)
{
    std::vector<std::string> tokens;
    std::istringstream iss(str);
    std::string token;

    while (iss >> token) {
        tokens.push_back(token);
    }

    return tokens;
}

static uint64_t last_statistic_time = 0;
static uint64_t last_statistic_rbyte = 0;
static uint64_t last_statistic_tbyte = 0;

static void replaySpace(char* buf)
{
    int len = strlen(buf);
    int i = 0;
    while (i < len) {
        if (buf[i] == ' ') {
            int j = i + 1;
            while (j < len) {
                if (buf[j] == ' ') {
                    buf[j] = '0';
                    j++;
                }
                else {
                    break;
                }
            }
            i = j;
        }
        else {
            i++;
        }
    }
}

static uint64_t network_rate_bps = 0;

static uint64_t getNetworkRate(const char* name)
{
    return network_rate_bps;
}

static int getSelfRssMemoryUse()
{
    FILE* statusFile = fopen("/proc/self/status", "r");
    if (!statusFile) {
        return -1;
    }
    char line[1024];
    while (fgets(line, sizeof(line), statusFile)) {
        if (strstr(line, "VmRSS:")) {
            char* memoryStr = strtok(line, " \t");
            memoryStr = strtok(NULL, " \t");
            int memoryUsage = atoi(memoryStr) / 1024;
            fclose(statusFile);
            return memoryUsage;
        }
    }
    fclose(statusFile);
    return -1;
}

static int getSelfVmMemoryUse()
{
    FILE* statusFile = fopen("/proc/self/status", "r");
    if (!statusFile) {
        return -1;
    }
    char line[1024];
    while (fgets(line, sizeof(line), statusFile)) {
        if (strstr(line, "VmSize:")) {
            char* memoryStr = strtok(line, " \t");
            memoryStr = strtok(NULL, " \t");
            int memoryUsage = atoi(memoryStr) / 1024;
            fclose(statusFile);
            return memoryUsage;
        }
    }
    fclose(statusFile);
    return -1;
}

static int getSelfMemoryUse()
{
    FILE* statusFile = fopen("/proc/self/status", "r");
    if (!statusFile) {
        return -1;
    }
    char line[1024];
    while (fgets(line, sizeof(line), statusFile)) {
        if (strstr(line, "VmRSS:")) {
            char* memoryStr = strtok(line, " \t");
            memoryStr = strtok(NULL, " \t");
            int memoryUsage = atoi(memoryStr);
            fclose(statusFile);
            return memoryUsage / 1024;
        }
    }
    fclose(statusFile);
    return -1;
}

static int getTotalMemory()
{
    FILE* meminfoFile = fopen("/proc/meminfo", "r");
    if (!meminfoFile) {
        return -1;
    }
    char line[1024];
    while (fgets(line, sizeof(line), meminfoFile)) {
        if (strstr(line, "MemTotal:")) {
            char* memoryStr = strtok(line, " \t");
            memoryStr = strtok(NULL, " \t");
            long totalMemory = atol(memoryStr);
            fclose(meminfoFile);
            return totalMemory / 1024;
        }
    }
    fclose(meminfoFile);
    return -1;
}

static int getMemoryUsage()
{
    int selfMemoryUse = getSelfMemoryUse();
    int totalMemory = getTotalMemory();
    if (selfMemoryUse != -1 && totalMemory != -1) {
        return (selfMemoryUse * 100) / totalMemory;
    }
    return -1;
}

static int getCoreNum()
{
    return get_nprocs();
}

#define BUFFER_SIZE 1024

static uint64_t getRcvbufErrors()
{
    FILE* file = fopen("/proc/net/snmp", "r");
    if (file == NULL) {
        return -1;
    }

    char buffer[BUFFER_SIZE];
    int lineNum = 0;
    uint64_t inDatagrams, noPorts, inErrors, outDatagrams, rcvbufErrors, sndbufErrors, inCsumErrors, ignoredMulti;
    // 82741782 13470017835 514000 13705233185 514000 32 0 473
    while (fgets(buffer, BUFFER_SIZE, file)) {
        // Find lines starting with "Udp:".
        // Find the second such line.
        if (strncmp(buffer, "Udp:", 4) == 0) {
            lineNum++;
            if (lineNum == 1) {
                continue;
            }
            sscanf(buffer, "Udp: %lu %lu %lu %lu %lu %lu %lu %lu", &inDatagrams, &noPorts, &inErrors, &outDatagrams, &rcvbufErrors, &sndbufErrors,
                   &inCsumErrors, &ignoredMulti);
            break;
        }
    }
    fclose(file);
    return rcvbufErrors;
}
class SysLoadImpl : public Sysload {
public:
    SysLoadImpl() : cpuStat_(nullptr), cpuStat1_(nullptr), cpuStat2_(nullptr), quicTid_(0), lastQuicCpuTicks_(0), lastQuicSampleTime_(0) {}
    virtual ~SysLoadImpl() {}
    virtual float getCpuLoad()
    {
        if (cpuStat1_ == NULL) {
            int nprocs = get_nprocs();
            cpuStat1_ = new cpu_tck_t[nprocs + 1];
            cpuStat2_ = new cpu_tck_t[nprocs + 1];
            getCpuState(cpuStat1_);
            cpuStat_ = cpuStat1_;
            return -1.0f;
        }
        if (cpuStat_ == cpuStat1_) {
            cpuStat_ = cpuStat2_;
            getCpuState(cpuStat_);
            return cpuUsage(cpuStat1_, cpuStat_);
        }
        else if (cpuStat_ == cpuStat2_) {
            cpuStat_ = cpuStat1_;
            getCpuState(cpuStat_);
            return cpuUsage(cpuStat2_, cpuStat_);
        }
        return -1.0f;
    }
    virtual float getMemoryLoad() override
    {
        int selfMemoryUse = getSelfMemoryUse();
        int totalMemory = getTotalMemory();
        if (selfMemoryUse != -1 && totalMemory != -1) {
            float result = (float)selfMemoryUse * 100.0f / totalMemory;
            return std::round(result * 100) / 100;
        }
        return -1.0f;
    }
    uint64_t getNetWorkLoad(const std::string& name) override
    {
        return getNetworkLoad(name);
    }
    float getQuicThreadLoad() override
    {
        // Try reading stat using the cached tid.
        if (quicTid_ != 0) {
            uint64_t utime = 0, stime = 0;
            if (!readThreadStat(quicTid_, utime, stime)) {
                // Read failed; the thread may have exited. Clear the cache and rescan.
                quicTid_ = 0;
            }
            else {
                return calcQuicCpuUsage(utime + stime);
            }
        }

        // Scan /proc/self/task/ for the qservice-react thread.
        pid_t tid = findQuicThreadTid();
        if (tid == 0) {
            return -1.0f;
        }
        quicTid_ = tid;

        uint64_t utime = 0, stime = 0;
        if (!readThreadStat(quicTid_, utime, stime)) {
            quicTid_ = 0;
            return -1.0f;
        }
        return calcQuicCpuUsage(utime + stime);
    }

private:
    // Scan /proc/self/task/ for a tid whose thread name starts with "qservice-react".
    static pid_t findQuicThreadTid()
    {
        DIR* dir = opendir("/proc/self/task");
        if (!dir) {
            return 0;
        }
        struct dirent* entry;
        while ((entry = readdir(dir)) != nullptr) {
            if (entry->d_name[0] == '.') {
                continue;
            }
            pid_t tid = atoi(entry->d_name);
            if (tid <= 0) {
                continue;
            }
            // Read /proc/self/task/[tid]/comm.
            std::string commPath = std::string("/proc/self/task/") + entry->d_name + "/comm";
            std::ifstream commFile(commPath);
            if (!commFile) {
                continue;
            }
            std::string threadName;
            std::getline(commFile, threadName);
            // Remove the trailing newline.
            while (!threadName.empty() && (threadName.back() == '\n' || threadName.back() == '\r')) {
                threadName.pop_back();
            }
            if (threadName.find("qservice-react") == 0) {
                closedir(dir);
                return tid;
            }
        }
        closedir(dir);
        return 0;
    }

    // Read utime (field 14) and stime (field 15) from /proc/self/task/[tid]/stat.
    static bool readThreadStat(pid_t tid, uint64_t& utime, uint64_t& stime)
    {
        std::string statPath = std::string("/proc/self/task/") + std::to_string(tid) + "/stat";
        std::ifstream statFile(statPath);
        if (!statFile) {
            return false;
        }
        std::string line;
        if (!std::getline(statFile, line)) {
            return false;
        }
        // stat file format: pid (comm) state utime stime ...
        // comm may contain spaces and parentheses, so start parsing after the last ')'.
        size_t closeParen = line.rfind(')');
        if (closeParen == std::string::npos) {
            return false;
        }
        // After ') ', the fields begin with state(3), ppid(4), pgrp(5), ..., utime(14), stime(15).
        // Thus, the 12th field after ')' is utime, and the 13th is stime.
        std::istringstream iss(line.substr(closeParen + 1));
        std::string token;
        int field = 0;
        while (iss >> token) {
            field++;
            if (field == 12) {  // utime (field 14).
                utime = strtoull(token.c_str(), nullptr, 10);
            }
            else if (field == 13) {  // stime (field 15).
                stime = strtoull(token.c_str(), nullptr, 10);
                break;
            }
        }
        return (field >= 13);
    }

    // Calculate CPU usage between two samples.
    float calcQuicCpuUsage(uint64_t currentCpuTicks)
    {
        uint64_t now = getHighResMilliseconds();
        if (lastQuicSampleTime_ == 0) {
            // For the first sample, record values and return -1.
            lastQuicCpuTicks_ = currentCpuTicks;
            lastQuicSampleTime_ = now;
            return -1.0f;
        }
        uint64_t deltaCpu = currentCpuTicks - lastQuicCpuTicks_;
        uint64_t deltaWallMs = now - lastQuicSampleTime_;
        lastQuicCpuTicks_ = currentCpuTicks;
        lastQuicSampleTime_ = now;

        if (deltaWallMs == 0) {
            return 0.0f;
        }

        // Convert wall time in milliseconds to ticks: deltaWallMs * CLK_TCK / 1000.
        long clkTck = sysconf(_SC_CLK_TCK);
        if (clkTck <= 0) {
            return -1.0f;
        }
        uint64_t deltaWallTicks = deltaWallMs * (uint64_t)clkTck / 1000ULL;
        if (deltaWallTicks == 0) {
            return 0.0f;
        }
        float usage = (float)deltaCpu * 100.0f / (float)deltaWallTicks;
        // Single-thread usage is capped at 100%.
        if (usage > 100.0f) {
            usage = 100.0f;
        }
        return std::round(usage * 100) / 100;
    }

    virtual void getCpuState(cpu_tck_t* cpuStat)
    {
        int nprocs = get_nprocs();
        FILE* statFile = fopen("/proc/stat", "r");
        char line[256];
        if (statFile != nullptr) {
            for (int i = 0; i <= nprocs; i++) {
                if (fgets(line, sizeof(line), statFile) == NULL) {
                    break;
                }
                int ret = sscanf(line, "%15s %lu %lu %lu %lu %lu %lu %lu %lu %lu %lu", cpuStat[i].name, &(cpuStat[i].tcks[TCK_USER]),
                                 &(cpuStat[i].tcks[TCK_NICE]), &(cpuStat[i].tcks[TCK_SYSTEM]), &(cpuStat[i].tcks[TCK_IDLE]),
                                 &(cpuStat[i].tcks[TCK_IOWAIT]), &(cpuStat[i].tcks[TCK_IRQ]), &(cpuStat[i].tcks[TCK_SOFTIRQ]),
                                 &(cpuStat[i].tcks[TCK_STEAL]), &(cpuStat[i].tcks[TCK_GUEST]), &(cpuStat[i].tcks[TCK_GUEST_NICE]));

                if (ret != 11) {
                    break;
                }
            }
            fclose(statFile);
        }
    }
    float cpuUsage(cpu_tck_t* prev, cpu_tck_t* curr)
    {
        int nprocs = get_nprocs();
        int maxUsage = 0;
        float totalUsage = 0;
        for (int i = 1; i <= nprocs; i++) {
            uint64_t total = totalTicks(curr + i) - totalTicks(prev + i);
            uint64_t idle = idleTicks(curr + i) - idleTicks(prev + i);
            uint64_t active = total - idle;
            float usage = (float)active * 100.0f / total;
            maxUsage = usage > maxUsage ? (int)usage : maxUsage;
            totalUsage += usage;
        }
        float result = (float)totalUsage / nprocs;
        return std::round(result * 100) / 100;
    }
    uint64_t idleTicks(cpu_tck_t* stat)
    {
        return stat->tcks[TCK_IDLE] + stat->tcks[TCK_IOWAIT];
    }

    uint64_t totalTicks(cpu_tck_t* stat)
    {
        uint64_t total = 0;
        for (int i = 0; i < NUM_TCK_TYPES; i++)
            total += stat->tcks[i];
        return total;
    }
    uint64_t getNetworkLoad(const std::string& name)
    {
        uint64_t now = getHighResMilliseconds();
        float rate = 0;
        std::ifstream file("/proc/net/dev");
        if (!file) {
            return 0;
        }
        const int maxLength = 1024;
        char buffer[maxLength];
        while (file.getline(buffer, maxLength)) {
            std::string line(buffer);
            // std::cout << line << std::endl;
            if (line.find(name) != std::string::npos) {
                std::vector<std::string> tokens = splitStringBySpaces(line);
                if (tokens.size() >= 10) {
                    uint64_t cRbytes = atoll(tokens[1].c_str());
                    uint64_t cTbytes = atoll(tokens[9].c_str());
                    uint64_t rdelta = cRbytes - lastStatisticRbyte_;
                    uint64_t tdelta = cTbytes - lastStatisticTbyte_;
                    uint64_t delta = rdelta > tdelta ? rdelta : tdelta;
                    delta *= 8;

                    if (lastStatisticTime_ != 0) {
                        uint32_t timeDelta = (uint32_t)(now - lastStatisticTime_);
                        if (timeDelta != 0) {
                            rate = (float)delta / (float)timeDelta;
                            rate *= 8;
                        }
                    }
                    lastStatisticTime_ = now;
                    lastStatisticRbyte_ = cRbytes;
                    lastStatisticTbyte_ = cTbytes;
                }
                break;
            }
        }
        file.close();
        return (uint64_t)rate;
    }

private:
    cpu_tck_t* cpuStat_;
    cpu_tck_t* cpuStat1_;
    cpu_tck_t* cpuStat2_;
    uint64_t lastStatisticTime_ = 0;
    uint64_t lastStatisticRbyte_ = 0;
    uint64_t lastStatisticTbyte_ = 0;

    // QUIC thread load tracking.
    pid_t quicTid_;                // Cached tid of the qservice-react thread.
    uint64_t lastQuicCpuTicks_;    // utime + stime from the previous sample.
    uint64_t lastQuicSampleTime_;  // Wall time of the previous sample, in milliseconds.
};
Sysload* Sysload::create()
{
    return new SysLoadImpl();
}
