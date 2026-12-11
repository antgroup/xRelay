// SPDX-License-Identifier: MIT
#ifndef MOQ_CALLBACK_H
#define MOQ_CALLBACK_H

#include "MoqMessageDef.h"
#include <string>

class Callback {
public:
    virtual ~Callback() = default;
    virtual void onConnectionError() = 0;
};

class MediaCallback : public Callback {
public:
    ~MediaCallback() override = default;
    virtual bool canStartSubgroup(const SubgroupHeader&) const
    {
        return true;
    }
    virtual void onSubgroupBegin(const SubgroupHeader& header, const SubgroupOptions& options) {}
    virtual void onObjectHeader(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& header) {}
    virtual void onObjectStatus(const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& header) {}
    virtual void onObjectPayload(const SubgroupHeader& subGroupHeader,
                                 const SubgroupObjectHeader& objectHeader,
                                 const uint8_t* payload,
                                 size_t size,
                                 bool objectComplete,
                                 bool streamEof)
    {
    }
    virtual void onEndOfStream(const SubgroupHeader& subGroupHeader) {}
    virtual void onDatagram(const DatagramObjectHeader& header, const uint8_t* payload, size_t size) {}
    virtual void onFetchStreamBegin(uint64_t requestId, uint64_t streamId) {}
    virtual void onFetchObjectHeader(uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header) {}
    virtual void onFetchObjectStatus(uint64_t requestId, uint64_t streamId, const FetchObjectHeader& header) {}
    virtual void onFetchObjectPayload(uint64_t requestId,
                                      uint64_t streamId,
                                      const FetchObjectHeader& objectHeader,
                                      const uint8_t* payload,
                                      size_t size,
                                      bool objectComplete,
                                      bool streamEof)
    {
    }
    virtual void onFetchStreamEnd(uint64_t requestId, uint64_t streamId) {}

    virtual int relaySubgroupBegin(const std::string& fullTrackName, const SubgroupHeader& header, const SubgroupOptions& options)
    {
        return 0;
    }
    virtual int relayObjectHeader(const std::string& fullTrackName, const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& header)
    {
        return 0;
    }
    virtual int relayObjectStatus(const std::string& fullTrackName, const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& header)
    {
        return 0;
    }
    virtual int relayObjectPayload(const std::string& fullTrackName,
                                   const SubgroupHeader& subGroupHeader,
                                   const SubgroupObjectHeader& objectHeader,
                                   const uint8_t* payload,
                                   size_t size,
                                   bool objectComplete,
                                   bool streamEof)
    {
        return 0;
    }
    virtual int relayEndOfStream(const std::string& fullTrackName, const SubgroupHeader& subGroupHeader)
    {
        return 0;
    }
    virtual int relayDatagram(const std::string& fullTrackName, const DatagramObjectHeader& header, const uint8_t* payload, size_t size)
    {
        return 0;
    }
};

#endif
