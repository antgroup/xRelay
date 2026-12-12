// SPDX-License-Identifier: MIT
#ifndef MOQ_MESSAGE_H
#define MOQ_MESSAGE_H

#include "MoqCode.h"
#include "MoqMessageDef.h"
#include "xquic_typedef.h"

class MoqMsgParser {
public:
    MoqMsgParser();
    void setVersion(uint64_t version);
    // setup
    int parseClientSetup(const uint8_t* buf, uint64_t bufLen, ClientSetup& setup, ErrorCode& code);
    int parseServerSetup(const uint8_t* buf, uint64_t bufLen, ServerSetup& setup, ErrorCode& code);
    // BIDI business channel messages
    int parseBizOpen(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    int parseBizOpenError(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    int parseBizData(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    int parseBizClose(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    int parseBizCloseOk(const uint8_t* buf, uint64_t bufLen, MoqBizMessage& message, ErrorCode& code);
    // namespace
    int parsePublishNamespace(const uint8_t* buf, uint64_t bufLen, PublishNamespace& publishNamespace, ErrorCode& code);
    int parsePublishNamespaceOk(const uint8_t* buf, uint64_t bufLen, PublishNamespaceOk& requestOk, ErrorCode& code);
    int parsePublishNamespaceDone(const uint8_t* buf, uint64_t bufLen, PublishNamespaceDone& publishNamespaceDone, ErrorCode& code);
    int parsePublishNamespaceCancel(const uint8_t* buf, uint64_t bufLen, PublishNamespaceCancel& publishNamespaceCancel, ErrorCode& code);
    int parseSubscribeNamespace(const uint8_t* buf, uint64_t bufLen, SubscribeNamespace& subscribeNamespace, ErrorCode& code);
    int parseSubscribeNamespaceOk(const uint8_t* buf, uint64_t bufLen, SubscribeNamespaceOk& requestOk, ErrorCode& code);
    int parseUnSubscribeNamespace(const uint8_t* buf, uint64_t bufLen, UnSubscribeNamespace& unSubscribeNamespace, ErrorCode& code);
    // publish and subscribe
    int parsePublish(const uint8_t* buf, uint64_t bufLen, Publish& request, ErrorCode& code);
    int parsePublishOk(const uint8_t* buf, uint64_t bufLen, PublishOk& publishOk, ErrorCode& code);
    int parsePublishDone(const uint8_t* buf, uint64_t bufLen, PublishDone& publishDone, ErrorCode& code);
    int parseSubscribe(const uint8_t* buf, uint64_t bufLen, Subscribe& request, ErrorCode& code);
    int parseSubscribeOk(const uint8_t* buf, uint64_t bufLen, SubscribeOk& subscribeOk, ErrorCode& code);
    int parseSubscribeUpdate(const uint8_t* buf, uint64_t bufLen, SubscribeUpdate& subscribeUpdate, ErrorCode& code);
    int parseUnSubscribe(const uint8_t* buf, uint64_t bufLen, UnSubscribe& unsubscribe, ErrorCode& code);
    // fetch
    int parseFetch(const uint8_t* buf, uint64_t bufLen, Fetch& fetch, ErrorCode& code);
    int parseFetchOk(const uint8_t* buf, uint64_t bufLen, FetchOk& fetchOk, ErrorCode& code);
    int parseFetchCancel(const uint8_t* buf, uint64_t bufLen, FetchCancel& fetchCancel, ErrorCode& code);
    // goaway
    int parseGoAway(const uint8_t* buf, uint64_t bufLen, GoAway& goAway, ErrorCode& code);
    int parseMaxRequestId(const uint8_t* buf, uint64_t bufLen, MaxRequestId& maxRequestId, ErrorCode& code);
    int parseRequestsBlocked(const uint8_t* buf, uint64_t bufLen, RequestsBlocked& requestsBlocked, ErrorCode& code);
    // helper1
    int
    parseRequestOk(const uint8_t* buf, uint64_t bufLen, RequestOk& requestOk, ErrorCode& code);  // include PublishNamespaceOK SubscribeNamespaceOK
    int parseRequestError(const uint8_t* buf,
                          uint64_t bufLen,
                          RequestError& requestError,
                          ErrorCode& code);  // including publishError SubscribeError,SUBSCRIBE_NAMESPACE_ERROR,PUBLISH_NAMESPACE_ERROR
    // media
    int parseSubgroupHeader(const uint8_t* buf, uint64_t bufLen, SubgroupHeader& subgroupHeader, const SubgroupOptions& options, ErrorCode& code);
    int parseSubgroupObjectHeader(const uint8_t* buf,
                                  uint64_t bufLen,
                                  SubgroupObjectHeader& objectHeader,
                                  const SubgroupOptions& options,
                                  ErrorCode& code);
    int parseObjectStatusAndLength(const uint8_t* buf, uint64_t bufLen, SubgroupObjectHeader& objectHeader, ErrorCode& code);
    int
    parseDatagramObjectHeader(const uint8_t* buf, uint64_t bufLen, DatagramType datagramType, DatagramObjectHeader& objectHeader, ErrorCode& code);
    int parseFetchHeader(const uint8_t* buf, uint64_t bufLen, uint64_t& requestID, ErrorCode& code);
    int parseFetchObjectHeader(const uint8_t* buf, uint64_t bufLen, FetchObjectHeader& objectHeader, ErrorCode& code);
    // helper
    int parseExtensions(const uint8_t* buf, uint64_t bufLen, Extensions& extensions, ErrorCode& code, uint64_t& len);
    int parseExtensionKvPairs(const uint8_t* buf,
                              uint64_t bufLen,
                              Extensions& extensions,
                              size_t extensionBlockLength,
                              bool allowImmutable,
                              ErrorCode& code);
    int
    parseExtension(const uint8_t* buf, uint64_t bufLen, Extensions& extensions, size_t& extensionBlockLength, bool allowImmutable, ErrorCode& code);
    int parseMsgType(const uint8_t* buf, uint64_t bufLen, MoqMsgType& type, ErrorCode& code);
    int parseParameters(const uint8_t* buf, uint64_t bufLen, int numParams, Parameters& parameters, ErrorCode& code);
    int parseFullTrackName(const uint8_t* buf, uint64_t bufLen, FullTrackName& fullTrackName, ErrorCode& code);
    int parseFixedTuple(const uint8_t* buf, uint64_t bufLen, std::vector<std::string>& tuples, ErrorCode& code);
    int parseFixedString(const uint8_t* buf, uint64_t bufLen, std::string& item, ErrorCode& code);
    int parseAbsoluteLocation(const uint8_t* buf, uint64_t bufLen, AbsoluteLocation& location, ErrorCode& code);

    std::optional<uint64_t> previousObjectID_;
    std::optional<uint64_t> version_;

private:
    int readObjectInteger(const uint8_t* data, size_t size, uint64_t& value) const;
};

class MoqMsgWriter {
public:
    MoqMsgWriter();
    void setVersion(uint64_t version);
    // setup
    int writeClientSetup(uint8_t* buf, uint64_t bufLen, const ClientSetup& clientSetup, ErrorCode& code);
    int writeServerSetup(uint8_t* buf, uint64_t bufLen, const ServerSetup& serverSetup, ErrorCode& code);
    // BIDI business channel messages
    int writeBizOpen(uint8_t* buf, uint64_t bufLen, const FullTrackName& fullTrackName, ErrorCode& code);
    int writeBizOpenOk(uint8_t* buf, uint64_t bufLen, ErrorCode& code);
    int writeBizOpenError(uint8_t* buf, uint64_t bufLen, BidiErrorCode errorCode, const std::string& reason, ErrorCode& code);
    int writeBizData(uint8_t* buf,
                     uint64_t bufLen,
                     const std::string& from,
                     const std::string& to,
                     const uint8_t* payload,
                     uint64_t payloadLen,
                     ErrorCode& code);
    int writeBizClose(uint8_t* buf, uint64_t bufLen, BidiErrorCode errorCode, uint64_t finalMessageCount, const std::string& reason, ErrorCode& code);
    int writeBizCloseOk(uint8_t* buf, uint64_t bufLen, uint64_t finalMessageCount, ErrorCode& code);
    // namespace
    int writePublishNamespace(uint8_t* buf, uint64_t bufLen, const PublishNamespace& publishNamespace, ErrorCode& code);
    int writePublishNamespaceOk(uint8_t* buf, uint64_t bufLen, const PublishNamespaceOk& requestOk, ErrorCode& code);
    int writePublishNamespaceDone(uint8_t* buf, uint64_t bufLen, const PublishNamespaceDone& publishNamespaceDone, ErrorCode& code);
    int writePublishNamespaceCancel(uint8_t* buf, uint64_t bufLen, const PublishNamespaceCancel& publishNamespaceCancel, ErrorCode& code);
    int writeSubscribeNamespace(uint8_t* buf, uint64_t bufLen, const SubscribeNamespace& subscribeNamespace, ErrorCode& code);
    int writeSubscribeNamespaceOk(uint8_t* buf, uint64_t bufLen, const SubscribeNamespaceOk& requestOk, ErrorCode& code);
    int writeUnSubscribeNamespace(uint8_t* buf, uint64_t bufLen, const UnSubscribeNamespace& unSubscribeNamespace, ErrorCode& code);
    // publish and subscribe
    int writePublish(uint8_t* buf, uint64_t bufLen, const Publish& publish, ErrorCode& code);
    int writePublishOk(uint8_t* buf, uint64_t bufLen, const PublishOk& publishOk, ErrorCode& code);
    int writePublishDone(uint8_t* buf, uint64_t bufLen, const PublishDone& publishDone, ErrorCode& code);
    int writeSubscribe(uint8_t* buf, uint64_t bufLen, const Subscribe& subscribeRequest, ErrorCode& code);
    int writeSubscribeOk(uint8_t* buf, uint64_t bufLen, const SubscribeOk& subscribeOk, ErrorCode& code);
    int writeSubscribeUpdate(uint8_t* buf, uint64_t bufLen, const SubscribeUpdate& subscribeUpdate, ErrorCode& code);
    int writeUnSubscribe(uint8_t* buf, uint64_t bufLen, const UnSubscribe& unsubscribe, ErrorCode& code);
    // fetch
    int writeFetch(uint8_t* buf, uint64_t bufLen, const Fetch& fetch, ErrorCode& code);
    int writeFetchOk(uint8_t* buf, uint64_t bufLen, const FetchOk& fetchOk, ErrorCode& code);
    int writeFetchCancel(uint8_t* buf, uint64_t bufLen, const FetchCancel& fetchCancel, ErrorCode& code);
    // goaway
    int writeGoAway(uint8_t* buf, uint64_t bufLen, const GoAway& goAway, ErrorCode& code);
    // helper1
    int writeRequestOk(uint8_t* buf, uint64_t bufLen, const RequestOk& requestOk, MoqMsgType type, ErrorCode& code);
    int writeRequestError(uint8_t* buf, uint64_t bufLen, const RequestError& requestError, MoqMsgType type, ErrorCode& code);
    // media
    int writeSubgroupHeader(uint8_t* buf, uint64_t bufLen, const SubgroupHeader& header);
    int writeSubgroupObjectFields(uint8_t* buf, uint64_t bufLen, const SubgroupHeader& subgroup, const SubgroupObjectHeader& object);
    int writeSubgroupObjectHeader(uint8_t* buf, uint64_t bufLen, const SubgroupHeader& subGroupHeader, const SubgroupObjectHeader& objectHeader);
    int writeDatagramObject(uint8_t* buf, uint64_t bufLen, const DatagramObjectHeader& objectHeader, const uint8_t* payload, uint64_t payloadLen);
    int writeFetchHeader(uint8_t* buf, uint64_t bufLen, uint64_t requestID);
    int writeFetchObjectHeader(uint8_t* buf, uint64_t bufLen, const FetchObjectHeader& objectHeader);
    // helper
    int writeFullTrackName(uint8_t* buf, uint64_t bufLen, const FullTrackName& fullTrackName, ErrorCode& code);
    int writeTrackNamespace(uint8_t* buf, uint64_t bufLen, const TrackNamespace& trackNamespace, ErrorCode& code);
    int writeExtension(uint8_t* buf, uint64_t bufLen, const Extensions& extensions);
    int writeKeyValuePairs(uint8_t* buf, uint64_t bufLen, const std::vector<Extension>& extensions);
    int writeParameters(uint8_t* buf, uint64_t bufLen, const Parameters& parameters);
    int writeFixedString(uint8_t* buf, uint64_t bufLen, const std::string& item, ErrorCode& code);
    int writeFixedTuple(uint8_t* buf, uint64_t bufLen, const std::vector<std::string>& tuples, ErrorCode& code);
    int calculateExtensionVectorSize(const std::vector<Extension>& extensions, bool& error);

    std::optional<uint64_t> previousObjectID_;
    std::optional<uint64_t> version_;
};

#endif
