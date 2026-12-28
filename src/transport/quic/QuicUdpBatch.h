// SPDX-License-Identifier: MIT
#pragma once
#include "xquic/xquic.h"
#include <cstdint>
#include <cstring>
#include <netinet/in.h>
#include <netinet/udp.h>
#include <sys/socket.h>

class QuicUdpBatch {
public:
    QuicUdpBatch(const iovec* packets, unsigned int count, const sockaddr* peer, socklen_t peerLen)
    {
        for (unsigned int i = 0; i < count;) {
            const auto start = i++;
            const auto size = packets[start].iov_len;
            auto total = size;
            // Only the last datagram in a UDP_SEGMENT message may be shorter.
            while (i < count && packets[i].iov_len && packets[i].iov_len <= size && total <= 65507 && packets[i].iov_len <= 65507 - total) {
                total += packets[i].iov_len;
                if (packets[i++].iov_len < size)
                    break;
            }

            messages[length] = {};
            auto& header = messages[length].msg_hdr;
            header.msg_name = const_cast<sockaddr*>(peer);
            header.msg_namelen = peerLen;
            header.msg_iov = const_cast<iovec*>(packets + start);
            header.msg_iovlen = i - start;
            if (header.msg_iovlen > 1) {
                auto& control = controls_[length];
                control = {};
                header.msg_control = control.bytes;
                header.msg_controllen = sizeof(control.bytes);
                auto* cmsg = CMSG_FIRSTHDR(&header);
                cmsg->cmsg_level = IPPROTO_UDP;
                cmsg->cmsg_type = UDP_SEGMENT;
                cmsg->cmsg_len = CMSG_LEN(sizeof(uint16_t));
                const auto segment = static_cast<uint16_t>(size);
                std::memcpy(CMSG_DATA(cmsg), &segment, sizeof(segment));
            }
            packetEnds_[length++] = i;
        }
    }

    // sendmmsg counts messages, while xquic advances by original datagrams.
    unsigned int sentPackets(unsigned int sent) const
    {
        return sent ? packetEnds_[sent - 1] : 0;
    }

    mmsghdr messages[XQC_MAX_SEND_MSG_ONCE];
    unsigned int length = 0;

private:
    struct alignas(cmsghdr) Control
    {
        unsigned char bytes[CMSG_SPACE(sizeof(uint16_t))];
    };
    Control controls_[XQC_MAX_SEND_MSG_ONCE];
    unsigned int packetEnds_[XQC_MAX_SEND_MSG_ONCE];
};
