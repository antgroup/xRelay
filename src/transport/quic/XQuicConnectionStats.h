// SPDX-License-Identifier: MIT
#pragma once

#include "transport/Connection.h"

extern "C" {
#include <xquic/xquic.h>
}

namespace xquic_conn_stats {

inline ConnStats build(xqc_engine_t* engine, const xqc_cid_t* cid)
{
    ConnStats result;
    if (!engine || !cid) {
        return result;
    }
    const xqc_conn_stats_t stats = xqc_conn_get_stats(engine, cid);
    result.srttUs = stats.srtt;
    result.minRttUs = stats.min_rtt;
    result.lostCount = stats.lost_count;
    result.sendCount = stats.send_count;
    result.recvCount = stats.recv_count;
    result.quicInflightBytes = stats.inflight_bytes;
    result.fecEnabled = stats.enable_fec != 0;
    result.fecSendPackets = stats.send_fec_cnt;
    result.fecRecoverPackets = stats.fec_recover_pkt_cnt;
    return result;
}

}  // namespace xquic_conn_stats
