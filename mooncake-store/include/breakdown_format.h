// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <chrono>
#include <cstdint>
#include <sstream>
#include <string>

#include "request_timing.h"

namespace mooncake {

// Format the engine-specific transfer segment of a breakdown[op] line.
// TENT prints its task-phase decomposition; the classic engine keeps the
// existing read_*/memwrite_* fields (unchanged names for compatibility).
inline std::string FormatTransferSegment(const RequestTimingStash &st,
                                         bool write_dir, int64_t total_us) {
    std::ostringstream os;
    // The engine marker follows the process engine identity, not the presence
    // of timing data: a TENT engine whose rail does not expose task timing
    // (e.g. TCP) must still report engine[tent] rather than silently degrade
    // to classic.
    if (st.tent_engine || st.tent_timing.has_value()) {
        int64_t admit = 0, queue_prep = 0, wire_span = 0, propagate = 0;
        size_t slice_count = 0;
        int64_t bytes = 0;
        if (st.tent_timing.has_value()) {
            const auto &tt = st.tent_timing.value();
            auto delta_us = [](int64_t begin, int64_t end) -> int64_t {
                return (begin > 0 && end >= begin) ? (end - begin) / 1000 : 0;
            };
            admit = delta_us(tt.start_ns, tt.dispatch_ns);
            queue_prep = delta_us(tt.dispatch_ns, tt.first_post_ns);
            wire_span = delta_us(tt.first_post_ns, tt.terminal_ns);
            propagate = delta_us(tt.terminal_ns, tt.ready_ns);
            slice_count = tt.slices.size();
            bytes = tt.total_bytes;
        }
        os << "engine[tent] transfer_us[" << total_us << "] admit_us["
           << admit << "] queue_prep_us[" << queue_prep
           << "] wire_span_us[" << wire_span << "] propagate_us["
           << propagate << "] slice_count[" << slice_count << "] bytes["
           << bytes << "]";
        return os.str();
    }
    int64_t submit = 0, queue = 0, urma = 0, teardown = 0, umin = 0, uavg = 0,
            slice_count = 0;
    if (st.ub_timing.has_value()) {
        const auto &ut = st.ub_timing.value();
        submit = st.read_submit_us;
        if (ut.submit_ts > 0 && ut.first_post_ts > 0)
            queue = (ut.first_post_ts - ut.submit_ts) / 1000;
        urma = ut.wire_max_ns / 1000;
        umin = ut.wire_min_ns / 1000;
        uavg = ut.slice_count
                   ? (ut.wire_sum_ns / (int64_t)ut.slice_count) / 1000
                   : 0;
        if (ut.ready_ts > 0 && ut.last_done_ts > 0)
            teardown = (ut.ready_ts - ut.last_done_ts) / 1000;
        slice_count = (int64_t)ut.slice_count;
    }
    if (write_dir) {
        os << "engine[classic] memwrite_total_us[" << total_us
           << "] memwrite_submit_us[" << submit << "] memwrite_queue_us["
           << queue << "] memwrite_urma_us[" << urma
           << "] memwrite_teardown_us[" << teardown << "] slice_count["
           << slice_count << "] memwrite_urma_min_us[" << umin
           << "] memwrite_urma_avg_us[" << uavg << "]";
    } else {
        os << "engine[classic] memread_total_us[" << total_us
           << "] read_submit_us[" << submit << "] read_queue_us[" << queue
           << "] read_urma_us[" << urma << "] read_teardown_us[" << teardown
           << "] slice_count[" << slice_count << "] read_urma_min_us[" << umin
           << "] read_urma_avg_us[" << uavg << "]";
    }
    return os.str();
}

// Phase spans captured by RealClient::get_buffer_internal.  All values are
// microseconds; -1 marks "not sampled / not applicable" for read A/B spans.
struct GetBufferBreakdownTiming {
    int64_t query_total_us = 0;
    int64_t select_us = 0;
    int64_t local_endpoints_us = 0;
    int64_t select_replica_us = 0;
    int64_t buf_alloc_us = 0;
    int64_t read_us = 0;
    int64_t read_a_us = -1;
    int64_t read_b_us = -1;
    int64_t read_transfer_window_us = -1;
    bool read_ab_valid = false;
    int64_t read_transfer_count = 0;
    int64_t total_us = 0;
};

// Build the unified breakdown[get_buffer] main line.  Kept as a pure
// formatter so the field schema and the additive identities can be unit
// tested without a live Store:
//     query_total_us ≈ query_route_us + query_rpc_us + query_retry_us + glue
//     total_us       ≈ query_total_us + select_us + buf_alloc_us + read_us
inline std::string FormatGetBufferBreakdown(
    const std::string &key, const char *status, uint64_t size,
    const std::string &replica_type, size_t replica_count,
    const std::string &remote_endpoint, const std::string &local_endpoint,
    const std::string &start_time, const GetBufferBreakdownTiming &t,
    const QueryTimingSnapshot &q, const RequestTimingStash &st) {
    std::ostringstream os;
    os << "breakdown[get_buffer] key[" << key << "] status[" << status
       << "] size[" << size << "] type[" << replica_type << "] replica_count["
       << replica_count << "] remote_endpoint[" << remote_endpoint
       << "] local_endpoint[" << local_endpoint << "] start_time["
       << start_time << "] query_total_us[" << t.query_total_us
       << "] query_route_us[" << q.route_us << "] query_rpc_us[" << q.rpc_us
       << "] query_retry_us[" << q.retry_us << "] query_retry_count["
       << q.retry_count << "] select_us[" << t.select_us
       << "] local_endpoints_us[" << t.local_endpoints_us
       << "] select_replica_us[" << t.select_replica_us << "] buf_alloc_us["
       << t.buf_alloc_us << "] "
       << FormatTransferSegment(st, false, t.read_us) << " read_us["
       << t.read_us << "] read_a_us[" << t.read_a_us << "] read_b_us["
       << t.read_b_us << "] read_transfer_window_us["
       << t.read_transfer_window_us << "] read_ab_valid["
       << (t.read_ab_valid ? 1 : 0) << "] read_transfer_count["
       << t.read_transfer_count << "] memcpy_us[0] total_us[" << t.total_us
       << "]";
    return os.str();
}

}  // namespace mooncake
