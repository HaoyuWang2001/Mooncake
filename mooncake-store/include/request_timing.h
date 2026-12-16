// Copyright 2024 KVCache.AI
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

#include <optional>
#include <utility>

#include "transfer_task.h"

namespace mooncake {

// Thread-local stash for per-request timing segments.  Inner layers
// (master_client, client_service/TransferData) write their segments
// here; the outermost layer (real_client) resets it at request entry
// and reads it at exit to emit the single breakdown[op] line.
//
// Usage contract:
//   1. The request entry point calls resetRequestTiming().
//   2. Inner layers write their segments on the same thread.
//   3. The request exit point reads g_request_timing and emits.
// All fields default to 0/nullopt; missing segments are simply absent.
struct RequestTimingStash {
    // Query sub-segments (written by MasterClient::GetReplicaList /
    // UpsertStart / BatchGetReplicaList).  These are ACCUMULATED across every
    // metadata query issued while serving one request: Client::Query may
    // re-route and call GetReplicaList twice, and batch queries fan out per
    // submaster.  Consumers snapshot them at the query return point, so
    //     query_total_us ≈ query_route_us + query_rpc_us + query_retry_us + glue
    // stays valid on re-route/retry paths.
    //
    // query_route_us covers slot resolution + submaster selection +
    // connection establishment (the SwitchToSubmaster call).  In steady
    // state this is near zero; nonzero on first contact or migration.
    int64_t query_route_us = 0;
    // First-attempt RPC wire time (sum of RoutedCallTiming.rpc_first_us).
    int64_t query_rpc_us = 0;
    // Internal retry windows: route reload + retry switch + retry RPC +
    // bounded backoff, plus the outer Client::Query route refresh.
    int64_t query_retry_us = 0;
    int64_t query_retry_count = 0;

    // Transfer sub-segments (written by TransferData after future->get()).
    // Contains per-slice wire times, submit/post/done timestamps.
    std::optional<UbTransferTiming> ub_timing;
    // TENT-native task timing (mutually exclusive with ub_timing: a request is
    // served by exactly one engine).
    std::optional<TentTransferTiming> tent_timing;
    // Engine identity of the process serving this request. This is the ground
    // truth for the breakdown engine marker: tent_timing may be empty on a
    // TENT engine whose rail does not expose task timing (e.g. TCP), and the
    // marker must not fall back to classic on that account.
    bool tent_engine = false;
    // Client-side submit time (slices + TE submit call), from TransferData.
    int64_t read_submit_us = 0;

    // Put-family segments (written by Client::Put / Client::Upsert).
    int64_t checksum_us = 0;    // checksum computation (put/upsert)
    int64_t prepare_us = 0;     // slice prep before PutStart/UpsertStart
    int64_t put_start_us = 0;   // PutStart RPC (routing + wire)
    int64_t transfer_us = 0;    // TE submit + wait (client-side span)
    int64_t put_end_us = 0;     // PutEnd RPC (routing + wire)
    int64_t revoke_us = 0;      // PutRevoke RPC on failure
    int64_t query_us = 0;       // upsert: existing-object query
    int64_t finalize_us = 0;    // upsert: finalize
    int64_t cache_invalidate_us = 0;  // upsert: hot-cache invalidate
    uint64_t replicas = 0;      // replica count from PutStart/UpsertStart

    void reset() { *this = {}; }
};

inline thread_local RequestTimingStash g_request_timing;

inline void resetRequestTiming() { g_request_timing.reset(); }

// Immutable view of the query RPC sub-segments at a query return point.
// Consumers snapshot instead of reading the stash at request exit so later
// queries (heal/re-query, DFS direct-read probes) cannot distort the window.
struct QueryTimingSnapshot {
    int64_t route_us = 0;
    int64_t rpc_us = 0;
    int64_t retry_us = 0;
    int64_t retry_count = 0;
};

inline QueryTimingSnapshot SnapshotQueryTiming(
    const RequestTimingStash& stash) {
    return QueryTimingSnapshot{stash.query_route_us, stash.query_rpc_us,
                               stash.query_retry_us, stash.query_retry_count};
}

// Accumulate one metadata-query call (single or batch) into the stash.
inline void AccumulateQueryTiming(RequestTimingStash& stash, int64_t route_us,
                                  int64_t rpc_us, int64_t retry_us,
                                  int64_t retry_count) {
    stash.query_route_us += route_us;
    stash.query_rpc_us += rpc_us;
    stash.query_retry_us += retry_us;
    stash.query_retry_count += retry_count;
}

// Envelope-merge one completed TENT transfer's timing into dst.  A single
// write request can wait on several transfer futures (one per replica); the
// merged record spans from the earliest first-phase stamp to the latest
// terminal/ready stamp, with byte/slice totals summed.  Mirrors the
// aggregation semantics in collect_tent_timing (0 is a sentinel for "unset").
inline void MergeTentTiming(TentTransferTiming& dst,
                            const TentTransferTiming& src) {
    if (src.start_ns > 0 && (dst.start_ns == 0 || src.start_ns < dst.start_ns))
        dst.start_ns = src.start_ns;
    if (src.dispatch_ns > 0 &&
        (dst.dispatch_ns == 0 || src.dispatch_ns < dst.dispatch_ns))
        dst.dispatch_ns = src.dispatch_ns;
    if (src.first_post_ns > 0 &&
        (dst.first_post_ns == 0 || src.first_post_ns < dst.first_post_ns))
        dst.first_post_ns = src.first_post_ns;
    if (src.terminal_ns > dst.terminal_ns) dst.terminal_ns = src.terminal_ns;
    if (src.ready_ns > dst.ready_ns) dst.ready_ns = src.ready_ns;
    dst.total_bytes += src.total_bytes;
    dst.slices.insert(dst.slices.end(), src.slices.begin(), src.slices.end());
}

inline void MergeTentTiming(std::optional<TentTransferTiming>& dst,
                            std::optional<TentTransferTiming> src) {
    if (!src.has_value()) return;
    if (!dst.has_value()) {
        dst = std::move(src);
        return;
    }
    MergeTentTiming(*dst, *src);
}

// Envelope-merge one completed UB/classic transfer's timing into dst.  Same
// multi-replica rationale as MergeTentTiming; min/max wire times use the
// slice_count == 0 sentinel guard from collect_ub_timing.
inline void MergeUbTiming(UbTransferTiming& dst, const UbTransferTiming& src) {
    if (src.submit_ts > 0 &&
        (dst.submit_ts == 0 || src.submit_ts < dst.submit_ts))
        dst.submit_ts = src.submit_ts;
    if (src.first_post_ts > 0 &&
        (dst.first_post_ts == 0 || src.first_post_ts < dst.first_post_ts))
        dst.first_post_ts = src.first_post_ts;
    if (src.last_done_ts > dst.last_done_ts)
        dst.last_done_ts = src.last_done_ts;
    if (src.ready_ts > dst.ready_ts) dst.ready_ts = src.ready_ts;
    if (src.slice_count > 0) {
        if (dst.slice_count == 0 || src.wire_max_ns > dst.wire_max_ns)
            dst.wire_max_ns = src.wire_max_ns;
        if (dst.slice_count == 0 || src.wire_min_ns < dst.wire_min_ns)
            dst.wire_min_ns = src.wire_min_ns;
    }
    dst.wire_sum_ns += src.wire_sum_ns;
    dst.slice_count += src.slice_count;
    dst.total_bytes += src.total_bytes;
    dst.slices.insert(dst.slices.end(), src.slices.begin(), src.slices.end());
}

inline void MergeUbTiming(std::optional<UbTransferTiming>& dst,
                          std::optional<UbTransferTiming> src) {
    if (!src.has_value()) return;
    if (!dst.has_value()) {
        dst = std::move(src);
        return;
    }
    MergeUbTiming(*dst, *src);
}

}  // namespace mooncake
