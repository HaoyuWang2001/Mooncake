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

#include <gtest/gtest.h>

#include <string>

#include "breakdown_format.h"
#include "request_timing.h"

namespace mooncake {
namespace {

TEST(QueryTimingStash, AccumulatesAcrossRerouteCalls) {
    RequestTimingStash stash;
    EXPECT_EQ(SnapshotQueryTiming(stash).route_us, 0);
    // Client::Query may call GetReplicaList twice (SLOT_NOT_OWNED re-route),
    // and InvokeRoutedWithSlotRetry may retry internally: both must add up.
    AccumulateQueryTiming(stash, 100, 200, 0, 0);
    AccumulateQueryTiming(stash, 50, 300, 40, 1);
    const auto snapshot = SnapshotQueryTiming(stash);
    EXPECT_EQ(snapshot.route_us, 150);
    EXPECT_EQ(snapshot.rpc_us, 500);
    EXPECT_EQ(snapshot.retry_us, 40);
    EXPECT_EQ(snapshot.retry_count, 1);
    stash.reset();
    EXPECT_EQ(SnapshotQueryTiming(stash).rpc_us, 0);
}

TEST(GetBufferBreakdownFormat, ContainsQueryRpcDrilldown) {
    RequestTimingStash stash;
    stash.tent_engine = false;
    GetBufferBreakdownTiming timing;
    timing.query_total_us = 350;
    timing.select_us = 20;
    timing.local_endpoints_us = 12;
    timing.select_replica_us = 8;
    timing.buf_alloc_us = 5;
    timing.read_us = 120;
    timing.total_us = 495;
    const QueryTimingSnapshot query_timing{90, 240, 20, 1};
    const std::string line = FormatGetBufferBreakdown(
        "k1", "ok", 64, "memory_remote", 2, "10.0.0.2:1", "10.0.0.1:1",
        "2026-11-27 00:00:00.000000", timing, query_timing, stash);
    EXPECT_NE(line.find("breakdown[get_buffer] "), std::string::npos);
    for (const char* field :
         {"query_total_us[350]", "query_route_us[90]", "query_rpc_us[240]",
          "query_retry_us[20]", "query_retry_count[1]", "select_us[20]",
          "local_endpoints_us[12]", "select_replica_us[8]", "buf_alloc_us[5]",
          "read_us[120]", "total_us[495]", "status[ok]", "engine[classic]"}) {
        EXPECT_NE(line.find(field), std::string::npos) << field << " in " << line;
    }
}

TEST(GetBufferBreakdownFormat, TentEngineMarkerFollowsProcessIdentity) {
    RequestTimingStash stash;
    stash.tent_engine = true;  // e.g. TENT over TCP: no task timing available
    GetBufferBreakdownTiming timing;
    const std::string line = FormatGetBufferBreakdown(
        "k1", "ok", 64, "memory_remote", 1, "-", "10.0.0.1:1", "-", timing,
        QueryTimingSnapshot{}, stash);
    EXPECT_NE(line.find("engine[tent]"), std::string::npos);
    EXPECT_EQ(line.find("engine[classic]"), std::string::npos);
}

TEST(WriteBreakdownTransferSegment, TentAlwaysEmitsTotalBeforePhases) {
    RequestTimingStash stash;
    stash.tent_engine = true;
    stash.transfer_us = 250;
    const std::string write_seg = FormatTransferSegment(stash, true, 250);
    EXPECT_NE(write_seg.find("engine[tent] transfer_us[250] admit_us[0]"),
              std::string::npos)
        << write_seg;
    // The read path shares the same transfer_us field before the phases.
    const std::string read_seg = FormatTransferSegment(stash, false, 250);
    EXPECT_NE(read_seg.find("engine[tent] transfer_us[250] admit_us[0]"),
              std::string::npos)
        << read_seg;
    // With full TENT phase timing, transfer_us stays the caller-supplied span.
    TentTransferTiming tt;
    tt.start_ns = 1000;
    tt.dispatch_ns = 2000;
    tt.first_post_ns = 3000;
    tt.terminal_ns = 5000;
    tt.ready_ns = 6000;
    tt.total_bytes = 64;
    stash.tent_timing = tt;
    const std::string timed_seg = FormatTransferSegment(stash, true, 250);
    for (const char* field :
         {"engine[tent] transfer_us[250]", "admit_us[1]", "queue_prep_us[1]",
          "wire_span_us[2]", "propagate_us[1]", "slice_count[0]",
          "bytes[64]"}) {
        EXPECT_NE(timed_seg.find(field), std::string::npos)
            << field << " in " << timed_seg;
    }
}

TEST(WriteBreakdownTransferSegment, ClassicWriteUsesTotalUs) {
    RequestTimingStash stash;
    stash.tent_engine = false;
    stash.ub_timing = UbTransferTiming{};
    const std::string seg = FormatTransferSegment(stash, true, 321);
    EXPECT_NE(seg.find("engine[classic] memwrite_total_us[321]"),
              std::string::npos)
        << seg;
    EXPECT_EQ(seg.find("engine[tent]"), std::string::npos);
}

TEST(TimingMerge, TentEnvelopeAndSentinels) {
    TentTransferTiming first;
    first.start_ns = 100;
    first.dispatch_ns = 200;
    first.first_post_ns = 300;
    first.terminal_ns = 900;
    first.ready_ns = 1000;
    first.total_bytes = 64;
    first.slices.push_back(UbSliceTiming{0, 64, "peer", 300, 900});

    TentTransferTiming second;
    second.start_ns = 50;
    second.dispatch_ns = 150;
    second.first_post_ns = 250;
    second.terminal_ns = 800;
    second.ready_ns = 1100;
    second.total_bytes = 36;
    second.slices.push_back(UbSliceTiming{64, 36, "peer", 250, 800});

    std::optional<TentTransferTiming> dst;
    MergeTentTiming(dst, first);
    ASSERT_TRUE(dst.has_value());
    EXPECT_EQ(dst->start_ns, 100);
    EXPECT_EQ(dst->terminal_ns, 900);

    MergeTentTiming(dst, second);
    // Envelope: earliest start/dispatch/first_post, latest terminal/ready.
    EXPECT_EQ(dst->start_ns, 50);
    EXPECT_EQ(dst->dispatch_ns, 150);
    EXPECT_EQ(dst->first_post_ns, 250);
    EXPECT_EQ(dst->terminal_ns, 900);
    EXPECT_EQ(dst->ready_ns, 1100);
    EXPECT_EQ(dst->total_bytes, 100u);
    EXPECT_EQ(dst->slices.size(), 2u);

    // 0 is the "unset" sentinel and must not overwrite a real stamp.
    TentTransferTiming zeroed;
    zeroed.terminal_ns = 950;
    MergeTentTiming(*dst, zeroed);
    EXPECT_EQ(dst->start_ns, 50);
    EXPECT_EQ(dst->dispatch_ns, 150);
    EXPECT_EQ(dst->first_post_ns, 250);
    EXPECT_EQ(dst->terminal_ns, 950);
    EXPECT_EQ(dst->ready_ns, 1100);

    // Merging a missing optional is a no-op.
    MergeTentTiming(dst, std::nullopt);
    EXPECT_EQ(dst->terminal_ns, 950);
}

TEST(TimingMerge, UbEnvelopeAndSentinels) {
    UbTransferTiming first;
    first.submit_ts = 1000;
    first.first_post_ts = 1100;
    first.last_done_ts = 2000;
    first.ready_ts = 2100;
    first.slice_count = 2;
    first.total_bytes = 128;
    first.wire_max_ns = 600;
    first.wire_min_ns = 300;
    first.wire_sum_ns = 900;
    first.slices.push_back(UbSliceTiming{0, 64, "peer", 1100, 1700});
    first.slices.push_back(UbSliceTiming{64, 64, "peer", 1400, 2000});

    UbTransferTiming second;
    second.submit_ts = 800;
    second.first_post_ts = 1050;
    second.last_done_ts = 1900;
    second.ready_ts = 2300;
    second.slice_count = 1;
    second.total_bytes = 64;
    second.wire_max_ns = 400;
    second.wire_min_ns = 400;
    second.wire_sum_ns = 400;
    second.slices.push_back(UbSliceTiming{128, 64, "peer", 1050, 1450});

    std::optional<UbTransferTiming> dst;
    MergeUbTiming(dst, first);
    ASSERT_TRUE(dst.has_value());
    MergeUbTiming(dst, second);
    EXPECT_EQ(dst->submit_ts, 800);
    EXPECT_EQ(dst->first_post_ts, 1050);
    EXPECT_EQ(dst->last_done_ts, 2000);
    EXPECT_EQ(dst->ready_ts, 2300);
    EXPECT_EQ(dst->slice_count, 3u);
    EXPECT_EQ(dst->total_bytes, 192u);
    EXPECT_EQ(dst->wire_max_ns, 600);
    EXPECT_EQ(dst->wire_min_ns, 300);
    EXPECT_EQ(dst->wire_sum_ns, 1300);
    EXPECT_EQ(dst->slices.size(), 3u);

    // A source with no slices must not clobber wire min/max or timestamps.
    UbTransferTiming empty;
    empty.slice_count = 0;
    empty.wire_max_ns = 9999;
    empty.wire_min_ns = 1;
    MergeUbTiming(*dst, empty);
    EXPECT_EQ(dst->slice_count, 3u);
    EXPECT_EQ(dst->wire_max_ns, 600);
    EXPECT_EQ(dst->wire_min_ns, 300);
    EXPECT_EQ(dst->submit_ts, 800);

    // Merging into an empty destination accepts the first slice's wire min.
    std::optional<UbTransferTiming> fresh;
    MergeUbTiming(fresh, second);
    ASSERT_TRUE(fresh.has_value());
    EXPECT_EQ(fresh->wire_min_ns, 400);
    EXPECT_EQ(fresh->wire_max_ns, 400);
}

}  // namespace
}  // namespace mooncake
