#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include "notify_sender.h"

namespace mooncake::kvtest {
namespace {

bool WaitFor(const std::atomic<bool> &flag, int timeout_ms = 2000) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (!flag.load()) {
        if (std::chrono::steady_clock::now() > deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

NotifyBatch Batch() {
    NotifyBatch batch;
    batch.keys = {"k"};
    batch.sender = 1;
    batch.size = 64;
    return batch;
}

}  // namespace

TEST(NotifySenderTest, SyncDispatchCompletesAllTargets) {
    std::atomic<int> sent{0};
    std::atomic<int> recorded{0};
    NotifySender sender(
        2, 16, NotifySender::Overflow::kDrop, false,
        [&](const std::string &, const NotifyBatch &, double *latency) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            if (latency) *latency = 1.0;
            ++sent;
            return true;
        },
        [&](bool, double) { ++recorded; });

    ASSERT_TRUE(sender.Dispatch({"peer1", "peer2"}, Batch()));
    EXPECT_EQ(sent.load(), 2);
    EXPECT_EQ(recorded.load(), 2);
    const auto stats = sender.GetStats();
    EXPECT_EQ(stats.submitted, 2u);
    EXPECT_EQ(stats.ok, 2u);
    EXPECT_EQ(stats.fail, 0u);
}

TEST(NotifySenderTest, AsyncDispatchDrains) {
    std::atomic<bool> release{false};
    NotifySender sender(
        2, 16, NotifySender::Overflow::kDrop, true,
        [&](const std::string &, const NotifyBatch &, double *) {
            while (!release.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            return true;
        },
        nullptr);
    ASSERT_TRUE(sender.Dispatch({"p1", "p2", "p3"}, Batch()));
    EXPECT_LT(sender.GetStats().ok, 3u);
    release.store(true);
    sender.Drain();
    EXPECT_EQ(sender.GetStats().ok, 3u);
}

TEST(NotifySenderTest, DropWhenQueueFull) {
    std::atomic<bool> started{false};
    std::atomic<bool> release{false};
    NotifySender sender(
        1, 1, NotifySender::Overflow::kDrop, true,
        [&](const std::string &, const NotifyBatch &, double *) {
            started.store(true);
            while (!release.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            return true;
        },
        nullptr);
    ASSERT_TRUE(sender.Dispatch({"p1"}, Batch()));
    ASSERT_TRUE(WaitFor(started));
    ASSERT_TRUE(sender.Dispatch({"p2"}, Batch()));
    EXPECT_FALSE(sender.Dispatch({"p3"}, Batch()));
    EXPECT_GE(sender.GetStats().dropped, 1u);
    release.store(true);
    sender.Drain();
}

TEST(NotifySenderTest, BlockAppliesBackpressure) {
    std::atomic<bool> started{false};
    std::atomic<bool> release{false};
    std::atomic<bool> third_done{false};
    NotifySender sender(
        1, 1, NotifySender::Overflow::kBlock, true,
        [&](const std::string &, const NotifyBatch &, double *) {
            started.store(true);
            while (!release.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            return true;
        },
        nullptr);
    ASSERT_TRUE(sender.Dispatch({"p1"}, Batch()));
    ASSERT_TRUE(WaitFor(started));
    ASSERT_TRUE(sender.Dispatch({"p2"}, Batch()));
    std::thread third([&] {
        sender.Dispatch({"p3"}, Batch());
        third_done.store(true);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    EXPECT_FALSE(third_done.load());
    release.store(true);
    third.join();
    EXPECT_TRUE(third_done.load());
    sender.Drain();
    EXPECT_GT(sender.GetStats().backpressure_ms, 0.0);
}

TEST(NotifySenderTest, SyncWaitsForItsOwnBatch) {
    std::atomic<bool> a_started{false}, b_started{false};
    std::atomic<bool> release_a{false}, release_b{false};
    std::atomic<bool> a_done{false}, b_done{false};
    NotifySender sender(
        2, 16, NotifySender::Overflow::kDrop, false,
        [&](const std::string &peer, const NotifyBatch &, double *) {
            auto &started = peer == "a" ? a_started : b_started;
            auto &release = peer == "a" ? release_a : release_b;
            started.store(true);
            while (!release.load()) std::this_thread::yield();
            return true;
        }, nullptr);
    std::thread a([&] { sender.Dispatch({"a"}, Batch()); a_done.store(true); });
    const bool saw_a = WaitFor(a_started);
    std::thread b([&] { sender.Dispatch({"b"}, Batch()); b_done.store(true); });
    const bool saw_b = WaitFor(b_started);
    release_a.store(true);
    const bool finished_a = WaitFor(a_done);
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    const bool premature_b = b_done.load();
    release_b.store(true);
    a.join();
    b.join();
    EXPECT_TRUE(saw_a && saw_b && finished_a);
    EXPECT_FALSE(premature_b);
}

TEST(NotifySenderTest, StopDiscardsQueuedJobs) {
    std::atomic<bool> started{false}, release{false};
    NotifySender sender(
        1, 16, NotifySender::Overflow::kDrop, true,
        [&](const std::string &, const NotifyBatch &, double *) {
            started.store(true);
            while (!release.load()) std::this_thread::yield();
            return true;
        }, nullptr);
    sender.Dispatch({"active"}, Batch());
    const bool saw_active = WaitFor(started);
    sender.Dispatch({"queued1", "queued2"}, Batch());
    std::thread stop([&] { sender.Stop(); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (sender.GetStats().dropped < 2 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    const auto dropped = sender.GetStats().dropped;
    release.store(true);
    stop.join();
    EXPECT_TRUE(saw_active);
    EXPECT_EQ(dropped, 2u);
    EXPECT_EQ(sender.GetStats().ok, 1u);
}

}  // namespace mooncake::kvtest
