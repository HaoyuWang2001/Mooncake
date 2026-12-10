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

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

#include "tent/rpc/rpc.h"
#include "tent/runtime/control_plane.h"

namespace mooncake {
namespace tent {
namespace {

using namespace std::chrono_literals;

template <typename TestBody>
void WithFreshCaller(TestBody body) {
    // ControlClient pools are thread-local. Isolate cases even if a later
    // server randomly selects a port used by an earlier test or repetition.
    std::thread caller(std::move(body));
    caller.join();
}

class SegmentDescRetryTest : public ::testing::Test {
   protected:
    struct Result {
        Status status;
        std::string response;
    };

    Result Read() {
        Result result;
        result.status = ControlClient::getSegmentDesc(addr_, result.response);
        return result;
    }

    int NotifySegmentUpdateAndWait() {
        auto failures = std::make_shared<std::atomic<int>>(0);
        ControlClient::notifySegmentUpdatedAsync(
            addr_, "segment-name", [failures] { failures->fetch_add(1); });

        auto deadline = std::chrono::steady_clock::now() + 10s;
        while (failures.use_count() != 1 &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }

        EXPECT_EQ(failures.use_count(), 1);
        return failures->load();
    }

    Status StartServer(const std::string& epoch) {
        server_ = std::make_unique<CoroRpcAgent>();
        CHECK_STATUS(server_->registerFunction(
            GetSegmentDesc,
            [this, epoch](const std::string_view&, std::string& response) {
                metadata_calls_.fetch_add(1);
                if (fail_metadata_.load()) {
                    throw std::runtime_error("metadata handler failed");
                }
                response = epoch;
            }));
        CHECK_STATUS(server_->registerFunction(
            Notify, [this](const std::string_view&, std::string&) {
                notifications_.fetch_add(1);
                throw std::runtime_error("after notification side effect");
            }));
        CHECK_STATUS(server_->registerFunction(
            NotifySegmentUpdated,
            [this](const std::string_view&, std::string&) {
                segment_updates_.fetch_add(1);
            }));
        const auto requested_port = port_;
        CHECK_STATUS(server_->start(port_));
        if (requested_port != 0 && port_ != requested_port) {
            return Status::InvalidArgument("restart changed the peer port");
        }
        addr_ = "127.0.0.1:" + std::to_string(port_);
        return Status::OK();
    }

    Status RestartServer() {
        server_.reset();
        // Match rpc_reconnect_test: let the old client sockets observe FIN.
        std::this_thread::sleep_for(100ms);
        return StartServer("epoch2");
    }

    void TearDown() override {
        // A fatal assertion must still release and join the parked worker.
        if (worker_.joinable()) {
            if (!released_) resume_.set_value();
            worker_.join();
        }
        server_.reset();
    }

    std::unique_ptr<CoroRpcAgent> server_;
    uint16_t port_ = 0;
    std::string addr_;
    std::atomic<int> metadata_calls_{0};
    std::atomic<int> notifications_{0};
    std::atomic<int> segment_updates_{0};
    std::atomic<bool> fail_metadata_{false};
    std::promise<void> warmed_;
    std::promise<void> resume_;
    std::thread worker_;
    bool released_ = false;
    Result worker_warm_;
    Result worker_after_restart_;
    bool worker_resumed_ = false;
};

TEST_F(SegmentDescRetryTest, FirstMetadataCallRecoversAfterSamePortRestart) {
    WithFreshCaller([&] {
        ASSERT_TRUE(StartServer("epoch1").ok());
        const auto warm = Read();
        ASSERT_TRUE(warm.status.ok()) << warm.status.ToString();
        ASSERT_EQ(warm.response, "epoch1");
        ASSERT_TRUE(RestartServer().ok());

        const auto result = Read();
        EXPECT_TRUE(result.status.ok()) << result.status.ToString();
        EXPECT_EQ(result.response, "epoch2");
        EXPECT_EQ(metadata_calls_.load(), 2);
    });
}

TEST_F(SegmentDescRetryTest, WorkerRecoversAfterMainRefreshesItsOwnPool) {
    WithFreshCaller([&] {
        ASSERT_TRUE(StartServer("epoch1").ok());
        const auto warm = Read();
        ASSERT_TRUE(warm.status.ok()) << warm.status.ToString();
        ASSERT_EQ(warm.response, "epoch1");

        auto warmed = warmed_.get_future();
        auto resume = resume_.get_future();
        worker_ = std::thread([this, resume = std::move(resume)] {
            worker_warm_ = Read();
            warmed_.set_value();
            if (resume.wait_for(10s) != std::future_status::ready) return;
            worker_resumed_ = true;
            worker_after_restart_ = Read();
        });
        ASSERT_EQ(warmed.wait_for(10s), std::future_status::ready);
        ASSERT_TRUE(worker_warm_.status.ok()) << worker_warm_.status.ToString();
        ASSERT_EQ(worker_warm_.response, "epoch1");
        ASSERT_TRUE(RestartServer().ok());

        // Recover main even on the original implementation, so a worker failure
        // specifically demonstrates its independent thread-local stale pool.
        auto main_result = Read();
        if (!main_result.status.ok()) main_result = Read();
        ASSERT_TRUE(main_result.status.ok()) << main_result.status.ToString();
        ASSERT_EQ(main_result.response, "epoch2");

        released_ = true;
        resume_.set_value();
        worker_.join();
        ASSERT_TRUE(worker_resumed_);
        EXPECT_TRUE(worker_after_restart_.status.ok())
            << worker_after_restart_.status.ToString();
        EXPECT_EQ(worker_after_restart_.response, "epoch2");
        EXPECT_EQ(metadata_calls_.load(), 4);
    });
}

TEST_F(SegmentDescRetryTest, HealthyMetadataHandlerRunsOnce) {
    WithFreshCaller([&] {
        ASSERT_TRUE(StartServer("epoch1").ok());
        const auto result = Read();
        EXPECT_TRUE(result.status.ok()) << result.status.ToString();
        EXPECT_EQ(result.response, "epoch1");
        EXPECT_EQ(metadata_calls_.load(), 1);
    });
}

TEST_F(SegmentDescRetryTest, ThrowingMetadataHandlerRunsExactlyTwice) {
    WithFreshCaller([&] {
        ASSERT_TRUE(StartServer("epoch1").ok());
        fail_metadata_.store(true);
        const auto result = Read();
        EXPECT_TRUE(result.status.IsRpcServiceError())
            << result.status.ToString();
        EXPECT_TRUE(result.response.empty());
        EXPECT_EQ(metadata_calls_.load(), 2);
    });
}

TEST_F(SegmentDescRetryTest, DeadPeerStillReturnsFailure) {
    WithFreshCaller([&] {
        ASSERT_TRUE(StartServer("epoch1").ok());
        const auto warm = Read();
        ASSERT_TRUE(warm.status.ok()) << warm.status.ToString();
        server_.reset();
        std::this_thread::sleep_for(100ms);

        const auto result = Read();
        EXPECT_TRUE(result.status.IsRpcServiceError())
            << result.status.ToString();
        EXPECT_TRUE(result.response.empty());
        EXPECT_EQ(metadata_calls_.load(), 1);
    });
}

TEST_F(SegmentDescRetryTest, NotificationSideEffectIsNotReplayed) {
    WithFreshCaller([&] {
        ASSERT_TRUE(StartServer("epoch1").ok());
        const auto status =
            ControlClient::notify(addr_, Notification{"test", "once"});
        EXPECT_TRUE(status.IsRpcServiceError()) << status.ToString();
        EXPECT_EQ(notifications_.load(), 1);
    });
}

TEST_F(SegmentDescRetryTest, SegmentUpdateNotificationRecoversAcrossRestarts) {
    WithFreshCaller([&] {
        ASSERT_TRUE(StartServer("epoch1").ok());
        const auto warm = Read();
        ASSERT_TRUE(warm.status.ok()) << warm.status.ToString();
        ASSERT_EQ(warm.response, "epoch1");

        for (int restart = 1; restart <= 2; ++restart) {
            ASSERT_TRUE(RestartServer().ok());
            EXPECT_EQ(NotifySegmentUpdateAndWait(), 0);
            EXPECT_EQ(segment_updates_.load(), restart);
        }
    });
}

TEST_F(SegmentDescRetryTest, SegmentUpdateNotificationReportsDeadPeer) {
    WithFreshCaller([&] {
        ASSERT_TRUE(StartServer("epoch1").ok());
        const auto warm = Read();
        ASSERT_TRUE(warm.status.ok()) << warm.status.ToString();
        server_.reset();
        std::this_thread::sleep_for(100ms);

        EXPECT_EQ(NotifySegmentUpdateAndWait(), 1);
        EXPECT_EQ(segment_updates_.load(), 0);
    });
}

// ---------------------------------------------------------------------------
// SubscribeSegmentUpdate lifecycle.
//
// ControlService::onSubscribeSegmentUpdate() inserts the peer into the
// SegmentManager subscriber set; the next synchronizeLocal() then pushes a
// NotifySegmentUpdated to every subscriber. These tests drive that loop with a
// real CoroRpcAgent subscriber so both the subscription RPC and the
// failure-driven subscriber eviction are exercised end to end.
// ---------------------------------------------------------------------------

namespace {

std::string LoopbackAddr(uint16_t port) {
    return "127.0.0.1:" + std::to_string(static_cast<unsigned>(port));
}

// Minimal RPC peer that only implements NotifySegmentUpdated.
class SubscriberAgent {
   public:
    Status Start(bool fail_notifications = false) {
        fail_ = fail_notifications;
        server_ = std::make_unique<CoroRpcAgent>();
        CHECK_STATUS(server_->registerFunction(
            NotifySegmentUpdated,
            [this](const std::string_view&, std::string&) {
                calls_.fetch_add(1);
                if (fail_.load()) {
                    throw std::runtime_error("subscriber rejected update");
                }
            }));
        CHECK_STATUS(server_->start(port_));
        return Status::OK();
    }

    std::string addr() const { return LoopbackAddr(port_); }
    int calls() const { return calls_.load(); }

   private:
    std::unique_ptr<CoroRpcAgent> server_;
    uint16_t port_ = 0;
    std::atomic<bool> fail_{false};
    std::atomic<int> calls_{0};
};

class ControlServiceFixture {
   public:
    Status Start() {
        service_ = std::make_unique<ControlService>("p2p", "", nullptr);
        CHECK_STATUS(service_->start(port_));
        return service_->segmentManager().updateLocal([](SegmentDesc& desc) {
            desc.name = "subscribe-target";
            desc.type = SegmentType::Memory;
            desc.machine_id = "subscribe-machine";
            return Status::OK();
        });
    }

    std::string addr() const { return LoopbackAddr(port_); }
    SegmentManager& manager() { return service_->segmentManager(); }

   private:
    std::unique_ptr<ControlService> service_;
    uint16_t port_ = 0;
};

// Publishes once, which pushes one notification to every current subscriber.
void Publish(ControlServiceFixture& fixture) {
    EXPECT_TRUE(fixture.manager().synchronizeLocal().ok());
}

bool WaitForCalls(const SubscriberAgent& subscriber, int expected,
                  std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (subscriber.calls() >= expected) return true;
        std::this_thread::sleep_for(5ms);
    }
    return subscriber.calls() >= expected;
}

// subscribeSegmentUpdateAsync() is fire-and-forget with no completion callback,
// so the loopback subscription RPC gets a short grace period to land before the
// first publication. Publishing must then be paced one notification at a time
// so a late delivery cannot be mistaken for a second publish.
void SubscribeAndSettle(ControlServiceFixture& fixture,
                        SubscriberAgent& subscriber) {
    ControlClient::subscribeSegmentUpdateAsync(fixture.addr(),
                                               subscriber.addr());
    std::this_thread::sleep_for(300ms);
}

}  // namespace

TEST_F(SegmentDescRetryTest, SubscribeMakesThePeerReceiveSegmentUpdates) {
    WithFreshCaller([&] {
        ControlServiceFixture service;
        ASSERT_TRUE(service.Start().ok());
        SubscriberAgent subscriber;
        ASSERT_TRUE(subscriber.Start().ok());

        SubscribeAndSettle(service, subscriber);
        Publish(service);
        ASSERT_TRUE(WaitForCalls(subscriber, 1, 5s));
        EXPECT_EQ(subscriber.calls(), 1);
    });
}

TEST_F(SegmentDescRetryTest, DeadSubscriberDoesNotBlockLiveSubscriber) {
    WithFreshCaller([&] {
        ControlServiceFixture service;
        ASSERT_TRUE(service.Start().ok());
        SubscriberAgent subscriber;
        ASSERT_TRUE(subscriber.Start().ok());

        // A never-listening address plus the live subscriber. Publishing must
        // still reach the live one; the failed delivery to the dead address
        // only causes that entry to be evicted.
        ControlClient::subscribeSegmentUpdateAsync(service.addr(),
                                                   LoopbackAddr(9));
        SubscribeAndSettle(service, subscriber);
        Publish(service);
        ASSERT_TRUE(WaitForCalls(subscriber, 1, 5s));

        // The live subscriber survives the dead peer's eviction and keeps
        // receiving every subsequent publication.
        Publish(service);
        ASSERT_TRUE(WaitForCalls(subscriber, 2, 5s));
        EXPECT_EQ(subscriber.calls(), 2);
    });
}

TEST_F(SegmentDescRetryTest, FailingSubscriberIsEvictedAfterNotifyFailure) {
    WithFreshCaller([&] {
        ControlServiceFixture service;
        ASSERT_TRUE(service.Start().ok());
        SubscriberAgent subscriber;
        ASSERT_TRUE(subscriber.Start(/*fail_notifications=*/true).ok());

        SubscribeAndSettle(service, subscriber);
        // notifySegmentUpdatedAsync retries once, so one publication causes
        // two handler invocations before the failure callback evicts the peer.
        Publish(service);
        ASSERT_TRUE(WaitForCalls(subscriber, 2, 5s));
        EXPECT_EQ(subscriber.calls(), 2);

        // Let the failure callback evict the peer, then publish again: an
        // evicted subscriber must not be retried forever. The second sleep
        // gives a would-be retry time to land before the count is checked.
        std::this_thread::sleep_for(500ms);
        Publish(service);
        std::this_thread::sleep_for(200ms);
        EXPECT_EQ(subscriber.calls(), 2);
    });
}

TEST_F(SegmentDescRetryTest, ResubscribingAfterEvictionRestoresDelivery) {
    WithFreshCaller([&] {
        ControlServiceFixture service;
        ASSERT_TRUE(service.Start().ok());
        SubscriberAgent failing;
        ASSERT_TRUE(failing.Start(/*fail_notifications=*/true).ok());

        SubscribeAndSettle(service, failing);
        Publish(service);
        ASSERT_TRUE(WaitForCalls(failing, 2, 5s));

        // Let the failure callback remove the evicted subscriber.
        std::this_thread::sleep_for(500ms);

        // The evicted peer must be able to subscribe again and receive
        // updates: eviction removes the entry, it does not blacklist the
        // address. One publication triggers a retry-once pair of handler
        // calls, so the count advances by exactly two.
        const int before = failing.calls();
        SubscribeAndSettle(service, failing);
        Publish(service);
        ASSERT_TRUE(WaitForCalls(failing, before + 2, 5s));
        EXPECT_EQ(failing.calls(), before + 2);
    });
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
