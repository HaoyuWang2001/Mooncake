// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Pins the current RPC listener startup behaviour: a configured
// `rpc_server_port` is only a preference. When the port is already taken,
// CoroRpcAgent::start() logs a warning, resets the port to 0 and retries on the
// 15000..17000 random range. The engine then advertises the actual port it
// bound, so the mismatch is invisible to the caller apart from the port value
// that changed underneath it.
//
// This is the DFX-relevant status quo behind the production incident: an
// etcd-published segment descriptor is only as correct as the port the engine
// really bound, and a silent fallback can make a NetworkPolicy or a peer's
// cached descriptor point at a port nothing is listening on.

#include <gtest/gtest.h>

#include <asio.hpp>

#include <string>

#include "tent/rpc/rpc.h"

namespace mooncake {
namespace tent {
namespace {

std::string LoopbackAddr(uint16_t port) {
    return "127.0.0.1:" + std::to_string(static_cast<unsigned>(port));
}

// Holds a TCP port for the lifetime of the object so a listener started on the
// same port is guaranteed to hit a bind conflict.
class PortHolder {
   public:
    PortHolder()
        : acceptor_(io_context_, asio::ip::tcp::endpoint(
                                     asio::ip::address_v4::any(), 0)) {}

    uint16_t port() const { return acceptor_.local_endpoint().port(); }

   private:
    asio::io_context io_context_;
    asio::ip::tcp::acceptor acceptor_;
};

TEST(CoroRpcPortFallbackTest,
     OccupiedFixedPortFallsBackToAnotherPortAndServes) {
    PortHolder holder;
    const uint16_t occupied = holder.port();
    ASSERT_NE(occupied, 0);

    CoroRpcAgent server;
    ASSERT_TRUE(
        server
            .registerFunction(
                1, [](const std::string_view& request, std::string& response) {
                    response = std::string(request);
                })
            .ok());

    uint16_t port = occupied;
    const auto status = server.start(port);
    ASSERT_TRUE(status.ok()) << status.ToString();
    // The requested port is silently abandoned, not reported as a failure.
    EXPECT_NE(port, occupied);
    EXPECT_NE(port, 0);

    // The fallback port is a real listener: a peer can reach it.
    CoroRpcAgent client;
    std::string response;
    ASSERT_TRUE(client.call(LoopbackAddr(port), 1, "ping", response).ok());
    EXPECT_EQ(response, "ping");

    EXPECT_TRUE(server.stop().ok());
}

TEST(CoroRpcPortFallbackTest, FreeFixedPortIsKeptVerbatim) {
    const uint16_t requested = PortHolder{}.port();

    CoroRpcAgent server;
    ASSERT_TRUE(
        server
            .registerFunction(
                1, [](const std::string_view& request, std::string& response) {
                    response = std::string(request);
                })
            .ok());
    uint16_t port = requested;
    const auto status = server.start(port);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(port, requested);

    CoroRpcAgent client;
    std::string response;
    ASSERT_TRUE(client.call(LoopbackAddr(port), 1, "ping", response).ok());
    EXPECT_EQ(response, "ping");

    EXPECT_TRUE(server.stop().ok());
}

TEST(CoroRpcPortFallbackTest, ZeroPortSelectsAListeningPort) {
    CoroRpcAgent server;
    uint16_t port = 0;
    const auto status = server.start(port);
    ASSERT_TRUE(status.ok()) << status.ToString();
    // Port 0 means "let the agent choose inside its fixed range".
    EXPECT_GE(port, 15000);
    EXPECT_LT(port, 17000);
    EXPECT_TRUE(server.stop().ok());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
