#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>

#include "AbstractThreadContext.h"
#include "HTTPParser.h"
#include "HTTPWriter.h"
#include "RemoteTestUtils.h"
#include "TCPServer.h"
#include "UriParser.h"

using namespace turing::test;

namespace {

class WakeCountingContext : public net::AbstractThreadContext {
public:
    explicit WakeCountingContext(std::atomic<size_t>* wakeCount)
        : _wakeCount(wakeCount)
    {
    }

    void onWake() override {
        _wakeCount->fetch_add(1);
    }

private:
    std::atomic<size_t>* _wakeCount {nullptr};
};

}

// An idle worker still wakes once a second, so what its thread context does on a wake, such as
// giving back the memory it kept, happens while the server has nothing to do
TEST(TCPServerWakeTest, anIdleWorkerWakesItsThreadContext) {
    std::atomic<size_t> wakeCount {0};

    net::TCPServer::Functions functions;
    functions._processor = [](net::AbstractThreadContext* threadContext, net::TCPConnection& connection) {};
    functions._createThreadContext = [&wakeCount] {
        return std::unique_ptr<net::AbstractThreadContext>(new WakeCountingContext(&wakeCount));
    };
    functions._createParser = [](net::NetBuffer* inputBuffer) {
        return std::unique_ptr<net::AbstractTCPParser>(new net::HTTPParser<net::URIParser>(inputBuffer));
    };
    functions._createWriter = [] {
        return std::make_unique<net::HTTPWriter>();
    };

    net::TCPServer server(std::move(functions));
    server.setPort(0);
    server.setWorkerCount(1);
    server.setMaxConnections(4);
    server.initialize();

    std::thread serverThread([&server] {
        server.start();
    });

    const bool listening = waitUntilListening(server.getPort(), std::chrono::milliseconds(2000));
    std::this_thread::sleep_for(std::chrono::milliseconds(2500));

    server.terminate();
    serverThread.join();

    EXPECT_TRUE(listening);
    EXPECT_GE(wakeCount.load(), 2u);
}
