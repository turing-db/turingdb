#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <thread>

#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

#include "DBServerConfig.h"
#include "RemoteTestUtils.h"
#include "TuringException.h"
#include "TuringProtoHeaders.h"
#include "TuringServer.h"
#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

// Descriptor 0 is an ordinary descriptor: a process started with stdin closed hands it to
// the next socket it opens. A server must neither touch a descriptor 0 it does not own,
// nor fail to release one it does.
class ServerDescriptorZeroTest : public TuringTest {
protected:
    void initialize() override {
        _savedStdin = ::dup(0);
        if (_savedStdin < 0) {
            ASSERT_EQ(::open("/dev/null", O_RDONLY), 0);
        }

        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");
    }

    void terminate() override {
        if (_savedStdin >= 0) {
            ::dup2(_savedStdin, 0);
            ::close(_savedStdin);
        } else {
            ::close(0);
        }
    }

    void putForeignSocketOnDescriptorZero(struct stat& identity) {
        const int foreign = ::socket(AF_UNIX, SOCK_STREAM, 0);
        ASSERT_GE(foreign, 0);
        ASSERT_EQ(::dup2(foreign, 0), 0);
        ::close(foreign);

        ASSERT_EQ(::fstat(0, &identity), 0);
    }

    void expectDescriptorZeroIs(const struct stat& identity) {
        struct stat current {};
        ASSERT_EQ(::fstat(0, &current), 0) << "the server closed descriptor 0, which it does not own";

        EXPECT_EQ(current.st_dev, identity.st_dev);
        EXPECT_EQ(current.st_ino, identity.st_ino);
    }

    void configure(DBServerConfig& config, uint16_t port, size_t bufferCapacity) {
        config.setAddress("127.0.0.1");
        config.setPort(port);
        config.setWorkerCount(1);
        config.setMaxConnections(16);
        config.setProtoBufferCapacity(bufferCapacity);
    }

    bool startRefused(TuringServer& server) {
        try {
            server.start();
        } catch (const TuringException&) {
            return true;
        }

        server.stop();
        server.wait();
        return false;
    }

    std::unique_ptr<TuringTestEnv> _env;
    int _savedStdin {-1};
};

TEST_F(ServerDescriptorZeroTest, aFailedStartLeavesAForeignDescriptorZeroOpen) {
    struct stat identity {};
    ASSERT_NO_FATAL_FAILURE(putForeignSocketOnDescriptorZero(identity));

    DBServerConfig config;
    configure(config, 0, net::proto::MAX_PAYLOAD_SIZE + 1);

    {
        TuringServer server(config, _env->getDB());
        EXPECT_TRUE(startRefused(server));
    }

    ASSERT_NO_FATAL_FAILURE(expectDescriptorZeroIs(identity));
}

TEST_F(ServerDescriptorZeroTest, aStoppedServerLeavesAForeignDescriptorZeroOpen) {
    struct stat identity {};
    ASSERT_NO_FATAL_FAILURE(putForeignSocketOnDescriptorZero(identity));

    DBServerConfig config;
    configure(config, 0, 4096);

    {
        TuringServer server(config, _env->getDB());
        server.start();
        ASSERT_TRUE(waitUntilListening(server.getPort(), std::chrono::milliseconds(2000)));

        server.stop();
        server.wait();
    }

    ASSERT_NO_FATAL_FAILURE(expectDescriptorZeroIs(identity));
}

TEST_F(ServerDescriptorZeroTest, aStartOnATakenPortWithStdinClosedClosesItsSocket) {
    DBServerConfig firstConfig;
    configure(firstConfig, 0, 4096);
    TuringServer first(firstConfig, _env->getDB());
    first.start();
    const uint16_t port = first.getPort();

    ASSERT_EQ(::close(0), 0);

    DBServerConfig secondConfig;
    configure(secondConfig, port, 4096);
    {
        TuringServer second(secondConfig, _env->getDB());
        EXPECT_TRUE(startRefused(second));

        struct stat refusedSocket {};
        ASSERT_EQ(::fstat(0, &refusedSocket), 0) << "the refused server's socket did not land on descriptor 0";
        ASSERT_TRUE(S_ISSOCK(refusedSocket.st_mode));
    }

    EXPECT_EQ(::fcntl(0, F_GETFD), -1) << "the refused server kept its socket on descriptor 0 open";
    EXPECT_TRUE(waitUntilListening(port, std::chrono::milliseconds(2000)));

    first.stop();
    first.wait();
}

TEST_F(ServerDescriptorZeroTest, aStartOnATakenPortLeavesAForeignDescriptorZeroOpen) {
    struct stat identity {};
    ASSERT_NO_FATAL_FAILURE(putForeignSocketOnDescriptorZero(identity));

    DBServerConfig firstConfig;
    configure(firstConfig, 0, 4096);
    TuringServer first(firstConfig, _env->getDB());
    first.start();
    const uint16_t port = first.getPort();
    ASSERT_TRUE(waitUntilListening(port, std::chrono::milliseconds(2000)));

    DBServerConfig secondConfig;
    configure(secondConfig, port, 4096);
    {
        TuringServer second(secondConfig, _env->getDB());
        EXPECT_TRUE(startRefused(second));
    }

    ASSERT_NO_FATAL_FAILURE(expectDescriptorZeroIs(identity));

    first.stop();
    first.wait();
}

TEST_F(ServerDescriptorZeroTest, answersAConnectionAcceptedOnDescriptorZero) {
    DBServerConfig config;
    configure(config, 0, 4096);

    TuringServer server(config, _env->getDB());
    server.start();
    const uint16_t port = server.getPort();

    const int client = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(client, 0);
    ASSERT_EQ(::close(0), 0);

    timeval timeout {};
    timeout.tv_sec = 2;
    ::setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

    sockaddr_in address {};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    ASSERT_EQ(::connect(client, reinterpret_cast<const sockaddr*>(&address), sizeof(address)), 0);

    sockaddr_in clientAddress {};
    socklen_t clientAddressSize = sizeof(clientAddress);
    ASSERT_EQ(::getsockname(client, reinterpret_cast<sockaddr*>(&clientAddress), &clientAddressSize), 0);

    sockaddr_in acceptedPeer {};
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool accepted = false;
    while (!accepted && std::chrono::steady_clock::now() < deadline) {
        socklen_t acceptedPeerSize = sizeof(acceptedPeer);
        accepted = ::getpeername(0, reinterpret_cast<sockaddr*>(&acceptedPeer), &acceptedPeerSize) == 0;
        if (!accepted) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    ASSERT_TRUE(accepted) << "descriptor 0 does not hold the connection the server accepted";
    ASSERT_EQ(acceptedPeer.sin_port, clientAddress.sin_port);

    const std::string request = "GET /nowhere HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\n\r\n";
    ASSERT_EQ(::send(client, request.data(), request.size(), MSG_NOSIGNAL), static_cast<ssize_t>(request.size()));

    char buffer[64] {};
    const ssize_t received = ::recv(client, buffer, sizeof(buffer), 0);
    ::close(client);

    ASSERT_GT(received, 0) << "the server did not answer the connection it accepted on descriptor 0";
    EXPECT_EQ(std::string(buffer, 9), "HTTP/1.1 ");

    server.stop();
    server.wait();
}
