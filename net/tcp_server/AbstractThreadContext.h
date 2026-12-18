#pragma once

#include <stddef.h>

namespace net {

class TCPServer;

class AbstractThreadContext {
public:
    AbstractThreadContext() = default;
    virtual ~AbstractThreadContext() = default;

    AbstractThreadContext(const AbstractThreadContext&) = default;
    AbstractThreadContext(AbstractThreadContext&&) = default;
    AbstractThreadContext& operator=(const AbstractThreadContext&) = default;
    AbstractThreadContext& operator=(AbstractThreadContext&&) = default;

    size_t getThreadID() const { return _threadID; }

    // Called each time the worker wakes, with work or without, at least once a second
    virtual void onWake() {}

private:
    size_t _threadID {0};

    friend TCPServer;
    void setThreadID(size_t threadID) { _threadID = threadID; }
};

}
