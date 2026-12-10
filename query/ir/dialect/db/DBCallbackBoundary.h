#pragma once

#include <exception>

#include "llvm/ADT/STLFunctionalExtras.h"

namespace mlir::db {

// MLIR is built with -fno-exceptions, so no exception may unwind through its frames. A
// callback MLIR makes into TuringDB code runs through guard, which holds what it throws
// until throwIfFailed rethrows it once MLIR has returned. The exception unwinds through
// the callback's own frame, so the caller's file compiles with -fexceptions too.
class DBCallbackBoundary {
public:
    DBCallbackBoundary();
    ~DBCallbackBoundary();

    bool guard(llvm::function_ref<void()> callback);
    void throwIfFailed() const;
    void clear();

private:
    std::exception_ptr _failure;
};

}
