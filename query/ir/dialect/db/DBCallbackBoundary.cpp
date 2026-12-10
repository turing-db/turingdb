#include "DBCallbackBoundary.h"

using namespace mlir::db;

DBCallbackBoundary::DBCallbackBoundary() {
}

DBCallbackBoundary::~DBCallbackBoundary() {
}

bool DBCallbackBoundary::guard(llvm::function_ref<void()> callback) {
    if (_failure) {
        return false;
    }

    try {
        callback();
    } catch (...) {
        _failure = std::current_exception();
        return false;
    }

    return true;
}

void DBCallbackBoundary::throwIfFailed() const {
    if (_failure) {
        std::rethrow_exception(_failure);
    }
}

void DBCallbackBoundary::clear() {
    _failure = nullptr;
}
