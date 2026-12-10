#pragma once

#include <stddef.h>
#include <chrono>
#include <span>
#include <string>
#include <vector>

#include "mlir/Pass/PassInstrumentation.h"

#include "DBCallbackBoundary.h"
#include "DBStructuralHash.h"
#include "PlannerObserver.h"

namespace mlir {
class MLIRContext;
}

namespace mlir::db {

struct DBPassContext;

// The position counts from firstPosition, so a pass that EXPLAIN runs in a pass manager of
// its own reports its place in the full pipeline. A pass manager running a selection of the
// pipeline gives the positions of its passes, the i-th pass it runs being at positions[i].
class DBPlannerInstrumentation : public PassInstrumentation {
public:
    DBPlannerInstrumentation(const DBPassContext* context, size_t firstPosition);
    DBPlannerInstrumentation(const DBPassContext* context, std::span<const size_t> positions);
    ~DBPlannerInstrumentation() override;

    void restart();
    void trackChanges() { _tracksChanges = true; }

    bool hasChangedTheIR() const { return _changedTheIR; }
    const ::db::PlannerPass* getPass() const { return &_pass; }
    DBCallbackBoundary* getCallbackBoundary() { return &_callbackBoundary; }
    void throwIfFailed() const;

    void runBeforePass(Pass* pass, Operation* op) override;
    void runAfterPass(Pass* pass, Operation* op) override;
    void runAfterPassFailed(Pass* pass, Operation* op) override;

private:
    const DBPassContext* _context {nullptr};
    size_t _firstPosition {0};
    size_t _position {0};
    bool _tracksChanges {false};
    bool _changedTheIR {false};
    ::db::PlannerPass _pass;
    DBStructuralHash _hashBefore;
    DBStructuralHash _hashAfter;
    std::chrono::steady_clock::time_point _startTime;
    std::string _moduleAfter;
    std::vector<size_t> _positions;
    DBCallbackBoundary _callbackBoundary;

    void startPass(Pass* pass, Operation* op);
    size_t positionOfCurrentPass() const;
    bool isTrackingChanges() const;
    void endPass(Operation* op);
};

// While it lives, the context's remark engine hands every remark to @param observer as one of
// the pass @param instrumentation is running. With no observer it does nothing.
class DBPlannerRemarkScope {
public:
    DBPlannerRemarkScope(MLIRContext* context, ::db::PlannerObserver* observer, DBPlannerInstrumentation* instrumentation);
    ~DBPlannerRemarkScope();

private:
    MLIRContext* _context {nullptr};
};

}
