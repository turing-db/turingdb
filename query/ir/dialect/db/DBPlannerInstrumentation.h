#pragma once

#include <stddef.h>
#include <chrono>
#include <string>

#include "mlir/Pass/PassInstrumentation.h"

#include "DBStructuralHash.h"
#include "PlannerObserver.h"

namespace mlir::db {

struct DBPassContext;

// The position counts from firstPosition, so a pass that EXPLAIN runs in a pass manager of
// its own reports its place in the full pipeline.
class DBPlannerInstrumentation : public PassInstrumentation {
public:
    DBPlannerInstrumentation(const DBPassContext* context, size_t firstPosition);
    ~DBPlannerInstrumentation() override;

    void restart();
    void trackChanges() { _tracksChanges = true; }

    bool hasChangedTheIR() const { return _changedTheIR; }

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

    bool isTrackingChanges() const;
    void endPass(Operation* op);
};

}
