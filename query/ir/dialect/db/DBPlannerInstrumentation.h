#pragma once

#include <stddef.h>
#include <chrono>
#include <string>

#include "mlir/Pass/PassInstrumentation.h"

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

    void runBeforePass(Pass* pass, Operation* op) override;
    void runAfterPass(Pass* pass, Operation* op) override;
    void runAfterPassFailed(Pass* pass, Operation* op) override;

private:
    const DBPassContext* _context {nullptr};
    size_t _firstPosition {0};
    size_t _position {0};
    ::db::PlannerPass _pass;
    std::string _moduleBefore;
    std::string _moduleAfter;
    std::chrono::steady_clock::time_point _startTime;

    void endPass(Operation* op);
};

}
