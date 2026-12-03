#pragma once

#include <stddef.h>
#include <chrono>
#include <span>
#include <string>
#include <vector>

#include "mlir/Pass/PassInstrumentation.h"

#include "PlannerObserver.h"

namespace mlir::db {

struct DBPassContext;

// The position counts from firstPosition, so a pass that EXPLAIN runs in a pass manager of
// its own reports its place in the full pipeline. A pass manager of some of the pipeline's
// passes gives their positions, the i-th pass it runs being at positions[i].
class DBPlannerInstrumentation : public PassInstrumentation {
public:
    DBPlannerInstrumentation(const DBPassContext* context, size_t firstPosition);
    DBPlannerInstrumentation(const DBPassContext* context, std::span<const size_t> positions);
    ~DBPlannerInstrumentation() override;

    void restart();

    void runBeforePass(Pass* pass, Operation* op) override;
    void runAfterPass(Pass* pass, Operation* op) override;
    void runAfterPassFailed(Pass* pass, Operation* op) override;

private:
    const DBPassContext* _context {nullptr};
    size_t _firstPosition {0};
    std::vector<size_t> _positions;
    size_t _passIndex {0};
    ::db::PlannerPass _pass;
    std::string _moduleBefore;
    std::string _moduleAfter;
    std::chrono::steady_clock::time_point _startTime;

    size_t getPosition() const;
    void endPass(Operation* op);
};

}
