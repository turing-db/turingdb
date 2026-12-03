#include "DBPlannerInstrumentation.h"

#include "mlir/Pass/Pass.h"

#include "DBPasses.h"
#include "ExplainReport.h"

using namespace mlir::db;

DBPlannerInstrumentation::DBPlannerInstrumentation(const DBPassContext* context, size_t firstPosition)
    : _context(context),
    _firstPosition(firstPosition),
    _position(firstPosition)
{
}

DBPlannerInstrumentation::~DBPlannerInstrumentation() {
}

void DBPlannerInstrumentation::restart() {
    _position = _firstPosition;
}

void DBPlannerInstrumentation::runBeforePass(Pass* pass, Operation* op) {
    ::db::PlannerObserver* observer = _context->_observer;
    if (!observer) {
        return;
    }

    const llvm::StringRef passName = pass->getArgument();
    _pass = {
        ._position = _position,
        ._name = std::string_view(passName.data(), passName.size()),
        ._module = op,
    };
    observer->onPassStarted(_pass);

    _moduleBefore.clear();
    ::db::ExplainReport::renderModule(op, _moduleBefore);

    _startTime = std::chrono::steady_clock::now();
}

void DBPlannerInstrumentation::runAfterPass(Pass* pass, Operation* op) {
    endPass(op);
}

void DBPlannerInstrumentation::runAfterPassFailed(Pass* pass, Operation* op) {
    endPass(op);
}

void DBPlannerInstrumentation::endPass(Operation* op) {
    _position++;

    ::db::PlannerObserver* observer = _context->_observer;
    if (!observer) {
        return;
    }

    const std::chrono::steady_clock::time_point endTime = std::chrono::steady_clock::now();
    const std::chrono::nanoseconds duration = endTime - _startTime;

    _moduleAfter.clear();
    ::db::ExplainReport::renderModule(op, _moduleAfter);
    const bool changedTheIR = _moduleAfter != _moduleBefore;

    observer->onPassEnded(_pass, duration, changedTheIR, _moduleAfter);
}
