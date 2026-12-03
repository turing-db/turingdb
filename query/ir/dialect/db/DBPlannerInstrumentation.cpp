#include "DBPlannerInstrumentation.h"

#include "mlir/Pass/Pass.h"

#include "DBPasses.h"
#include "ExplainReport.h"

using namespace mlir::db;

DBPlannerInstrumentation::DBPlannerInstrumentation(const DBPassContext* context, size_t firstPosition)
    : _context(context),
    _firstPosition(firstPosition)
{
}

DBPlannerInstrumentation::DBPlannerInstrumentation(const DBPassContext* context, std::span<const size_t> positions)
    : _context(context),
    _positions(positions.begin(), positions.end())
{
}

DBPlannerInstrumentation::~DBPlannerInstrumentation() {
}

void DBPlannerInstrumentation::restart() {
    _passIndex = 0;
}

void DBPlannerInstrumentation::runBeforePass(Pass* pass, Operation* op) {
    ::db::PlannerObserver* observer = _context->_observer;
    if (!observer) {
        return;
    }

    const llvm::StringRef passName = pass->getArgument();
    _pass = {
        ._position = getPosition(),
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

size_t DBPlannerInstrumentation::getPosition() const {
    if (_positions.empty()) {
        return _firstPosition + _passIndex;
    }

    return _positions[_passIndex];
}

void DBPlannerInstrumentation::endPass(Operation* op) {
    _passIndex++;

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
