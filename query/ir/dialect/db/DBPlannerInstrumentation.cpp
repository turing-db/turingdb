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
    if (observer) {
        const llvm::StringRef passName = pass->getArgument();
        _pass = {
            ._position = _position,
            ._name = std::string_view(passName.data(), passName.size()),
            ._module = op,
        };
        observer->onPassStarted(_pass);
    }

    if (isTrackingChanges()) {
        _hashBefore.compute(op);
    }

    if (observer) {
        _startTime = std::chrono::steady_clock::now();
    }
}

void DBPlannerInstrumentation::runAfterPass(Pass* pass, Operation* op) {
    endPass(op);
}

void DBPlannerInstrumentation::runAfterPassFailed(Pass* pass, Operation* op) {
    endPass(op);
}

bool DBPlannerInstrumentation::isTrackingChanges() const {
    return _tracksChanges || _context->_observer;
}

void DBPlannerInstrumentation::endPass(Operation* op) {
    _position++;

    ::db::PlannerObserver* observer = _context->_observer;
    std::chrono::steady_clock::time_point endTime;
    if (observer) {
        endTime = std::chrono::steady_clock::now();
    }

    if (isTrackingChanges()) {
        _hashAfter.compute(op);
        _changedTheIR = _hashAfter != _hashBefore;
    }

    if (!observer) {
        return;
    }

    _moduleAfter.clear();
    ::db::ExplainReport::renderModule(op, _moduleAfter);

    observer->onPassEnded(_pass, endTime - _startTime, _changedTheIR, _moduleAfter);
}
