#include "DBPlannerInstrumentation.h"

#include <memory>
#include <vector>

#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/Remarks.h"
#include "mlir/Pass/Pass.h"

#include "DBPasses.h"
#include "DBRemarks.h"
#include "ExplainReport.h"

#include "BioAssert.h"

using namespace mlir;
using namespace mlir::db;

namespace {

::db::PlannerRemarkKind toPlannerRemarkKind(remark::RemarkKind kind) {
    switch (kind) {
        case remark::RemarkKind::RemarkMissed:
            return ::db::PlannerRemarkKind::Missed;
        break;
        case remark::RemarkKind::RemarkFailure:
            return ::db::PlannerRemarkKind::Failed;
        break;
        case remark::RemarkKind::RemarkAnalysis:
            return ::db::PlannerRemarkKind::Analysis;
        break;
        case remark::RemarkKind::RemarkPassed:
        case remark::RemarkKind::RemarkUnknown:
            return ::db::PlannerRemarkKind::Passed;
        break;
    }

    return ::db::PlannerRemarkKind::Passed;
}

class DBRemarkStreamer : public remark::detail::MLIRRemarkStreamerBase {
public:
    DBRemarkStreamer(::db::PlannerObserver* observer, DBPlannerInstrumentation* instrumentation)
        : _observer(observer),
        _pass(instrumentation->getPass()),
        _callbackBoundary(instrumentation->getCallbackBoundary())
    {
    }

    void streamOptimizationRemark(const remark::detail::Remark& remark) override {
        _callbackBoundary->guard([this, &remark] { reportRemark(remark); });
    }

private:
    ::db::PlannerObserver* _observer {nullptr};
    const ::db::PlannerPass* _pass {nullptr};
    DBCallbackBoundary* _callbackBoundary {nullptr};
    std::vector<::db::PlannerRemarkArg> _args;

    void reportRemark(const remark::detail::Remark& remark) {
        const llvm::StringRef name = remark.getRemarkName();

        ::db::PlannerRemark plannerRemark {
            ._kind = toPlannerRemarkKind(remark.getRemarkKind()),
            ._name = std::string_view(name.data(), name.size()),
        };

        _args.clear();
        for (const remark::detail::Remark::Arg& arg : remark.getArgs()) {
            const llvm::StringRef key = arg.key;
            const std::string_view value = arg.val;
            if (key == REMARK_OP_KEY) {
                plannerRemark._op = value;
            } else if (key != "RemarkId") {
                _args.push_back({._key = arg.key, ._value = value});
            }
        }

        plannerRemark._args = _args;
        _observer->onRemark(*_pass, plannerRemark);
    }
};

}

DBPlannerInstrumentation::DBPlannerInstrumentation(const DBPassContext* context, size_t firstPosition)
    : _context(context),
    _firstPosition(firstPosition),
    _position(firstPosition)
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
    _position = _firstPosition;
    _callbackBoundary.clear();
}

void DBPlannerInstrumentation::throwIfFailed() const {
    _callbackBoundary.throwIfFailed();
}

void DBPlannerInstrumentation::runBeforePass(Pass* pass, Operation* op) {
    const bool started = _callbackBoundary.guard([this, pass, op] { startPass(pass, op); });
    if (!started) {
        signalPassFailure(pass);
    }
}

void DBPlannerInstrumentation::runAfterPass(Pass* pass, Operation* op) {
    const bool ended = _callbackBoundary.guard([this, op] { endPass(op); });
    if (!ended) {
        signalPassFailure(pass);
    }
}

void DBPlannerInstrumentation::runAfterPassFailed(Pass* pass, Operation* op) {
    _callbackBoundary.guard([this, op] { endPass(op); });
}

void DBPlannerInstrumentation::startPass(Pass* pass, Operation* op) {
    ::db::PlannerObserver* observer = _context->_observer;
    if (observer) {
        const llvm::StringRef passName = pass->getArgument();
        _pass = {
            ._position = positionOfCurrentPass(),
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

size_t DBPlannerInstrumentation::positionOfCurrentPass() const {
    if (_positions.empty()) {
        return _position;
    }

    bioassert(_position < _positions.size(), "A selection runs more passes than it has positions");
    return _positions[_position];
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

DBPlannerRemarkScope::DBPlannerRemarkScope(MLIRContext* context, ::db::PlannerObserver* observer, DBPlannerInstrumentation* instrumentation) {
    if (!observer) {
        return;
    }

    const std::string everyCategory = ".*";
    const remark::RemarkCategories categories {
        .passed = everyCategory,
        .missed = everyCategory,
        .analysis = everyCategory,
        .failed = everyCategory,
    };

    std::unique_ptr<DBRemarkStreamer> streamer = std::make_unique<DBRemarkStreamer>(observer, instrumentation);
    std::unique_ptr<remark::RemarkEmittingPolicyAll> policy = std::make_unique<remark::RemarkEmittingPolicyAll>();
    const LogicalResult enabled = remark::enableOptimizationRemarks(*context, std::move(streamer), std::move(policy), categories);
    bioassert(succeeded(enabled), "the remark engine did not start");

    _context = context;
}

DBPlannerRemarkScope::~DBPlannerRemarkScope() {
    if (!_context) {
        return;
    }

    _context->setRemarkEngine(nullptr);
}
