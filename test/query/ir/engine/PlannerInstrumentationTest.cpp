#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Pass/Pass.h"

#include "IRContext.h"
#include "PlannerObserver.h"

#include "DBPassPipeline.h"
#include "DBPasses.h"
#include "DBPlannerInstrumentation.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

struct EndedPass {
    size_t _position {0};
    bool _changedTheIR {false};
};

class EndRecordingPlannerObserver : public PlannerObserver {
public:
    void onPassStarted(const PlannerPass& pass) override {
        _started.push_back(pass._position);

        if (_annotatesTheModule) {
            mlir::Operation* module = pass._module;
            module->setAttr("observed", mlir::UnitAttr::get(module->getContext()));
        }
    }

    void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) override {
        _ended.push_back({._position = pass._position, ._changedTheIR = changedTheIR});
    }

    void annotateTheModule() { _annotatesTheModule = true; }

    const std::vector<size_t>& getStarted() const { return _started; }
    const std::vector<EndedPass>& getEnded() const { return _ended; }

private:
    bool _annotatesTheModule {false};
    std::vector<size_t> _started;
    std::vector<EndedPass> _ended;
};

}

class PlannerInstrumentationTest : public TuringTest {
protected:
    void initialize() override {
        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();

        mlir::OpBuilder builder(&_mlirContext);
        _module = mlir::ModuleOp::create(builder.getUnknownLoc());

        builder.setInsertionPointToEnd(_module->getBody());
        const mlir::FunctionType type = builder.getFunctionType({}, {});
        builder.create<mlir::func::FuncOp>(builder.getUnknownLoc(), "f", type);

        _passContext._observer = &_observer;
        _pass = DBPassPipeline::createPass(0, &_passContext);
    }

    mlir::func::FuncOp getFunction() {
        mlir::Block* body = _module->getBody();
        return mlir::cast<mlir::func::FuncOp>(body->front());
    }

    IRContext _mlirContext;
    mlir::OwningOpRef<mlir::ModuleOp> _module;
    EndRecordingPlannerObserver _observer;
    mlir::db::DBPassContext _passContext;
    std::unique_ptr<mlir::Pass> _pass;
};

TEST_F(PlannerInstrumentationTest, anIdenticalOpRebuiltElsewhereIsNoChange) {
    mlir::db::DBPlannerInstrumentation instrumentation(&_passContext, 0);
    mlir::Operation* module = _module->getOperation();

    instrumentation.runBeforePass(_pass.get(), module);

    mlir::func::FuncOp function = getFunction();
    mlir::OpBuilder builder(&_mlirContext);
    builder.setInsertionPointAfter(function);
    builder.clone(*function.getOperation());
    function.erase();

    instrumentation.runAfterPass(_pass.get(), module);

    const std::vector<EndedPass>& ended = _observer.getEnded();
    ASSERT_EQ(ended.size(), 1);
    EXPECT_FALSE(ended[0]._changedTheIR);
}

TEST_F(PlannerInstrumentationTest, aRenamedOpIsAChange) {
    mlir::db::DBPlannerInstrumentation instrumentation(&_passContext, 0);
    mlir::Operation* module = _module->getOperation();

    instrumentation.runBeforePass(_pass.get(), module);

    mlir::func::FuncOp function = getFunction();
    function.setSymName("g");

    instrumentation.runAfterPass(_pass.get(), module);

    const std::vector<EndedPass>& ended = _observer.getEnded();
    ASSERT_EQ(ended.size(), 1);
    EXPECT_TRUE(ended[0]._changedTheIR);
}

TEST_F(PlannerInstrumentationTest, theObserverAnnotatingTheModuleIsNoChangeOfThePass) {
    _observer.annotateTheModule();

    mlir::db::DBPlannerInstrumentation instrumentation(&_passContext, 0);
    mlir::Operation* module = _module->getOperation();

    instrumentation.runBeforePass(_pass.get(), module);
    instrumentation.runAfterPass(_pass.get(), module);

    const std::vector<EndedPass>& ended = _observer.getEnded();
    ASSERT_EQ(ended.size(), 1);
    EXPECT_FALSE(ended[0]._changedTheIR);
}

TEST_F(PlannerInstrumentationTest, aFailedPassEndsAndTheNextPassTakesTheNextPosition) {
    mlir::db::DBPlannerInstrumentation instrumentation(&_passContext, 3);
    mlir::Operation* module = _module->getOperation();

    instrumentation.runBeforePass(_pass.get(), module);
    instrumentation.runAfterPassFailed(_pass.get(), module);

    instrumentation.runBeforePass(_pass.get(), module);
    instrumentation.runAfterPass(_pass.get(), module);

    const std::vector<size_t> expectedStarted {3, 4};
    EXPECT_EQ(_observer.getStarted(), expectedStarted);

    const std::vector<EndedPass>& ended = _observer.getEnded();
    ASSERT_EQ(ended.size(), 2);
    EXPECT_EQ(ended[0]._position, 3);
    EXPECT_EQ(ended[1]._position, 4);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
