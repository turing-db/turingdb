#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"

#include "Graph.h"
#include "IRContext.h"
#include "SimpleGraph.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"
#include "CypherAnalyzer.h"
#include "CypherAST.h"
#include "CypherParser.h"
#include "ExplainReport.h"
#include "ExplainRequest.h"
#include "PlannerObserver.h"

#include "DBDialect.h"
#include "DBPassPipeline.h"
#include "DBPasses.h"
#include "DBProgramGenerator.h"
#include "DBStructuralHash.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

class AnnotatingPlannerObserver : public PlannerObserver {
public:
    void onPassStarted(const PlannerPass& pass) override {
        mlir::Operation* module = pass._module;
        module->setAttr("observed", mlir::UnitAttr::get(module->getContext()));
    }

    void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) override {
        if (changedTheIR) {
            _changedPasses++;
        }
    }

    size_t getChangedPasses() const { return _changedPasses; }

private:
    size_t _changedPasses {0};
};

}

class PlannerChangeTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        _mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        _mlirContext.getOrLoadDialect<mlir::db::DB>();
        _mlirContext.getOrLoadDialect<mlir::nl::NL>();

        _passPipeline = std::make_unique<DBPassPipeline>(&_mlirContext);
    }

    void generate(std::string_view query, PlannerObserver* observer, ExplainReport* explain) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();
        const CardinalityEstimation estimation(view);

        CypherAST ast(nullptr, query);
        CypherParser parser(&ast);
        parser.parse(query);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        mlir::OpBuilder builder(&_mlirContext);
        mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = owningModule.get();

        const mlir::db::DBPassContext passContext {._estimation = &estimation, ._observer = observer};
        DBProgramGenerator generator(&module, explain, passContext);
        generator.setPassPipeline(_passPipeline.get());
        generator.generate(&ast);
    }

    void buildReturningModule(bool swapsTheArguments, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        mlir::OpBuilder builder(&_mlirContext);
        const mlir::Location location = builder.getUnknownLoc();
        module = mlir::ModuleOp::create(location);

        builder.setInsertionPointToEnd(module->getBody());
        const mlir::Type integer = builder.getI64Type();
        const mlir::FunctionType type = builder.getFunctionType({integer, integer}, {integer, integer});
        mlir::func::FuncOp function = builder.create<mlir::func::FuncOp>(location, "f", type);

        mlir::Block* body = function.addEntryBlock();
        builder.setInsertionPointToEnd(body);

        mlir::Value first = body->getArgument(0);
        mlir::Value second = body->getArgument(1);
        if (swapsTheArguments) {
            std::swap(first, second);
        }

        builder.create<mlir::func::ReturnOp>(location, mlir::ValueRange {first, second});
    }

    IRContext _mlirContext;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    std::unique_ptr<Graph> _graph;
};

TEST_F(PlannerChangeTest, explainPrintsThePassesTheObserverHearsChange) {
    ExplainRequest request;
    ASSERT_TRUE(request.requestStage("passes"));
    ExplainReport report(&request);

    AnnotatingPlannerObserver observer;
    generate("MATCH (n:Person) RETURN n.name", &observer, &report);

    size_t printedPasses = 0;
    for (const std::string& stage : report.getStages()) {
        if (stage.starts_with("after ")) {
            printedPasses++;
        }
    }

    EXPECT_GT(observer.getChangedPasses(), 0);
    EXPECT_EQ(printedPasses, observer.getChangedPasses());
}

TEST_F(PlannerChangeTest, twoModulesBuiltAlikeHashAlike) {
    mlir::OwningOpRef<mlir::ModuleOp> first;
    mlir::OwningOpRef<mlir::ModuleOp> second;
    buildReturningModule(false, first);
    buildReturningModule(false, second);

    mlir::db::DBStructuralHash firstHash;
    mlir::db::DBStructuralHash secondHash;
    firstHash.compute(first->getOperation());
    secondHash.compute(second->getOperation());

    EXPECT_TRUE(firstHash == secondHash);
}

TEST_F(PlannerChangeTest, swappedOperandsHashApart) {
    mlir::OwningOpRef<mlir::ModuleOp> first;
    mlir::OwningOpRef<mlir::ModuleOp> second;
    buildReturningModule(false, first);
    buildReturningModule(true, second);

    mlir::db::DBStructuralHash firstHash;
    mlir::db::DBStructuralHash secondHash;
    firstHash.compute(first->getOperation());
    secondHash.compute(second->getOperation());

    EXPECT_FALSE(firstHash == secondHash);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
