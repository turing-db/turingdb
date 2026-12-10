#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "Graph.h"
#include "IRContext.h"
#include "SimpleGraph.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLInterpreter.h"
#include "NLOutputSink.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The 18 nodes scanned under LIMIT 3. The first output shows the rows of each step as the
// loop made them, ahead of the cut.
constexpr std::string_view SCAN_UNDER_A_LIMIT_PROGRAM = R"mlir(
func.func @main() {
  %limit = nl.limit(3)
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes limit %limit : !nl.iter<!nl.chunk<!storage.node_id>> {
    nl.output(%node) : !nl.chunk<!storage.node_id>
    nl.limit_update %limit, %node : !nl.chunk<!storage.node_id>
  }
  func.return
}
)mlir";

// The same scan with a filter keeping the nodes of ID 10 and over between it and the cut
constexpr std::string_view FILTERED_SCAN_UNDER_A_LIMIT_PROGRAM = R"mlir(
func.func @main() {
  %limit = nl.limit(3)
  %ten = nl.constant(10 : i64)
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes limit %limit : !nl.iter<!nl.chunk<!storage.node_id>> {
    nl.output(%node) : !nl.chunk<!storage.node_id>
    %id = nl.element_id %node : (!nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.nullable<i64>>
    %big = nl.gte %id, %ten : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
    %kept:2 = nl.filter %big, (%big, %node) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.node_id>) -> (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.node_id>)
    nl.limit_update %limit, %kept#1 : !nl.chunk<!storage.node_id>
  }
  func.return
}
)mlir";

constexpr std::string_view SCAN_UNDER_A_LIMIT_KEEPING_WHOLE_STEPS_PROGRAM = R"mlir(
func.func @main() {
  %limit = nl.limit(3) whole_steps
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes limit %limit : !nl.iter<!nl.chunk<!storage.node_id>> {
    nl.output(%node) : !nl.chunk<!storage.node_id>
    nl.limit_update %limit, %node : !nl.chunk<!storage.node_id>
  }
  func.return
}
)mlir";

// The out edges of the 18 nodes under the same counter. The output shows the edges of each
// step of the inner loop.
constexpr std::string_view HOP_UNDER_A_LIMIT_KEEPING_WHOLE_STEPS_PROGRAM = R"mlir(
func.func @main() {
  %limit = nl.limit(3) whole_steps
  %nodes = nl.scan_nodes()
  nl.for %a in %nodes limit %limit : !nl.iter<!nl.chunk<!storage.node_id>> {
    %edges = nl.get_out_edges(%a, {})
    nl.for %srcs, %eids, %etypes, %b in %edges limit %limit : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>> {
      nl.output(%b) : !nl.chunk<!storage.node_id>
      nl.limit_update %limit, %b : !nl.chunk<!storage.node_id>
    }
  }
  func.return
}
)mlir";

constexpr std::string_view SCAN_WITH_NO_LIMIT_PROGRAM = R"mlir(
func.func @main() {
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    nl.output(%node) : !nl.chunk<!storage.node_id>
  }
  func.return
}
)mlir";

// Keeps the row count of every chunk it is handed
class StepSizeSink : public NLOutputSink {
public:
    void appendChunks(std::span<const Column* const> chunks, size_t offset, size_t rowCount) override {
        _stepSizes.push_back(rowCount);
    }

    const std::vector<size_t>& stepSizes() const { return _stepSizes; }

private:
    std::vector<size_t> _stepSizes;
};

}

// A loop that carries a LIMIT asks its source for what the limit still needs, and twice its
// last request while the body leaves the budget unspent. A loop with no LIMIT takes chunks.
class LimitedLoopStepsTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void runProgram(std::string_view program, size_t chunkSize, NLOutputSink& sink) {
        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program, parserConfig);
        ASSERT_TRUE(module);

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        LocalMemory memory;
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory, chunkSize);
        interpreter.run();
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(LimitedLoopStepsTest, asksForWhatTheLimitStillNeeds) {
    StepSizeSink sink;
    runProgram(SCAN_UNDER_A_LIMIT_PROGRAM, 65'536, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {3}));
}

TEST_F(LimitedLoopStepsTest, doublesItsRequestWhileTheBodyKeepsTheBudgetUnspent) {
    StepSizeSink sink;
    runProgram(FILTERED_SCAN_UNDER_A_LIMIT_PROGRAM, 65'536, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {3, 6, 9}));
}

TEST_F(LimitedLoopStepsTest, asksForAChunkUnderALimitKeepingWholeSteps) {
    StepSizeSink sink;
    runProgram(SCAN_UNDER_A_LIMIT_KEEPING_WHOLE_STEPS_PROGRAM, 65'536, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {18}));
}

TEST_F(LimitedLoopStepsTest, sizesTheStepsOfAHopUnderALimitKeepingWholeSteps) {
    StepSizeSink sink;
    runProgram(HOP_UNDER_A_LIMIT_KEEPING_WHOLE_STEPS_PROGRAM, 65'536, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {3}));
}

TEST_F(LimitedLoopStepsTest, neverAsksForMoreThanAChunk) {
    StepSizeSink sink;
    runProgram(FILTERED_SCAN_UNDER_A_LIMIT_PROGRAM, 4, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {3, 4, 4, 4}));
}

TEST_F(LimitedLoopStepsTest, takesChunksWithNoLimit) {
    StepSizeSink sink;
    runProgram(SCAN_WITH_NO_LIMIT_PROGRAM, 65'536, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {18}));
}
