#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string_view>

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

#include "IRTestRows.h"
#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The nodes of each scanned chunk, bound in one step, with a division that raises once it runs
constexpr const char* ALL_ROWS_OF_A_STEP_PROGRAM = R"mlir(
func.func @main() {
  %one = nl.constant(1 : i64)
  %divisor = nl.constant(%DIVISOR% : i64)
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    %known = nl.is_not_null %node : (!nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.bool>
    %mask = nl.%MASK% %known : (!nl.chunk<!storage.bool>) -> !nl.chunk<!storage.bool>
    %kept:2 = nl.filter %mask, (%mask, %node) : (!nl.chunk<!storage.bool>, !nl.chunk<!storage.bool>, !nl.chunk<!storage.node_id>) -> (!nl.chunk<!storage.bool>, !nl.chunk<!storage.node_id>)
    %rows = nl.all_rows {%kept#0, %kept#1} : {!nl.chunk<!storage.bool>, !nl.chunk<!storage.node_id>}
    nl.for %taken, %takenNode in %rows : !nl.iter<!nl.chunk<!storage.bool>, !nl.chunk<!storage.node_id>> {
      %quotient = nl.div %one, %divisor : (!nl.chunk<i64>, !nl.chunk<i64>) -> !nl.chunk<i64>
      nl.output(%takenNode, %quotient) : !nl.chunk<!storage.node_id>, !nl.chunk<i64>
    }
  }
  func.return
}
)mlir";

constexpr size_t SIMPLEDB_NODE_COUNT = 18;

}

// An nl.all_rows loop takes one step over the rows it is handed, and none over no row
class AllRowsLoopTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    // The program with @param mask applied to `node IS NOT NULL` - is_not_null keeps every
    // node and not keeps none - dividing by @param divisor inside the loop
    void runProgram(std::string_view mask, std::string_view divisor, NLOutputSink& sink) {
        std::string program {ALL_ROWS_OF_A_STEP_PROGRAM};
        replace(program, "%MASK%", mask);
        replace(program, "%DIVISOR%", divisor);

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
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory);
        interpreter.run();
    }

    static void replace(std::string& text, std::string_view from, std::string_view to) {
        text.replace(text.find(from), from.size(), to);
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(AllRowsLoopTest, bindsEveryRowOfTheStepInOneStep) {
    RowSink sink;
    runProgram("is_not_null", "1", sink);

    ASSERT_EQ(sink.rows().size(), SIMPLEDB_NODE_COUNT);
    for (size_t nodeIndex = 0; nodeIndex < SIMPLEDB_NODE_COUNT; nodeIndex++) {
        const Row expected {std::to_string(nodeIndex), "1"};
        EXPECT_EQ(sink.rows()[nodeIndex], expected);
    }
}

TEST_F(AllRowsLoopTest, raisesInTheBodyWhenTheStepHoldsARow) {
    RowSink sink;
    EXPECT_THROW(runProgram("is_not_null", "0", sink), TuringException);
}

TEST_F(AllRowsLoopTest, takesNoStepOverNoRow) {
    RowSink sink;
    runProgram("not", "0", sink);

    EXPECT_TRUE(sink.rows().empty());
}
