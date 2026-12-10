#include <gtest/gtest.h>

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
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The accumulator outlives the loop that updates and drains it: the first row adds the group
// "1" holding 1, and the second the group "x" holding no value, toInteger('x') being null
constexpr std::string_view DRAINS_AFTER_EACH_UPDATE_PROGRAM = R"mlir(
func.func @main() {
  %buf = nl.collect_buffer keys 1
  %src = nl.unwind_const(["1", "x"]) : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>>
  nl.for %s in %src : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>> {
    %rows = nl.each_row{%s} : {!nl.chunk<!storage.nullable<!storage.string>>}
    nl.for %r in %rows : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>> {
      %v = nl.to_integer %r : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<i64>>
      nl.collect_update %buf, (%r, %v) : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<i64>>
      %groups = nl.collect(%buf) : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.list<i64>>>
      nl.for %k, %l in %groups : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.list<i64>>> {
        nl.output(%k, %l) : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.list<i64>>
      }
    }
  }
  func.return
}
)mlir";

}

// A drain of collected groups reads every group the accumulator holds, a group added since
// the last drain with no value to collect included
class CollectDrainAfterNullGroupTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(CollectDrainAfterNullGroupTest, drainsAGroupAddedWithNoValue) {
    IRContext context;
    context.getOrLoadDialect<mlir::func::FuncDialect>();
    context.getOrLoadDialect<mlir::storage::Storage>();
    context.getOrLoadDialect<mlir::nl::NL>();

    const mlir::ParserConfig parserConfig(&context);
    mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(DRAINS_AFTER_EACH_UPDATE_PROGRAM, parserConfig);
    ASSERT_TRUE(module);

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();

    RowSink sink;
    LocalMemory memory;
    NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory, 65'536);
    interpreter.run();

    const Rows expected = {{"1", "[1]"}, {"1", "[1]"}, {"x", "[]"}};
    EXPECT_EQ(sink.rows(), expected);
}
