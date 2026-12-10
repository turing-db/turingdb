#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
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
#include "TuringException.h"

#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The IDs of the 18 nodes, negated where they are even: %MERGE% merges the two branches
constexpr std::string_view NEGATES_EVEN_IDS_PROGRAM = R"mlir(
func.func @main() {
  %two = nl.constant(2 : i64)
  %zero = nl.constant(0 : i64)
  %ten = nl.constant(10 : i64)
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    %id = nl.element_id %node : (!nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.nullable<i64>>
    %rest = nl.mod %id, %two : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
    %even = nl.eq %rest, %zero : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
    %taken:2 = nl.filter %even, (%even, %id) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i64>>) -> (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i64>>)
    %negated = nl.negate %taken#1 : (!nl.chunk<!storage.nullable<i64>>) -> !nl.chunk<!storage.nullable<i64>>
    %odd = nl.is_not_true %even : (!nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.bool>
    %others:2 = nl.filter %odd, (%odd, %id) : (!nl.chunk<!storage.bool>, !nl.chunk<!storage.bool>, !nl.chunk<!storage.nullable<i64>>) -> (!nl.chunk<!storage.bool>, !nl.chunk<!storage.nullable<i64>>)
    %big = nl.gt %id, %ten : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
    %few:2 = nl.filter %big, (%big, %id) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i64>>) -> (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i64>>)
    %merged = %MERGE%
    nl.output(%merged) : !nl.chunk<!storage.nullable<i64>>
  }
  func.return
}
)mlir";

constexpr std::string_view MERGE_WITH_DEFAULT =
    "nl.case_merge({%even}, {%negated}, %others#1) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i64>>, "
    "!nl.chunk<!storage.nullable<i64>>) -> !nl.chunk<!storage.nullable<i64>>";

constexpr std::string_view MERGE_WITHOUT_DEFAULT =
    "nl.case_merge({%even}, {%negated}) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i64>>) "
    "-> !nl.chunk<!storage.nullable<i64>>";

// The branch holds the IDs over 10, 7 of them, where 9 rows take it
constexpr std::string_view MERGE_OF_A_SHORT_BRANCH =
    "nl.case_merge({%even}, {%few#1}, %others#1) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i64>>, "
    "!nl.chunk<!storage.nullable<i64>>) -> !nl.chunk<!storage.nullable<i64>>";

constexpr size_t SIMPLEDB_NODE_COUNT = 18;

}

// nl.case_merge writes each branch's values to the rows that took it, in their order, and
// refuses a branch holding fewer values than the rows that took it
class CaseMergeBranchRowsTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void runProgram(std::string_view merge, size_t chunkSize, NLOutputSink& sink) {
        std::string program {NEGATES_EVEN_IDS_PROGRAM};
        program.replace(program.find("%MERGE%"), 7, merge);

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

TEST_F(CaseMergeBranchRowsTest, writesEachBranchToTheRowsThatTookIt) {
    Rows expected;
    for (size_t nodeID = 0; nodeID < SIMPLEDB_NODE_COUNT; nodeID++) {
        const bool negated = nodeID % 2 == 0 && nodeID > 0;
        expected.push_back(Row {(negated ? "-" : "") + std::to_string(nodeID)});
    }

    for (const size_t chunkSize : {1, 5, 7, 65'536}) {
        SCOPED_TRACE(chunkSize);

        RowSink sink;
        runProgram(MERGE_WITH_DEFAULT, chunkSize, sink);

        EXPECT_EQ(sink.rows(), expected);
    }
}

TEST_F(CaseMergeBranchRowsTest, leavesTheRowsNoBranchTakesAbsent) {
    Rows expected;
    for (size_t nodeID = 0; nodeID < SIMPLEDB_NODE_COUNT; nodeID++) {
        const bool negated = nodeID % 2 == 0 && nodeID > 0;
        expected.push_back(Row {nodeID % 2 == 1 ? std::string("null") : (negated ? "-" : "") + std::to_string(nodeID)});
    }

    for (const size_t chunkSize : {1, 5, 65'536}) {
        SCOPED_TRACE(chunkSize);

        RowSink sink;
        runProgram(MERGE_WITHOUT_DEFAULT, chunkSize, sink);

        EXPECT_EQ(sink.rows(), expected);
    }
}

TEST_F(CaseMergeBranchRowsTest, refusesABranchHoldingFewerValuesThanItsRows) {
    RowSink sink;
    EXPECT_THROW(runProgram(MERGE_OF_A_SHORT_BRANCH, 65'536, sink), TuringException);
}
