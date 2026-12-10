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
#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// n IN list over the 18 nodes of a chunk and a column holding the list on one row
constexpr const char* IN_OVER_A_SHORTER_LIST_COLUMN_PROGRAM = R"mlir(
func.func @main() {
  %list = nl.constant([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
  %lists = nl.broadcast_constant %list : (!nl.chunk<!storage.list<i64>>) -> !nl.chunk<!storage.list<i64>>
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    %found = nl.in %node, %lists : (!nl.chunk<!storage.node_id>, !nl.chunk<!storage.list<i64>>) -> !nl.chunk<!storage.nullable<i1>>
    nl.output(%found) : !nl.chunk<!storage.nullable<i1>>
  }
  func.return
}
)mlir";

// The same lists column laid out over the nodes, one row each
constexpr const char* IN_OVER_AN_ALIGNED_LIST_COLUMN_PROGRAM = R"mlir(
func.func @main() {
  %list = nl.constant([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    %lists = nl.broadcast_constant %list, %node : (!nl.chunk<!storage.list<i64>>, !nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.list<i64>>
    %found = nl.in %node, %lists : (!nl.chunk<!storage.node_id>, !nl.chunk<!storage.list<i64>>) -> !nl.chunk<!storage.nullable<i1>>
    nl.output(%found) : !nl.chunk<!storage.nullable<i1>>
  }
  func.return
}
)mlir";

// LIMIT 5 charged to the 18 nodes of a chunk, cutting a column of one row beside them
constexpr const char* TRUNCATE_OF_A_SHORTER_COLUMN_PROGRAM = R"mlir(
func.func @main() {
  %limit = nl.limit(5)
  %list = nl.constant([1, 2])
  %short = nl.broadcast_constant %list : (!nl.chunk<!storage.list<i64>>) -> !nl.chunk<!storage.list<i64>>
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    nl.limit_update %limit, %node : !nl.chunk<!storage.node_id>
    %cutNode, %cutShort = nl.limit_truncate %limit, (%node, %short) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.list<i64>>
    nl.output(%cutNode, %cutShort) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.list<i64>>
  }
  func.return
}
)mlir";

// SKIP 3 charged to the 18 nodes of a chunk, cutting a column of one row beside them
constexpr const char* SKIP_OF_A_SHORTER_COLUMN_PROGRAM = R"mlir(
func.func @main() {
  %skip = nl.skip(3)
  %list = nl.constant([1, 2])
  %short = nl.broadcast_constant %list : (!nl.chunk<!storage.list<i64>>) -> !nl.chunk<!storage.list<i64>>
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    nl.skip_update %skip, %node : !nl.chunk<!storage.node_id>
    %cutNode, %cutShort = nl.skip_truncate %skip, (%node, %short) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.list<i64>>
    %both = nl.concat %cutShort, %cutShort : (!nl.chunk<!storage.list<i64>>, !nl.chunk<!storage.list<i64>>) -> !nl.chunk<!storage.list<i64>>
    nl.output(%cutNode, %both) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.list<i64>>
  }
  func.return
}
)mlir";

constexpr size_t SIMPLEDB_NODE_COUNT = 18;

}

// A kernel handed two columns of different row counts raises: it reads no row past the end
// of the shorter one
class MisshapenColumnsTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void runProgram(const char* programText, NLOutputSink& sink) {
        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, parserConfig);
        ASSERT_TRUE(module);

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        LocalMemory memory;
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory);
        interpreter.run();
    }

    void expectRaises(const char* programText, std::string_view expectedError) {
        RowSink sink;
        try {
            runProgram(programText, sink);
            ADD_FAILURE() << "The program ran over misshapen columns";
        } catch (const TuringException& exception) {
            const std::string_view message = exception.what();
            EXPECT_NE(message.find(expectedError), std::string_view::npos) << message;
        }
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(MisshapenColumnsTest, hashedMembershipRaisesOverAShorterListColumn) {
    expectRaises(IN_OVER_A_SHORTER_LIST_COLUMN_PROGRAM, "Misshapen");
}

TEST_F(MisshapenColumnsTest, hashedMembershipAnswersOverAnAlignedListColumn) {
    RowSink sink;
    runProgram(IN_OVER_AN_ALIGNED_LIST_COLUMN_PROGRAM, sink);

    Rows expected(10, {"true"});
    expected.resize(SIMPLEDB_NODE_COUNT, {"false"});
    EXPECT_EQ(sink.rows(), expected);
}

TEST_F(MisshapenColumnsTest, limitTruncateRaisesOverAShorterColumn) {
    expectRaises(TRUNCATE_OF_A_SHORTER_COLUMN_PROGRAM, "past the end");
}

TEST_F(MisshapenColumnsTest, skipTruncateRaisesOverAShorterColumn) {
    expectRaises(SKIP_OF_A_SHORTER_COLUMN_PROGRAM, "past the end");
}
