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

#include "IRException.h"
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

// Each step collects its nodes of odd ID, then those of even ID, then those of odd ID again,
// with %ODD_TAG% and %EVEN_TAG% naming the tag each collect appends, and drains them
constexpr std::string_view COLLECTS_ODD_THEN_EVEN_THEN_ODD_PROGRAM = R"mlir(
func.func @main() {
  %two = nl.constant(2 : i64)
  %zero = nl.constant(0 : i64)
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    %state = nl.row_buffer
    %tag = nl.row_tags %node : !nl.chunk<!storage.node_id>
    %id = nl.element_id %node : (!nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.nullable<i64>>
    %rest = nl.mod %id, %two : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
    %even = nl.eq %rest, %zero : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
    %odd = nl.is_not_true %even : (!nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.bool>
    %odds:3 = nl.filter %odd, (%odd, %node, %tag) : (!nl.chunk<!storage.bool>, !nl.chunk<!storage.bool>, !nl.chunk<!storage.node_id>, !nl.chunk<ui64>) -> (!nl.chunk<!storage.bool>, !nl.chunk<!storage.node_id>, !nl.chunk<ui64>)
    %evens:3 = nl.filter %even, (%even, %node, %tag) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.node_id>, !nl.chunk<ui64>) -> (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.node_id>, !nl.chunk<ui64>)
    nl.row_collect %state, %ODD_TAG%(%odds#1) : !nl.chunk<!storage.node_id>
    nl.row_collect %state, %EVEN_TAG%(%evens#1) : !nl.chunk<!storage.node_id>
    nl.row_collect %state, %ODD_TAG%(%odds#1) : !nl.chunk<!storage.node_id>
    %rows = nl.row_drain(%state) : !nl.iter<!nl.chunk<!storage.node_id>>
    nl.for %row in %rows : !nl.iter<!nl.chunk<!storage.node_id>> {
      nl.output(%row) : !nl.chunk<!storage.node_id>
    }
  }
  func.return
}
)mlir";

constexpr size_t SIMPLEDB_NODE_COUNT = 18;

}

// An nl.row_drain hands rows collected with a row tag on in the order of their tags, and the
// others in the order they were collected
class TaggedRowDrainTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void runProgram(std::string_view oddTag, std::string_view evenTag, size_t chunkSize, NLOutputSink& sink) {
        std::string program {COLLECTS_ODD_THEN_EVEN_THEN_ODD_PROGRAM};
        replaceAll(program, "%ODD_TAG%", oddTag);
        replaceAll(program, "%EVEN_TAG%", evenTag);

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

    static void replaceAll(std::string& text, std::string_view from, std::string_view to) {
        for (size_t position = text.find(from); position != std::string::npos; position = text.find(from, position + to.size())) {
            text.replace(position, from.size(), to);
        }
    }

    std::unique_ptr<Graph> _graph;
};

// Every node once, and twice where its ID is odd, the two copies side by side
TEST_F(TaggedRowDrainTest, drainsTaggedRowsInTheOrderOfTheirTags) {
    Rows expected;
    for (size_t nodeID = 0; nodeID < SIMPLEDB_NODE_COUNT; nodeID++) {
        expected.insert(expected.end(), nodeID % 2 == 0 ? 1 : 2, Row {std::to_string(nodeID)});
    }

    for (const size_t chunkSize : {1, 5, 7, 65536}) {
        SCOPED_TRACE(chunkSize);

        RowSink sink;
        runProgram("tag %odds#2, ", "tag %evens#2, ", chunkSize, sink);

        EXPECT_EQ(sink.rows(), expected);
    }
}

TEST_F(TaggedRowDrainTest, drainsUntaggedRowsInTheOrderTheyWereCollected) {
    const Rows expected = {{"1"}, {"3"}, {"0"}, {"2"}, {"4"}, {"1"}, {"3"},
                           {"5"}, {"7"}, {"9"}, {"6"}, {"8"}, {"5"}, {"7"}, {"9"},
                           {"11"}, {"13"}, {"10"}, {"12"}, {"14"}, {"11"}, {"13"},
                           {"15"}, {"17"}, {"16"}, {"15"}, {"17"}};

    RowSink sink;
    runProgram("", "", 5, sink);

    EXPECT_EQ(sink.rows(), expected);
}

TEST_F(TaggedRowDrainTest, rejectsAnAccumulatorTaggedByOnlySomeOfItsCollects) {
    RowSink sink;
    EXPECT_THROW(runProgram("tag %odds#2, ", "", 5, sink), IRException);
    EXPECT_THROW(runProgram("", "tag %evens#2, ", 5, sink), IRException);
}
