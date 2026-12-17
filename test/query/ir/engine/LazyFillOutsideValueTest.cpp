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
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLInterpreter.h"
#include "StorageDialect.h"

#include "SimpleGraph.h"

#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The fill keeps the upper-cased name of the first person of its first step, which nl.to_upper
// built in the loop, outside the fill's region, and every row reads it back
constexpr std::string_view KEEPS_A_VALUE_OF_THE_LOOP = R"mlir(
func.func @main() {
  %slot, %kept = nl.lazy_slot : !nl.chunk<!storage.nullable<!storage.string>>
  %name = nl.get_property_type("name")
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %names = nl.get_node_properties(%p, %name) : !nl.chunk<!storage.nullable<!storage.string>>
    %upper = nl.to_upper %names : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
    nl.lazy_fill %slot, %p : !nl.chunk<!storage.node_id> {
    ^bb0(%row: !nl.chunk<!storage.node_id>):
      %first = nl.row_tags %row : !nl.chunk<!storage.node_id>
      %firstUpper = nl.gather %first, (%upper) : (!nl.chunk<ui64>, !nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
      nl.lazy_yield %firstUpper : !nl.chunk<!storage.nullable<!storage.string>>
    }
    nl.output(%names, %kept) : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>
  }
  func.return
}
)mlir";

class LazyFillOutsideValueTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void run(std::string_view programText, size_t chunkSize, Rows& rows) {
        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, parserConfig);
        ASSERT_TRUE(module) << programText;

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        RowSink sink;
        LocalMemory memory;
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory, chunkSize);
        interpreter.run();

        rows = sink.rows();
    }

    std::unique_ptr<Graph> _graph;
};

}

TEST_F(LazyFillOutsideValueTest, readsTheValueItKeptInEveryRow) {
    for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {7}, size_t {65536}}) {
        SCOPED_TRACE(chunkSize);

        Rows rows;
        run(KEEPS_A_VALUE_OF_THE_LOOP, chunkSize, rows);
        ASSERT_EQ(rows.size(), 8u);

        for (const Row& row : rows) {
            EXPECT_EQ(row.back(), "REMY") << row.front();
        }
    }
}
