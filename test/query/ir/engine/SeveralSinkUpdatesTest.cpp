#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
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
#include "StorageDialect.h"

#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// MATCH (n:Person) RETURN n.name ORDER BY n.name, the sort fed by %LOOPS% loops over the people
constexpr std::string_view SORT_PROGRAM = R"mlir(
func.func @main() {
  %0 = nl.sort_buffer keys [0] ascending [true]
  %1 = nl.get_property_type("name")
%LOOPS%
  %3 = nl.sort(%0) : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>>
  nl.for %arg0 in %3 : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>> {
    nl.output(%arg0) names ["n.name"] : !nl.chunk<!storage.nullable<!storage.string>>
  }
  return
}
)mlir";

constexpr std::string_view SORT_LOOP = R"mlir(
  %2 = nl.scan_nodes_by_label(["Person"])
  nl.for %arg0 in %2 : !nl.iter<!nl.chunk<!storage.node_id>> {
    %4 = nl.get_node_properties(%arg0, %1) : !nl.chunk<!storage.nullable<!storage.string>>
    nl.sort_collect %0, (%4) : !nl.chunk<!storage.nullable<!storage.string>>
  }
)mlir";

// MATCH (n:Person)-->(m) RETURN n.name, count(m)
constexpr std::string_view GROUP_PROGRAM = R"mlir(
func.func @main() {
  %0 = nl.group_aggregate_buffer keys 1 aggregates [count]
  %1 = nl.get_property_type("name")
%LOOPS%
  %3 = nl.group_aggregate(%0) : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<ui64>>
  nl.for %arg0, %arg1 in %3 : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<ui64>> {
    nl.output(%arg0, %arg1) names ["n.name", "count(m)"] : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<ui64>
  }
  return
}
)mlir";

constexpr std::string_view GROUP_LOOP = R"mlir(
  %2 = nl.scan_out_edges_by_label_src(["Person"])
  nl.for %arg0, %arg1, %arg2, %arg3 in %2 : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>> {
    %4 = nl.get_node_properties(%arg0, %1) : !nl.chunk<!storage.nullable<!storage.string>>
    nl.group_aggregate_update %0, (%4, %arg3) : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.node_id>
  }
)mlir";

// MATCH (n:Person)-->(m) RETURN n.name, collect(m.name)
constexpr std::string_view COLLECT_PROGRAM = R"mlir(
func.func @main() {
  %0 = nl.collect_buffer keys 1
  %1 = nl.get_property_type("name")
%LOOPS%
  %3 = nl.collect(%0) : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.list<!storage.string>>>
  nl.for %arg0, %arg1 in %3 : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.list<!storage.string>>> {
    nl.output(%arg0, %arg1) names ["n.name", "collect(m.name)"] : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.list<!storage.string>>
  }
  return
}
)mlir";

constexpr std::string_view COLLECT_LOOP = R"mlir(
  %2 = nl.scan_out_edges_by_label_src(["Person"])
  nl.for %arg0, %arg1, %arg2, %arg3 in %2 : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>> {
    %4 = nl.get_node_properties(%arg0, %1) : !nl.chunk<!storage.nullable<!storage.string>>
    %5 = nl.get_node_properties(%arg3, %1) : !nl.chunk<!storage.nullable<!storage.string>>
    nl.collect_update %0, (%4, %5) : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>
  }
)mlir";

// The program with its accumulator fed by @param loopCount copies of @param loop, the second
// one renamed so each SSA name is defined once
void withLoops(std::string_view program, std::string_view loop, size_t loopCount, std::string& text) {
    std::string loops;
    for (size_t loopIndex = 0; loopIndex < loopCount; loopIndex++) {
        std::string copy(loop);
        if (loopIndex > 0) {
            for (const std::string_view name : {"%2 ", "%4", "%5"}) {
                const std::string renamed = std::string("%x") + std::to_string(loopIndex) + "_" + std::string(name.substr(1));
                for (size_t at = copy.find(name); at != std::string::npos; at = copy.find(name, at + renamed.size())) {
                    copy.replace(at, name.size(), renamed);
                }
            }
        }

        loops += copy;
    }

    text = program;
    const std::string_view marker = "%LOOPS%";
    text.replace(text.find(marker), marker.size(), loops);
}

}

// An accumulator fed by several updates folds the rows of each into one table: a dependent
// join feeds the one after it from each of its paths
class SeveralSinkUpdatesTest : public TuringTest {
protected:
    void initialize() override {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::nl::NL>();

        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void run(std::string_view program, std::string_view loop, size_t loopCount, Rows& rows) {
        std::string text;
        withLoops(program, loop, loopCount, text);

        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(text, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module) << text;

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        RowSink sink;
        LocalMemory memory;
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory, 7);
        interpreter.run();

        rows = sink.rows();
    }

    IRContext _context;
    std::unique_ptr<Graph> _graph;
};

TEST_F(SeveralSinkUpdatesTest, sortsTheRowsOfEveryCollect) {
    Rows once;
    run(SORT_PROGRAM, SORT_LOOP, 1, once);

    Rows twice;
    run(SORT_PROGRAM, SORT_LOOP, 2, twice);

    Rows expected;
    for (const Row& row : once) {
        expected.push_back(row);
        expected.push_back(row);
    }

    ASSERT_FALSE(once.empty());
    EXPECT_EQ(twice, expected);
}

TEST_F(SeveralSinkUpdatesTest, foldsTheRowsOfEveryUpdateIntoOneGroup) {
    Rows once;
    run(GROUP_PROGRAM, GROUP_LOOP, 1, once);

    Rows twice;
    run(GROUP_PROGRAM, GROUP_LOOP, 2, twice);

    Rows expected;
    for (const Row& row : once) {
        expected.push_back(Row {row[0], std::to_string(2 * std::stoull(row[1]))});
    }

    ASSERT_FALSE(once.empty());
    EXPECT_EQ(twice, expected);
}

TEST_F(SeveralSinkUpdatesTest, collectsTheValuesOfEveryUpdateInTheirOrder) {
    Rows once;
    run(COLLECT_PROGRAM, COLLECT_LOOP, 1, once);

    Rows twice;
    run(COLLECT_PROGRAM, COLLECT_LOOP, 2, twice);

    Rows expected;
    for (const Row& row : once) {
        const std::string values = row[1].substr(1, row[1].size() - 2);
        expected.push_back(Row {row[0], "[" + values + ", " + values + "]"});
    }

    ASSERT_FALSE(once.empty());
    EXPECT_EQ(twice, expected);
}
