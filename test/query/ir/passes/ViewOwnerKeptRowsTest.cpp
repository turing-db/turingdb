#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <set>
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

constexpr std::string_view STRING = "!nl.chunk<!storage.nullable<!storage.string>>";
constexpr std::string_view STRINGS = "!nl.chunk<!storage.list<!storage.string>>";
constexpr std::string_view SLICED_STRINGS = "!nl.chunk<!storage.nullable<!storage.list<!storage.string>>>";

// An op in a loop inside the one whose sort collects its result. The sort reads that result
// after the inner loop has run all its steps: a view of bytes the outer loop built is kept as it
// is, and bytes the inner loop built are copied.
struct KeptOp {
    std::string_view _name;
    std::string _body;
    std::string _type;
    std::string_view _key {"%upper"};
};

void keptOps(std::vector<KeptOp>& ops) {
    const std::string string(STRING);
    const std::string strings(STRINGS);
    const std::string integer = "!nl.chunk<!storage.nullable<i64>>";

    const std::string one = "      %one = nl.constant(1 : i64)\n"
                            "      %start = nl.broadcast_constant %one, %upper : (!nl.chunk<i64>, " + string + ") -> " + integer + "\n";

    ops.push_back(KeptOp {"nl.gather",
                          "      %tags = nl.row_tags %upper : " + string + "\n"
                          "      %kept = nl.gather %tags, (%upper) : (!nl.chunk<ui64>, " + string + ") -> " + string + "\n",
                          string});
    ops.push_back(KeptOp {"nl.substring",
                          one + "      %kept = nl.substring %upper, %start : (" + string + ", " + integer + ") -> " + string + "\n",
                          string});
    ops.push_back(KeptOp {"nl.left",
                          one + "      %kept = nl.left %upper, %start : (" + string + ", " + integer + ") -> " + string + "\n",
                          string});
    ops.push_back(KeptOp {"nl.right",
                          one + "      %kept = nl.right %upper, %start : (" + string + ", " + integer + ") -> " + string + "\n",
                          string});
    ops.push_back(KeptOp {"nl.trim",
                          "      %kept = nl.trim %upper : (" + string + ") -> " + string + "\n",
                          string});
    ops.push_back(KeptOp {"nl.ltrim",
                          "      %kept = nl.ltrim %upper : (" + string + ") -> " + string + "\n",
                          string});
    ops.push_back(KeptOp {"nl.rtrim",
                          "      %kept = nl.rtrim %upper : (" + string + ") -> " + string + "\n",
                          string});
    ops.push_back(KeptOp {"nl.to_upper of the inner loop",
                          "      %otherNames = nl.get_node_properties(%q, %nameType) : " + string + "\n"
                          "      %kept = nl.to_upper %otherNames : (" + string + ") -> " + string + "\n",
                          string,
                          "%kept"});

    const std::string slicedStrings(SLICED_STRINGS);
    ops.push_back(KeptOp {"nl.list_slice",
                          one + "      %kept = nl.list_slice(%list, from %start) : (" + strings + ", " + integer + ") -> " + slicedStrings + "\n",
                          slicedStrings});
}

std::string programOf(const KeptOp& op) {
    const std::string string(STRING);
    const std::string strings(STRINGS);

    return "func.func @main() {\n"
           "  %nameType = nl.get_property_type(\"name\")\n"
           "  %people = nl.scan_nodes_by_label([\"Person\"])\n"
           "  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
           "    %state = nl.sort_buffer keys [0] ascending [true]\n"
           "    %names = nl.get_node_properties(%p, %nameType) : " + string + "\n"
           "    %upper = nl.to_upper %names : (" + string + ") -> " + string + "\n"
           "    %list = nl.make_list(%upper) : (" + string + ") -> " + strings + "\n"
           "    %others = nl.scan_nodes_by_label([\"Person\"])\n"
           "    nl.for %q in %others : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
           + op._body +
           "      nl.sort_collect %state, (" + std::string(op._key) + ", %kept) : " + string + ", " + op._type + "\n"
           "    }\n"
           "    %sorted = nl.sort(%state) : !nl.iter<" + string + ", " + op._type + ">\n"
           "    nl.for %key, %row in %sorted : !nl.iter<" + string + ", " + op._type + "> {\n"
           "      nl.output(%key, %row) : " + string + ", " + op._type + "\n"
           "    }\n"
           "  }\n"
           "  func.return\n"
           "}\n";
}

class ViewOwnerKeptRowsTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void distinctRows(const std::string& programText, size_t chunkSize, std::set<Row>& rows) {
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

        const Rows& emitted = sink.rows();
        rows.insert(emitted.begin(), emitted.end());
    }

    std::unique_ptr<Graph> _graph;
};

}

TEST_F(ViewOwnerKeptRowsTest, aSortKeepsWhatEachOpViewsOfTheOuterLoop) {
    std::vector<KeptOp> ops;
    keptOps(ops);

    for (const KeptOp& op : ops) {
        SCOPED_TRACE(op._name);
        const std::string program = programOf(op);

        std::set<Row> expected;
        distinctRows(program, 65536, expected);
        ASSERT_EQ(expected.size(), 8u) << program;

        std::set<Row> rows;
        distinctRows(program, 2, rows);
        EXPECT_EQ(rows, expected) << program;
    }
}
