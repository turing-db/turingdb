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

// %L% is a chunk of lists of nodes and %H% a chunk of their handles; %RECORDS% the chunk of
// handles of records holding one in a field, and %MAPS% the maps built from those records
constexpr std::string_view TYPES[][2] = {
    {"%L%", "!nl.chunk<!storage.list<!storage.node_id>>"},
    {"%H%", "!nl.chunk<!storage.list_ref<!storage.list<!storage.node_id>>>"},
    {"%NH%", "!nl.chunk<!storage.nullable<!storage.list_ref<!storage.list<!storage.node_id>>>>"},
    {"%NL%", "!nl.chunk<!storage.nullable<!storage.list<!storage.node_id>>>"},
    {"%RECORDS%", "!nl.chunk<!storage.record_ref<!storage.record<path: !storage.nullable<!storage.list_ref<!storage.list<!storage.node_id>>>>>>"},
    {"%MAPS%", "!nl.chunk<!storage.record<path: !storage.nullable<!storage.list<!storage.node_id>>>>"},
};

// Per person p: [p] + [p, p] + [p], built from two lists named where they are
constexpr std::string_view JOINS_IN_THE_STEP = R"mlir(
func.func @main() {
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %one = nl.make_list(%p) : (!nl.chunk<!storage.node_id>) -> %L%
    %two = nl.make_list(%p, %p) : (!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>) -> %L%
    %a = nl.list_refs %one : %L%
    %b = nl.list_refs %two : %L%
    %ab = nl.join_lists %a, %b : %H%, %H%
    %aba = nl.join_lists %ab, %a : %H%, %H%
    %flat = nl.lay_out_lists %a : %H%
    %joined = nl.lay_out_lists %aba : %H%
    nl.output(%flat, %joined) : %L%, %L%
  }
  func.return
}
)mlir";

// The same joins kept by a row buffer past the steps that built them, then laid out
constexpr std::string_view JOINS_KEPT_BY_A_BUFFER = R"mlir(
func.func @main() {
  %state = nl.row_buffer
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %one = nl.make_list(%p) : (!nl.chunk<!storage.node_id>) -> %L%
    %two = nl.make_list(%p, %p) : (!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>) -> %L%
    %a = nl.list_refs %one : %L%
    %b = nl.list_refs %two : %L%
    %ab = nl.join_lists %a, %b : %H%, %H%
    %aba = nl.join_lists %ab, %a : %H%, %H%
    nl.row_collect %state, (%a, %aba) : %H%, %H%
  }
  %rows = nl.row_drain(%state) : !nl.iter<%H%, %H%>
  nl.for %a, %aba in %rows : !nl.iter<%H%, %H%> {
    %flat = nl.lay_out_lists %a : %H%
    %joined = nl.lay_out_lists %aba : %H%
    nl.output(%flat, %joined) : %L%, %L%
  }
  func.return
}
)mlir";

// A record keeping the join in a field, read back as a handle, joined again, and built as a map
constexpr std::string_view JOINS_KEPT_BY_A_RECORD = R"mlir(
func.func @main() {
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %one = nl.make_list(%p) : (!nl.chunk<!storage.node_id>) -> %L%
    %two = nl.make_list(%p, %p) : (!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>) -> %L%
    %a = nl.list_refs %one : %L%
    %b = nl.list_refs %two : %L%
    %ab = nl.join_lists %a, %b : %H%, %H%
    %nullable = nl.to_nullable %ab : (%H%) -> %NH%
    %records = nl.keep_records(%nullable) keys ["path"] : %NH%
    %path = nl.record_field %records key "path" : (%RECORDS%) -> %NH%
    %longer = nl.join_lists %path, %a : %NH%, %H%
    %joined = nl.lay_out_lists %longer : %NH%
    %maps = nl.record_to_map %records : (%RECORDS%) -> %MAPS%
    %made = nl.make_map(%longer) keys ["path"] : %NH%
    nl.output(%joined, %maps, %made) : %NL%, %MAPS%, %MAPS%
  }
  func.return
}
)mlir";

// Lists of handles turned into lists, joined and kept, checked against the same rows built
// with plain lists
class ListHandleOpsRunTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void run(std::string_view programText, size_t chunkSize, Rows& rows) {
        std::string program {programText};
        for (const auto& [name, type] : TYPES) {
            replaceAll(program, name, type);
        }

        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program, parserConfig);
        ASSERT_TRUE(module) << program;

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        RowSink sink;
        LocalMemory memory;
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory, chunkSize);
        interpreter.run();

        rows = sink.rows();
    }

    static void replaceAll(std::string& text, std::string_view from, std::string_view to) {
        for (size_t position = text.find(from); position != std::string::npos; position = text.find(from, position + to.size())) {
            text.replace(position, from.size(), to);
        }
    }

    // Per person p, in scan order, the plain lists [p], [p, p, p] and [p, p, p, p]
    void plainLists(Rows& rows) {
        run(R"mlir(
func.func @main() {
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %one = nl.make_list(%p) : (!nl.chunk<!storage.node_id>) -> %L%
    %three = nl.make_list(%p, %p, %p) : (!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>) -> %L%
    %four = nl.make_list(%p, %p, %p, %p) : (!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>) -> %L%
    nl.output(%one, %three, %four) : %L%, %L%, %L%
  }
  func.return
}
)mlir", 65536, rows);
    }

    std::unique_ptr<Graph> _graph;
};

}

TEST_F(ListHandleOpsRunTest, laysOutWhatItJoinedInTheStep) {
    Rows lists;
    plainLists(lists);
    ASSERT_FALSE(lists.empty());

    Rows expected;
    for (const Row& row : lists) {
        expected.push_back(Row {row[0], row[2]});
    }

    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        SCOPED_TRACE(chunkSize);

        Rows rows;
        run(JOINS_IN_THE_STEP, chunkSize, rows);
        EXPECT_EQ(rows, expected);
    }
}

TEST_F(ListHandleOpsRunTest, laysOutWhatABufferKeptPastItsStep) {
    Rows lists;
    plainLists(lists);

    Rows expected;
    for (const Row& row : lists) {
        expected.push_back(Row {row[0], row[2]});
    }

    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        SCOPED_TRACE(chunkSize);

        Rows rows;
        run(JOINS_KEPT_BY_A_BUFFER, chunkSize, rows);
        EXPECT_EQ(rows, expected);
    }
}

TEST_F(ListHandleOpsRunTest, readsAndBuildsTheListARecordKeeps) {
    Rows lists;
    plainLists(lists);

    Rows expected;
    for (const Row& row : lists) {
        expected.push_back(Row {row[2], "{path: " + row[1] + "}", "{path: " + row[2] + "}"});
    }

    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        SCOPED_TRACE(chunkSize);

        Rows rows;
        run(JOINS_KEPT_BY_A_RECORD, chunkSize, rows);
        EXPECT_EQ(rows, expected);
    }
}
