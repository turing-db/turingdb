#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/Parser/Parser.h"
#include "llvm/Support/raw_ostream.h"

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

// Each node, then the node at the end of each of its out-edges: two loops hand their rows to
// one output, the first written out and the second through the subroutine or written out too
constexpr std::string_view TWO_LOOPS_PROGRAM = R"mlir(
func.func @main() {
  %SUBROUTINE%
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    %FIRST%
  }
  %sources = nl.scan_nodes()
  nl.for %source in %sources : !nl.iter<!nl.chunk<!storage.node_id>> {
    %edges = nl.get_out_edges(%source, {})
    nl.for %from, %edge, %type, %far in %edges : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>> {
      %SECOND%
    }
  }
  func.return
}
)mlir";

constexpr std::string_view SUBROUTINE = R"mlir(%rows = nl.subroutine (%row: !nl.chunk<!storage.node_id>) {
    nl.output(%row) : !nl.chunk<!storage.node_id>
  })mlir";

// A subroutine of two arguments, run with one chunk bound to both, and the caller's own output
// of that chunk after the run
constexpr std::string_view SAME_CHUNK_TWICE_PROGRAM = R"mlir(
func.func @main() {
  %pairs = nl.subroutine (%left: !nl.chunk<!storage.node_id>, %right: !nl.chunk<!storage.node_id>) {
    nl.output(%left, %right) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>
  }
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    nl.call %pairs(%node, %node) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>
    nl.output(%node, %node) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>
  }
  func.return
}
)mlir";

// Each node once, then the node at the end of each out-edge twice: one subroutine hands its
// rows to the subroutine each call passes it, the first writing a row once, the second twice
constexpr std::string_view PASSED_SUBROUTINE_PROGRAM = R"mlir(
func.func @main() {
  %once = nl.subroutine (%row: !nl.chunk<!storage.node_id>) {
    nl.output(%row) : !nl.chunk<!storage.node_id>
  }
  %twice = nl.subroutine (%row: !nl.chunk<!storage.node_id>) {
    nl.output(%row) : !nl.chunk<!storage.node_id>
    nl.output(%row) : !nl.chunk<!storage.node_id>
  }
  %hand = nl.subroutine (%rows: !nl.chunk<!storage.node_id>, %then: !nl.subroutine<!nl.chunk<!storage.node_id>>) {
    nl.call %then(%rows) : !nl.chunk<!storage.node_id>
  }
  %nodes = nl.scan_nodes()
  nl.for %node in %nodes : !nl.iter<!nl.chunk<!storage.node_id>> {
    nl.call %hand(%node, %once) : !nl.chunk<!storage.node_id>, !nl.subroutine<!nl.chunk<!storage.node_id>>
  }
  %sources = nl.scan_nodes()
  nl.for %source in %sources : !nl.iter<!nl.chunk<!storage.node_id>> {
    %edges = nl.get_out_edges(%source, {})
    nl.for %from, %edge, %type, %far in %edges : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>> {
      nl.call %hand(%far, %twice) : !nl.chunk<!storage.node_id>, !nl.subroutine<!nl.chunk<!storage.node_id>>
    }
  }
  func.return
}
)mlir";

constexpr size_t SIMPLEDB_NODE_COUNT = 18;

}

// An nl.subroutine holds ops written once, and each nl.call naming it runs them over the
// chunks it binds to their arguments: the rows come out as if the ops stood at every call
class NLSubroutineTest : public TuringTest {
protected:
    void initialize() override {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::nl::NL>();

        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    static void replace(std::string& text, std::string_view placeholder, std::string_view replacement) {
        text.replace(text.find(placeholder), placeholder.size(), replacement);
    }

    // The two loops with their output written at each, and with both running one subroutine
    static void inlinedProgram(std::string& text) {
        text = TWO_LOOPS_PROGRAM;
        replace(text, "%SUBROUTINE%", "");
        replace(text, "%FIRST%", "nl.output(%node) : !nl.chunk<!storage.node_id>");
        replace(text, "%SECOND%", "nl.output(%far) : !nl.chunk<!storage.node_id>");
    }

    static void calledProgram(std::string& text) {
        text = TWO_LOOPS_PROGRAM;
        replace(text, "%SUBROUTINE%", SUBROUTINE);
        replace(text, "%FIRST%", "nl.call %rows(%node) : !nl.chunk<!storage.node_id>");
        replace(text, "%SECOND%", "nl.call %rows(%far) : !nl.chunk<!storage.node_id>");
    }

    bool verifies(std::string_view text) {
        const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
            _diagnostic = diagnostic.str();
            return mlir::success();
        });

        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(text, mlir::ParserConfig(&_context));

        return static_cast<bool>(module);
    }

    void print(std::string_view text, std::string& printed) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(text, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module) << text;

        mlir::ModuleOp moduleOp = module.get();
        llvm::raw_string_ostream stream(printed);
        moduleOp.print(stream);
    }

    void run(std::string_view text, size_t chunkSize, RowSink& sink) {
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(text, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module) << text;

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        LocalMemory memory;
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory, chunkSize);
        interpreter.run();
    }

    IRContext _context;
    std::unique_ptr<Graph> _graph;
    std::string _diagnostic;
};

TEST_F(NLSubroutineTest, printsWhatItParses) {
    std::string text;
    calledProgram(text);

    std::string printed;
    print(text, printed);

    std::string printedAgain;
    print(printed, printedAgain);

    EXPECT_EQ(printed, printedAgain);
    EXPECT_NE(printed.find("= nl.subroutine (%"), std::string::npos) << printed;
    EXPECT_NE(printed.find("nl.call %"), std::string::npos) << printed;
    EXPECT_EQ(printed.find("nl.yield"), std::string::npos) << printed;
}

TEST_F(NLSubroutineTest, runsItsOpsOverTheChunksOfEachCall) {
    std::string inlined;
    inlinedProgram(inlined);

    std::string called;
    calledProgram(called);

    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        RowSink inlinedSink;
        run(inlined, chunkSize, inlinedSink);

        RowSink calledSink;
        run(called, chunkSize, calledSink);

        ASSERT_GT(inlinedSink.rows().size(), SIMPLEDB_NODE_COUNT);
        EXPECT_EQ(calledSink.rows(), inlinedSink.rows()) << "chunk size " << chunkSize;
    }
}

TEST_F(NLSubroutineTest, handsTheCallerItsChunkBackAndBindsOneChunkToTwoArguments) {
    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        RowSink sink;
        run(SAME_CHUNK_TWICE_PROGRAM, chunkSize, sink);

        Rows rows;
        sink.sortedRows(rows);

        ASSERT_EQ(rows.size(), 2 * SIMPLEDB_NODE_COUNT) << "chunk size " << chunkSize;
        for (const Row& row : rows) {
            ASSERT_EQ(row.size(), 2u);
            EXPECT_EQ(row[0], row[1]);
        }

        size_t rowsOfNodeNine = 0;
        for (const Row& row : rows) {
            if (row[0] == "9") {
                rowsOfNodeNine++;
            }
        }
        EXPECT_EQ(rowsOfNodeNine, 2u);
    }
}

TEST_F(NLSubroutineTest, runsTheSubroutineACallPassesIt) {
    std::string inlined;
    inlinedProgram(inlined);
    replace(inlined, "nl.output(%far) : !nl.chunk<!storage.node_id>", "nl.output(%far) : !nl.chunk<!storage.node_id>\n      nl.output(%far) : !nl.chunk<!storage.node_id>");

    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        RowSink inlinedSink;
        run(inlined, chunkSize, inlinedSink);

        RowSink passedSink;
        run(PASSED_SUBROUTINE_PROGRAM, chunkSize, passedSink);

        ASSERT_GT(inlinedSink.rows().size(), 2 * SIMPLEDB_NODE_COUNT);
        EXPECT_EQ(passedSink.rows(), inlinedSink.rows()) << "chunk size " << chunkSize;
    }

    std::string printed;
    print(PASSED_SUBROUTINE_PROGRAM, printed);

    std::string printedAgain;
    print(printed, printedAgain);

    EXPECT_EQ(printed, printedAgain);
    EXPECT_NE(printed.find(": !nl.subroutine<!nl.chunk<!storage.node_id>>) {"), std::string::npos) << printed;
}

TEST_F(NLSubroutineTest, rejectsACallPassingASubroutineOfOtherArguments) {
    std::string text(PASSED_SUBROUTINE_PROGRAM);
    replace(text, "%once = nl.subroutine (%row: !nl.chunk<!storage.node_id>) {\n    nl.output(%row) : !nl.chunk<!storage.node_id>", "%once = nl.subroutine (%row: !nl.chunk<!storage.node_id>, %other: !nl.chunk<!storage.node_id>) {\n    nl.output(%row) : !nl.chunk<!storage.node_id>");

    EXPECT_FALSE(verifies(text));
    EXPECT_NE(_diagnostic.find("expects different type than prior uses"), std::string::npos) << _diagnostic;
}

TEST_F(NLSubroutineTest, rejectsAnArgumentThatIsNeitherAChunkNorASubroutine) {
    std::string text;
    calledProgram(text);
    replace(text, "%rows = nl.subroutine (%row: !nl.chunk<!storage.node_id>) {", "%rows = nl.subroutine (%row: !nl.chunk<!storage.node_id>, %skipped: !nl.skip_state) {");
    replace(text, "nl.call %rows(%node) : !nl.chunk<!storage.node_id>", "");
    replace(text, "nl.call %rows(%far) : !nl.chunk<!storage.node_id>", "");

    EXPECT_FALSE(verifies(text));
    EXPECT_NE(_diagnostic.find("takes chunks, subroutines and limit counters as its arguments"), std::string::npos) << _diagnostic;
}

// The first 5 nodes that end an out-edge. The hop's loop and the ops that spend the budget are
// written where the scan is, or in a subroutine that takes the counter.
TEST_F(NLSubroutineTest, readsAndSpendsTheCounterACallPassesIt) {
    const std::string_view program = R"mlir(
func.func @main() {
  %budget = nl.limit(5)
  %SUBROUTINE%
  %sources = nl.scan_nodes()
  nl.for %source in %sources limit %budget : !nl.iter<!nl.chunk<!storage.node_id>> {
    %BODY%
  }
  func.return
}
)mlir";

    const std::string_view hop = R"mlir(%edges = nl.get_out_edges(%ROWS%, {})
    nl.for %from, %edge, %type, %far in %edges limit %COUNTER% : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>> {
      nl.limit_update %COUNTER%, %far : !nl.chunk<!storage.node_id>
      %kept = nl.limit_truncate %COUNTER%, (%far) : !nl.chunk<!storage.node_id>
      nl.output(%kept) : !nl.chunk<!storage.node_id>
    })mlir";

    const auto withHop = [&hop](std::string& text, std::string_view placeholder, std::string_view rows, std::string_view counter) {
        std::string lowered(hop);
        replace(lowered, "%ROWS%", rows);
        for (size_t use = 0; use < 3; use++) {
            replace(lowered, "%COUNTER%", counter);
        }
        replace(text, placeholder, lowered);
    };

    std::string inlined(program);
    replace(inlined, "%SUBROUTINE%", "");
    withHop(inlined, "%BODY%", "%source", "%budget");

    // The argument stands for %budget: a counter of its own would let every call write 5 rows
    std::string called(program);
    replace(called, "%SUBROUTINE%", "%walk = nl.subroutine (%rows: !nl.chunk<!storage.node_id>, %left: !nl.limit_state) {\n    %HOP%\n  }");
    withHop(called, "%HOP%", "%rows", "%left");
    replace(called, "%BODY%", "nl.call %walk(%source, %budget) : !nl.chunk<!storage.node_id>, !nl.limit_state");

    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        RowSink inlinedSink;
        run(inlined, chunkSize, inlinedSink);

        RowSink calledSink;
        run(called, chunkSize, calledSink);

        ASSERT_EQ(inlinedSink.rows().size(), 5u);
        EXPECT_EQ(calledSink.rows(), inlinedSink.rows()) << "chunk size " << chunkSize;
    }
}

TEST_F(NLSubroutineTest, rejectsACallBindingAnotherCountOfChunks) {
    std::string text;
    calledProgram(text);
    replace(text, "nl.call %rows(%far) : !nl.chunk<!storage.node_id>", "nl.call %rows(%far, %from) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>");

    EXPECT_FALSE(verifies(text));
    EXPECT_NE(_diagnostic.find("expects different type than prior uses"), std::string::npos) << _diagnostic;
}

TEST_F(NLSubroutineTest, rejectsACallBindingAChunkOfAnotherType) {
    std::string text;
    calledProgram(text);
    replace(text, "nl.call %rows(%far) : !nl.chunk<!storage.node_id>", "nl.call %rows(%edge) : !nl.chunk<!storage.edge_id>");

    EXPECT_FALSE(verifies(text));
    EXPECT_NE(_diagnostic.find("expects different type than prior uses"), std::string::npos) << _diagnostic;
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
