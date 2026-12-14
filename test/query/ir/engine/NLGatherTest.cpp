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

// Each out-edge with its source written twice: the hop's own column, and %AGAIN%. The hop
// carries the tag of its source rows, not the column.
constexpr std::string_view EDGES_PROGRAM = R"mlir(
func.func @main() {
  %sources = nl.scan_nodes()
  nl.for %source in %sources : !nl.iter<!nl.chunk<!storage.node_id>> {
    %tag = nl.row_tags %source : !nl.chunk<!storage.node_id>
    %edges = nl.get_out_edges(%source, {%tag}) : !nl.chunk<ui64>
    nl.for %from, %edge, %type, %far, %position in %edges : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>, !nl.chunk<ui64>> {
      %GATHER%
      nl.output(%from, %AGAIN%, %far) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>
    }
  }
  func.return
}
)mlir";

constexpr std::string_view GATHER = "%again, %tagAgain = nl.gather %position, (%source, %tag) : (!nl.chunk<ui64>, !nl.chunk<!storage.node_id>, !nl.chunk<ui64>) -> (!nl.chunk<!storage.node_id>, !nl.chunk<ui64>)";

}

// nl.gather fetches, for the rows an op made, the rows of columns that op did not carry: the
// op carries the tag numbering its input rows, and the tag names the row to fetch
class NLGatherTest : public TuringTest {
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

    static void carriedProgram(std::string& text) {
        text = EDGES_PROGRAM;
        replace(text, "%GATHER%", "");
        replace(text, "%AGAIN%", "%from");
    }

    static void gatheredProgram(std::string& text) {
        text = EDGES_PROGRAM;
        replace(text, "%GATHER%", GATHER);
        replace(text, "%AGAIN%", "%again");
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

TEST_F(NLGatherTest, printsWhatItParses) {
    std::string text;
    gatheredProgram(text);

    std::string printed;
    print(text, printed);

    std::string printedAgain;
    print(printed, printedAgain);

    EXPECT_EQ(printed, printedAgain);
    EXPECT_NE(printed.find("= nl.gather %"), std::string::npos) << printed;
}

TEST_F(NLGatherTest, fetchesTheRowsACarriedTagNames) {
    std::string carried;
    carriedProgram(carried);

    std::string gathered;
    gatheredProgram(gathered);

    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        RowSink carriedSink;
        run(carried, chunkSize, carriedSink);

        RowSink gatheredSink;
        run(gathered, chunkSize, gatheredSink);

        ASSERT_FALSE(carriedSink.rows().empty());
        EXPECT_EQ(gatheredSink.rows(), carriedSink.rows()) << "chunk size " << chunkSize;
    }
}

TEST_F(NLGatherTest, rejectsAResultOfAnotherTypeThanItsColumn) {
    std::string text;
    gatheredProgram(text);
    replace(text, "-> (!nl.chunk<!storage.node_id>, !nl.chunk<ui64>)", "-> (!nl.chunk<!storage.edge_id>, !nl.chunk<ui64>)");
    replace(text, "nl.output(%from, %again, %far)", "nl.output(%from, %from, %far)");

    EXPECT_FALSE(verifies(text));
    EXPECT_NE(_diagnostic.find("expects each result to hold the type of its column"), std::string::npos) << _diagnostic;
}

TEST_F(NLGatherTest, rejectsPositionsThatAreNotATag) {
    std::string text;
    gatheredProgram(text);
    replace(text, "nl.gather %position, (%source, %tag) : (!nl.chunk<ui64>,", "nl.gather %from, (%source, %tag) : (!nl.chunk<!storage.node_id>,");

    EXPECT_FALSE(verifies(text));
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
