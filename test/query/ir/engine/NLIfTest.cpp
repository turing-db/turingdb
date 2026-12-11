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
#include "NLExecutionContext.h"
#include "NLInterpreter.h"
#include "StorageDialect.h"

#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// Each node twice, entered in one table: a chunk of the first pass meets keys it has never
// seen, and a chunk of the second pass keys the first numbered. The enter's choice picks the
// region that outputs the node.
constexpr std::string_view TWO_PASSES_PROGRAM = R"mlir(
func.func @main() {
  %table = nl.dependent_buffer keys 1
  %kept = nl.constant("kept" : !storage.string)
  %chain = nl.constant("chain" : !storage.string)
  %first = nl.scan_nodes()
  nl.for %node in %first : !nl.iter<!nl.chunk<!storage.node_id>> {
    %slots, %new, %keeps = nl.dependent_enter %table, (%node) : !nl.chunk<!storage.node_id>
    nl.if %keeps {
      nl.output(%node, %kept) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.string>
    } %ELSE%
  }
  %second = nl.scan_nodes()
  nl.for %node in %second : !nl.iter<!nl.chunk<!storage.node_id>> {
    %slots, %new, %keeps = nl.dependent_enter %table, (%node) : !nl.chunk<!storage.node_id>
    nl.if %keeps {
      nl.output(%node, %kept) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.string>
    } %ELSE%
  }
  func.return
}
)mlir";

constexpr std::string_view ELSE_REGION = R"mlir(else {
      nl.output(%node, %chain) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.string>
    })mlir";

constexpr size_t SIMPLEDB_NODE_COUNT = 18;

}

// An nl.if runs its then region on a step whose condition holds and its else region, when it
// has one, on a step whose condition does not
class NLIfTest : public TuringTest {
protected:
    void initialize() override {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::nl::NL>();

        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    static void program(std::string_view elseRegion, std::string& text) {
        text = TWO_PASSES_PROGRAM;
        for (size_t at = text.find("%ELSE%"); at != std::string::npos; at = text.find("%ELSE%")) {
            text.replace(at, std::string_view("%ELSE%").size(), elseRegion);
        }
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
        ASSERT_TRUE(module);

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        NLDependentJoinSettings settings;
        settings._minHitRate = 0.5;

        LocalMemory memory;
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory, chunkSize);
        interpreter.setDependentJoinSettings(settings);
        interpreter.run();
    }

    static void expectPasses(const Rows& rows, std::string_view firstPass, std::string_view secondPass) {
        ASSERT_EQ(rows.size(), 2 * SIMPLEDB_NODE_COUNT);

        for (size_t row = 0; row < rows.size(); row++) {
            const size_t node = row % SIMPLEDB_NODE_COUNT;
            const std::string_view region = row < SIMPLEDB_NODE_COUNT ? firstPass : secondPass;
            const Row expected {std::to_string(node), std::string(region)};
            EXPECT_EQ(rows[row], expected) << "row " << row;
        }
    }

    IRContext _context;
    std::unique_ptr<Graph> _graph;
    std::string _diagnostic;
};

TEST_F(NLIfTest, printsWhatItParses) {
    for (const std::string_view elseRegion : {ELSE_REGION, std::string_view()}) {
        std::string text;
        program(elseRegion, text);

        std::string printed;
        print(text, printed);

        std::string printedAgain;
        print(printed, printedAgain);

        EXPECT_EQ(printed, printedAgain);
        EXPECT_NE(printed.find("nl.if %"), std::string::npos) << printed;
        EXPECT_EQ(printed.find("} else {") != std::string::npos, !elseRegion.empty()) << printed;
        EXPECT_EQ(printed.find("nl.yield"), std::string::npos) << printed;
    }
}

TEST_F(NLIfTest, rejectsARegionTakingArguments) {
    std::string text;
    program(ELSE_REGION, text);

    const std::string_view from = "nl.if %keeps {\n      nl.output";
    text.replace(text.find(from), from.size(), "nl.if %keeps {\n    ^bb0(%row: !nl.chunk<!storage.node_id>):\n      nl.output");

    EXPECT_FALSE(verifies(text));
    EXPECT_NE(_diagnostic.find("region #0 should have no arguments"), std::string::npos) << _diagnostic;
}

TEST_F(NLIfTest, rejectsAConditionThatIsNotABoolean) {
    std::string text;
    program(ELSE_REGION, text);

    const std::string_view from = "nl.if %keeps";
    text.replace(text.find(from), from.size(), "nl.if %slots");

    EXPECT_FALSE(verifies(text));
    EXPECT_NE(_diagnostic.find("expects different type"), std::string::npos) << _diagnostic;
}

TEST_F(NLIfTest, runsTheRegionTheConditionPicks) {
    std::string text;
    program(ELSE_REGION, text);

    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        RowSink sink;
        run(text, chunkSize, sink);

        expectPasses(sink.rows(), "chain", "kept");
    }
}

TEST_F(NLIfTest, runsNothingWithoutAnElseRegion) {
    std::string text;
    program(std::string_view(), text);

    RowSink sink;
    run(text, 7, sink);

    ASSERT_EQ(sink.rows().size(), SIMPLEDB_NODE_COUNT);
    for (size_t node = 0; node < SIMPLEDB_NODE_COUNT; node++) {
        const Row expected {std::to_string(node), "kept"};
        EXPECT_EQ(sink.rows()[node], expected);
    }
}
