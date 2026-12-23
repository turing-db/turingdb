#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Parser/Parser.h"

#include "IRContext.h"
#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "NLTranslator.h"
#include "StorageDialect.h"

#include "Graph.h"
#include "SimpleGraph.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view NAME = "!nl.chunk<!storage.nullable<!storage.string>>";
constexpr std::string_view AGE = "!nl.chunk<!storage.nullable<i64>>";
constexpr std::string_view TAG = "!nl.chunk<ui64>";

// The Persons of a step reach the collect in two runs, the ones who are not French then the
// French: Remy, Adam, Maxime and Luc come first in the scan and last to the collect
std::string namesInTwoRuns(std::string_view keys, std::string_view restore) {
    const std::string name(NAME);
    const std::string age(AGE);
    const std::string tag(TAG);
    const std::string keyed = keys == "1" ? "%otherAge, " : "";
    const std::string keyedFrench = keys == "1" ? "%frenchAge, " : "";
    const std::string keyTypes = keys == "1" ? age + ", " : "";
    const std::string drainTypes = keys == "1" ? "!nl.chunk<!storage.nullable<i64>>, !nl.chunk<!storage.list<!storage.string>>"
                                               : "!nl.chunk<!storage.list<!storage.string>>";
    const std::string drainNames = keys == "1" ? "%groupAge, %names" : "%names";

    return "func.func @main() {\n"
           "  %buf = nl.collect_buffer keys " + std::string(keys) + " tagged\n"
           "  %frenchType = nl.get_property_type(\"isFrench\")\n"
           "  %nameType = nl.get_property_type(\"name\")\n"
           "  %ageType = nl.get_property_type(\"age\")\n"
           "  %persons = nl.scan_nodes_by_label([\"Person\"])\n"
           "  nl.for %a in %persons : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
           "    %tag = nl.row_tags %a : !nl.chunk<!storage.node_id>\n"
           "    %french = nl.get_node_properties(%a, %frenchType) : !nl.chunk<!storage.nullable<i1>>\n"
           "    %name = nl.get_node_properties(%a, %nameType) : " + name + "\n"
           "    %age = nl.get_node_properties(%a, %ageType) : " + age + "\n"
           "    %other = nl.is_not_true %french : (!nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.bool>\n"
           "    %otherAge, %otherTag, %otherName = nl.filter %other, (%age, %tag, %name) : (!nl.chunk<!storage.bool>, " + age + ", " + tag + ", " + name + ") -> (" + age + ", " + tag + ", " + name + ")\n"
           "    %frenchAge, %frenchTag, %frenchName = nl.filter %french, (%age, %tag, %name) : (!nl.chunk<!storage.nullable<i1>>, " + age + ", " + tag + ", " + name + ") -> (" + age + ", " + tag + ", " + name + ")\n"
           "    nl.collect_update %buf, tag %otherTag, (" + keyed + "%otherName) : " + keyTypes + name + "\n"
           "    nl.collect_update %buf, tag %frenchTag, (" + keyedFrench + "%frenchName) : " + keyTypes + name + "\n"
           + std::string(restore) +
           "  }\n"
           "  %groups = nl.collect(%buf) : !nl.iter<" + drainTypes + ">\n"
           "  nl.for " + drainNames + " in %groups : !nl.iter<" + drainTypes + "> {\n"
           "    nl.output(" + drainNames + ") : " + drainTypes + "\n"
           "  }\n"
           "  func.return\n"
           "}\n";
}

constexpr std::string_view RESTORES = "    nl.restore_step_order(%buf) : !nl.collect_state\n";

// A collect of names beside one aggregate of a column of @param valueType, its buffer declared
// by @param buffer
std::string collectBeside(std::string_view buffer, std::string_view valueType) {
    const std::string name(NAME);
    const std::string tag(TAG);
    const std::string value = "!nl.chunk<!storage.nullable<" + std::string(valueType) + ">>";

    return "func.func @main(%tag: " + tag + ", %name: " + name + ", %value: " + value + ") {\n"
           "  %buf = " + std::string(buffer) + "\n"
           "  nl.collect_update %buf, tag %tag, (%name, %value) : " + name + ", " + value + "\n"
           "  nl.restore_step_order(%buf) : !nl.collect_state\n"
           "  func.return\n"
           "}\n";
}

}

// A collect fed the rows of a step out of the order of their row tags lists each group's values
// in the order of the tags, once nl.restore_step_order ends the step. It takes the tags only
// where every kernel it runs gives one answer whatever the order of the rows.
class CollectTagMergeTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void run(const std::string& programText, size_t chunkSize, Rows& rows) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphView view = transaction.viewGraph();

        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, parserConfig);
        ASSERT_TRUE(module) << programText;

        NLProgram program;
        program.setChunkSize(chunkSize);

        LocalMemory memory;
        NLTranslator translator(&program, &memory, &view);
        translator.translate(module->lookupSymbol<mlir::func::FuncOp>("main"));

        RowSink sink;
        NLExecutor executor(&view, &program, &sink);
        executor.run();

        rows = sink.rows();
    }

    void expectAtEveryChunkSize(const std::string& programText, const Rows& expected) {
        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, size_t {7}, size_t {65536}}) {
            Rows rows;
            run(programText, chunkSize, rows);
            EXPECT_EQ(rows, expected) << "at chunk size " << chunkSize;
        }
    }

    bool verifies(const std::string& programText) {
        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ScopedDiagnosticHandler silent(&context, [](mlir::Diagnostic&) { return mlir::success(); });
        const mlir::ParserConfig parserConfig(&context);
        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, parserConfig);

        return static_cast<bool>(module);
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(CollectTagMergeTest, listsTheValuesOfOneGroupInTagOrder) {
    expectAtEveryChunkSize(namesInTwoRuns("0", RESTORES), {{"[Remy, Adam, Maxime, Luc, Martina, Suhas, Cyrus, Doruk]"}});
}

TEST_F(CollectTagMergeTest, listsTheValuesOfEachGroupInTagOrder) {
    Rows rows;
    run(namesInTwoRuns("1", RESTORES), 65536, rows);
    std::ranges::sort(rows);

    const Rows expected {{"32", "[Remy, Adam]"}, {"null", "[Maxime, Luc, Martina, Suhas, Cyrus, Doruk]"}};
    EXPECT_EQ(rows, expected);

    for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, size_t {7}}) {
        Rows chunked;
        run(namesInTwoRuns("1", RESTORES), chunkSize, chunked);
        std::ranges::sort(chunked);
        EXPECT_EQ(chunked, expected) << "at chunk size " << chunkSize;
    }
}

TEST_F(CollectTagMergeTest, listsTheValuesInArrivalOrderWithoutTheMerge) {
    Rows rows;
    run(namesInTwoRuns("0", ""), 65536, rows);

    const Rows expected {{"[Martina, Suhas, Cyrus, Doruk, Remy, Adam, Maxime, Luc]"}};
    EXPECT_EQ(rows, expected);
}

// A sum of durations totals 128 bits and tests the range once, at the emit, so it answers, or
// raises, the same for any order of its rows
TEST_F(CollectTagMergeTest, takesRowTagsBesideAnAggregateThatFoldsInAnyOrder) {
    EXPECT_TRUE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [min] tagged", "i64")));
    EXPECT_TRUE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [max] tagged", "!storage.string")));
    EXPECT_TRUE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [sum] tagged", "!storage.duration")));
    EXPECT_TRUE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [count] tagged", "f64")));
}

TEST_F(CollectTagMergeTest, takesNoRowTagsBesideAnAggregateThatDependsOnTheirOrder) {
    EXPECT_FALSE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [min] tagged", "f64")));
    EXPECT_FALSE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [max] tagged", "!storage.list<!storage.any>")));
    EXPECT_FALSE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [sum] tagged", "f64")));
    EXPECT_FALSE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [avg] tagged", "i64")));
    EXPECT_FALSE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [first] tagged", "i64")));
}

TEST_F(CollectTagMergeTest, takesNoRowTagsWhereItDedupesItsValues) {
    EXPECT_FALSE(verifies(collectBeside("nl.collect_buffer keys 0 aggregates [count] distinct [0] tagged", "i64")));
}

TEST_F(CollectTagMergeTest, restoresTheOrderOfATaggedStateOnly) {
    const std::string name(NAME);
    const std::string untagged = "func.func @main(%name: " + name + ") {\n"
                                 "  %buf = nl.collect_buffer keys 0\n"
                                 "  nl.collect_update %buf, (%name) : " + name + "\n"
                                 "  nl.restore_step_order(%buf) : !nl.collect_state\n"
                                 "  func.return\n"
                                 "}\n";
    EXPECT_FALSE(verifies(untagged));
}
