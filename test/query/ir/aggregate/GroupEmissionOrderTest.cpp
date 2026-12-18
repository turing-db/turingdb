#include <gtest/gtest.h>

#include <stddef.h>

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
constexpr std::string_view COUNT = "!nl.chunk<ui64>";
constexpr std::string_view NAMES = "!nl.chunk<!storage.list<!storage.string>>";

enum class Feed {
    InScanOrder,
    InTwoRuns,
    InTwoRunsByTag,
};

// A sink fed the Persons of each step as @param feed says. In two runs, the ones who are not
// French come first and the French last: Remy, Adam, Maxime and Luc lead the scan.
// @param buffer and @param update name the sink's ops, @param key the property it groups by,
// of type @param keyType, and @param drainOp the drain of its groups, of type @param drainedType.
std::string personsInto(std::string_view buffer,
                        std::string_view update,
                        std::string_view stateType,
                        std::string_view key,
                        std::string_view keyType,
                        std::string_view drainOp,
                        std::string_view drainedType,
                        Feed feed) {
    const std::string name(NAME);
    const std::string age(AGE);
    const std::string tag(TAG);
    const std::string keyed(keyType);
    const std::string keyName(key);
    const std::string updateOp(update);
    const std::string drained = keyed + ", " + std::string(drainedType);
    const bool byTag = feed == Feed::InTwoRunsByTag;

    std::string program = "func.func @main() {\n"
                          "  %buf = " + std::string(buffer) + (byTag ? " tagged" : "") + "\n"
                          "  %frenchType = nl.get_property_type(\"isFrench\")\n"
                          "  %nameType = nl.get_property_type(\"name\")\n"
                          "  %ageType = nl.get_property_type(\"age\")\n"
                          "  %persons = nl.scan_nodes_by_label([\"Person\"])\n"
                          "  nl.for %a in %persons : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
                          "    %tag = nl.row_tags %a : !nl.chunk<!storage.node_id>\n"
                          "    %french = nl.get_node_properties(%a, %frenchType) : !nl.chunk<!storage.nullable<i1>>\n"
                          "    %name = nl.get_node_properties(%a, %nameType) : " + name + "\n"
                          "    %age = nl.get_node_properties(%a, %ageType) : " + age + "\n";

    if (feed == Feed::InScanOrder) {
        program += "    " + updateOp + " %buf, (%" + keyName + ", %name) : " + keyed + ", " + name + "\n";
    } else {
        const std::string tagOf = byTag ? "tag %otherTag, " : "";
        const std::string tagOfFrench = byTag ? "tag %frenchTag, " : "";

        program += "    %other = nl.is_not_true %french : (!nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.bool>\n"
                   "    %other_age, %otherTag, %other_name = nl.filter %other, (%age, %tag, %name) : (!nl.chunk<!storage.bool>, " + age + ", " + tag + ", " + name + ") -> (" + age + ", " + tag + ", " + name + ")\n"
                   "    %french_age, %frenchTag, %french_name = nl.filter %french, (%age, %tag, %name) : (!nl.chunk<!storage.nullable<i1>>, " + age + ", " + tag + ", " + name + ") -> (" + age + ", " + tag + ", " + name + ")\n"
                   "    " + updateOp + " %buf, " + tagOf + "(%other_" + keyName + ", %other_name) : " + keyed + ", " + name + "\n"
                   "    " + updateOp + " %buf, " + tagOfFrench + "(%french_" + keyName + ", %french_name) : " + keyed + ", " + name + "\n";
        if (byTag) {
            program += "    nl.restore_step_order(%buf) : " + std::string(stateType) + "\n";
        }
    }

    program += "  }\n"
               "  %drained = " + std::string(drainOp) + "(%buf) : !nl.iter<" + drained + ">\n"
               "  nl.for %key, %value in %drained : !nl.iter<" + drained + "> {\n"
               "    nl.output(%key, %value) : " + drained + "\n"
               "  }\n"
               "  func.return\n"
               "}\n";

    return program;
}

std::string countsBy(std::string_view key, std::string_view keyType, Feed feed) {
    return personsInto("nl.group_aggregate_buffer keys 1 aggregates [count]",
                       "nl.group_aggregate_update",
                       "!nl.group_aggregate_state",
                       key,
                       keyType,
                       "nl.group_aggregate",
                       COUNT,
                       feed);
}

std::string namesBy(std::string_view key, std::string_view keyType, Feed feed) {
    return personsInto("nl.collect_buffer keys 1",
                       "nl.collect_update",
                       "!nl.collect_state",
                       key,
                       keyType,
                       "nl.collect",
                       NAMES,
                       feed);
}

}

// A grouped sink fed the rows of a step out of the order of their row tags emits the groups
// the step made in the order the tags make them in, once nl.restore_step_order ends the step:
// the order of a sink fed the same rows in tag order
class GroupEmissionOrderTest : public TuringTest {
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

    void expectTheOrderOfTheScan(const std::string& byTag, const std::string& inScanOrder) {
        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, size_t {7}, size_t {65536}}) {
            Rows rows;
            run(byTag, chunkSize, rows);

            Rows expected;
            run(inScanOrder, chunkSize, expected);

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

TEST_F(GroupEmissionOrderTest, emitsTheGroupsOfACountInTheOrderOfTheScan) {
    expectTheOrderOfTheScan(countsBy("name", NAME, Feed::InTwoRunsByTag), countsBy("name", NAME, Feed::InScanOrder));
    expectTheOrderOfTheScan(countsBy("age", AGE, Feed::InTwoRunsByTag), countsBy("age", AGE, Feed::InScanOrder));
}

TEST_F(GroupEmissionOrderTest, emitsTheGroupsOfACollectInTheOrderOfTheScan) {
    expectTheOrderOfTheScan(namesBy("name", NAME, Feed::InTwoRunsByTag), namesBy("name", NAME, Feed::InScanOrder));
    expectTheOrderOfTheScan(namesBy("age", AGE, Feed::InTwoRunsByTag), namesBy("age", AGE, Feed::InScanOrder));
}

TEST_F(GroupEmissionOrderTest, emitsTheGroupsInTheOrderTheyComeWithoutTheTags) {
    Rows rows;
    run(countsBy("name", NAME, Feed::InTwoRuns), 65536, rows);

    Rows scanned;
    run(countsBy("name", NAME, Feed::InScanOrder), 65536, scanned);

    EXPECT_NE(rows, scanned);
}

TEST_F(GroupEmissionOrderTest, takesRowTagsBesideAggregatesThatFoldInAnyOrder) {
    const std::string tag(TAG);
    const std::string name(NAME);
    const auto groupedBeside = [&](std::string_view kind, std::string_view valueType) {
        const std::string value = "!nl.chunk<!storage.nullable<" + std::string(valueType) + ">>";
        return "func.func @main(%tag: " + tag + ", %name: " + name + ", %value: " + value + ") {\n"
               "  %buf = nl.group_aggregate_buffer keys 1 aggregates [" + std::string(kind) + "] tagged\n"
               "  nl.group_aggregate_update %buf, tag %tag, (%name, %value) : " + name + ", " + value + "\n"
               "  nl.restore_step_order(%buf) : !nl.group_aggregate_state\n"
               "  func.return\n"
               "}\n";
    };

    EXPECT_TRUE(verifies(groupedBeside("count", "f64")));
    EXPECT_TRUE(verifies(groupedBeside("sum", "i64")));
    EXPECT_TRUE(verifies(groupedBeside("min", "!storage.datetime")));
    EXPECT_FALSE(verifies(groupedBeside("max", "f64")));
    EXPECT_FALSE(verifies(groupedBeside("avg", "i64")));
    EXPECT_FALSE(verifies(groupedBeside("stdev", "f64")));
}
