#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"
#include "llvm/Support/raw_ostream.h"

#include "Graph.h"
#include "IRContext.h"
#include "JobSystem.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

#include "DBDialect.h"
#include "DBLowering.h"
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

constexpr size_t STATION_COUNT = 5;
constexpr size_t DEPARTURE_COUNT = 30;
constexpr size_t PASSENGER_COUNT = 40;

constexpr std::string_view NODE = "!db.column<!storage.node_id>";
constexpr std::string_view INT = "!db.column<!storage.nullable<i64>>";
constexpr std::string_view FLAG = "!db.column<!storage.nullable<i1>>";
constexpr std::string_view BOOL = "!db.column<!storage.bool>";
constexpr std::string_view CELL = "!db.column<!storage.any>";
constexpr std::string_view EXACT = "!db.column<!storage.nullable<f64>>";
constexpr std::string_view TEXT = "!db.column<!storage.nullable<!storage.string>>";
constexpr std::string_view MAP = "!db.column<!storage.record<after: !storage.nullable<i64>, exact: !storage.nullable<f64>, text: !storage.nullable<!storage.string>>>";

// MATCH (p:Passenger)-[:AT]->(s:Station)-[:DEPARTS]->(d) WHERE <test> RETURN p, s, d, d.minute.
// The test reads the passenger's window, %after and %before, and the departure's %minute, %start,
// %end and %fixed, and names its answer %ok. %afterCell, %exactCell and %textCell hold the
// passenger's after as an integer, as a number and a half past it, and as text, each read back
// from a map as a tagged cell.
constexpr std::string_view CHAIN = R"mlir(
func.func @main() {
  %five = db.constant(5 : i64)
  %p = db.scan_nodes_by_label(["Passenger"]) : NODE
  %afterOfP = db.get_node_properties(%p, "after") : (NODE) -> INT
  %beforeOfP = db.get_node_properties(%p, "before") : (NODE) -> INT
  %exactOfP = db.get_node_properties(%p, "exact") : (NODE) -> EXACT
  %textOfP = db.get_node_properties(%p, "text") : (NODE) -> TEXT
  %held = db.make_map(%afterOfP, %exactOfP, %textOfP) keys ["after", "exact", "text"] : INT, EXACT, TEXT
  %afterCellOfP = db.static_map_key %held key "after" : (MAP) -> CELL
  %exactCellOfP = db.static_map_key %held key "exact" : (MAP) -> CELL
  %textCellOfP = db.static_map_key %held key "text" : (MAP) -> CELL
  %p1, %e1, %t1, %s, %after1, %before1, %afterCell1, %exactCell1, %textCell1 = db.get_out_edges_by_type(%p, ["AT"], {%afterOfP, %beforeOfP, %afterCellOfP, %exactCellOfP, %textCellOfP}) : (NODE, INT, INT, CELL, CELL, CELL) -> (NODE, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, NODE, INT, INT, CELL, CELL, CELL)
  %s2, %e2, %t2, %d, %p2, %after, %before, %afterCell, %exactCell, %textCell = db.get_out_edges_by_type(%s, ["DEPARTS"], {%p1, %after1, %before1, %afterCell1, %exactCell1, %textCell1}) : (NODE, NODE, INT, INT, CELL, CELL, CELL) -> (NODE, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, NODE, NODE, INT, INT, CELL, CELL, CELL)
  %minute = db.get_node_properties(%d, "minute") : (NODE) -> INT
  %start = db.get_node_properties(%d, "start") : (NODE) -> INT
  %end = db.get_node_properties(%d, "end") : (NODE) -> INT
  %fixed = db.get_node_properties(%d, "fixed") : (NODE) -> FLAG
TEST
  %kept:4 = db.filter(%ok, {%p2, %s2, %d, %minute}) : (MASK, NODE, NODE, NODE, INT) -> (NODE, NODE, NODE, INT)
  db.output(%kept#0, %kept#1, %kept#2, %kept#3) names ["p", "s", "d", "minute"] : NODE, NODE, NODE, INT
  return
}
)mlir";

// The same rows from a join of each passenger's station to its departures, the test its
// condition
constexpr std::string_view JOIN = R"mlir(
func.func @main() {
  %five = db.constant(5 : i64)
  %f = db.dependent_factor {
  ^bb0(%k: NODE):
    %k2, %e2, %t2, %d = db.get_out_edges_by_type(%k, ["DEPARTS"], {}) : (NODE) -> (NODE, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, NODE)
    %minute = db.get_node_properties(%d, "minute") : (NODE) -> INT
    %start = db.get_node_properties(%d, "start") : (NODE) -> INT
    %end = db.get_node_properties(%d, "end") : (NODE) -> INT
    %fixed = db.get_node_properties(%d, "fixed") : (NODE) -> FLAG
    db.yield %k2, %d, %minute, %start, %end, %fixed : NODE, NODE, INT, INT, INT, FLAG
  }
  %p = db.scan_nodes_by_label(["Passenger"]) : NODE
  %afterOfP = db.get_node_properties(%p, "after") : (NODE) -> INT
  %beforeOfP = db.get_node_properties(%p, "before") : (NODE) -> INT
  %exactOfP = db.get_node_properties(%p, "exact") : (NODE) -> EXACT
  %textOfP = db.get_node_properties(%p, "text") : (NODE) -> TEXT
  %held = db.make_map(%afterOfP, %exactOfP, %textOfP) keys ["after", "exact", "text"] : INT, EXACT, TEXT
  %afterCellOfP = db.static_map_key %held key "after" : (MAP) -> CELL
  %exactCellOfP = db.static_map_key %held key "exact" : (MAP) -> CELL
  %textCellOfP = db.static_map_key %held key "text" : (MAP) -> CELL
  %p1, %e1, %t1, %s, %after1, %before1, %afterCell1, %exactCell1, %textCell1 = db.get_out_edges_by_type(%p, ["AT"], {%afterOfP, %beforeOfP, %afterCellOfP, %exactCellOfP, %textCellOfP}) : (NODE, INT, INT, CELL, CELL, CELL) -> (NODE, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, NODE, INT, INT, CELL, CELL, CELL)
  %s2, %dOut, %minuteOut, %startOut, %endOut, %fixedOut, %p2 = db.dependent_join(%f, %s, {%p1}) where({%after1, %before1, %afterCell1, %exactCell1, %textCell1}) {
  ^bb0(%d: NODE, %minute: INT, %start: INT, %end: INT, %fixed: FLAG, %after: INT, %before: INT, %afterCell: CELL, %exactCell: CELL, %textCell: CELL):
TEST
    db.yield %ok : MASK
  } : (!db.dependent_factor, NODE, NODE, INT, INT, CELL, CELL, CELL) -> (NODE, NODE, INT, INT, INT, FLAG, NODE)
  db.output(%p2, %s2, %dOut, %minuteOut) names ["p", "s", "d", "minute"] : NODE, NODE, NODE, INT
  return
}
)mlir";

constexpr std::string_view WINDOW =
    "  %ok = db.lazy_case({%after, %before, %minute, %start, %end, %fixed}) {\n"
    "  ^bb0(%a: INT, %b: INT, %m: INT, %st: INT, %en: INT, %fx: FLAG):\n"
    "    db.case_yield %fx : FLAG\n"
    "  }, {\n"
    "  ^bb0(%a: INT, %b: INT, %m: INT, %st: INT, %en: INT, %fx: FLAG):\n"
    "    %opens = db.gt %b, %st : (INT, INT) -> BOOL\n"
    "    %closes = db.lt %a, %en : (INT, INT) -> BOOL\n"
    "    %overlaps = db.and %opens, %closes : (BOOL, BOOL) -> BOOL\n"
    "    db.case_yield %overlaps : BOOL\n"
    "  }, {\n"
    "  ^bb0(%a: INT, %b: INT, %m: INT, %st: INT, %en: INT, %fx: FLAG):\n"
    "    %late = db.gte %b, %m : (INT, INT) -> BOOL\n"
    "    %early = db.gte %m, %a : (INT, INT) -> BOOL\n"
    "    %within = db.and %late, %early : (BOOL, BOOL) -> BOOL\n"
    "    db.case_yield %within : BOOL\n"
    "  } : (INT, INT, INT, INT, INT, FLAG) -> FLAG\n";

void replaceAll(std::string& text, std::string_view from, std::string_view to) {
    for (size_t position = text.find(from); position != std::string::npos; position = text.find(from, position + to.size())) {
        text.replace(position, from.size(), to);
    }
}

}

// A db.dependent_join with a condition against the chain and the filter it stands for: the same
// rows in the same order, whether the join keeps its factor's rows or runs its chain.
class DependentJoinConditionTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();

        JobSystem jobSystem;
        jobSystem.init();

        GraphWriter writer(_graph.get(), &jobSystem);

        std::vector<NodeID> stations;
        for (size_t station = 0; station < STATION_COUNT; station++) {
            const NodeID stationID = writer.addNode({"Station"});
            stations.push_back(stationID);

            for (size_t departure = 0; departure < DEPARTURE_COUNT; departure++) {
                const int64_t minute = static_cast<int64_t>(10 * departure + station);
                const NodeID departureID = writer.addNode({"Departure"});

                if (departure % 7 != 3) {
                    writer.addNodeProperty<types::Int64>(departureID, "minute", static_cast<int64_t>(minute));
                }

                writer.addNodeProperty<types::Int64>(departureID, "start", minute - 5);

                if (departure % 5 != 4) {
                    writer.addNodeProperty<types::Int64>(departureID, "end", minute + 15);
                }

                if (departure % 3 != 2) {
                    writer.addNodeProperty<types::Bool>(departureID, "fixed", departure % 3 == 0);
                }

                writer.addEdge("DEPARTS", stationID, departureID);
            }
        }

        for (size_t passenger = 0; passenger < PASSENGER_COUNT; passenger++) {
            const int64_t after = static_cast<int64_t>(7 * passenger);
            const NodeID passengerID = writer.addNode({"Passenger"});

            if (passenger % 11 != 5) {
                writer.addNodeProperty<types::Int64>(passengerID, "after", static_cast<int64_t>(after));
            }

            if (passenger % 13 != 7) {
                writer.addNodeProperty<types::Int64>(passengerID, "before", after + 60);
            }

            writer.addNodeProperty<types::Double>(passengerID, "exact", static_cast<double>(after) + 0.5);
            writer.addNodeProperty<types::String>(passengerID, "text", std::to_string(after));

            writer.addEdge("AT", passengerID, stations[passenger % STATION_COUNT]);
        }

        writer.submit();
    }

    static void writeProgram(std::string_view form, std::string_view test, std::string_view mask, std::string& program) {
        program = form;
        replaceAll(program, "TEST", test);
        replaceAll(program, "MASK", mask);
        replaceAll(program, "NODE", NODE);
        replaceAll(program, "INT", INT);
        replaceAll(program, "FLAG", FLAG);
        replaceAll(program, "BOOL", BOOL);
        replaceAll(program, "CELL", CELL);
        replaceAll(program, "EXACT", EXACT);
        replaceAll(program, "TEXT", TEXT);
        replaceAll(program, "MAP", MAP);
    }

    void run(std::string_view programText, size_t chunkSize, const NLDependentJoinSettings& settings, NLOutputSink& sink) {
        lower(programText, nullptr, &sink, chunkSize, settings);
    }

    void lower(std::string_view programText, std::string* printed, NLOutputSink* sink, size_t chunkSize, const NLDependentJoinSettings& settings) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();

        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::db::DB>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> dbModule = mlir::parseSourceString<mlir::ModuleOp>(programText, parserConfig);
        ASSERT_TRUE(dbModule) << programText;

        const mlir::func::FuncOp dbFunction = dbModule->lookupSymbol<mlir::func::FuncOp>("main");
        ASSERT_TRUE(dbFunction);

        mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(mlir::UnknownLoc::get(&context));
        DBLowering lowering(&context, &view);
        lowering.lower(dbFunction, *nlModule);

        if (printed) {
            llvm::raw_string_ostream stream(*printed);
            nlModule->print(stream);
        }

        if (sink) {
            LocalMemory memory;
            NLInterpreter interpreter(*nlModule, &view, sink, &memory, chunkSize);
            interpreter.setDependentJoinSettings(settings);
            interpreter.run();
        }
    }

    // Whether the probe of the join tests @param test itself, before it writes a pair
    bool testsInTheProbe(std::string_view test, std::string_view mask) {
        std::string join;
        writeProgram(JOIN, test, mask, join);

        std::string plan;
        lower(join, &plan, nullptr, 0, NLDependentJoinSettings());

        const size_t probe = plan.find("nl.dependent_probe");
        const size_t endOfLine = plan.find('\n', probe);

        return probe != std::string::npos && plan.substr(probe, endOfLine - probe).find(" where(") != std::string::npos;
    }

    static NLDependentJoinSettings keepingEveryRow() {
        NLDependentJoinSettings settings;
        settings._minHitRate = 0.0;
        return settings;
    }

    static NLDependentJoinSettings keepingNoRow() {
        NLDependentJoinSettings settings;
        settings._minHitRate = 2.0;
        return settings;
    }

    // The rows of the join against those of the chain, which must keep some pairs and drop some
    void expectRowsOfTheChain(std::string_view test, std::string_view mask) {
        std::string chain;
        std::string join;
        writeProgram(CHAIN, test, mask, chain);
        writeProgram(JOIN, test, mask, join);

        for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
            RowSink chainSink;
            run(chain, chunkSize, NLDependentJoinSettings(), chainSink);

            ASSERT_FALSE(chainSink.rows().empty()) << test;
            ASSERT_LT(chainSink.rows().size(), PASSENGER_COUNT * DEPARTURE_COUNT) << test;

            for (const NLDependentJoinSettings& settings : {NLDependentJoinSettings(), keepingEveryRow(), keepingNoRow()}) {
                RowSink joinSink;
                run(join, chunkSize, settings, joinSink);

                EXPECT_EQ(joinSink.rows(), chainSink.rows()) << test << " at chunk size " << chunkSize
                                                             << ", minimum hit rate " << settings._minHitRate;
            }
        }
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(DependentJoinConditionTest, comparesAColumnOfTheRowWithOneOfTheFactor) {
    for (const std::string_view comparison : {"gt", "gte", "lt", "lte", "eq", "neq"}) {
        std::string test = "  %ok = db.";
        test += comparison;
        test += " %minute, %after : (INT, INT) -> BOOL\n";

        expectRowsOfTheChain(test, BOOL);
    }
}

TEST_F(DependentJoinConditionTest, comparesAColumnOfTheFactorWithOneOfTheRow) {
    for (const std::string_view comparison : {"gt", "gte", "lt", "lte", "eq", "neq"}) {
        std::string test = "  %ok = db.";
        test += comparison;
        test += " %before, %minute : (INT, INT) -> BOOL\n";

        expectRowsOfTheChain(test, BOOL);
    }
}

TEST_F(DependentJoinConditionTest, comparesACellOfTheRowHoldingAnInteger) {
    for (const std::string_view comparison : {"gt", "gte", "lt", "lte", "eq", "neq"}) {
        std::string test = "  %ok = db.";
        test += comparison;
        test += " %minute, %afterCell : (INT, CELL) -> BOOL\n";

        expectRowsOfTheChain(test, BOOL);
        EXPECT_TRUE(testsInTheProbe(test, BOOL)) << test;
    }
}

// No minute equals a number and a half, so the equality is left out: it keeps no pair
TEST_F(DependentJoinConditionTest, comparesACellOfTheRowHoldingADouble) {
    for (const std::string_view comparison : {"gt", "gte", "lt", "lte", "neq"}) {
        std::string test = "  %ok = db.";
        test += comparison;
        test += " %exactCell, %minute : (CELL, INT) -> BOOL\n";

        expectRowsOfTheChain(test, BOOL);
        EXPECT_TRUE(testsInTheProbe(test, BOOL)) << test;
    }
}

// A number and a text have no order, so no pair holds; they are unequal, so every pair with a
// minute holds
TEST_F(DependentJoinConditionTest, comparesACellOfTheRowHoldingText) {
    const std::string_view unequal = "  %ok = db.neq %minute, %textCell : (INT, CELL) -> BOOL\n";
    expectRowsOfTheChain(unequal, BOOL);
    EXPECT_TRUE(testsInTheProbe(unequal, BOOL));

    const std::string_view test =
        "  %later = db.gt %minute, %textCell : (INT, CELL) -> BOOL\n"
        "  %early = db.lt %minute, %after : (INT, INT) -> BOOL\n"
        "  %ok = db.or %later, %early : (BOOL, BOOL) -> BOOL\n";
    expectRowsOfTheChain(test, BOOL);
    EXPECT_TRUE(testsInTheProbe(test, BOOL));
}

TEST_F(DependentJoinConditionTest, testsInTheProbeWhatReadsTheTable) {
    EXPECT_TRUE(testsInTheProbe("  %ok = db.gte %minute, %after : (INT, INT) -> BOOL\n", BOOL));
    EXPECT_TRUE(testsInTheProbe("  %ok = db.lt %minute, %end : (INT, INT) -> BOOL\n", BOOL));
    EXPECT_TRUE(testsInTheProbe("  %ok = db.not %fixed : (FLAG) -> BOOL\n", BOOL));
    EXPECT_TRUE(testsInTheProbe(WINDOW, FLAG));
}

TEST_F(DependentJoinConditionTest, testsAfterTheProbeWhatItsProgramCannotRun) {
    EXPECT_FALSE(testsInTheProbe("  %ok = db.lt %after, %before : (INT, INT) -> BOOL\n", BOOL));

    const std::string_view computed =
        "  %later = db.add %minute, %five : (INT, !db.column<i64>) -> INT\n"
        "  %ok = db.gt %later, %before : (INT, INT) -> BOOL\n";
    EXPECT_FALSE(testsInTheProbe(computed, BOOL));
}

TEST_F(DependentJoinConditionTest, comparesTwoColumnsOfTheFactor) {
    expectRowsOfTheChain("  %ok = db.lt %minute, %end : (INT, INT) -> BOOL\n", BOOL);
}

TEST_F(DependentJoinConditionTest, comparesTwoColumnsOfTheRow) {
    expectRowsOfTheChain("  %ok = db.lt %after, %before : (INT, INT) -> BOOL\n", BOOL);
}

TEST_F(DependentJoinConditionTest, testsTheWindowOfAFixedOrATimedDeparture) {
    expectRowsOfTheChain(WINDOW, FLAG);
}

TEST_F(DependentJoinConditionTest, joinsTwoComparisonsWithAnd) {
    const std::string_view test =
        "  %late = db.gte %before, %minute : (INT, INT) -> BOOL\n"
        "  %early = db.gte %minute, %after : (INT, INT) -> BOOL\n"
        "  %ok = db.and %late, %early : (BOOL, BOOL) -> BOOL\n";

    expectRowsOfTheChain(test, BOOL);
}

TEST_F(DependentJoinConditionTest, joinsAComparisonAndAFlagWithOr) {
    const std::string_view test =
        "  %early = db.lt %minute, %after : (INT, INT) -> BOOL\n"
        "  %ok = db.or %early, %fixed : (BOOL, FLAG) -> BOOL\n";

    expectRowsOfTheChain(test, BOOL);
}

TEST_F(DependentJoinConditionTest, negatesAComparisonOverNulls) {
    const std::string_view test =
        "  %early = db.lt %minute, %after : (INT, INT) -> BOOL\n"
        "  %ok = db.not %early : (BOOL) -> BOOL\n";

    expectRowsOfTheChain(test, BOOL);
}

TEST_F(DependentJoinConditionTest, testsAFlagOfTheFactorAlone) {
    expectRowsOfTheChain("  %ok = db.not %fixed : (FLAG) -> BOOL\n", BOOL);
}

TEST_F(DependentJoinConditionTest, runsAConditionThatComputesBeforeItCompares) {
    const std::string_view test =
        "  %later = db.add %minute, %five : (INT, !db.column<i64>) -> INT\n"
        "  %ok = db.gt %later, %before : (INT, INT) -> BOOL\n";

    expectRowsOfTheChain(test, BOOL);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
