#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <string>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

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

#include "HeapSamplingSink.h"
#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t STATION_COUNT = 2000;
constexpr size_t DEPARTURE_COUNT = 100;
constexpr size_t HUB_COUNT = 10;
constexpr size_t MEGABYTE = 1024 * 1024;

// MATCH (s:Station)-->(d) RETURN s, d.minute, each station joined to its departures
const char* const departuresChain = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %s1, %e, %t, %d = db.get_out_edges(%s, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %minute = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  db.output(%s1, %minute) names ["s", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

const char* const departuresJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %minute = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %k1, %minute : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  }
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %k, %minute = db.dependent_join(%f, %s, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%k, %minute) names ["s", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// The departures of the 10 hub stations, each asked for once per departure, so a key repeats
const char* const departuresTwiceJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %minute = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %k1, %minute : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  }
  %s = db.scan_nodes_by_label(["Hub"]) : !db.column<!storage.node_id>
  %s1, %e, %t, %again = db.get_out_edges(%s, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k, %minute = db.dependent_join(%f, %s1, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%k, %minute) names ["s", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

const char* const departuresTwiceChain = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Hub"]) : !db.column<!storage.node_id>
  %s1, %e, %t, %again = db.get_out_edges(%s, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %t2, %d = db.get_out_edges(%s1, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %minute = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  db.output(%s2, %minute) names ["s", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

}

// A dependent join keeps the rows its factor makes, or runs the factor for each chunk's keys and
// keeps none: when nearly every row of a chunk brings a key no earlier chunk brought, or once
// its table holds its cap. Both are settings of the execution context, so each mode is forced
// here. Each of 2,000 stations has its own 100 departures, and the first 10 are hubs.
class DependentJoinBypassTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();

        JobSystem jobSystem;
        jobSystem.init();

        GraphWriter writer(_graph.get(), &jobSystem);
        for (size_t station = 0; station < STATION_COUNT; station++) {
            const NodeID stationID = station < HUB_COUNT ? writer.addNode({"Station", "Hub"}) : writer.addNode({"Station"});
            for (size_t departure = 0; departure < DEPARTURE_COUNT; departure++) {
                const NodeID departureID = writer.addNode({"Departure"});
                writer.addNodeProperty<types::Int64>(departureID, "minute", static_cast<int64_t>(departure));
                writer.addEdge("DEPARTS", stationID, departureID);
            }
        }

        writer.submit();
    }

    void runProgram(const char* programText, size_t chunkSize, const NLDependentJoinSettings& settings, NLOutputSink& sink) {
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
        ASSERT_TRUE(dbModule);

        const mlir::func::FuncOp dbFunction = dbModule->lookupSymbol<mlir::func::FuncOp>("main");
        ASSERT_TRUE(dbFunction);

        mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(mlir::UnknownLoc::get(&context));
        DBLowering lowering(&context, &view);
        lowering.lower(dbFunction, *nlModule);

        LocalMemory memory;
        NLInterpreter interpreter(*nlModule, &view, &sink, &memory, chunkSize);
        interpreter.setDependentJoinSettings(settings);
        interpreter.run();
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

    static NLDependentJoinSettings keepingNoCell() {
        NLDependentJoinSettings settings;
        settings._minHitRate = 0.0;
        settings._maxTableCells = 0;
        return settings;
    }

    void expectRowsOfTheChain(const char* chain, const char* join) {
        for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {64}, size_t {65536}}) {
            RowSink chainSink;
            runProgram(chain, chunkSize, NLDependentJoinSettings(), chainSink);
            ASSERT_FALSE(chainSink.rows().empty());

            for (const NLDependentJoinSettings& settings : {NLDependentJoinSettings(), keepingEveryRow(), keepingNoRow(), keepingNoCell()}) {
                RowSink joinSink;
                runProgram(join, chunkSize, settings, joinSink);

                EXPECT_EQ(joinSink.rows(), chainSink.rows()) << "at chunk size " << chunkSize
                                                             << ", minimum hit rate " << settings._minHitRate
                                                             << ", cap " << settings._maxTableCells;
            }
        }
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(DependentJoinBypassTest, returnsTheRowsOfTheChainInEveryMode) {
    expectRowsOfTheChain(departuresChain, departuresJoin);
}

TEST_F(DependentJoinBypassTest, returnsTheRowsOfTheChainWhenKeysRepeat) {
    expectRowsOfTheChain(departuresTwiceChain, departuresTwiceJoin);
}

// Kept, the table holds all 200,000 departures. Not kept, it holds one chunk's: 64 stations
TEST_F(DependentJoinBypassTest, holdsOneChunkOfRowsWhenItKeepsNone) {
    HeapSamplingSink keptSink;
    runProgram(departuresJoin, 64, keepingEveryRow(), keptSink);

    HeapSamplingSink bypassedSink;
    runProgram(departuresJoin, 64, keepingNoRow(), bypassedSink);

    EXPECT_EQ(keptSink.getRowCount(), STATION_COUNT * DEPARTURE_COUNT);
    EXPECT_EQ(bypassedSink.getRowCount(), STATION_COUNT * DEPARTURE_COUNT);
    EXPECT_LT(bypassedSink.getGrowth(), MEGABYTE) << "grew by " << bypassedSink.getGrowth();

    // mallinfo2 counts nothing under the sanitizers' allocator, where the kept table reads as 0
    const bool samplesTheHeap = keptSink.getGrowth() > 0;
    if (samplesTheHeap) {
        EXPECT_GT(keptSink.getGrowth(), 3 * MEGABYTE) << "grew by " << keptSink.getGrowth();
    }
}
