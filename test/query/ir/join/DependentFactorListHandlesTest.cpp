#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <string>
#include <string_view>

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

constexpr size_t STATION_COUNT = 500;
constexpr size_t DEPARTURE_COUNT = 20;
constexpr size_t DAY_COUNT = 3;

// MATCH (s:Station)-->(d), (:Day) RETURN s, [s] + [d, d]: each station's list of itself joined
// to each of its departures twice
constexpr std::string_view PATHS_CHAIN = R"mlir(
func.func @main() {
  %sd:2 = db.cross_product factor {
    %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
    db.yield %s : !db.column<!storage.node_id>
  } factor {
    %day = db.scan_nodes_by_label(["Day"]) : !db.column<!storage.node_id>
    db.yield %day : !db.column<!storage.node_id>
  }
  %head = db.make_list(%sd#0) : (!db.column<!storage.node_id>) -> !db.column<!storage.list<!storage.node_id>>
  %s1, %e, %t, %d, %head1 = db.get_out_edges(%sd#0, {%head}) : (!db.column<!storage.node_id>, !db.column<!storage.list<!storage.node_id>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.list<!storage.node_id>>)
  %pair = db.make_list(%d, %d) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.list<!storage.node_id>>
  %path = db.concat %head1, %pair : (!db.column<!storage.list<!storage.node_id>>, !db.column<!storage.list<!storage.node_id>>) -> !db.column<none>
  db.output(%s1, %path) names ["s", "path"] : !db.column<!storage.node_id>, !db.column<none>
  return
}
)mlir";

// The same rows with the departures in a dependent factor that yields each departure's pair as
// a list. The ops after the join run in a tail both paths call.
constexpr std::string_view PATHS_JOIN = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %pair = db.make_list(%d, %d) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.list<!storage.node_id>>
    db.yield %k1, %pair : !db.column<!storage.node_id>, !db.column<!storage.list<!storage.node_id>>
  }
  %sd:2 = db.cross_product factor {
    %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
    db.yield %s : !db.column<!storage.node_id>
  } factor {
    %day = db.scan_nodes_by_label(["Day"]) : !db.column<!storage.node_id>
    db.yield %day : !db.column<!storage.node_id>
  }
  %head = db.make_list(%sd#0) : (!db.column<!storage.node_id>) -> !db.column<!storage.list<!storage.node_id>>
  %s1, %pair, %head1 = db.dependent_join(%f, %sd#0, {%head}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.list<!storage.node_id>>) -> (!db.column<!storage.node_id>, !db.column<!storage.list<!storage.node_id>>, !db.column<!storage.list<!storage.node_id>>)
  %path = db.concat %head1, %pair : (!db.column<!storage.list<!storage.node_id>>, !db.column<!storage.list<!storage.node_id>>) -> !db.column<none>
  db.output(%s1, %path) names ["s", "path"] : !db.column<!storage.node_id>, !db.column<none>
  return
}
)mlir";

// A dependent factor keeps the lists it yields by handle, so the '+' after the join names its
// lists and copies no element. The chain path names the lists its body builds where they are.
// Kept or not, the rows are the rows of the chain.
class DependentFactorListHandlesTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();

        JobSystem jobSystem;
        jobSystem.init();

        GraphWriter writer(_graph.get(), &jobSystem);
        for (size_t station = 0; station < STATION_COUNT; station++) {
            const NodeID stationID = writer.addNode({"Station"});
            for (size_t departure = 0; departure < DEPARTURE_COUNT; departure++) {
                const NodeID departureID = writer.addNode({"Departure"});
                writer.addEdge("DEPARTS", stationID, departureID);
            }
        }

        for (size_t day = 0; day < DAY_COUNT; day++) {
            writer.addNode({"Day"});
        }

        writer.submit();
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

    static NLDependentJoinSettings cappedMidChunk() {
        NLDependentJoinSettings settings;
        settings._minHitRate = 0.0;
        settings._maxTableBytes = 40000;
        return settings;
    }

    static size_t countOccurrences(const std::string& text, std::string_view pattern) {
        size_t count = 0;
        for (size_t position = text.find(pattern); position != std::string::npos; position = text.find(pattern, position + pattern.size())) {
            count++;
        }

        return count;
    }

    std::unique_ptr<Graph> _graph;
};

}

TEST_F(DependentFactorListHandlesTest, joinsTheListsTheFactorKeepsByHandle) {
    std::string printed;
    lower(PATHS_JOIN, &printed, nullptr, 0, NLDependentJoinSettings());

    EXPECT_EQ(countOccurrences(printed, "nl.join_lists"), 1u) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.concat"), 0u) << printed;

    const size_t collect = printed.find("nl.dependent_collect");
    ASSERT_NE(collect, std::string::npos) << printed;
    const size_t collectEnd = printed.find('\n', collect);
    EXPECT_NE(printed.substr(collect, collectEnd - collect).find("list_ref"), std::string::npos) << printed;
}

TEST_F(DependentFactorListHandlesTest, returnsTheRowsOfTheChainOnEveryPath) {
    for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
        RowSink chainSink;
        lower(PATHS_CHAIN, nullptr, &chainSink, chunkSize, NLDependentJoinSettings());
        ASSERT_EQ(chainSink.rows().size(), STATION_COUNT * DEPARTURE_COUNT * DAY_COUNT);

        Rows chainRows;
        chainSink.sortedRows(chainRows);

        for (const NLDependentJoinSettings& settings : {NLDependentJoinSettings(), keepingEveryRow(), keepingNoRow(), cappedMidChunk()}) {
            RowSink joinSink;
            lower(PATHS_JOIN, nullptr, &joinSink, chunkSize, settings);

            Rows joinRows;
            joinSink.sortedRows(joinRows);

            EXPECT_EQ(joinRows, chainRows) << "at chunk size " << chunkSize
                                           << ", minimum hit rate " << settings._minHitRate
                                           << ", cap " << settings._maxTableBytes;
        }
    }
}
