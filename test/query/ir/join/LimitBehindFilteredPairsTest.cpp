#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <array>
#include <memory>
#include <span>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "Graph.h"
#include "IRContext.h"
#include "JobSystem.h"
#include "columns/ColumnIDs.h"
#include "metadata/PropertyType.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/MetadataBuilder.h"

#include "DBDialect.h"
#include "DBLowering.h"
#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLInterpreter.h"
#include "NLOutputSink.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// Every step of the loop feeding the output reaches it, a step the limit leaves no row in
// too, so the calls count the steps the pair loop took.
class PairStepSink : public NLOutputSink {
public:
    using Pair = std::array<uint64_t, 2>;

    void appendChunks(std::span<const Column* const> chunks, size_t offset, size_t rowCount) override {
        ASSERT_EQ(chunks.size(), 2u);

        const ColumnNodeIDs* left = dynamic_cast<const ColumnNodeIDs*>(chunks[0]);
        const ColumnNodeIDs* right = dynamic_cast<const ColumnNodeIDs*>(chunks[1]);
        ASSERT_NE(left, nullptr);
        ASSERT_NE(right, nullptr);

        _stepCount++;

        for (size_t row = offset; row < offset + rowCount; row++) {
            _pairs.push_back({left->getRaw()[row].getValue(), right->getRaw()[row].getValue()});
        }
    }

    const std::vector<Pair>& getPairs() const { return _pairs; }
    size_t getStepCount() const { return _stepCount; }

private:
    std::vector<Pair> _pairs;
    size_t _stepCount {0};
};

// MATCH (l:L), (r:R) WHERE l.tag > -1 RETURN l, r: every pair passes the filter, but the
// filter could drop one, so the pairs reach the limit through an op that drops rows.
constexpr const char* filteredProductProgram = R"mlir(
func.func @main() {
  %0:2 = db.cross_product factor {
    %l = db.scan_nodes_by_label(["L"]) : !db.column<!storage.node_id>
    db.yield %l : !db.column<!storage.node_id>
  } factor {
    %r = db.scan_nodes_by_label(["R"]) : !db.column<!storage.node_id>
    db.yield %r : !db.column<!storage.node_id>
  }
  %lt = db.get_node_properties(%0#0, "tag") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %floor = db.constant(-1 : i64)
  %kept = db.gt %lt, %floor : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %f:2 = db.filter(%kept, {%0#0, %0#1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%f#0, %f#1) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

constexpr const char* limitedFilteredProductProgram = R"mlir(
func.func @main() {
  %0:2 = db.cross_product factor {
    %l = db.scan_nodes_by_label(["L"]) : !db.column<!storage.node_id>
    db.yield %l : !db.column<!storage.node_id>
  } factor {
    %r = db.scan_nodes_by_label(["R"]) : !db.column<!storage.node_id>
    db.yield %r : !db.column<!storage.node_id>
  }
  %lt = db.get_node_properties(%0#0, "tag") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %floor = db.constant(-1 : i64)
  %kept = db.gt %lt, %floor : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %f:2 = db.filter(%kept, {%0#0, %0#1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %la, %lb = db.limit(%f#0, %f#1) count 6 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%la, %lb) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (l:L), (r:R) WHERE l.tag = r.tag AND l.tag > -1 RETURN l, r, as the fusion pass
// leaves it. Every node carries tag 0, so every probe row matches every build row.
constexpr const char* filteredJoinProgram = R"mlir(
func.func @main() {
  %0:4 = db.hash_join factor {
    %l = db.scan_nodes_by_label(["L"]) : !db.column<!storage.node_id>
    %lt = db.get_node_properties(%l, "tag") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %l, %lt : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  } factor {
    %r = db.scan_nodes_by_label(["R"]) : !db.column<!storage.node_id>
    %rt = db.get_node_properties(%r, "tag") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %r, %rt : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  } on 1, 1
  %floor = db.constant(-1 : i64)
  %kept = db.gt %0#1, %floor : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %f:2 = db.filter(%kept, {%0#0, %0#2}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%f#0, %f#1) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

constexpr const char* limitedFilteredJoinProgram = R"mlir(
func.func @main() {
  %0:4 = db.hash_join factor {
    %l = db.scan_nodes_by_label(["L"]) : !db.column<!storage.node_id>
    %lt = db.get_node_properties(%l, "tag") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %l, %lt : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  } factor {
    %r = db.scan_nodes_by_label(["R"]) : !db.column<!storage.node_id>
    %rt = db.get_node_properties(%r, "tag") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %r, %rt : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  } on 1, 1
  %floor = db.constant(-1 : i64)
  %kept = db.gt %0#1, %floor : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %f:2 = db.filter(%kept, {%0#0, %0#2}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %la, %lb = db.limit(%f#0, %f#1) count 6 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%la, %lb) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

}

// A LIMIT behind a filter over a cross product or a hash join stops the pair loop once the
// budget is spent: the 6 rows take ceil(6 / chunk size) steps, not every step of the chunks in
// flight.
class LimitBehindFilteredPairsTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    // 12 nodes under each of two labels, every one carrying tag 0
    std::unique_ptr<Graph> buildGraph() {
        std::unique_ptr<Graph> graph = Graph::create();

        auto change = graph->newChange();
        auto* commitBuilder = change->access().getTip();
        auto& builder = commitBuilder->newBuilder();
        auto& metadata = builder.getMetadata();

        const LabelID leftLabel = metadata.getOrCreateLabel("L");
        const LabelID rightLabel = metadata.getOrCreateLabel("R");
        const PropertyTypeID tagID = metadata.getOrCreatePropertyType("tag", ValueType::Int64)._id;

        const LabelSet leftOnly = LabelSet::fromList({leftLabel});
        const LabelSet rightOnly = LabelSet::fromList({rightLabel});

        for (size_t index = 0; index < 24; index++) {
            const bool isLeft = index % 2 == 0;

            const NodeID node = builder.addNode(isLeft ? leftOnly : rightOnly);
            builder.addNodeProperty<types::Int64>(node, tagID, 0);
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        EXPECT_TRUE(submitResult);

        return graph;
    }

    void loadDialects(mlir::MLIRContext& context) {
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::db::DB>();
        context.getOrLoadDialect<mlir::nl::NL>();
    }

    void lowerProgram(const char* programText, const GraphView& view, mlir::MLIRContext& context, mlir::OwningOpRef<mlir::ModuleOp>& nlModule) {
        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> dbModule = mlir::parseSourceString<mlir::ModuleOp>(programText, parserConfig);
        ASSERT_TRUE(dbModule);

        const mlir::func::FuncOp dbFunction = dbModule->lookupSymbol<mlir::func::FuncOp>("main");
        ASSERT_TRUE(dbFunction);

        nlModule = mlir::ModuleOp::create(mlir::UnknownLoc::get(&context));
        DBLowering lowering(&context, &view);
        lowering.lower(dbFunction, *nlModule);
    }

    void runLoweredProgram(const char* programText, const GraphView& view, NLOutputSink& sink, size_t chunkSize) {
        IRContext context;
        loadDialects(context);

        mlir::OwningOpRef<mlir::ModuleOp> nlModule;
        lowerProgram(programText, view, context, nlModule);
        ASSERT_TRUE(nlModule);

        LocalMemory memory;
        NLInterpreter interpreter(*nlModule, &view, &sink, &memory, chunkSize);
        interpreter.run();
    }

    // The limited program keeps the first 6 rows of the program without the limit, and
    // stops once it has them
    void expectStopsOnceSpent(const char* program, const char* limitedProgram) {
        auto graph = buildGraph();
        const FrozenCommitTx transaction = graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        for (const size_t chunkSize : _chunkSizes) {
            PairStepSink allSink;
            runLoweredProgram(program, reader.getView(), allSink, chunkSize);

            const std::vector<PairStepSink::Pair>& allPairs = allSink.getPairs();
            ASSERT_EQ(allPairs.size(), 144u) << "at chunk size " << chunkSize;

            PairStepSink limitedSink;
            runLoweredProgram(limitedProgram, reader.getView(), limitedSink, chunkSize);

            const std::vector<PairStepSink::Pair> firstPairs(allPairs.begin(), allPairs.begin() + 6);
            EXPECT_EQ(limitedSink.getPairs(), firstPairs) << "at chunk size " << chunkSize;

            const size_t stepsForTheLimit = (6 + chunkSize - 1) / chunkSize;
            EXPECT_EQ(limitedSink.getStepCount(), stepsForTheLimit) << "at chunk size " << chunkSize;
        }
    }

    const std::vector<size_t> _chunkSizes {1, 2, 3, 4, 5, 6};

    std::unique_ptr<JobSystem> _jobSystem;
};

TEST_F(LimitBehindFilteredPairsTest, stopsTheProductOnceTheLimitIsSpent) {
    expectStopsOnceSpent(filteredProductProgram, limitedFilteredProductProgram);
}

TEST_F(LimitBehindFilteredPairsTest, stopsTheJoinOnceTheLimitIsSpent) {
    expectStopsOnceSpent(filteredJoinProgram, limitedFilteredJoinProgram);
}
