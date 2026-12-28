#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "Graph.h"
#include "IRContext.h"
#include "SimpleGraph.h"
#include "iterators/ChunkConfig.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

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

// MATCH (a) WITH a.age AS age, count(a) AS n WITH age, n + n AS m ORDER BY age
// RETURN age, m, m + m, toInteger(age), toInteger(age) + toInteger(age)
const char* const afterSortChain = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %age = db.get_node_properties(%a, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %gage, %n = db.group_aggregate(%age, %a) keys 1 aggregates [count] : (!db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>) -> (!db.column<!storage.nullable<i64>>, !db.column<ui64>)
  %m = db.add %n, %n : (!db.column<ui64>, !db.column<ui64>) -> !db.column<i64>
  %tm = db.add %m, %m : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
  %sm, %stm, %sg = db.sort(%m, %tm, %gage) keys [2] ascending [true] : (!db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>) -> (!db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>)
  %i = db.to_integer(%sg) : (!db.column<!storage.nullable<i64>>) -> !db.column<i64>
  %ti = db.add %i, %i : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
  db.output(%sg, %sm, %stm, %i, %ti) names ["age", "m", "twiceM", "i", "twiceI"] : !db.column<!storage.nullable<i64>>, !db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<i64>
  return
}
)mlir";

const char* const afterSortJoin = R"mlir(
func.func @main() {
  %doubles = db.dependent_factor {
  ^bb0(%k: !db.column<i64>):
    %twice = db.add %k, %k : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
    db.yield %k, %twice : !db.column<i64>, !db.column<i64>
  }
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %age = db.get_node_properties(%a, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %gage, %n = db.group_aggregate(%age, %a) keys 1 aggregates [count] : (!db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>) -> (!db.column<!storage.nullable<i64>>, !db.column<ui64>)
  %m = db.add %n, %n : (!db.column<ui64>, !db.column<ui64>) -> !db.column<i64>
  %k1, %tm, %g1 = db.dependent_join(%doubles, %m, {%gage}) : (!db.dependent_factor, !db.column<i64>, !db.column<!storage.nullable<i64>>) -> (!db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>)
  %sm, %stm, %sg = db.sort(%k1, %tm, %g1) keys [2] ascending [true] : (!db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>) -> (!db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>)
  %i = db.to_integer(%sg) : (!db.column<!storage.nullable<i64>>) -> !db.column<i64>
  %k2, %ti, %sm2, %stm2, %sg2 = db.dependent_join(%doubles, %i, {%sm, %stm, %sg}) : (!db.dependent_factor, !db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>) -> (!db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>)
  db.output(%sg2, %sm2, %stm2, %k2, %ti) names ["age", "m", "twiceM", "i", "twiceI"] : !db.column<!storage.nullable<i64>>, !db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<i64>
  return
}
)mlir";

// The same without the ORDER BY: the second join sits in the tail of the first
const char* const inTailChain = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %age = db.get_node_properties(%a, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %gage, %n = db.group_aggregate(%age, %a) keys 1 aggregates [count] : (!db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>) -> (!db.column<!storage.nullable<i64>>, !db.column<ui64>)
  %m = db.add %n, %n : (!db.column<ui64>, !db.column<ui64>) -> !db.column<i64>
  %tm = db.add %m, %m : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
  %i = db.to_integer(%gage) : (!db.column<!storage.nullable<i64>>) -> !db.column<i64>
  %ti = db.add %i, %i : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
  db.output(%gage, %m, %tm, %i, %ti) names ["age", "m", "twiceM", "i", "twiceI"] : !db.column<!storage.nullable<i64>>, !db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<i64>
  return
}
)mlir";

const char* const inTailJoin = R"mlir(
func.func @main() {
  %doubles = db.dependent_factor {
  ^bb0(%k: !db.column<i64>):
    %twice = db.add %k, %k : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
    db.yield %k, %twice : !db.column<i64>, !db.column<i64>
  }
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %age = db.get_node_properties(%a, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %gage, %n = db.group_aggregate(%age, %a) keys 1 aggregates [count] : (!db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>) -> (!db.column<!storage.nullable<i64>>, !db.column<ui64>)
  %m = db.add %n, %n : (!db.column<ui64>, !db.column<ui64>) -> !db.column<i64>
  %k1, %tm, %g1 = db.dependent_join(%doubles, %m, {%gage}) : (!db.dependent_factor, !db.column<i64>, !db.column<!storage.nullable<i64>>) -> (!db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>)
  %i = db.to_integer(%g1) : (!db.column<!storage.nullable<i64>>) -> !db.column<i64>
  %k2, %ti, %m2, %tm2, %g2 = db.dependent_join(%doubles, %i, {%k1, %tm, %g1}) : (!db.dependent_factor, !db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>) -> (!db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<!storage.nullable<i64>>)
  db.output(%g2, %m2, %tm2, %k2, %ti) names ["age", "m", "twiceM", "i", "twiceI"] : !db.column<!storage.nullable<i64>>, !db.column<i64>, !db.column<i64>, !db.column<i64>, !db.column<i64>
  return
}
)mlir";

}

// Two joins of one factor whose keys are columns of one type, the first a sum of counts with
// no null, the second an integer that is null for the nodes with no age. The factor's table,
// its body and its chain serve both, so both must return the rows of the chain they stand for.
class DependentJoinKeyNullabilityTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void runProgram(const char* programText, size_t chunkSize, const NLDependentJoinSettings& settings, RowSink& sink) {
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

    void expectRowsOfTheChain(const char* chain, const char* join) {
        NLDependentJoinSettings keepingEveryRow;
        keepingEveryRow._minHitRate = 0.0;

        NLDependentJoinSettings keepingNoRow;
        keepingNoRow._minHitRate = 2.0;

        for (const size_t chunkSize : _chunkSizes) {
            RowSink chainSink;
            runProgram(chain, chunkSize, NLDependentJoinSettings(), chainSink);
            ASSERT_FALSE(chainSink.rows().empty());

            for (const NLDependentJoinSettings& settings : {NLDependentJoinSettings(), keepingEveryRow, keepingNoRow}) {
                RowSink joinSink;
                runProgram(join, chunkSize, settings, joinSink);

                EXPECT_EQ(joinSink.rows(), chainSink.rows()) << "at chunk size " << chunkSize
                                                             << ", minimum hit rate " << settings._minHitRate;
            }
        }
    }

    const std::vector<size_t> _chunkSizes {1, 2, 7, ChunkConfig::CHUNK_SIZE};

    std::unique_ptr<Graph> _graph;
};

TEST_F(DependentJoinKeyNullabilityTest, sharesTheBodyAndTheChainOfAFactorWhoseSecondJoinHasNullKeys) {
    expectRowsOfTheChain(afterSortChain, afterSortJoin);
}

TEST_F(DependentJoinKeyNullabilityTest, sharesTheBodyOfAFactorWithAJoinInTheTailOfTheFirstThatHasNullKeys) {
    expectRowsOfTheChain(inTailChain, inTailJoin);
}
