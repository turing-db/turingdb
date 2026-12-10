#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <span>
#include <string>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"

#include "Graph.h"
#include "IRContext.h"
#include "JobSystem.h"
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
#include "DBPasses.h"
#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLInterpreter.h"
#include "StorageDialect.h"

#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// An EXISTS, COUNT, COLLECT or WHEN handed the constant k ahead of the people, and the
// people's v behind them. Its body reads k alone, so the trim of unread inputs drops v and
// keeps the people, which the op answers for one row each: k stays first.
const std::string HEADER = R"mlir(
func.func @main() {
  %k = db.constant(7 : i64)
  %people = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %v = db.get_node_properties(%people, "v") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
)mlir";

const std::string INPUTS = "(!db.column<i64>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)";

// The Q nodes whose w is below k, each with the tag of the person it is matched for
const std::string BODY_BELOW_K = R"mlir(
  ^bb0(%kIn: !db.column<i64>, %p: !db.column<!storage.node_id>, %pv: !db.column<!storage.nullable<i64>>, %tag: !db.column<ui64>):
    %pairs:2 = db.cross_product factor {
      db.yield %tag : !db.column<ui64>
    } factor {
      %q = db.scan_nodes_by_label(["Q"]) : !db.column<!storage.node_id>
      db.yield %q : !db.column<!storage.node_id>
    }
    %w = db.get_node_properties(%pairs#1, "w") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %below = db.lt %w, %kIn : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
    %kept:2 = db.filter(%below, {%pairs#0, %w}) : (!db.column<!storage.bool>, !db.column<ui64>, !db.column<!storage.nullable<i64>>) -> (!db.column<ui64>, !db.column<!storage.nullable<i64>>)
)mlir";

const std::string COUNT_PROGRAM = HEADER + "  %r = db.count_subquery(%k, %people, %v) carries_scope {" + BODY_BELOW_K + R"mlir(
    db.count_subquery_yield %kept#0, {}
  } : )mlir" + INPUTS + R"mlir( -> !db.column<ui64>
  db.output(%r) : !db.column<ui64>
  return
}
)mlir";

const std::string EXISTS_PROGRAM = HEADER + "  %r = db.exists_subquery(%k, %people, %v) carries_scope {" + BODY_BELOW_K + R"mlir(
    db.exists_yield %kept#0, {}
  } : )mlir" + INPUTS + R"mlir( -> !db.column<!storage.bool>
  db.output(%r) : !db.column<!storage.bool>
  return
}
)mlir";

const std::string COLLECT_PROGRAM = HEADER + "  %r = db.collect_subquery(%k, %people, %v) carries_scope {" + BODY_BELOW_K + R"mlir(
    db.collect_subquery_yield tag %kept#0, %kept#1, {} : !db.column<!storage.nullable<i64>>
  } : )mlir" + INPUTS + R"mlir( -> !db.column<!storage.list<none>>
  db.output(%r) : !db.column<!storage.list<none>>
  return
}
)mlir";

const std::string CONDITION_ON_K = R"mlir(
  ^bb0(%kIn: !db.column<i64>, %p: !db.column<!storage.node_id>, %pv: !db.column<!storage.nullable<i64>>):
    %zero = db.constant(0 : i64)
    %positive = db.gt %kIn, %zero : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.bool>
    db.yield %positive : !db.column<!storage.bool>
)mlir";

const std::string BRANCH_HANDING_K_BACK = R"mlir(
  ^bb0(%kIn: !db.column<i64>, %p: !db.column<!storage.node_id>, %pv: !db.column<!storage.nullable<i64>>, %tag: !db.column<ui64>):
    db.yield %tag, %kIn : !db.column<ui64>, !db.column<i64>
)mlir";

// WHEN k > 0 THEN RETURN k, every row taking the branch
const std::string WHEN_PROGRAM = HEADER + "  %r = db.conditional(%k, %people, %v) carries_scope ({" + CONDITION_ON_K + "  }, {"
                                 + BRANCH_HANDING_K_BACK + "  }) : " + INPUTS + R"mlir( -> !db.column<i64>
  db.output(%r) : !db.column<i64>
  return
}
)mlir";

const std::string ELSE_RETURNING_ZERO = R"mlir(
  ^bb0(%kIn: !db.column<i64>, %p: !db.column<!storage.node_id>, %pv: !db.column<!storage.nullable<i64>>, %tag: !db.column<ui64>):
    %zero = db.constant(0 : i64)
    db.yield %tag, %zero : !db.column<ui64>, !db.column<i64>
)mlir";

// The same with an ELSE RETURN 0, so every row keeps its place
const std::string WHEN_ELSE_PROGRAM = HEADER + "  %r = db.conditional(%k, %people, %v) carries_scope ({" + CONDITION_ON_K + "  }, {"
                                      + BRANCH_HANDING_K_BACK + "  }, {" + ELSE_RETURNING_ZERO + "  }) : " + INPUTS
                                      + R"mlir( -> !db.column<i64>
  db.output(%r) : !db.column<i64>
  return
}
)mlir";

}

// An op that answers for the rows it is handed is sized by the input holding them, wherever it
// stands among its inputs: 6 people make 6 rows, not the 1 row of the constant ahead of them
class CardinalityColumnTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    // 6 people, and 3 Q nodes whose w are 1, 5 and 10: two of them are below k
    std::unique_ptr<Graph> buildGraph() {
        std::unique_ptr<Graph> graph = Graph::create();

        auto change = graph->newChange();
        auto* commitBuilder = change->access().getTip();
        auto& builder = commitBuilder->newBuilder();
        auto& metadata = builder.getMetadata();

        const LabelSet people = LabelSet::fromList({metadata.getOrCreateLabel("Person")});
        const LabelSet qs = LabelSet::fromList({metadata.getOrCreateLabel("Q")});
        const PropertyTypeID vID = metadata.getOrCreatePropertyType("v", ValueType::Int64)._id;
        const PropertyTypeID wID = metadata.getOrCreatePropertyType("w", ValueType::Int64)._id;

        for (int64_t person = 0; person < 6; person++) {
            const NodeID node = builder.addNode(people);
            builder.addNodeProperty<types::Int64>(node, vID, person);
        }

        for (const int64_t w : {1, 5, 10}) {
            const NodeID node = builder.addNode(qs);
            builder.addNodeProperty<types::Int64>(node, wID, w);
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        EXPECT_TRUE(submitResult);

        return graph;
    }

    // The rows of @param programText once the trim of unread columns ran over it
    void runTrimmedProgram(const std::string& programText, Rows& rows) {
        auto graph = buildGraph();
        const FrozenCommitTx transaction = graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView& view = reader.getView();

        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::db::DB>();
        context.getOrLoadDialect<mlir::nl::NL>();

        mlir::OwningOpRef<mlir::ModuleOp> dbModule = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&context));
        ASSERT_TRUE(dbModule);

        mlir::PassManager passManager(&context);
        passManager.addPass(mlir::db::createTrimUnreadColumns());
        ASSERT_TRUE(mlir::succeeded(passManager.run(*dbModule)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*dbModule)));

        mlir::func::FuncOp dbFunction = dbModule->lookupSymbol<mlir::func::FuncOp>("main");
        ASSERT_TRUE(dbFunction);

        mlir::Operation* answering = nullptr;
        dbFunction.walk([&answering](mlir::db::Output output) {
            answering = output.getColumns().front().getDefiningOp();
        });

        ASSERT_TRUE(answering);
        ASSERT_EQ(answering->getNumOperands(), 2u);
        EXPECT_TRUE(answering->getOperand(0).getDefiningOp<mlir::db::ConstantOp>());

        mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(mlir::UnknownLoc::get(&context));
        DBLowering lowering(&context, &view);
        lowering.lower(dbFunction, *nlModule);

        RowSink sink;
        LocalMemory memory;
        NLInterpreter interpreter(*nlModule, &view, &sink, &memory, 64);
        interpreter.run();

        rows = sink.rows();
    }

    void expectSixRowsOf(const std::string& programText, const std::string& value) {
        Rows rows;
        runTrimmedProgram(programText, rows);

        const Rows expected(6, Row {value});
        EXPECT_EQ(rows, expected);
    }

    std::unique_ptr<JobSystem> _jobSystem;
};

TEST_F(CardinalityColumnTest, countsForEveryPerson) {
    expectSixRowsOf(COUNT_PROGRAM, "2");
}

TEST_F(CardinalityColumnTest, answersAnExistsForEveryPerson) {
    expectSixRowsOf(EXISTS_PROGRAM, "true");
}

TEST_F(CardinalityColumnTest, collectsForEveryPerson) {
    expectSixRowsOf(COLLECT_PROGRAM, "[1, 5]");
}

TEST_F(CardinalityColumnTest, takesEveryPersonThroughTheBranchOfAWhen) {
    expectSixRowsOf(WHEN_PROGRAM, "7");
}

TEST_F(CardinalityColumnTest, keepsEveryPersonThroughAWhenWithAnElse) {
    expectSixRowsOf(WHEN_ELSE_PROGRAM, "7");
}
