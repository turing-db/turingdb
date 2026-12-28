#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <string_view>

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

constexpr std::string_view NODE = "!db.column<!storage.node_id>";
constexpr std::string_view EDGE = "!db.column<!storage.edge_id>";
constexpr std::string_view TYPE = "!db.column<!storage.edge_type_id>";
constexpr std::string_view INT = "!db.column<!storage.nullable<i64>>";
constexpr std::string_view FLAG = "!db.column<!storage.nullable<i1>>";
constexpr std::string_view BOOL = "!db.column<!storage.bool>";

// MATCH (p:Person) WITH p, p.age AS pa MATCH (p)-->(i)<--(q:Person) WHERE <test> RETURN p, q.
// The test reads q's age %qa and q's isFrench %qf, p's age %pa, and names its answer %ok.
constexpr std::string_view CHAIN = R"mlir(
func.func @main() {
  %p = db.scan_nodes_by_label(["Person"]) : NODE
  %ageOfP = db.get_node_properties(%p, "age") : (NODE) -> INT
  %p1, %e1, %t1, %i, %pa1 = db.get_out_edges(%p, {%ageOfP}) : (NODE, INT) -> (NODE, EDGE, TYPE, NODE, INT)
  %q, %e2, %t2, %i2, %p2, %pa = db.get_in_edges_by_label(%i, ["Person"], {%p1, %pa1}) : (NODE, NODE, INT) -> (NODE, EDGE, TYPE, NODE, NODE, INT)
  %qa = db.get_node_properties(%q, "age") : (NODE) -> INT
  %qf = db.get_node_properties(%q, "isFrench") : (NODE) -> FLAG
TEST
  %kept:2 = db.filter(%ok, {%p2, %q}) : (BOOL, NODE, NODE) -> (NODE, NODE)
  db.output(%kept#0, %kept#1) names ["p", "q"] : NODE, NODE
  return
}
)mlir";

// The same rows from a join of each interest to the people who point at it, the test its
// condition
constexpr std::string_view JOIN = R"mlir(
func.func @main() {
  %p = db.scan_nodes_by_label(["Person"]) : NODE
  %ageOfP = db.get_node_properties(%p, "age") : (NODE) -> INT
  %p1, %e1, %t1, %i, %pa1 = db.get_out_edges(%p, {%ageOfP}) : (NODE, INT) -> (NODE, EDGE, TYPE, NODE, INT)
  %f = db.dependent_factor {
  ^bb0(%k: NODE):
    %q, %e2, %t2, %k2 = db.get_in_edges_by_label(%k, ["Person"], {}) : (NODE) -> (NODE, EDGE, TYPE, NODE)
    %qa = db.get_node_properties(%q, "age") : (NODE) -> INT
    %qf = db.get_node_properties(%q, "isFrench") : (NODE) -> FLAG
    db.yield %k2, %q, %qa, %qf : NODE, NODE, INT, FLAG
  }
  %joined:5 = db.dependent_join(%f, %i, {%p1}) where({%pa1}) {
  ^bb0(%q: NODE, %qa: INT, %qf: FLAG, %pa: INT):
TEST
    db.yield %ok : BOOL
  } : (!db.dependent_factor, NODE, NODE, INT) -> (NODE, NODE, INT, FLAG, NODE)
  db.output(%joined#4, %joined#1) names ["p", "q"] : NODE, NODE
  return
}
)mlir";

void replaceAll(std::string& text, std::string_view from, std::string_view to) {
    for (size_t position = text.find(from); position != std::string::npos; position = text.find(from, position + to.size())) {
        text.replace(position, from.size(), to);
    }
}

}

// A dependent join whose condition compares the answer of an earlier comparison with a column
// of its factor. The probe's program compares integers only, so the join tests the condition
// after the probe, and returns the rows of the chain. In simpledb only Remy and Adam have an
// age, both 32, and both are French.
class ProbeConditionStepComparisonTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    static void writeProgram(std::string_view form, std::string_view test, std::string& program) {
        program = form;
        replaceAll(program, "TEST", test);
        replaceAll(program, "NODE", NODE);
        replaceAll(program, "EDGE", EDGE);
        replaceAll(program, "TYPE", TYPE);
        replaceAll(program, "INT", INT);
        replaceAll(program, "FLAG", FLAG);
        replaceAll(program, "BOOL", BOOL);
    }

    void run(std::string_view programText, size_t chunkSize, const NLDependentJoinSettings& settings, RowSink& sink) {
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

    void expectRowsOfTheChain(std::string_view test) {
        std::string chain;
        std::string join;
        writeProgram(CHAIN, test, chain);
        writeProgram(JOIN, test, join);

        for (const size_t chunkSize : {size_t {1}, size_t {7}, ChunkConfig::CHUNK_SIZE}) {
            RowSink chainSink;
            run(chain, chunkSize, NLDependentJoinSettings(), chainSink);

            Rows chainRows;
            chainSink.sortedRows(chainRows);
            ASSERT_FALSE(chainRows.empty()) << test;

            for (const NLDependentJoinSettings& settings : {NLDependentJoinSettings(), keepingEveryRow(), keepingNoRow()}) {
                RowSink joinSink;
                run(join, chunkSize, settings, joinSink);

                Rows joinRows;
                joinSink.sortedRows(joinRows);
                EXPECT_EQ(joinRows, chainRows) << test << " at chunk size " << chunkSize
                                               << ", minimum hit rate " << settings._minHitRate;
            }
        }
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(ProbeConditionStepComparisonTest, comparesAnEarlierComparisonWithAColumnOfTheFactor) {
    expectRowsOfTheChain("  %later = db.gte %qa, %pa : (INT, INT) -> BOOL\n"
                         "  %ok = db.eq %later, %qf : (BOOL, FLAG) -> BOOL\n");
}

TEST_F(ProbeConditionStepComparisonTest, comparesAColumnOfTheFactorWithAnEarlierComparison) {
    expectRowsOfTheChain("  %later = db.gte %qa, %pa : (INT, INT) -> BOOL\n"
                         "  %ok = db.eq %qf, %later : (FLAG, BOOL) -> BOOL\n");
}
