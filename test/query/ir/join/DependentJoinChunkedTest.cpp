#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <string_view>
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

// The out-edges of the nodes @param ids lists, in that order and repeats kept, as a hop
void writeChain(std::string_view ids, std::string& program) {
    program = "func.func @main() {\n"
              "  %n = db.const_scan_nodes([" + std::string(ids) + "]) : !db.column<!storage.node_id>\n"
              "  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
              "  %name = db.get_node_properties(%m, \"name\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>\n"
              "  db.output(%s, %e, %m, %name) names [\"n\", \"e\", \"m\", \"name\"] : !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n"
              "  return\n"
              "}\n";
}

// The same, the hop and the read of the name in a factor keyed on the node
void writeJoin(std::string_view ids, std::string& program) {
    program = "func.func @main() {\n"
              "  %f = db.dependent_factor {\n"
              "  ^bb0(%k: !db.column<!storage.node_id>):\n"
              "    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
              "    %name = db.get_node_properties(%m, \"name\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>\n"
              "    db.yield %s, %e, %m, %name : !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n"
              "  }\n"
              "  %n = db.const_scan_nodes([" + std::string(ids) + "]) : !db.column<!storage.node_id>\n"
              "  %k, %e, %m, %name = db.dependent_join(%f, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)\n"
              "  db.output(%k, %e, %m, %name) names [\"n\", \"e\", \"m\", \"name\"] : !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n"
              "  return\n"
              "}\n";
}

}

// A dependent join whose input chunks bring keys all new, all seen before and mixed, and whose
// keys have more rows than a chunk holds, each chunk kept in the table. Remy (0) has four
// out-edges, Adam (1) three, Luc (9) two and Computers (2) none.
class DependentJoinChunkedTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void runProgram(const std::string& programText, size_t chunkSize, RowSink& sink) {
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

        NLDependentJoinSettings keepingEveryRow;
        keepingEveryRow._minHitRate = 0.0;

        LocalMemory memory;
        NLInterpreter interpreter(*nlModule, &view, &sink, &memory, chunkSize);
        interpreter.setDependentJoinSettings(keepingEveryRow);
        interpreter.run();
    }

    // The join hands on the rows of each listed node in turn, each node's rows in the order
    // the hop makes them for that node alone
    void expectRowsNodeByNode(const std::vector<std::string_view>& ids, size_t expectedRowCount) {
        Rows expected;
        std::string idList;
        for (const std::string_view id : ids) {
            std::string chain;
            writeChain(id, chain);

            RowSink chainSink;
            runProgram(chain, ChunkConfig::CHUNK_SIZE, chainSink);
            expected.insert(expected.end(), chainSink.rows().begin(), chainSink.rows().end());

            idList += idList.empty() ? std::string(id) : ", " + std::string(id);
        }

        ASSERT_EQ(expected.size(), expectedRowCount);

        std::string join;
        writeJoin(idList, join);

        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, size_t {7}, ChunkConfig::CHUNK_SIZE}) {
            RowSink joinSink;
            runProgram(join, chunkSize, joinSink);

            EXPECT_EQ(joinSink.rows(), expected) << "at chunk size " << chunkSize;
        }
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(DependentJoinChunkedTest, pairsAKeyWhoseRowsSpanChunks) {
    expectRowsNodeByNode({"0"}, 4);
}

TEST_F(DependentJoinChunkedTest, joinsChunksOfKeysAllNewThenAllSeenThenMixed) {
    expectRowsNodeByNode({"0", "1", "0", "1", "9", "0"}, 4 + 3 + 4 + 3 + 2 + 4);
}

TEST_F(DependentJoinChunkedTest, dropsTheRowsOfAKeyWithNoRowWhereverItRepeats) {
    expectRowsNodeByNode({"2", "0", "2", "2", "1", "2"}, 4 + 3);
}
