#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"

#include "DBDialect.h"
#include "DBLowering.h"
#include "DBProgramGenerator.h"
#include "IRContext.h"
#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "NLTranslator.h"
#include "QueryInterpreterV3.h"
#include "StorageDialect.h"

#include "CypherAST.h"
#include "CypherAnalyzer.h"
#include "CypherParser.h"

#include "Graph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "iterators/ChunkConfig.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class DistinctIDSetTest : public WriteQueryTest {
protected:
    // The keying the query's DISTINCT at function scope keeps its rows with
    void expectKeying(std::string_view query, NLDistinctKeying expected) {
        SystemAccessor system = _env->getSystemManager().accessUnique();
        const ProcedureManager* procedures = system.getProcedures();
        Graph* graph = system.getGraph(_graphName);

        const FrozenCommitTx transaction = graph->openTransaction();
        const GraphView view = transaction.viewGraph();

        CypherAST ast(procedures, query);

        CypherParser parser(&ast);
        parser.parse(query);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::db::DB>();
        context.getOrLoadDialect<mlir::nl::NL>();

        mlir::OpBuilder builder(&context);
        mlir::OwningOpRef<mlir::ModuleOp> dbModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = dbModule.get();

        DBProgramGenerator generator(&module);
        generator.generate(&ast);

        const mlir::func::FuncOp dbFunction = module.lookupSymbol<mlir::func::FuncOp>("main");
        mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(builder.getUnknownLoc());

        DBLowering lowering(&context, &view, procedures);
        const mlir::func::FuncOp nlFunction = lowering.lower(dbFunction, *nlModule);

        NLProgram program;

        LocalMemory memory;
        NLTranslator translator(&program, &memory, &view);
        translator.translate(nlFunction);

        const NLStmtContainer* stmts = program.getStmts();
        for (const NLFunctionDescriptor& stmt : stmts->stmts()) {
            if (stmt.getFunction() == &NLExecutor::runDistinctReset) {
                const NLDistinctResetData* reset = static_cast<const NLDistinctResetData*>(stmt.getData());
                EXPECT_EQ(reset->getState()->getKeying(), expected) << "query: " << query;
                return;
            }
        }

        FAIL() << "query: " << query << "\nhas no DISTINCT at function scope";
    }

    void collectRows(std::string_view query, Rows& rows) {
        RowSink sink;
        const QueryStatus status = runQuery(query, &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        rows = sink.rows();
    }

    // @param idQuery keys its DISTINCT by node or edge IDs, @param hashQuery the same rows by
    // integers in a hash table: both emit the same rows in the same order, in every chunking
    void expectSameRowsAsTheHashTable(std::string_view idQuery, std::string_view hashQuery) {
        for (const size_t chunkSize : {size_t {2}, size_t {7}, ChunkConfig::CHUNK_SIZE}) {
            _interpreter->setChunkSize(chunkSize);

            Rows idRows;
            collectRows(idQuery, idRows);

            Rows hashRows;
            collectRows(hashQuery, hashRows);

            std::string idText;
            describeRows(idRows, idText);

            EXPECT_FALSE(idRows.empty()) << "query: " << idQuery;
            EXPECT_EQ(idRows, hashRows) << "query: " << idQuery << "\nchunk size: " << chunkSize << "\ngot:\n" << idText;
        }

        _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);
    }
};

TEST_F(DistinctIDSetTest, keysOneNodeOrEdgeIDColumnByItsIDs) {
    expectKeying("MATCH (n)-->(m) RETURN DISTINCT m", NLDistinctKeying::IDs);
    expectKeying("MATCH ()-[e]->() RETURN DISTINCT e", NLDistinctKeying::IDs);
    expectKeying("MATCH (n)-->(m) RETURN count(DISTINCT m)", NLDistinctKeying::IDs);
    expectKeying("MATCH (n)-[*1..2]-(m) RETURN count(m), count(DISTINCT m)", NLDistinctKeying::IDs);
    expectKeying("MATCH (n) OPTIONAL MATCH (n)-[:INTERESTED_IN]->(m) RETURN DISTINCT m", NLDistinctKeying::IDs);

    expectKeying("MATCH (n)-->(m) RETURN DISTINCT n, m", NLDistinctKeying::HashTable);
    expectKeying("MATCH (n)-->(m) RETURN DISTINCT id(m)", NLDistinctKeying::HashTable);
    expectKeying("MATCH (n) RETURN DISTINCT n.name", NLDistinctKeying::HashTable);
}

TEST_F(DistinctIDSetTest, keepsTheFirstRowOfEachNode) {
    expectSameRowsAsTheHashTable("MATCH (n)-->(m) RETURN DISTINCT m",
                                 "MATCH (n)-->(m) RETURN DISTINCT id(m)");
    expectSameRowsAsTheHashTable("MATCH (n)-[*1..3]-(m) WITH DISTINCT m RETURN m",
                                 "MATCH (n)-[*1..3]-(m) WITH DISTINCT id(m) AS m RETURN m");
    expectSameRowsAsTheHashTable("MATCH (n)-->(m) RETURN collect(DISTINCT m)",
                                 "MATCH (n)-->(m) RETURN collect(DISTINCT id(m))");
    expectSameRowsAsTheHashTable("MATCH (n:Person)-->(m) RETURN n AS v UNION MATCH (n)-->(m:Person) RETURN m AS v",
                                 "MATCH (n:Person)-->(m) RETURN id(n) AS v UNION MATCH (n)-->(m:Person) RETURN id(m) AS v");
}

TEST_F(DistinctIDSetTest, keepsTheFirstRowOfEachEdge) {
    expectSameRowsAsTheHashTable("MATCH (a)-[e]-(b) RETURN DISTINCT e",
                                 "MATCH (a)-[e]-(b) RETURN DISTINCT id(e)");
    expectSameRowsAsTheHashTable("MATCH (a)-[e]-(b) RETURN count(DISTINCT e)",
                                 "MATCH (a)-[e]-(b) RETURN count(DISTINCT id(e))");
}

TEST_F(DistinctIDSetTest, keepsOneNullBesideTheNodes) {
    expectSameRowsAsTheHashTable("MATCH (n) OPTIONAL MATCH (n)-[:INTERESTED_IN]->(m) RETURN DISTINCT m",
                                 "MATCH (n) OPTIONAL MATCH (n)-[:INTERESTED_IN]->(m) RETURN DISTINCT id(m)");
    expectSameRowsAsTheHashTable("MATCH (n) OPTIONAL MATCH (n)-[e:INTERESTED_IN]->() RETURN DISTINCT e",
                                 "MATCH (n) OPTIONAL MATCH (n)-[e:INTERESTED_IN]->() RETURN DISTINCT id(e)");
}

TEST_F(DistinctIDSetTest, countsTheDistinctEndsOfAWalk) {
    expectSameRowsAsTheHashTable("MATCH (a)-[*3..3]-(m) RETURN count(DISTINCT m)",
                                 "MATCH (a)-[*3..3]-(m) RETURN count(DISTINCT id(m))");
    expectSameRowsAsTheHashTable("MATCH (a)-[*3..3]-(m) RETURN count(m), count(DISTINCT m)",
                                 "MATCH (a)-[*3..3]-(m) RETURN count(m), count(DISTINCT id(m))");
    expectSameRowsAsTheHashTable("MATCH (a)-[*1..4]->(m) RETURN count(DISTINCT m)",
                                 "MATCH (a)-[*1..4]->(m) RETURN count(DISTINCT id(m))");
}

// The seen-set is emptied for each row of the outer query, at the cost of what the row put in it
TEST_F(DistinctIDSetTest, startsAfreshForEachRowOfACall) {
    expectSameRowsAsTheHashTable("MATCH (n) CALL (n) { MATCH (n)-[*1..2]-(m) RETURN count(DISTINCT m) AS c } RETURN n, c",
                                 "MATCH (n) CALL (n) { MATCH (n)-[*1..2]-(m) RETURN count(DISTINCT id(m)) AS c } RETURN n, c");
    expectSameRowsAsTheHashTable("MATCH (n) CALL (n) { MATCH (n)-[*1..2]-(m) RETURN DISTINCT m } RETURN n, m",
                                 "MATCH (n) CALL (n) { MATCH (n)-[*1..2]-(m) RETURN DISTINCT id(m) AS m } RETURN n, m");
}

// A node the query's own change created carries an ID past every committed one
TEST_F(DistinctIDSetTest, keepsTheNodesAChangeCreated) {
    ChangeID changeID;
    openChange(changeID);

    ASSERT_TRUE(runWrite("CREATE (:Probe {k: 1}), (:Probe {k: 2}), (:Probe {k: 3})", changeID).isOk());

    expectRows("MATCH (p:Probe), (q:Probe) RETURN count(DISTINCT p), count(DISTINCT q), count(*)", changeID, {{"3", "3", "9"}});
    expectRows("MATCH (p:Probe), (q:Probe) WITH DISTINCT p RETURN p.k", changeID, {{"1"}, {"2"}, {"3"}});
}

TEST_F(DistinctIDSetTest, keepsTheRowsOfALongChain) {
    applyWrite("UNWIND range(1, 300) AS x CREATE (:Link {x: x})");
    applyWrite("MATCH (p:Link), (q:Link) WHERE q.x = p.x + 1 CREATE (p)-[:NEXT]->(q)");

    expectSameRowsAsTheHashTable("MATCH (p:Link) UNWIND [1, 2, 3] AS k RETURN DISTINCT p",
                                 "MATCH (p:Link) UNWIND [1, 2, 3] AS k RETURN DISTINCT id(p)");
    expectSameRowsAsTheHashTable("MATCH (p:Link)-[e:NEXT]-(q) RETURN DISTINCT e",
                                 "MATCH (p:Link)-[e:NEXT]-(q) RETURN DISTINCT id(e)");

    expectRows("MATCH (p:Link {x: 1})-[*2..200]->(q) RETURN count(DISTINCT q)", {{"199"}});
    expectRows("MATCH (p:Link {x: 150})-[*2..100]-(q) RETURN count(DISTINCT q)", {{"198"}});
}
