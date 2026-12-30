#include <gtest/gtest.h>

#include <array>
#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "llvm/Support/raw_ostream.h"

#include "Graph.h"
#include "IRContext.h"
#include "SimpleGraph.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"
#include "CypherAnalyzer.h"
#include "CypherAST.h"
#include "CypherParser.h"

#include "DBDialect.h"
#include "DBPassPipeline.h"
#include "DBPasses.h"
#include "DBProgramGenerator.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class DBPassPipelineReuseTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        _mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        _mlirContext.getOrLoadDialect<mlir::db::DB>();
        _mlirContext.getOrLoadDialect<mlir::nl::NL>();

        _passPipeline = std::make_unique<DBPassPipeline>(&_mlirContext);
    }

    void generate(std::string_view query, const mlir::db::DBPassContext& passContext, std::string& program) {
        generate(_passPipeline.get(), query, passContext, program);
    }

    void generate(DBPassPipeline* passPipeline,
                  std::string_view query,
                  const mlir::db::DBPassContext& passContext,
                  std::string& program) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();

        CypherAST ast(nullptr, query);
        CypherParser parser(&ast);
        parser.parse(query);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        mlir::OpBuilder builder(&_mlirContext);
        mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = owningModule.get();

        DBProgramGenerator generator(&module, nullptr, passContext);
        generator.setPassPipeline(passPipeline);
        generator.generate(&ast);

        program.clear();
        llvm::raw_string_ostream stream(program);
        module.print(stream);
    }

    IRContext _mlirContext;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    std::unique_ptr<Graph> _graph;
};

TEST_F(DBPassPipelineReuseTest, readsTheContextOfEachRun) {
    const std::string_view query = "MATCH (n:Person), (m:Person) WHERE n.name = m.name RETURN n, m";
    const mlir::db::DBPassContext fusing {};
    const mlir::db::DBPassContext notFusing {._settings = {._hashJoinMode = mlir::db::HashJoinMode::NEVER}};

    std::string program;
    generate(query, fusing, program);
    EXPECT_NE(program.find("db.hash_join"), std::string::npos) << program;

    generate(query, notFusing, program);
    EXPECT_EQ(program.find("db.hash_join"), std::string::npos) << program;

    generate(query, fusing, program);
    EXPECT_NE(program.find("db.hash_join"), std::string::npos) << program;
}

TEST_F(DBPassPipelineReuseTest, dropsTheEstimationOfARunWhenItEnds) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();
    const CardinalityEstimation estimation(view);
    const mlir::db::DBPassContext passContext {._estimation = &estimation};

    std::string program;
    generate("MATCH (n:Person) RETURN count(n)", passContext, program);

    const mlir::db::DBPassContext& retainedContext = _passPipeline->getPassContext();
    EXPECT_EQ(retainedContext._estimation, nullptr);
}

TEST_F(DBPassPipelineReuseTest, plansEachRunAsAFreshPipelineDoes) {
    const std::array<std::string_view, 3> queries = {
        "MATCH (a)-[:KNOWS_WELL]->(b) WHERE NOT b IN [a] RETURN b.name",
        "MATCH (n) RETURN coalesce(null, n.age, null, n.dob, null)",
        "MATCH (n) WHERE n:Person OR n:Interest RETURN n",
    };
    const mlir::db::DBPassContext passContext {};

    std::array<std::string, 3> freshPrograms;
    for (size_t index = 0; index < queries.size(); index++) {
        generate(nullptr, queries[index], passContext, freshPrograms[index]);
    }

    std::string program;
    for (size_t run = 0; run < 2; run++) {
        for (size_t index = 0; index < queries.size(); index++) {
            generate(queries[index], passContext, program);
            EXPECT_EQ(program, freshPrograms[index]) << queries[index];
        }
    }
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
