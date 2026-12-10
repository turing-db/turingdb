#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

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

#include "CypherAnalyzer.h"
#include "CypherAST.h"
#include "CypherParser.h"

#include "DBDialect.h"
#include "ExplainReport.h"
#include "ExplainRequest.h"
#include "DBPassPipeline.h"
#include "DBPassSelection.h"
#include "DBProgramGenerator.h"
#include "NLDialect.h"
#include "PlannerObserver.h"
#include "StorageDialect.h"
#include "TuringException.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class DBPassSelectionTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        _mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        _mlirContext.getOrLoadDialect<mlir::db::DB>();
        _mlirContext.getOrLoadDialect<mlir::nl::NL>();

        _passPipeline = std::make_unique<DBPassPipeline>(&_mlirContext);

        DBPassPipeline::fillPassNames(_passNames);
    }

    void generate(std::string_view query,
                  const DBPassSelection& selection,
                  std::string& program,
                  ExplainReport* report = nullptr,
                  const mlir::db::DBPassContext& passContext = mlir::db::DBPassContext {}) {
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

        DBProgramGenerator generator(&module, report, passContext);
        generator.setPassPipeline(_passPipeline.get());
        generator.setPassSelection(selection);
        generator.generate(&ast);

        program.clear();
        llvm::raw_string_ostream stream(program);
        module.print(stream);
    }

    void findPositions(std::string_view passName, std::vector<size_t>& positions) const {
        for (size_t position = 0; position < _passNames.size(); position++) {
            if (_passNames[position] == passName) {
                positions.push_back(position);
            }
        }
    }

    IRContext _mlirContext;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    std::unique_ptr<Graph> _graph;
    std::vector<std::string_view> _passNames;
};

class PassPositionRecorder : public PlannerObserver {
public:
    void onPassStarted(const PlannerPass& pass) override {
        _positions.push_back(pass._position);
    }

    std::vector<size_t> _positions;
};

TEST_F(DBPassSelectionTest, observerSeesThePipelinePositionsOfASelection) {
    DBPassSelection selection;
    selection.disablePosition(0);
    selection.disablePosition(2);

    PassPositionRecorder recorder;
    mlir::db::DBPassContext passContext;
    passContext._observer = &recorder;

    std::string program;
    generate("MATCH (n:Person) RETURN n", selection, program, nullptr, passContext);

    const size_t passCount = DBPassPipeline::getPassCount();
    ASSERT_EQ(recorder._positions.size(), passCount - 2);
    EXPECT_EQ(recorder._positions[0], 1);
    EXPECT_EQ(recorder._positions[1], 3);
    EXPECT_EQ(recorder._positions.back(), passCount - 1);
}

TEST_F(DBPassSelectionTest, bisectLimitFindsThePassThatFusesTheHashJoin) {
    const std::string_view query = "MATCH (n:Person), (m:Person) WHERE n.name = m.name RETURN n, m";

    size_t low = 0;
    size_t high = DBPassPipeline::getPassCount();
    while (low < high) {
        const size_t limit = (low + high) / 2;

        DBPassSelection selection;
        selection.setBisectLimit(limit);

        std::string program;
        generate(query, selection, program);

        if (program.find("db.hash_join") != std::string::npos) {
            high = limit;
        } else {
            low = limit + 1;
        }
    }

    ASSERT_GT(low, 0);
    EXPECT_EQ(_passNames[low - 1], "fuse_hash_join");
}

TEST_F(DBPassSelectionTest, bisectLimitZeroRunsNoPass) {
    DBPassSelection selection;
    selection.setBisectLimit(0);

    std::string program;
    generate("MATCH (n:Person) RETURN n", selection, program);

    EXPECT_EQ(program.find("db.scan_nodes_by_label"), std::string::npos) << program;
}

TEST_F(DBPassSelectionTest, disablesOneRunOfARepeatedPass) {
    const std::string_view query = "MATCH (n:Person) RETURN n";

    std::vector<size_t> positions;
    findPositions("fuse_scan_by_label", positions);
    ASSERT_EQ(positions.size(), 2);

    DBPassSelection firstOff;
    firstOff.disablePosition(positions[0]);

    std::string program;
    generate(query, firstOff, program);
    EXPECT_NE(program.find("db.scan_nodes_by_label"), std::string::npos) << program;

    DBPassSelection bothOff;
    bothOff.disablePosition(positions[0]);
    bothOff.disablePosition(positions[1]);

    generate(query, bothOff, program);
    EXPECT_EQ(program.find("db.scan_nodes_by_label"), std::string::npos) << program;
}

TEST_F(DBPassSelectionTest, defaultRunAfterASelectionRunsEveryPass) {
    const std::string_view query = "MATCH (n:Person), (m:Person) WHERE n.name = m.name RETURN n, m";

    std::vector<size_t> positions;
    findPositions("fuse_hash_join", positions);
    ASSERT_EQ(positions.size(), 1);

    DBPassSelection withoutHashJoin;
    withoutHashJoin.disablePosition(positions[0]);

    std::string program;
    generate(query, withoutHashJoin, program);
    EXPECT_EQ(program.find("db.hash_join"), std::string::npos) << program;

    generate(query, DBPassSelection {}, program);
    EXPECT_NE(program.find("db.hash_join"), std::string::npos) << program;
}

TEST_F(DBPassSelectionTest, explainSkipsADisabledPosition) {
    const std::string_view query = "MATCH (n:Person), (m:Person) WHERE n.name = m.name RETURN n, m";

    std::vector<size_t> positions;
    findPositions("fuse_hash_join", positions);
    ASSERT_EQ(positions.size(), 1);

    DBPassSelection withoutHashJoin;
    withoutHashJoin.disablePosition(positions[0]);

    ExplainRequest request;
    ASSERT_TRUE(request.requestPass("after", "fuse_hash_join"));
    ExplainReport report(&request);

    std::string program;
    generate(query, withoutHashJoin, program, &report);

    EXPECT_EQ(report.getRowCount(), 0);
    EXPECT_EQ(program.find("db.hash_join"), std::string::npos) << program;
}

TEST_F(DBPassSelectionTest, rejectsAPositionPastThePipeline) {
    DBPassSelection selection;
    EXPECT_THROW(selection.disablePosition(DBPassPipeline::getPassCount()), TuringException);
}

TEST_F(DBPassSelectionTest, rejectsALimitPastThePipeline) {
    DBPassSelection selection;
    EXPECT_NO_THROW(selection.setBisectLimit(DBPassPipeline::getPassCount()));
    EXPECT_THROW(selection.setBisectLimit(DBPassPipeline::getPassCount() + 1), TuringException);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
