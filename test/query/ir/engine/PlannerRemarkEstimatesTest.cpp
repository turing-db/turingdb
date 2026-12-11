#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"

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
#include "PlannerObserver.h"

#include "DBDialect.h"
#include "DBPassPipeline.h"
#include "DBPasses.h"
#include "DBProgramGenerator.h"
#include "DBRemarks.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

struct RecordedRemark {
    std::string _pass;
    std::string _name;
    std::vector<std::pair<std::string, std::string>> _args;

    std::string_view getArg(std::string_view key) const {
        for (const auto& [argKey, value] : _args) {
            if (argKey == key) {
                return value;
            }
        }

        return {};
    }
};

class RemarkRecordingObserver : public PlannerObserver {
public:
    void onRemark(const PlannerPass& pass, const PlannerRemark& remark) override {
        RecordedRemark& recorded = _remarks.emplace_back();
        recorded._pass = pass._name;
        recorded._name = remark._name;

        for (const PlannerRemarkArg& arg : remark._args) {
            recorded._args.emplace_back(arg._key, arg._value);
        }
    }

    const RecordedRemark* findRemark(std::string_view pass, std::string_view name) const {
        for (const RecordedRemark& remark : _remarks) {
            if (remark._pass == pass && remark._name == name) {
                return &remark;
            }
        }

        return nullptr;
    }

private:
    std::vector<RecordedRemark> _remarks;
};

}

class PlannerRemarkEstimatesTest : public TuringTest {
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

    void generate(std::string_view query, mlir::db::DBPassContext passContext) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();
        const CardinalityEstimation estimation(view);

        CypherAST ast(nullptr, query);
        CypherParser parser(&ast);
        parser.parse(query);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        mlir::OpBuilder builder(&_mlirContext);
        mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = owningModule.get();

        passContext._estimation = &estimation;
        DBProgramGenerator generator(&module, nullptr, passContext);
        generator.setPassPipeline(_passPipeline.get());
        generator.generate(&ast);
    }

    void generate(std::string_view query, PlannerObserver* observer) {
        generate(query, mlir::db::DBPassContext {._observer = observer});
    }

    IRContext _mlirContext;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    std::unique_ptr<Graph> _graph;
};

TEST_F(PlannerRemarkEstimatesTest, rerootNamesBothStarts) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person)-[:INTERESTED_IN]->(b:Interest {name: 'Cooking'}) RETURN a", &observer);

    const RecordedRemark* rerooted = observer.findRemark("reroot_pattern_at_cheapest_node", "Rerooted");
    ASSERT_NE(rerooted, nullptr);
    EXPECT_EQ(rerooted->getArg("Estimate"), "started at Interest: 1 row, cost 7, against Person: 8 rows, cost 72 as written");

    const RecordedRemark* kept = observer.findRemark("reroot_pattern_at_cheapest_node", "KeptRoot");
    ASSERT_NE(kept, nullptr);
    EXPECT_EQ(kept->getArg("Estimate"), "started at Interest: 1 row, cost 7");
}

TEST_F(PlannerRemarkEstimatesTest, keptRootNamesTheCheapestOtherStart) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person)-->(b:Interest) RETURN a", &observer);

    const RecordedRemark* kept = observer.findRemark("reroot_pattern_at_cheapest_node", "KeptRoot");
    ASSERT_NE(kept, nullptr);
    EXPECT_EQ(kept->getArg("Estimate"), "started at Person: 8 rows, cost 57, against Interest: 10 rows, cost 55 at the cheapest start");
}

TEST_F(PlannerRemarkEstimatesTest, rerootOfAJoinFactorNamesTheCostBeforeTheJoin) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person)-[:KNOWS_WELL]->(b:Person), (c:Interest) WHERE b.name = c.name RETURN a, b, c",
             mlir::db::DBPassContext {._observer = &observer, ._settings = {._hashJoinMode = mlir::db::HashJoinMode::ALWAYS}});

    const RecordedRemark* rerooted = observer.findRemark("reroot_pattern_at_cheapest_node", "Rerooted");
    ASSERT_NE(rerooted, nullptr);
    EXPECT_EQ(rerooted->getArg("Estimate"), "started at Person: 8 rows, cost 33 (19 before the join), against Person: 8 rows, cost 45 (31 before the join) as written");
}

TEST_F(PlannerRemarkEstimatesTest, hashJoinNamesTheFactorRows) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person), (b:Interest) WHERE a.name = b.name RETURN a, b",
             mlir::db::DBPassContext {._observer = &observer, ._settings = {._hashJoinMode = mlir::db::HashJoinMode::ALWAYS}});

    const RecordedRemark* fused = observer.findRemark("fuse_hash_join", "FusedHashJoin");
    ASSERT_NE(fused, nullptr);
    EXPECT_EQ(fused->getArg("Estimate"), "builds the left factor: 8 rows against 10 rows");
}

TEST_F(PlannerRemarkEstimatesTest, keptProductNamesThePairs) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person), (b:Interest) WHERE a.name = b.name RETURN a, b", &observer);

    const RecordedRemark* kept = observer.findRemark("fuse_hash_join", "KeptCrossProduct");
    ASSERT_NE(kept, nullptr);
    EXPECT_EQ(kept->getArg("Estimate"), "Person: 8 rows by Interest: 10 rows, 80 pairs");
}

TEST_F(PlannerRemarkEstimatesTest, keptProductNamesTheLimit) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person), (b:Interest) WHERE a.name = b.name RETURN a, b LIMIT 5", &observer);

    const RecordedRemark* kept = observer.findRemark("fuse_hash_join", "KeptCrossProduct");
    ASSERT_NE(kept, nullptr);
    EXPECT_EQ(kept->getArg("Estimate"), "Person: 8 rows by Interest: 10 rows, 80 pairs, under a LIMIT of 5");
}

TEST_F(PlannerRemarkEstimatesTest, endpointLabelsNameBothIndexes) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person)-->(b:Interest) RETURN a", &observer);

    const RecordedRemark* fused = observer.findRemark("fuse_scan_edges_by_endpoint_label", "FusedEndpointLabels");
    ASSERT_NE(fused, nullptr);
    EXPECT_EQ(fused->getArg("Estimate"), "in-edges of Interest: 15 edges against out-edges of Person: 17 edges");
}

TEST_F(PlannerRemarkEstimatesTest, stagesNameTheShareEachConjunctKeeps) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) WHERE n.name = 'Remy' AND n.hasPhD = true AND n.age > 10 RETURN n", &observer);

    const RecordedRemark* staged = observer.findRemark("stage_filter_conjuncts", "StagedConjuncts");
    ASSERT_NE(staged, nullptr);
    EXPECT_EQ(staged->getArg("Estimate"), "stage 1: db.gt keeps 33.3%; stage 2: db.eq keeps 50.0%");
}

TEST_F(PlannerRemarkEstimatesTest, oneStageNamesTheShareEachConjunctKeeps) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) WHERE n.age > 10 AND n.age < 50 RETURN n", &observer);

    const RecordedRemark* kept = observer.findRemark("stage_filter_conjuncts", "KeptOneStage");
    ASSERT_NE(kept, nullptr);
    EXPECT_EQ(kept->getArg("Estimate"), "db.gt keeps 33.3%, db.lt keeps 33.3%");
}

TEST_F(PlannerRemarkEstimatesTest, oneStageNamesTheConjunctsThePlannerRanked) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) WITH n, n.age IS NOT NULL AND n.name IS NOT NULL AS known WHERE n.age > 10 AND known RETURN n, known", &observer);

    const RecordedRemark* kept = observer.findRemark("stage_filter_conjuncts", "KeptOneStage");
    ASSERT_NE(kept, nullptr);
    EXPECT_EQ(kept->getArg("Estimate"), "db.and keeps 100.0%, db.gt keeps 33.3%");
}

TEST_F(PlannerRemarkEstimatesTest, countsRoundToTheirPrintedPrecision) {
    const auto printed = [](double count) {
        std::string text;
        mlir::db::appendCount(count, "row", text);
        return text;
    };

    EXPECT_EQ(printed(0), "0 rows");
    EXPECT_EQ(printed(0.001), "0 rows");
    EXPECT_EQ(printed(0.5), "0.50 rows");
    EXPECT_EQ(printed(0.996), "1 row");
    EXPECT_EQ(printed(1), "1 row");
    EXPECT_EQ(printed(5000), "5,000 rows");
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
