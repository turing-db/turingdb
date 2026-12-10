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
#include "ExplainReport.h"
#include "ExplainRequest.h"
#include "PlannerObserver.h"

#include "DBDialect.h"
#include "DBPassPipeline.h"
#include "DBPasses.h"
#include "DBPlannerInstrumentation.h"
#include "DBProgramGenerator.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

struct RecordedRemark {
    size_t _position {0};
    std::string _pass;
    PlannerRemarkKind _kind {PlannerRemarkKind::Passed};
    std::string _name;
    std::string _op;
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
    void onPassStarted(const PlannerPass& pass) override {
        _passInFlight = pass._name;
    }

    void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) override {
        _passInFlight.clear();
    }

    void onRemark(const PlannerPass& pass, const PlannerRemark& remark) override {
        EXPECT_EQ(pass._name, _passInFlight);

        RecordedRemark& recorded = _remarks.emplace_back();
        recorded._position = pass._position;
        recorded._pass = pass._name;
        recorded._kind = remark._kind;
        recorded._name = remark._name;
        recorded._op = remark._op;

        for (const PlannerRemarkArg& arg : remark._args) {
            recorded._args.emplace_back(arg._key, arg._value);
        }
    }

    const std::vector<RecordedRemark>& getRemarks() const { return _remarks; }

    void fillRemarksOf(std::string_view pass, std::vector<const RecordedRemark*>& remarks) const {
        for (const RecordedRemark& remark : _remarks) {
            if (remark._pass == pass) {
                remarks.push_back(&remark);
            }
        }
    }

private:
    std::string _passInFlight;
    std::vector<RecordedRemark> _remarks;
};

class ThrowingObserver : public RemarkRecordingObserver {
public:
    explicit ThrowingObserver(std::string_view throwingPass)
        : _throwingPass(throwingPass)
    {
    }

    void onPassStarted(const PlannerPass& pass) override {
        RemarkRecordingObserver::onPassStarted(pass);
        if (pass._name == _throwingPass) {
            throw TuringException("the observer failed");
        }
    }

private:
    std::string_view _throwingPass;
};

}

class PlannerRemarksTest : public TuringTest {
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

    void generate(std::string_view query, mlir::db::DBPassContext passContext, ExplainReport* explain = nullptr) {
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
        DBProgramGenerator generator(&module, explain, passContext);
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

TEST_F(PlannerRemarksTest, countReadOffTheGraphCounts) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) RETURN count(n)", &observer);

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("count_from_metadata", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark._kind, PlannerRemarkKind::Passed);
    EXPECT_EQ(remark._name, "CountFromMetadata");
    EXPECT_NE(remark._op.find("db.count"), std::string::npos) << remark._op;
    EXPECT_FALSE(remark.getArg("Reason").empty());
}

TEST_F(PlannerRemarksTest, countOverPendingWritesIsKept) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) RETURN count(n)", mlir::db::DBPassContext {._hasPendingWrites = true, ._observer = &observer});

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("count_from_metadata", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark._kind, PlannerRemarkKind::Missed);
    EXPECT_EQ(remark._name, "CountedOverTheRows");
    EXPECT_NE(remark.getArg("Reason").find("writes"), std::string::npos) << remark.getArg("Reason");
}

TEST_F(PlannerRemarksTest, countOfDistinctRowsIsKept) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) RETURN count(DISTINCT n)", &observer);

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("count_from_metadata", remarks);
    ASSERT_EQ(remarks.size(), 1);
    EXPECT_EQ(remarks[0]->_kind, PlannerRemarkKind::Missed);
    EXPECT_EQ(remarks[0]->_name, "CountedOverTheRows");
}

TEST_F(PlannerRemarksTest, forcedHashJoinIsFused) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person), (b:Person) WHERE a.name = b.name RETURN a, b",
             mlir::db::DBPassContext {._observer = &observer, ._settings = {._hashJoinMode = mlir::db::HashJoinMode::ALWAYS}});

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("fuse_hash_join", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark._kind, PlannerRemarkKind::Passed);
    EXPECT_EQ(remark._name, "FusedHashJoin");
    EXPECT_NE(remark._op.find("db.cross_product"), std::string::npos) << remark._op;
    EXPECT_NE(remark.getArg("Reason").find("forced"), std::string::npos) << remark.getArg("Reason");
    EXPECT_FALSE(remark.getArg("Build").empty());
}

TEST_F(PlannerRemarksTest, hashJoinTurnedOffKeepsTheProduct) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person), (b:Person) WHERE a.name = b.name RETURN a, b",
             mlir::db::DBPassContext {._observer = &observer, ._settings = {._hashJoinMode = mlir::db::HashJoinMode::NEVER}});

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("fuse_hash_join", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark._kind, PlannerRemarkKind::Missed);
    EXPECT_EQ(remark._name, "KeptCrossProduct");
    EXPECT_NE(remark._op.find("db.cross_product"), std::string::npos) << remark._op;
    EXPECT_NE(remark.getArg("Reason").find("turned off"), std::string::npos) << remark.getArg("Reason");
}

TEST_F(PlannerRemarksTest, removesTheRemarkEngineAfterTheRun) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) RETURN count(n)", &observer);
    EXPECT_EQ(_mlirContext.getRemarkEngine(), nullptr);

    generate("MATCH (n:Person) RETURN count(n)", nullptr);
    EXPECT_EQ(_mlirContext.getRemarkEngine(), nullptr);
    EXPECT_EQ(observer.getRemarks().size(), 1);
}

TEST_F(PlannerRemarksTest, scopeLeftByAnExceptionRemovesTheRemarkEngine) {
    RemarkRecordingObserver observer;
    const mlir::db::DBPassContext passContext {._observer = &observer};
    mlir::db::DBPlannerInstrumentation instrumentation(&passContext, 0);

    EXPECT_THROW({
        const mlir::db::DBPlannerRemarkScope remarks(&_mlirContext, &observer, &instrumentation);
        EXPECT_NE(_mlirContext.getRemarkEngine(), nullptr);
        throw TuringException("a pass failed");
    }, TuringException);

    EXPECT_EQ(_mlirContext.getRemarkEngine(), nullptr);
}

TEST_F(PlannerRemarksTest, runLeftByAnExceptionRemovesTheRemarkEngine) {
    ThrowingObserver observer("stage_filter_conjuncts");
    EXPECT_THROW(generate("MATCH (n:Person) RETURN count(n)", &observer), TuringException);
    EXPECT_EQ(_mlirContext.getRemarkEngine(), nullptr);

    generate("MATCH (n:Person) RETURN count(n)", nullptr);
    EXPECT_EQ(observer.getRemarks().size(), 1);
}

TEST_F(PlannerRemarksTest, hearsTheRemarksOfAnExplainedQuery) {
    ExplainRequest request;
    ASSERT_TRUE(request.requestStage("passes"));
    ExplainReport report(&request);

    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) RETURN count(n)", mlir::db::DBPassContext {._observer = &observer}, &report);

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("count_from_metadata", remarks);
    ASSERT_EQ(remarks.size(), 1);
    EXPECT_EQ(remarks[0]->_name, "CountFromMetadata");
    EXPECT_EQ(_mlirContext.getRemarkEngine(), nullptr);
}

TEST_F(PlannerRemarksTest, productKeptOverTwoEqualitiesIsReportedOnce) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person), (b:Person) WHERE a.name = b.name AND a.age = b.age RETURN a, b",
             mlir::db::DBPassContext {._observer = &observer, ._settings = {._hashJoinMode = mlir::db::HashJoinMode::NEVER}});

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("fuse_hash_join", remarks);
    ASSERT_EQ(remarks.size(), 1);
    EXPECT_EQ(remarks[0]->_name, "KeptCrossProduct");
}

TEST_F(PlannerRemarksTest, fusionOfFactorsEstimatedEqualBuildsNoSmallerFactor) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person), (b:Person) WHERE a.name = b.name RETURN a, b",
             mlir::db::DBPassContext {._observer = &observer, ._settings = {._hashJoinMode = mlir::db::HashJoinMode::ALWAYS}});

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("fuse_hash_join", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark.getArg("Build"), "right factor");
    EXPECT_EQ(remark.getArg("Remark").find("fewer"), std::string_view::npos) << remark.getArg("Remark");
}

TEST_F(PlannerRemarksTest, rerootsAtTheCheaperEnd) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person)-[:INTERESTED_IN]->(b:Interest {name: 'Cooking'}) RETURN a", &observer);

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("reroot_pattern_at_cheapest_node", remarks);
    ASSERT_EQ(remarks.size(), 2);

    const RecordedRemark& rerooted = *remarks[0];
    EXPECT_EQ(rerooted._kind, PlannerRemarkKind::Passed);
    EXPECT_EQ(rerooted._name, "Rerooted");
    EXPECT_NE(rerooted._op.find("db.scan_nodes_by_label([\"Person\"])"), std::string::npos) << rerooted._op;
    EXPECT_EQ(rerooted.getArg("StartLabels"), "[\"Interest\"]");

    const RecordedRemark& kept = *remarks[1];
    EXPECT_EQ(kept._kind, PlannerRemarkKind::Missed);
    EXPECT_EQ(kept._name, "KeptRoot");
    EXPECT_NE(kept._op.find("db.scan_nodes_by_label([\"Interest\"])"), std::string::npos) << kept._op;
}

TEST_F(PlannerRemarksTest, keepsTheRootOfAPatternAlreadyCheapest) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person)-->(b:Interest) RETURN a", &observer);

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("reroot_pattern_at_cheapest_node", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark._kind, PlannerRemarkKind::Missed);
    EXPECT_EQ(remark._name, "KeptRoot");
    EXPECT_NE(remark._op.find("db.scan_nodes_by_label([\"Person\"])"), std::string::npos) << remark._op;
    EXPECT_FALSE(remark.getArg("Reason").empty());
}

TEST_F(PlannerRemarksTest, fusesEndpointLabelsIntoTheEdgeScan) {
    RemarkRecordingObserver observer;
    generate("MATCH (a:Person)-->(b:Interest) RETURN a", &observer);

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("fuse_scan_edges_by_endpoint_label", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark._kind, PlannerRemarkKind::Passed);
    EXPECT_EQ(remark._name, "FusedEndpointLabels");
    EXPECT_NE(remark._op.find("db.scan_out_edges_by_label_src([\"Person\"])"), std::string::npos) << remark._op;
    EXPECT_EQ(remark.getArg("Index"), "in-edges by target labels");
}

TEST_F(PlannerRemarksTest, stagesTheConjuncts) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) WHERE n.name = 'Remy' AND n.hasPhD = true AND n.age > 10 RETURN n", &observer);

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("stage_filter_conjuncts", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark._kind, PlannerRemarkKind::Passed);
    EXPECT_EQ(remark._name, "StagedConjuncts");
    EXPECT_NE(remark._op.find("db.filter"), std::string::npos) << remark._op;
    EXPECT_EQ(remark.getArg("Stages"), "2");
}

TEST_F(PlannerRemarksTest, keepsTheConjunctsInOneStage) {
    RemarkRecordingObserver observer;
    generate("MATCH (n:Person) WHERE n.age > 10 AND n.age < 50 RETURN n", &observer);

    std::vector<const RecordedRemark*> remarks;
    observer.fillRemarksOf("stage_filter_conjuncts", remarks);
    ASSERT_EQ(remarks.size(), 1);

    const RecordedRemark& remark = *remarks[0];
    EXPECT_EQ(remark._kind, PlannerRemarkKind::Missed);
    EXPECT_EQ(remark._name, "KeptOneStage");
    EXPECT_NE(remark._op.find("db.filter"), std::string::npos) << remark._op;
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
