#include <gtest/gtest.h>

#include <chrono>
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
#include "DBProgramGenerator.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

struct RecordedPass {
    size_t _position {0};
    std::string _name;
    std::string _before;
    std::string _after;
    bool _ended {false};
    bool _changedTheIR {false};
    std::chrono::nanoseconds _duration {0};
};

void renderOperation(mlir::Operation* operation, std::string& text) {
    text.clear();
    llvm::raw_string_ostream stream(text);
    operation->print(stream);
}

class RecordingPlannerObserver : public PlannerObserver {
public:
    void onPassStarted(const PlannerPass& pass) override {
        RecordedPass& recorded = _passes.emplace_back();
        recorded._position = pass._position;
        recorded._name = pass._name;
        renderOperation(pass._module, recorded._before);
    }

    void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) override {
        ASSERT_FALSE(_passes.empty());

        RecordedPass& recorded = _passes.back();
        EXPECT_EQ(recorded._position, pass._position);
        EXPECT_EQ(recorded._name, pass._name);
        EXPECT_FALSE(recorded._ended);

        recorded._ended = true;
        recorded._changedTheIR = changedTheIR;
        recorded._duration = duration;
        renderOperation(pass._module, recorded._after);
    }

    const std::vector<RecordedPass>& getPasses() const { return _passes; }

private:
    std::vector<RecordedPass> _passes;
};

}

class PlannerObserverTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        _mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        _mlirContext.getOrLoadDialect<mlir::db::DB>();
        _mlirContext.getOrLoadDialect<mlir::nl::NL>();

        _passPipeline = std::make_unique<DBPassPipeline>(&_mlirContext);
        DBPassPipeline::fillPassNames(_pipelinePasses);
    }

    void generate(std::string_view query, PlannerObserver* observer, ExplainReport* explain = nullptr) {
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

        const mlir::db::DBPassContext passContext {._estimation = &estimation, ._observer = observer};
        DBProgramGenerator generator(&module, explain, passContext);
        generator.setPassPipeline(_passPipeline.get());
        generator.generate(&ast);
    }

    void expectTimeline(const RecordingPlannerObserver& observer) {
        const std::vector<RecordedPass>& passes = observer.getPasses();
        ASSERT_EQ(passes.size(), _pipelinePasses.size());

        for (size_t position = 0; position < passes.size(); position++) {
            const RecordedPass& pass = passes[position];
            EXPECT_EQ(pass._position, position);
            EXPECT_EQ(pass._name, _pipelinePasses[position]);
            EXPECT_TRUE(pass._ended) << pass._name;
            EXPECT_EQ(pass._changedTheIR, pass._before != pass._after) << pass._name;

            if (position > 0) {
                EXPECT_EQ(pass._before, passes[position - 1]._after) << pass._name;
            }
        }
    }

    const RecordedPass* findPass(const RecordingPlannerObserver& observer, std::string_view name) {
        for (const RecordedPass& pass : observer.getPasses()) {
            if (pass._name == name) {
                return &pass;
            }
        }

        return nullptr;
    }

    IRContext _mlirContext;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    std::unique_ptr<Graph> _graph;
    std::vector<std::string_view> _pipelinePasses;
};

TEST_F(PlannerObserverTest, hearsEveryPassOfThePipelineInOrder) {
    RecordingPlannerObserver observer;
    generate("MATCH (n:Person) RETURN n.name", &observer);

    expectTimeline(observer);

    const RecordedPass* fuseScanByLabel = findPass(observer, "fuse_scan_by_label");
    ASSERT_NE(fuseScanByLabel, nullptr);
    EXPECT_TRUE(fuseScanByLabel->_changedTheIR);

    const RecordedPass* canonicalizeIDEqualities = findPass(observer, "canonicalize_id_equalities");
    ASSERT_NE(canonicalizeIDEqualities, nullptr);
    EXPECT_FALSE(canonicalizeIDEqualities->_changedTheIR);
}

TEST_F(PlannerObserverTest, restartsTheTimelineOnEachRunOfAReusedPipeline) {
    RecordingPlannerObserver first;
    generate("MATCH (n:Person) RETURN n", &first);
    expectTimeline(first);

    generate("MATCH (n:Person) RETURN n", nullptr);

    RecordingPlannerObserver second;
    generate("MATCH (n:Person)-->(m) RETURN m", &second);
    expectTimeline(second);
}

TEST_F(PlannerObserverTest, hearsThePassesOfAnExplainedQuery) {
    ExplainRequest request;
    ASSERT_TRUE(request.requestStage("passes"));
    ExplainReport report(&request);

    RecordingPlannerObserver observer;
    generate("MATCH (n:Person) RETURN n.name", &observer, &report);

    expectTimeline(observer);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
