#include <gtest/gtest.h>

#include <stdlib.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/ExtensibleDialect.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"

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
#include "DBPassSelection.h"
#include "DBPasses.h"
#include "DBProgramGenerator.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "TuringException.h"
#include "ExitWithTestOutcome.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view QUERY = "MATCH (n:Person) RETURN count(n)";
constexpr std::string_view THROWING_PASS = "count_from_metadata";
constexpr std::string_view THROWING_PASS_REMARK = "CountFromMetadata";
constexpr std::string_view MESSAGE = "the observer failed";
constexpr size_t UNSELECTED_POSITION = 0;
constexpr unsigned TIMEOUT_SECONDS = 60;

enum class ObserverCallback {
    PassStarted,
    PassEnded,
    Remark,
};

enum class PipelineRun {
    Full,
    Selection,
    Explain,
};

struct ThrowCase {
    ObserverCallback _callback {ObserverCallback::PassStarted};
    PipelineRun _run {PipelineRun::Full};
};

class ObserverFailure : public TuringException {
public:
    explicit ObserverFailure(std::string&& message)
        : TuringException(std::move(message))
    {
    }
};

class RecordingObserver : public PlannerObserver {
public:
    void onPassStarted(const PlannerPass& pass) override {
        _startedPositions.push_back(pass._position);
    }

    void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) override {
        _endedPositions.push_back(pass._position);
    }

    void onRemark(const PlannerPass& pass, const PlannerRemark& remark) override {
        if (pass._name == THROWING_PASS) {
            _throwingPassRemarks.emplace_back(remark._name);
        }
    }

    const std::vector<size_t>& getStartedPositions() const { return _startedPositions; }
    const std::vector<size_t>& getEndedPositions() const { return _endedPositions; }
    const std::vector<std::string>& getThrowingPassRemarks() const { return _throwingPassRemarks; }

private:
    std::vector<size_t> _startedPositions;
    std::vector<size_t> _endedPositions;
    std::vector<std::string> _throwingPassRemarks;
};

class ThrowingObserver : public RecordingObserver {
public:
    explicit ThrowingObserver(ObserverCallback callback)
        : _callback(callback)
    {
    }

    void onPassStarted(const PlannerPass& pass) override {
        RecordingObserver::onPassStarted(pass);
        throwAt(ObserverCallback::PassStarted, pass);
    }

    void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) override {
        RecordingObserver::onPassEnded(pass, duration, changedTheIR, moduleAfter);
        throwAt(ObserverCallback::PassEnded, pass);
    }

    void onRemark(const PlannerPass& pass, const PlannerRemark& remark) override {
        RecordingObserver::onRemark(pass, remark);
        throwAt(ObserverCallback::Remark, pass);
    }

private:
    ObserverCallback _callback {ObserverCallback::PassStarted};

    void throwAt(ObserverCallback callback, const PlannerPass& pass) const {
        if (callback == _callback && pass._name == THROWING_PASS) {
            throw ObserverFailure(std::string(MESSAGE));
        }
    }
};

class PlannerHarness {
public:
    PlannerHarness() {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        _mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        _mlirContext.getOrLoadDialect<mlir::db::DB>();
        _mlirContext.getOrLoadDialect<mlir::nl::NL>();

        _passPipeline = std::make_unique<DBPassPipeline>(&_mlirContext);
    }

    void generate(PipelineRun run, PlannerObserver* observer) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();
        const CardinalityEstimation estimation(view);

        CypherAST ast(nullptr, QUERY);
        CypherParser parser(&ast);
        parser.parse(QUERY);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        mlir::OpBuilder builder(&_mlirContext);
        mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = owningModule.get();

        ExplainRequest request;
        ExplainReport report(&request);
        ExplainReport* explain = nullptr;
        if (run == PipelineRun::Explain) {
            request.requestStage("passes");
            explain = &report;
        }

        DBPassSelection selection;
        if (run == PipelineRun::Selection) {
            selection.disablePosition(UNSELECTED_POSITION);
        }

        const mlir::db::DBPassContext passContext {._estimation = &estimation, ._observer = observer};
        DBProgramGenerator generator(&module, explain, passContext);
        generator.setPassPipeline(_passPipeline.get());
        generator.setPassSelection(selection);
        generator.generate(&ast);
    }

    IRContext& getContext() { return _mlirContext; }

private:
    IRContext _mlirContext;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    std::unique_ptr<Graph> _graph;
};

size_t findFirstPosition(std::string_view passName) {
    std::vector<std::string_view> passNames;
    DBPassPipeline::fillPassNames(passNames);

    for (size_t position = 0; position < passNames.size(); position++) {
        if (passNames[position] == passName) {
            return position;
        }
    }

    ADD_FAILURE() << "the pipeline runs no pass " << passName;
    return 0;
}

size_t countSelectedPasses(PipelineRun run) {
    const size_t passCount = DBPassPipeline::getPassCount();
    return run == PipelineRun::Selection ? passCount - 1 : passCount;
}

const char* toString(ObserverCallback callback) {
    switch (callback) {
        case ObserverCallback::PassStarted:
            return "OnPassStarted";
        break;
        case ObserverCallback::PassEnded:
            return "OnPassEnded";
        break;
        case ObserverCallback::Remark:
            return "OnRemark";
        break;
    }

    return "";
}

const char* toString(PipelineRun run) {
    switch (run) {
        case PipelineRun::Full:
            return "InTheFullPipeline";
        break;
        case PipelineRun::Selection:
            return "InASelection";
        break;
        case PipelineRun::Explain:
            return "InExplainPasses";
        break;
    }

    return "";
}

constexpr std::array<ThrowCase, 9> ALL_THROW_CASES = {{
    {._callback = ObserverCallback::PassStarted, ._run = PipelineRun::Full},
    {._callback = ObserverCallback::PassStarted, ._run = PipelineRun::Selection},
    {._callback = ObserverCallback::PassStarted, ._run = PipelineRun::Explain},
    {._callback = ObserverCallback::PassEnded, ._run = PipelineRun::Full},
    {._callback = ObserverCallback::PassEnded, ._run = PipelineRun::Selection},
    {._callback = ObserverCallback::PassEnded, ._run = PipelineRun::Explain},
    {._callback = ObserverCallback::Remark, ._run = PipelineRun::Full},
    {._callback = ObserverCallback::Remark, ._run = PipelineRun::Selection},
    {._callback = ObserverCallback::Remark, ._run = PipelineRun::Explain},
}};

std::string throwCaseName(const testing::TestParamInfo<ThrowCase>& info) {
    std::string name = toString(info.param._callback);
    name += toString(info.param._run);

    return name;
}

std::string callbackName(const testing::TestParamInfo<ObserverCallback>& info) {
    return toString(info.param);
}

ThrowCase scenarioCase;
ObserverCallback scenarioCallback {ObserverCallback::PassStarted};

void loadsANewDialectAfterTheThrow() {
    PlannerHarness harness;
    ThrowingObserver observer(scenarioCase._callback);
    EXPECT_THROW(harness.generate(scenarioCase._run, &observer), ObserverFailure);

    IRContext& context = harness.getContext();
    const mlir::DynamicDialect* dialect = context.getOrLoadDynamicDialect("observer_probe", [](mlir::DynamicDialect*) {});
    EXPECT_NE(dialect, nullptr);
}

void anotherThreadRunsThePipelineAfterTheThrow() {
    PlannerHarness harness;
    ThrowingObserver observer(scenarioCallback);
    EXPECT_THROW(harness.generate(PipelineRun::Full, &observer), ObserverFailure);

    RecordingObserver nextObserver;
    std::thread next([&harness, &nextObserver] {
        harness.generate(PipelineRun::Full, &nextObserver);
    });
    next.join();

    EXPECT_EQ(nextObserver.getStartedPositions().size(), DBPassPipeline::getPassCount());
}

}

class PlannerObserverExceptionTest : public TuringTest,
                                     public testing::WithParamInterface<ThrowCase> {
protected:
    void initialize() override {
        _harness = std::make_unique<PlannerHarness>();
        _throwingPosition = findFirstPosition(THROWING_PASS);
    }

    std::unique_ptr<PlannerHarness> _harness;
    size_t _throwingPosition {0};
};

TEST_P(PlannerObserverExceptionTest, throwsTheObserverExceptionToTheCaller) {
    const ThrowCase& testCase = GetParam();
    ThrowingObserver observer(testCase._callback);

    try {
        _harness->generate(testCase._run, &observer);
        ADD_FAILURE() << "the query compiled, expected the observer's exception";
    } catch (const ObserverFailure& e) {
        EXPECT_EQ(std::string_view(e.what()), MESSAGE);
    }

    IRContext& context = _harness->getContext();
    EXPECT_EQ(context.getRemarkEngine(), nullptr);
}

TEST_P(PlannerObserverExceptionTest, startsNoPassAfterTheThrowingOne) {
    const ThrowCase& testCase = GetParam();
    ThrowingObserver observer(testCase._callback);
    EXPECT_THROW(_harness->generate(testCase._run, &observer), ObserverFailure);

    const std::vector<size_t>& startedPositions = observer.getStartedPositions();
    ASSERT_FALSE(startedPositions.empty());
    EXPECT_EQ(startedPositions.back(), _throwingPosition);

    for (const size_t position : startedPositions) {
        EXPECT_LE(position, _throwingPosition);
    }
}

TEST_P(PlannerObserverExceptionTest, runsEveryPassOfTheNextQuery) {
    const ThrowCase& testCase = GetParam();
    ThrowingObserver observer(testCase._callback);
    EXPECT_THROW(_harness->generate(testCase._run, &observer), ObserverFailure);

    RecordingObserver nextObserver;
    _harness->generate(testCase._run, &nextObserver);

    EXPECT_EQ(nextObserver.getStartedPositions().size(), countSelectedPasses(testCase._run));

    const std::vector<std::string> expectedRemarks {std::string(THROWING_PASS_REMARK)};
    EXPECT_EQ(nextObserver.getThrowingPassRemarks(), expectedRemarks);
    IRContext& context = _harness->getContext();
    EXPECT_EQ(context.getRemarkEngine(), nullptr);
}

TEST_P(PlannerObserverExceptionTest, callsTheObserverNoMoreAfterTheThrow) {
    const ThrowCase& testCase = GetParam();
    ThrowingObserver observer(testCase._callback);
    EXPECT_THROW(_harness->generate(testCase._run, &observer), ObserverFailure);

    const std::vector<size_t>& endedPositions = observer.getEndedPositions();
    const size_t throwingPassEnds = static_cast<size_t>(std::count(endedPositions.begin(), endedPositions.end(), _throwingPosition));

    if (testCase._callback == ObserverCallback::PassStarted) {
        EXPECT_EQ(throwingPassEnds, 0u);
    } else if (testCase._callback == ObserverCallback::PassEnded) {
        EXPECT_EQ(throwingPassEnds, 1u);
    } else {
        EXPECT_EQ(throwingPassEnds, 0u);
    }

    for (const size_t position : observer.getStartedPositions()) {
        if (position != _throwingPosition) {
            EXPECT_EQ(std::count(endedPositions.begin(), endedPositions.end(), position), 1) << "position " << position;
        }
    }
}

INSTANTIATE_TEST_SUITE_P(EveryCallbackAndRun,
                         PlannerObserverExceptionTest,
                         testing::ValuesIn(ALL_THROW_CASES),
                         throwCaseName);

class PlannerObserverExceptionContextTest : public TuringTest,
                                            public testing::WithParamInterface<ThrowCase> {
};

TEST_P(PlannerObserverExceptionContextTest, loadsANewDialectAfterTheThrow) {
    scenarioCase = GetParam();
    EXPECT_EXIT(exitWithTestOutcome(loadsANewDialectAfterTheThrow, TIMEOUT_SECONDS), testing::ExitedWithCode(EXIT_SUCCESS), "");
}

INSTANTIATE_TEST_SUITE_P(EveryCallbackAndRun,
                         PlannerObserverExceptionContextTest,
                         testing::ValuesIn(ALL_THROW_CASES),
                         throwCaseName);

class PlannerObserverExceptionThreadTest : public TuringTest,
                                           public testing::WithParamInterface<ObserverCallback> {
};

TEST_P(PlannerObserverExceptionThreadTest, anotherThreadRunsThePipelineAfterTheThrow) {
    scenarioCallback = GetParam();
    EXPECT_EXIT(exitWithTestOutcome(anotherThreadRunsThePipelineAfterTheThrow, TIMEOUT_SECONDS), testing::ExitedWithCode(EXIT_SUCCESS), "");
}

INSTANTIATE_TEST_SUITE_P(EveryCallback,
                         PlannerObserverExceptionThreadTest,
                         testing::Values(ObserverCallback::PassStarted, ObserverCallback::PassEnded, ObserverCallback::Remark),
                         callbackName);

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv, [] {
        GTEST_FLAG_SET(death_test_style, "threadsafe");
    });
}
