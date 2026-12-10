#include <gtest/gtest.h>

#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <nlohmann/json.hpp>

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

#include "DBDialect.h"
#include "DBLowering.h"
#include "DBPassPipeline.h"
#include "DBPasses.h"
#include "DBPlannerSettingNames.h"
#include "DBProgramGenerator.h"
#include "NLDialect.h"
#include "PlannerReport.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class PlannerReportTest : public TuringTest {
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

    void plan(std::string_view query, mlir::db::DBPassContext passContext, nlohmann::ordered_json& json) {
        PlannerReport report;
        plan(query, passContext, report, json);
    }

    void plan(std::string_view query, mlir::db::DBPassContext passContext, PlannerReport& report, nlohmann::ordered_json& json) {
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
        mlir::OwningOpRef<mlir::ModuleOp> dbModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = dbModule.get();

        passContext._estimation = &estimation;
        passContext._observer = &report;
        report.recordSettings(passContext);

        DBProgramGenerator generator(&module, nullptr, passContext);
        generator.setPassPipeline(_passPipeline.get());
        generator.generate(&ast);
        report.recordDBModule(module);

        _nlModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        const mlir::func::FuncOp dbFunction = module.lookupSymbol<mlir::func::FuncOp>("main");
        ASSERT_TRUE(dbFunction);

        DBLowering lowering(&_mlirContext, &view);
        lowering.lower(dbFunction, *_nlModule);
        report.recordNLModule(*_nlModule);

        std::ostringstream out;
        report.write(out);
        json = nlohmann::ordered_json::parse(out.str());
    }

    IRContext _mlirContext;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    std::unique_ptr<Graph> _graph;
    std::vector<std::string_view> _pipelinePasses;
    mlir::OwningOpRef<mlir::ModuleOp> _nlModule;
};

TEST_F(PlannerReportTest, writesThePassesThenTheFinalIRThenTheSettings) {
    nlohmann::ordered_json json;
    plan("MATCH (n:Person) RETURN n.name", mlir::db::DBPassContext {}, json);

    std::vector<std::string> keys;
    for (const auto& [key, value] : json.items()) {
        keys.push_back(key);
    }
    const std::vector<std::string> expectedKeys {"version", "passes", "db_ir", "nl_ir", "settings"};
    EXPECT_EQ(keys, expectedKeys);

    EXPECT_EQ(json["version"], PlannerReport::SCHEMA_VERSION);
}

TEST_F(PlannerReportTest, reportsEveryPassInOrderWithItsIR) {
    nlohmann::ordered_json json;
    plan("MATCH (n:Person) RETURN n.name", mlir::db::DBPassContext {}, json);

    const nlohmann::ordered_json& passes = json["passes"];
    ASSERT_TRUE(passes.is_array());
    ASSERT_EQ(passes.size(), _pipelinePasses.size());

    for (size_t position = 0; position < passes.size(); position++) {
        const nlohmann::ordered_json& pass = passes[position];
        EXPECT_EQ(pass["position"], position);
        EXPECT_EQ(pass["name"], _pipelinePasses[position]);
        EXPECT_TRUE(pass["duration_ns"].is_number_unsigned());
        EXPECT_TRUE(pass["changed_ir"].is_boolean());
        EXPECT_TRUE(pass["remarks"].is_array());

        const std::string ir = pass["ir"];
        EXPECT_NE(ir.find("func.func @main"), std::string::npos) << _pipelinePasses[position];
    }

    const nlohmann::ordered_json* fuseScanByLabel = nullptr;
    for (const nlohmann::ordered_json& pass : passes) {
        if (pass["name"] == "fuse_scan_by_label") {
            fuseScanByLabel = &pass;
            break;
        }
    }
    ASSERT_NE(fuseScanByLabel, nullptr);
    EXPECT_TRUE((*fuseScanByLabel)["changed_ir"]);

    EXPECT_EQ(passes.back()["ir"], json["db_ir"]);
}

TEST_F(PlannerReportTest, reportsTheLoweredNLProgram) {
    nlohmann::ordered_json json;
    plan("MATCH (n:Person) RETURN n.name", mlir::db::DBPassContext {}, json);

    const std::string dbIR = json["db_ir"];
    EXPECT_NE(dbIR.find("db."), std::string::npos);

    std::string nlIR;
    ExplainReport::renderModule(*_nlModule, nlIR);
    EXPECT_EQ(json["nl_ir"], nlIR);

    const mlir::Dialect* dbDialect = _mlirContext.getLoadedDialect<mlir::db::DB>();
    const mlir::Dialect* nlDialect = _mlirContext.getLoadedDialect<mlir::nl::NL>();
    size_t nlOperationCount = 0;
    _nlModule->walk([&](mlir::Operation* operation) {
        const mlir::Dialect* dialect = operation->getDialect();
        EXPECT_NE(dialect, dbDialect) << operation->getName().getStringRef().str();
        if (dialect == nlDialect) {
            nlOperationCount++;
        }
    });
    EXPECT_GT(nlOperationCount, 0);
}

TEST_F(PlannerReportTest, reportsOnlyTheLastQueryWhenReused) {
    PlannerReport report;
    nlohmann::ordered_json first;
    plan("MATCH (n:Person)-->(m) RETURN m", mlir::db::DBPassContext {}, report, first);

    nlohmann::ordered_json second;
    plan("MATCH (n:Person) RETURN n.name", mlir::db::DBPassContext {}, report, second);

    nlohmann::ordered_json alone;
    plan("MATCH (n:Person) RETURN n.name", mlir::db::DBPassContext {}, alone);

    const nlohmann::ordered_json& passes = second["passes"];
    ASSERT_EQ(passes.size(), _pipelinePasses.size());
    for (size_t position = 0; position < passes.size(); position++) {
        EXPECT_EQ(passes[position]["position"], position);
        EXPECT_EQ(passes[position]["ir"], alone["passes"][position]["ir"]);
    }

    EXPECT_EQ(second["db_ir"], alone["db_ir"]);
    EXPECT_EQ(second["nl_ir"], alone["nl_ir"]);
}

TEST_F(PlannerReportTest, reportsTheSettingsTheRunUsed) {
    nlohmann::ordered_json json;
    mlir::db::DBPassContext passContext {._hasPendingWrites = true};
    passContext._settings._hashJoinMode = mlir::db::HashJoinMode::NEVER;
    passContext._settings._costModel._rerootGainFactor = 2.0;
    plan("MATCH (n:Person)-->(m) RETURN m", passContext, json);

    const nlohmann::ordered_json& settings = json["settings"];
    EXPECT_EQ(settings["has_estimation"], true);
    EXPECT_EQ(settings["has_pending_writes"], true);
    EXPECT_EQ(settings["hash_join_mode"], "never");
    EXPECT_EQ(settings["cost_model"]["reroot_gain_factor"], 2.0);
    EXPECT_EQ(settings["cost_model"].size(), mlir::db::PlannerSettingNames::getCostModelFields().size());
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
