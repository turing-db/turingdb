#include <gtest/gtest.h>

#include <stddef.h>

#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <nlohmann/json.hpp>

#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"

#include "Graph.h"
#include "SimpleGraph.h"
#include "statistics/StatisticsWriter.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"
#include "CompilerContext.h"
#include "CypherAnalyzer.h"
#include "CypherAST.h"
#include "CypherParser.h"
#include "ExplainReport.h"

#include "DBPassPipeline.h"
#include "DBPasses.h"
#include "DBProgramGenerator.h"
#include "PlannerReport.h"

#include "PlanTool.h"

#include "Path.h"
#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view JOIN_QUERY =
    "MATCH (a:Person)-[:INTERESTED_IN]->(i:Interest)<-[:INTERESTED_IN]-(b:Person) "
    "WHERE a.name = 'Remy' RETURN b.name";

constexpr std::string_view PRODUCT_QUERY = "MATCH (a:Person), (b:Interest) WHERE a.name = b.name RETURN a, b";

constexpr std::string_view REROOT_QUERY = "MATCH (p:Person)-[:INTERESTED_IN]->(i:Interest) RETURN p, i";

}

class PlanToolTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _statisticsPath = fs::Path {_outDir} / "statistics.json";
        const FrozenCommitTx transaction = _graph->openTransaction();
        StatisticsWriter::write(transaction.viewGraph(), _statisticsPath);
    }

    void plan(PlanTool& tool, std::string_view query, nlohmann::ordered_json& json) {
        PlannerReport report;
        tool.plan(query, report);

        std::ostringstream out;
        report.write(out);
        json = nlohmann::ordered_json::parse(out.str());
    }

    void planOnTheGraph(std::string_view query, std::string& dbIR) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphView view = transaction.viewGraph();
        const CardinalityEstimation estimation(view);

        CypherAST ast(nullptr, query);
        CypherParser parser(&ast);
        parser.parse(query);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        CompilerContext compilerContext;
        compilerContext.prepareForQuery();

        mlir::OpBuilder builder(compilerContext.getContext());
        mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = owningModule.get();

        const mlir::db::DBPassContext passContext {._estimation = &estimation};
        DBProgramGenerator generator(&module, nullptr, passContext);
        generator.setPassPipeline(compilerContext.getPassPipeline());
        generator.generate(&ast);

        ExplainReport::renderModule(module, dbIR);
    }

    void writeFile(const fs::Path& path, std::string_view content) {
        std::ofstream file(path.get());
        file << content;
    }

    std::unique_ptr<Graph> _graph;
    fs::Path _statisticsPath;
};

TEST_F(PlanToolTest, plansAsTheServerDoesOnTheGraphTheFileDescribes) {
    PlanTool tool(_statisticsPath);

    for (const std::string_view query : {JOIN_QUERY, PRODUCT_QUERY, REROOT_QUERY}) {
        nlohmann::ordered_json json;
        plan(tool, query, json);

        std::string expectedIR;
        planOnTheGraph(query, expectedIR);

        EXPECT_EQ(json["db_ir"], expectedIR) << query;
        EXPECT_EQ(json["settings"]["has_estimation"], true);
    }
}

TEST_F(PlanToolTest, reportsEveryPassAndTheLoweredProgram) {
    PlanTool tool(_statisticsPath);

    nlohmann::ordered_json json;
    plan(tool, JOIN_QUERY, json);

    const nlohmann::ordered_json& passes = json["passes"];
    ASSERT_EQ(passes.size(), DBPassPipeline::getPassCount());
    for (size_t position = 0; position < passes.size(); position++) {
        EXPECT_EQ(passes[position]["position"], position);
    }

    const std::string nlIR = json["nl_ir"];
    EXPECT_NE(nlIR.find("nl."), std::string::npos);
}

TEST_F(PlanToolTest, reportsTheRealPositionsOfTheSelectedPasses) {
    PlanTool tool(_statisticsPath);
    tool.disablePosition(3);
    tool.setBisectLimit(10);

    nlohmann::ordered_json json;
    plan(tool, JOIN_QUERY, json);

    std::vector<size_t> positions;
    for (const nlohmann::ordered_json& pass : json["passes"]) {
        positions.push_back(pass["position"]);
    }
    const std::vector<size_t> expectedPositions {0, 1, 2, 4, 5, 6, 7, 8, 9};
    EXPECT_EQ(positions, expectedPositions);

    std::vector<std::string_view> passNames;
    DBPassPipeline::fillPassNames(passNames);
    for (const nlohmann::ordered_json& pass : json["passes"]) {
        const size_t position = pass["position"];
        EXPECT_EQ(pass["name"], passNames[position]);
    }

    const nlohmann::ordered_json& selection = json["settings"]["pass_selection"];
    EXPECT_EQ(selection["disabled_positions"], nlohmann::ordered_json::array({3}));
    EXPECT_EQ(selection["bisect_limit"], 10);
}

TEST_F(PlanToolTest, takesTheHashJoinMode) {
    PlanTool alwaysTool(_statisticsPath);
    alwaysTool.setHashJoinMode(mlir::db::HashJoinMode::ALWAYS);
    nlohmann::ordered_json always;
    plan(alwaysTool, PRODUCT_QUERY, always);

    PlanTool neverTool(_statisticsPath);
    neverTool.setHashJoinMode(mlir::db::HashJoinMode::NEVER);
    nlohmann::ordered_json never;
    plan(neverTool, PRODUCT_QUERY, never);

    EXPECT_EQ(always["settings"]["hash_join_mode"], "always");
    EXPECT_EQ(never["settings"]["hash_join_mode"], "never");
    EXPECT_NE(always["db_ir"], never["db_ir"]);
}

TEST_F(PlanToolTest, takesTheCostSettingsByName) {
    PlanTool tool(_statisticsPath);
    tool.setCostSetting("small_cartesian_threshold", 5);
    tool.setCostSetting("range_selectivity", 0.25);

    nlohmann::ordered_json json;
    plan(tool, JOIN_QUERY, json);

    const nlohmann::ordered_json& costModel = json["settings"]["cost_model"];
    EXPECT_EQ(costModel["small_cartesian_threshold"], 5);
    EXPECT_EQ(costModel["range_selectivity"], 0.25);
    EXPECT_EQ(costModel["reroot_gain_factor"], mlir::db::CostModelSettings {}._rerootGainFactor);

    EXPECT_THROW(tool.setCostSetting("no_such_setting", 1), TuringException);
    EXPECT_THROW(tool.setCostSetting("small_cartesian_threshold", 2.5), TuringException);
    EXPECT_THROW(tool.setCostSetting("small_cartesian_threshold", -1), TuringException);
}

TEST_F(PlanToolTest, takesTheOverridesByName) {
    const fs::Path overridesPath = fs::Path {_outDir} / "overrides.json";
    writeFile(overridesPath, R"({
        "nodes": [{"labels": ["Person"], "count": 100000000}],
        "edges": [
            {"source": ["Person"], "type": "INTERESTED_IN", "target": ["Interest"], "count": 7},
            {"source": [], "type": null, "target": ["Interest"], "count": 9}
        ]
    })");

    PlanTool tool(_statisticsPath);
    nlohmann::ordered_json withoutOverrides;
    plan(tool, PRODUCT_QUERY, withoutOverrides);

    tool.loadOverrides(overridesPath);
    nlohmann::ordered_json json;
    plan(tool, PRODUCT_QUERY, json);

    EXPECT_NE(json["db_ir"], withoutOverrides["db_ir"]);

    const nlohmann::ordered_json expectedOverrides = nlohmann::ordered_json::parse(R"({
        "nodes": [{"labels": ["Person"], "count": 100000000}],
        "edges": [
            {"source": [], "type": null, "target": ["Interest"], "count": 9},
            {"source": ["Person"], "type": "INTERESTED_IN", "target": ["Interest"], "count": 7}
        ],
        "degree_products": []
    })");
    EXPECT_EQ(json["settings"]["overrides"], expectedOverrides);
}

TEST_F(PlanToolTest, rejectsOverridesNamingWhatTheSchemaDoesNotHold) {
    const fs::Path labelPath = fs::Path {_outDir} / "label.json";
    writeFile(labelPath, R"({"nodes": [{"labels": ["Robot"], "count": 1}]})");

    const fs::Path typePath = fs::Path {_outDir} / "type.json";
    writeFile(typePath, R"({"edges": [{"source": [], "type": "OWNS", "target": [], "count": 1}]})");

    const fs::Path malformedPath = fs::Path {_outDir} / "malformed.json";
    writeFile(malformedPath, R"({"nodes": [{"labels": ["Person"]}]})");

    PlanTool tool(_statisticsPath);
    EXPECT_THROW(tool.loadOverrides(labelPath), TuringException);
    EXPECT_THROW(tool.loadOverrides(typePath), TuringException);
    EXPECT_THROW(tool.loadOverrides(malformedPath), TuringException);
}

TEST_F(PlanToolTest, rejectsAMissingStatisticsFile) {
    EXPECT_THROW(PlanTool tool(fs::Path {_outDir} / "missing.json"), TuringException);
}
