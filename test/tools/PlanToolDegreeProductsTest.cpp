#include <gtest/gtest.h>

#include <fstream>
#include <memory>
#include <sstream>
#include <string_view>

#include <nlohmann/json.hpp>

#include "Graph.h"
#include "SimpleGraph.h"
#include "statistics/StatisticsWriter.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "PlannerReport.h"

#include "PlanTool.h"

#include "Path.h"
#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view TWO_HOP_QUERY = "MATCH (a)-[:KNOWS_WELL]->(p:Person)-[:INTERESTED_IN]->(i:Interest) RETURN i";

}

// A "degree_products" entry sets the sum, over the nodes carrying "labels", of their degree in
// the edges "first" selects times their degree in those "second" selects. A selection is
// {"types": names or null for every type, "direction": "out" or "in"}.
class PlanToolDegreeProductsTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _statisticsPath = fs::Path {_outDir} / "statistics.json";
        const FrozenCommitTx transaction = _graph->openTransaction();
        StatisticsWriter::write(transaction.viewGraph(), _statisticsPath);
    }

    void plan(PlanTool& tool, nlohmann::ordered_json& json) {
        PlannerReport report;
        tool.plan(TWO_HOP_QUERY, report);

        std::ostringstream out;
        report.write(out);
        json = nlohmann::ordered_json::parse(out.str());
    }

    void writeFile(const fs::Path& path, std::string_view content) {
        std::ofstream file(path.get());
        file << content;
    }

    std::unique_ptr<Graph> _graph;
    fs::Path _statisticsPath;
};

TEST_F(PlanToolDegreeProductsTest, reportsTheDegreeProductsTheFileSets) {
    const fs::Path overridesPath = fs::Path {_outDir} / "overrides.json";
    writeFile(overridesPath, R"({
        "degree_products": [{
            "labels": ["Person"],
            "first": {"types": ["KNOWS_WELL"], "direction": "in"},
            "second": {"types": ["INTERESTED_IN"], "direction": "out"},
            "count": 500
        }]
    })");

    PlanTool tool(_statisticsPath);
    tool.loadOverrides(overridesPath);

    nlohmann::ordered_json json;
    plan(tool, json);

    const nlohmann::ordered_json expected = nlohmann::ordered_json::parse(R"([{
        "labels": ["Person"],
        "first": {"types": ["KNOWS_WELL"], "direction": "in"},
        "second": {"types": ["INTERESTED_IN"], "direction": "out"},
        "count": 500
    }])");
    EXPECT_EQ(json["settings"]["overrides"]["degree_products"], expected);
}

// Skewed degrees at p make the walk from p dearer than the walk from i, so the plan starts at i.
TEST_F(PlanToolDegreeProductsTest, passesTheDegreeProductsToThePlanner) {
    const fs::Path overridesPath = fs::Path {_outDir} / "overrides.json";
    writeFile(overridesPath, R"({
        "degree_products": [
            {
                "labels": ["Person"],
                "first": {"types": ["KNOWS_WELL"], "direction": "in"},
                "second": {"types": ["INTERESTED_IN"], "direction": "out"},
                "count": 10000
            },
            {
                "labels": [],
                "first": {"types": ["KNOWS_WELL"], "direction": "in"},
                "second": {"types": ["INTERESTED_IN"], "direction": "out"},
                "count": 10000
            }
        ]
    })");

    PlanTool tool(_statisticsPath);
    nlohmann::ordered_json withoutOverrides;
    plan(tool, withoutOverrides);

    tool.loadOverrides(overridesPath);
    nlohmann::ordered_json json;
    plan(tool, json);

    EXPECT_NE(json["db_ir"], withoutOverrides["db_ir"]);
}

TEST_F(PlanToolDegreeProductsTest, readsNullTypesAsEveryType) {
    const fs::Path overridesPath = fs::Path {_outDir} / "overrides.json";
    writeFile(overridesPath, R"({
        "degree_products": [{
            "labels": [],
            "first": {"types": null, "direction": "out"},
            "second": {"types": null, "direction": "out"},
            "count": 42
        }]
    })");

    PlanTool tool(_statisticsPath);
    tool.loadOverrides(overridesPath);

    nlohmann::ordered_json json;
    plan(tool, json);

    const nlohmann::ordered_json expected = nlohmann::ordered_json::parse(R"([{
        "labels": [],
        "first": {"types": null, "direction": "out"},
        "second": {"types": null, "direction": "out"},
        "count": 42
    }])");
    EXPECT_EQ(json["settings"]["overrides"]["degree_products"], expected);
}

TEST_F(PlanToolDegreeProductsTest, rejectsDegreeProductsTheSchemaOrFormatDoesNotHold) {
    const fs::Path labelPath = fs::Path {_outDir} / "label.json";
    writeFile(labelPath, R"({"degree_products": [{
        "labels": ["Robot"],
        "first": {"types": ["KNOWS_WELL"], "direction": "in"},
        "second": {"types": ["INTERESTED_IN"], "direction": "out"},
        "count": 1
    }]})");

    const fs::Path typePath = fs::Path {_outDir} / "type.json";
    writeFile(typePath, R"({"degree_products": [{
        "labels": ["Person"],
        "first": {"types": ["OWNS"], "direction": "in"},
        "second": {"types": ["INTERESTED_IN"], "direction": "out"},
        "count": 1
    }]})");

    const fs::Path directionPath = fs::Path {_outDir} / "direction.json";
    writeFile(directionPath, R"({"degree_products": [{
        "labels": ["Person"],
        "first": {"types": ["KNOWS_WELL"], "direction": "sideways"},
        "second": {"types": ["INTERESTED_IN"], "direction": "out"},
        "count": 1
    }]})");

    const fs::Path negativePath = fs::Path {_outDir} / "negative.json";
    writeFile(negativePath, R"({"degree_products": [{
        "labels": ["Person"],
        "first": {"types": ["KNOWS_WELL"], "direction": "in"},
        "second": {"types": ["INTERESTED_IN"], "direction": "out"},
        "count": -1
    }]})");

    const fs::Path missingPath = fs::Path {_outDir} / "missing.json";
    writeFile(missingPath, R"({"degree_products": [{
        "labels": ["Person"],
        "first": {"types": ["KNOWS_WELL"], "direction": "in"},
        "count": 1
    }]})");

    const fs::Path scalarTypesPath = fs::Path {_outDir} / "scalar_types.json";
    writeFile(scalarTypesPath, R"({"degree_products": [{
        "labels": ["Person"],
        "first": {"types": "KNOWS_WELL", "direction": "in"},
        "second": {"types": ["INTERESTED_IN"], "direction": "out"},
        "count": 1
    }]})");

    const fs::Path objectTypesPath = fs::Path {_outDir} / "object_types.json";
    writeFile(objectTypesPath, R"({"degree_products": [{
        "labels": ["Person"],
        "first": {"types": {"x": "KNOWS_WELL"}, "direction": "in"},
        "second": {"types": ["INTERESTED_IN"], "direction": "out"},
        "count": 1
    }]})");

    PlanTool tool(_statisticsPath);
    EXPECT_THROW(tool.loadOverrides(labelPath), TuringException);
    EXPECT_THROW(tool.loadOverrides(typePath), TuringException);
    EXPECT_THROW(tool.loadOverrides(directionPath), TuringException);
    EXPECT_THROW(tool.loadOverrides(negativePath), TuringException);
    EXPECT_THROW(tool.loadOverrides(missingPath), TuringException);
    EXPECT_THROW(tool.loadOverrides(scalarTypesPath), TuringException);
    EXPECT_THROW(tool.loadOverrides(objectTypesPath), TuringException);
}
