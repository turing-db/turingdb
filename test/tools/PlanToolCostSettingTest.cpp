#include <gtest/gtest.h>

#include <math.h>
#include <stddef.h>
#include <stdint.h>

#include <limits>
#include <memory>
#include <span>
#include <sstream>
#include <variant>

#include <nlohmann/json.hpp>

#include "Graph.h"
#include "SimpleGraph.h"
#include "statistics/StatisticsWriter.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "DBPlannerSettingNames.h"
#include "PlannerReport.h"

#include "PlanTool.h"

#include "Path.h"
#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

using DoubleCostMember = double mlir::db::CostModelSettings::*;

constexpr double INFINITE = std::numeric_limits<double>::infinity();
constexpr double NOT_A_NUMBER = std::numeric_limits<double>::quiet_NaN();

}

class PlanToolCostSettingTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _statisticsPath = fs::Path {_outDir} / "statistics.json";
        const FrozenCommitTx transaction = _graph->openTransaction();
        StatisticsWriter::write(transaction.viewGraph(), _statisticsPath);
    }

    void planCostModel(PlanTool& tool, nlohmann::ordered_json& costModel) {
        PlannerReport report;
        tool.plan("MATCH (n:Person) RETURN n", report);

        std::ostringstream out;
        report.write(out);
        costModel = nlohmann::ordered_json::parse(out.str())["settings"]["cost_model"];
    }

    std::unique_ptr<Graph> _graph;
    fs::Path _statisticsPath;
};

TEST_F(PlanToolCostSettingTest, rejectsACountOutsideSizeT) {
    PlanTool tool(_statisticsPath);

    EXPECT_THROW(tool.setCostSetting("small_cartesian_threshold", INFINITE), TuringException);
    EXPECT_THROW(tool.setCostSetting("small_cartesian_threshold", NOT_A_NUMBER), TuringException);
    EXPECT_THROW(tool.setCostSetting("small_cartesian_threshold", 1e30), TuringException);
    EXPECT_THROW(tool.setCostSetting("small_cartesian_threshold", static_cast<double>(SIZE_MAX)), TuringException);

    nlohmann::ordered_json costModel;
    planCostModel(tool, costModel);
    EXPECT_EQ(costModel["small_cartesian_threshold"], mlir::db::CostModelSettings {}._smallCartesianThreshold);

    tool.setCostSetting("small_cartesian_threshold", ldexp(1.0, 53));
    planCostModel(tool, costModel);
    EXPECT_EQ(costModel["small_cartesian_threshold"], size_t {1} << 53);
}

TEST_F(PlanToolCostSettingTest, rejectsADoubleThatIsNotFiniteAndPositive) {
    PlanTool tool(_statisticsPath);

    const std::span<const mlir::db::CostModelField> fields = mlir::db::PlannerSettingNames::getCostModelFields();
    for (const mlir::db::CostModelField& field : fields) {
        if (!std::holds_alternative<DoubleCostMember>(field._member)) {
            continue;
        }

        EXPECT_THROW(tool.setCostSetting(field._name, NOT_A_NUMBER), TuringException) << field._name;
        EXPECT_THROW(tool.setCostSetting(field._name, INFINITE), TuringException) << field._name;
        EXPECT_THROW(tool.setCostSetting(field._name, -INFINITE), TuringException) << field._name;
        EXPECT_THROW(tool.setCostSetting(field._name, -1), TuringException) << field._name;
        EXPECT_THROW(tool.setCostSetting(field._name, 0), TuringException) << field._name;
    }

    nlohmann::ordered_json costModel;
    planCostModel(tool, costModel);
    EXPECT_EQ(costModel["reroot_gain_factor"], mlir::db::CostModelSettings {}._rerootGainFactor);
    EXPECT_EQ(costModel["range_selectivity"], mlir::db::CostModelSettings {}._rangeSelectivity);

    tool.setCostSetting("reroot_gain_factor", 2.5);
    planCostModel(tool, costModel);
    EXPECT_EQ(costModel["reroot_gain_factor"], 2.5);
}
