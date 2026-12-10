#include "PlannerReport.h"

#include <algorithm>
#include <span>
#include <tuple>

#include <nlohmann/json.hpp>

#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"

#include "CardinalityOverrides.h"
#include "DBPlannerSettingNames.h"
#include "ExplainReport.h"

using namespace db;

namespace {

void fillLabelNames(const LabelSet& labels, const GraphMetadata& metadata, std::vector<std::string>& names) {
    std::vector<LabelID> labelIDs;
    labels.decompose(labelIDs);

    for (const LabelID labelID : labelIDs) {
        const std::optional<std::string_view> name = metadata.labels().getName(labelID);
        names.emplace_back(name.value_or(""));
    }

    std::ranges::sort(names);
}

void fillReportedDegree(const CardinalityOverrides::DegreeKey& degree,
                        const EdgeTypeMap& edgeTypeMap,
                        std::optional<std::vector<std::string>>& edgeTypes,
                        bool& isOut) {
    isOut = degree._isOut;
    if (degree._isEveryType) {
        return;
    }

    std::vector<std::string>& names = edgeTypes.emplace();
    for (const EdgeTypeID edgeType : degree._edgeTypes) {
        names.emplace_back(edgeTypeMap.getName(edgeType).value_or(""));
    }

    std::ranges::sort(names);
}

void writeDegree(const std::optional<std::vector<std::string>>& edgeTypes, bool isOut, nlohmann::ordered_json& json) {
    json["types"] = edgeTypes ? nlohmann::ordered_json(edgeTypes.value()) : nlohmann::ordered_json(nullptr);
    json["direction"] = isOut ? "out" : "in";
}

void writeCostModel(const mlir::db::CostModelSettings& costModel, nlohmann::ordered_json& json) {
    const std::span<const mlir::db::CostModelField> fields = mlir::db::PlannerSettingNames::getCostModelFields();
    for (const mlir::db::CostModelField& field : fields) {
        const std::string name(field._name);
        std::visit([&](auto member) { json[name] = costModel.*member; }, field._member);
    }
}

}

PlannerReport::PlannerReport()
{
}

PlannerReport::~PlannerReport() {
}

void PlannerReport::onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) {
    ReportedPass& reported = _passes.emplace_back();
    reported._position = pass._position;
    reported._name = pass._name;
    reported._duration = duration;
    reported._changedTheIR = changedTheIR;
    reported._ir = moduleAfter;
}

void PlannerReport::recordSettings(const mlir::db::DBPassContext& context) {
    _passes.clear();

    _hasEstimation = context._estimation != nullptr;
    _hasPendingWrites = context._hasPendingWrites;
    _plannerSettings = context._settings;
}

void PlannerReport::recordPassSelection(const DBPassSelection& selection) {
    _passSelection = selection;
}

void PlannerReport::recordOverrides(const CardinalityOverrides& overrides, const GraphMetadata& metadata) {
    _nodeOverrides.clear();
    for (const auto& [labels, count] : overrides.getNodeCounts()) {
        ReportedNodeOverride& reported = _nodeOverrides.emplace_back();
        fillLabelNames(labels, metadata, reported._labels);
        reported._count = count;
    }

    _edgeOverrides.clear();
    const EdgeTypeMap& edgeTypes = metadata.edgeTypes();
    for (const auto& [key, count] : overrides.getEdgeCounts()) {
        ReportedEdgeOverride& reported = _edgeOverrides.emplace_back();
        fillLabelNames(key._source, metadata, reported._source);
        fillLabelNames(key._target, metadata, reported._target);
        if (key._edgeType) {
            reported._edgeType = std::string(edgeTypes.getName(key._edgeType.value()).value_or(""));
        }
        reported._count = count;
    }

    _degreeProductOverrides.clear();
    for (const auto& [key, count] : overrides.getDegreeProductSums()) {
        ReportedDegreeProductOverride& reported = _degreeProductOverrides.emplace_back();
        fillLabelNames(key._labels, metadata, reported._labels);
        fillReportedDegree(key._first, edgeTypes, reported._first._edgeTypes, reported._first._isOut);
        fillReportedDegree(key._second, edgeTypes, reported._second._edgeTypes, reported._second._isOut);
        reported._count = count;
    }

    std::ranges::sort(_nodeOverrides, {}, &ReportedNodeOverride::_labels);
    std::ranges::sort(_edgeOverrides, {}, [](const ReportedEdgeOverride& reported) {
        return std::tie(reported._source, reported._edgeType, reported._target);
    });
    std::ranges::sort(_degreeProductOverrides, {}, [](const ReportedDegreeProductOverride& reported) {
        return std::tie(reported._labels, reported._first, reported._second);
    });
}

void PlannerReport::recordDBModule(mlir::Operation* module) {
    _dbIR.clear();
    ExplainReport::renderModule(module, _dbIR);
}

void PlannerReport::recordNLModule(mlir::Operation* module) {
    _nlIR.clear();
    ExplainReport::renderModule(module, _nlIR);
}

void PlannerReport::write(std::ostream& out) const {
    nlohmann::ordered_json passes = nlohmann::ordered_json::array();
    for (const ReportedPass& pass : _passes) {
        passes.push_back({
            {"position", pass._position},
            {"name", pass._name},
            {"duration_ns", static_cast<uint64_t>(pass._duration.count())},
            {"changed_ir", pass._changedTheIR},
            {"ir", pass._ir},
            {"remarks", nlohmann::ordered_json::array()},
        });
    }

    nlohmann::ordered_json costModel = nlohmann::ordered_json::object();
    writeCostModel(_plannerSettings._costModel, costModel);

    const std::span<const size_t> disabledPositions = _passSelection.getDisabledPositions();
    const nlohmann::ordered_json passSelection {
        {"disabled_positions", std::vector<size_t>(disabledPositions.begin(), disabledPositions.end())},
        {"bisect_limit", _passSelection.getBisectLimit()},
    };

    nlohmann::ordered_json nodeOverrides = nlohmann::ordered_json::array();
    for (const ReportedNodeOverride& reported : _nodeOverrides) {
        nodeOverrides.push_back({
            {"labels", reported._labels},
            {"count", reported._count},
        });
    }

    nlohmann::ordered_json edgeOverrides = nlohmann::ordered_json::array();
    for (const ReportedEdgeOverride& reported : _edgeOverrides) {
        const nlohmann::ordered_json edgeType = reported._edgeType ? nlohmann::ordered_json(reported._edgeType.value())
                                                                   : nlohmann::ordered_json(nullptr);
        edgeOverrides.push_back({
            {"source", reported._source},
            {"type", edgeType},
            {"target", reported._target},
            {"count", reported._count},
        });
    }

    nlohmann::ordered_json degreeProductOverrides = nlohmann::ordered_json::array();
    for (const ReportedDegreeProductOverride& reported : _degreeProductOverrides) {
        nlohmann::ordered_json& entry = degreeProductOverrides.emplace_back();
        entry["labels"] = reported._labels;
        writeDegree(reported._first._edgeTypes, reported._first._isOut, entry["first"]);
        writeDegree(reported._second._edgeTypes, reported._second._isOut, entry["second"]);
        entry["count"] = reported._count;
    }

    const nlohmann::ordered_json overrides {
        {"nodes", nodeOverrides},
        {"edges", edgeOverrides},
        {"degree_products", degreeProductOverrides},
    };

    const std::string_view hashJoinMode = mlir::db::PlannerSettingNames::getHashJoinModeName(_plannerSettings._hashJoinMode);
    const nlohmann::ordered_json settings {
        {"has_estimation", _hasEstimation},
        {"has_pending_writes", _hasPendingWrites},
        {"hash_join_mode", std::string(hashJoinMode)},
        {"cost_model", costModel},
        {"pass_selection", passSelection},
        {"overrides", overrides},
    };

    const nlohmann::ordered_json report {
        {"version", SCHEMA_VERSION},
        {"passes", passes},
        {"db_ir", _dbIR},
        {"nl_ir", _nlIR},
        {"settings", settings},
    };

    out << report.dump(2) << '\n';
}
