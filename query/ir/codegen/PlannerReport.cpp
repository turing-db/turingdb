#include "PlannerReport.h"

#include <nlohmann/json.hpp>

#include "DBPasses.h"
#include "ExplainReport.h"

using namespace db;

namespace {

std::string_view getHashJoinModeName(mlir::db::HashJoinMode mode) {
    switch (mode) {
        case mlir::db::HashJoinMode::COST_BASED:
            return "cost_based";
        break;
        case mlir::db::HashJoinMode::ALWAYS:
            return "always";
        break;
        case mlir::db::HashJoinMode::NEVER:
            return "never";
        break;
    }

    return "";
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

    const std::string_view hashJoinMode = getHashJoinModeName(_plannerSettings._hashJoinMode);
    const nlohmann::ordered_json settings {
        {"has_estimation", _hasEstimation},
        {"has_pending_writes", _hasPendingWrites},
        {"hash_join_mode", std::string(hashJoinMode)},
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
