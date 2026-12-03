#include "PlannerReport.h"

#include <nlohmann/json.hpp>

#include "DBPasses.h"
#include "ExplainReport.h"

using namespace db;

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
    _forcesHashJoin = context._forcesHashJoin;
    _usesHashJoin = context._usesHashJoin;
    _hasPendingWrites = context._hasPendingWrites;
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

    const nlohmann::ordered_json settings {
        {"has_estimation", _hasEstimation},
        {"forces_hash_join", _forcesHashJoin},
        {"uses_hash_join", _usesHashJoin},
        {"has_pending_writes", _hasPendingWrites},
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
