#pragma once

#include "mlir/Pass/Pass.h"

#include "DBCostModelSettings.h"
#include "DBDialect.h"

namespace db {
class CardinalityEstimation;
class PlannerObserver;
}

namespace mlir::db {

#define GEN_PASS_DECL
#include "DBPasses.h.inc"

#define GEN_PASS_REGISTRATION
#include "DBPasses.h.inc"

enum class HashJoinMode {
    COST_BASED,
    ALWAYS,
    NEVER,
};

// The choices a developer makes for a run of the planner, as opposed to the facts the engine
// supplies. ALWAYS fuses every match whatever it estimates, and NEVER fuses none, with a graph
// or without.
struct PlannerSettings {
    HashJoinMode _hashJoinMode {HashJoinMode::COST_BASED};
    CostModelSettings _costModel;
};

// What a pass reads from outside the IR. _estimation answers the graph's counts; with none,
// COST_BASED fuse_hash_join fuses every match and stage_filter_conjuncts splits no filter.
// _hasPendingWrites tells count_from_metadata that the query sees writes the graph's counts leave out.
// _observer hears each pass start and end; a query run with none reports nothing.
struct DBPassContext {
    const ::db::CardinalityEstimation* _estimation {nullptr};
    bool _hasPendingWrites {false};
    ::db::PlannerObserver* _observer {nullptr};
    PlannerSettings _settings;
};

std::unique_ptr<Pass> createFuseScanEdgesByEndpointLabel(const DBPassContext* context);
std::unique_ptr<Pass> createFuseHashJoin(const DBPassContext* context);
std::unique_ptr<Pass> createCountFromMetadata(const DBPassContext* context);
std::unique_ptr<Pass> createRerootPatternAtCheapestNode(const DBPassContext* context);
std::unique_ptr<Pass> createMigrateFilterConjuncts(const DBPassContext* context);
std::unique_ptr<Pass> createStageFilterConjuncts(const DBPassContext* context);
std::unique_ptr<Pass> createFormDependentFactors(const DBPassContext* context);

}
