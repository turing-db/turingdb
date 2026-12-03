#pragma once

#include "mlir/Pass/Pass.h"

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

// What a pass reads from outside the IR. _estimation answers the graph's counts; with none,
// fuse_hash_join fuses every match and stage_filter_conjuncts splits no filter. _forcesHashJoin
// and clearing _usesHashJoin are the v2 planner's two overrides. _hasPendingWrites tells
// count_from_metadata that the query sees writes the graph's counts leave out. _observer
// hears each pass start and end; a query run with none reports nothing.
struct DBPassContext {
    const ::db::CardinalityEstimation* _estimation {nullptr};
    bool _forcesHashJoin {false};
    bool _usesHashJoin {true};
    bool _hasPendingWrites {false};
    ::db::PlannerObserver* _observer {nullptr};
};

std::unique_ptr<Pass> createFuseScanEdgesByEndpointLabel(const DBPassContext* context);
std::unique_ptr<Pass> createFuseHashJoin(const DBPassContext* context);
std::unique_ptr<Pass> createCountFromMetadata(const DBPassContext* context);
std::unique_ptr<Pass> createRerootPatternAtCheapestNode(const DBPassContext* context);
std::unique_ptr<Pass> createStageFilterConjuncts(const DBPassContext* context);

}
