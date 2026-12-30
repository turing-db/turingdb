#include "DBPassPipeline.h"

#include <array>
#include <memory>

#include "DBPlannerInstrumentation.h"

#include "DBPassSelection.h"
#include "FatalException.h"

using namespace db;

namespace {

using DBPassFactory = std::unique_ptr<mlir::Pass> (*)(const mlir::db::DBPassContext*);

constexpr size_t DB_PASS_COUNT = 68;

// The optimisation pipeline every query runs through, in order. An EXPLAIN prefix
// reporting on a pass walks the same table one pass at a time, which is what keeps the
// pipeline it reports on and the pipeline that runs the same one. Every factory is handed
// the context; only the cost models and the metadata count read it, the rewrites beside
// them answering off the IR alone.
const std::array<DBPassFactory, DB_PASS_COUNT> dbPassPipeline = {
    [](const mlir::db::DBPassContext*) { return mlir::db::createRemoveUnobservedBarriers(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createCanonicalizeIDEqualities(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createCanonicalizeCoalesce(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createHoistUnconditionalRegions(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createCanonicalizeCoalesce(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createReuseLabelAndTypeReads(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createUnnestUnwindComprehension(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFoldConstantMapKeys(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createHoistHopConjuncts(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createSinkMakePath(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createSinkIntoOptionalMatch(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseLabelPredicates(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanByLabel(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createPlaceInFactors(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createExpandColumnMembership(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createPushDownFilters(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFoldConstantLayouts(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createTrimUnreadColumns(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createRerootPatternAtSeed(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseUnwindEquality(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createRerootPatternAtEdgeIDs(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanByNodeIDs(); },
    [](const mlir::db::DBPassContext* context) { return mlir::db::createRerootPatternAtCheapestNode(context); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createMergeFilters(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanByLabel(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanByPropertyValue(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanEdges(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseEdgeTypePredicates(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseEdgesByType(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanEdgesByType(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createNarrowEdgeTypeReads(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanOutEdgesByLabel(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanInEdgesByLabel(); },
    [](const mlir::db::DBPassContext* context) { return mlir::db::createFuseScanEdgesByEndpointLabel(context); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseEdgesByEndpointLabel(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createRemoveRedundantLabelChecks(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseExploreEndConstraint(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseExploreHopLabels(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createRemoveRedundantLabelChecks(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFusePathElements(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFusePathLength(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseExploreEndNodes(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseExploreEndFactor(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseExploreEndSet(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseExploreListPredicate(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createPushDownFilters(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createMergeFilters(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanByNodeIDs(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseScanByPropertyValue(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createHoistRepeatedRegionInvariantOps(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createReusePropertyReads(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createCountPathRows(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseFetchNodes(); },
    [](const mlir::db::DBPassContext* context) { return mlir::db::createFuseHashJoin(context); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createCarryLabelAndTypeReads(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createRemoveUnobservedBarriers(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createTrimUnreadColumns(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseExploreDistinctEnds(); },
    [](const mlir::db::DBPassContext* context) { return mlir::db::createCountFromMetadata(context); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseUnwindRange(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createSinkUnwindSource(); },
    [](const mlir::db::DBPassContext* context) { return mlir::db::createMigrateFilterConjuncts(context); },
    [](const mlir::db::DBPassContext* context) { return mlir::db::createStageFilterConjuncts(context); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createMarkDistinctSeeds(); },
    [](const mlir::db::DBPassContext* context) { return mlir::db::createFormDependentFactors(context); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createShareDependentFactors(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createFuseDependentJoinCondition(); },
    [](const mlir::db::DBPassContext*) { return mlir::db::createMarkUnreadRowOrder(); },
};

}

DBPassPipeline::DBPassPipeline(mlir::MLIRContext* context)
    : _passManager(context)
{
    _passManager.enableVerifier(false);

    for (const DBPassFactory factory : dbPassPipeline) {
        _passManager.addPass(factory(&_passContext));
    }

    std::unique_ptr<mlir::db::DBPlannerInstrumentation> instrumentation = std::make_unique<mlir::db::DBPlannerInstrumentation>(&_passContext, 0);
    _instrumentation = instrumentation.get();
    _passManager.addInstrumentation(std::move(instrumentation));
}

DBPassPipeline::~DBPassPipeline() {
}

void DBPassPipeline::run(mlir::ModuleOp module,
                         const mlir::db::DBPassContext& passContext,
                         const DBPassSelection& selection) {
    if (selection.selectsEveryPass()) {
        runPassManager(_passManager, _instrumentation, module, passContext);
    } else {
        mlir::PassManager passManager(_passManager.getContext());
        passManager.enableVerifier(false);

        std::vector<size_t> positions;
        for (size_t position = 0; position < DB_PASS_COUNT; position++) {
            if (selection.isSelected(position)) {
                passManager.addPass(dbPassPipeline[position](&_passContext));
                positions.push_back(position);
            }
        }

        std::unique_ptr<mlir::db::DBPlannerInstrumentation> instrumentation = std::make_unique<mlir::db::DBPlannerInstrumentation>(&_passContext, positions);
        mlir::db::DBPlannerInstrumentation* const selectionInstrumentation = instrumentation.get();
        passManager.addInstrumentation(std::move(instrumentation));

        runPassManager(passManager, selectionInstrumentation, module, passContext);
    }
}

void DBPassPipeline::runPassManager(mlir::PassManager& passManager,
                                    mlir::db::DBPlannerInstrumentation* instrumentation,
                                    mlir::ModuleOp module,
                                    const mlir::db::DBPassContext& passContext) {
    _passContext = passContext;
    instrumentation->restart();

    mlir::LogicalResult result = mlir::failure();
    try {
        const mlir::db::DBPlannerRemarkScope remarks(module.getContext(), passContext._observer, instrumentation);
        result = passManager.run(module);
    } catch (...) {
        _passContext = mlir::db::DBPassContext {};
        throw;
    }

    _passContext = mlir::db::DBPassContext {};
    instrumentation->throwIfFailed();

    if (mlir::failed(result)) {
        throw FatalException("DB pass pipeline failed");
    }
}

size_t DBPassPipeline::getPassCount() {
    return DB_PASS_COUNT;
}

void DBPassPipeline::fillPassNames(std::vector<std::string_view>& passNames) {
    const mlir::db::DBPassContext passContext;

    for (const DBPassFactory factory : dbPassPipeline) {
        const std::unique_ptr<mlir::Pass> pass = factory(&passContext);
        const llvm::StringRef passName = pass->getArgument();

        passNames.push_back(std::string_view(passName.data(), passName.size()));
    }
}

std::unique_ptr<mlir::Pass> DBPassPipeline::createPass(size_t passIndex, const mlir::db::DBPassContext* passContext) {
    return dbPassPipeline[passIndex](passContext);
}
