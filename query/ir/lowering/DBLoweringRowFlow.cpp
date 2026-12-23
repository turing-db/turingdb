#include "DBLoweringRowFlow.h"

#include "mlir/IR/OpDefinition.h"

#include "DBCarriedColumns.h"
#include "DBOps.h"
#include "DBPassUtils.h"

#include "IRRaiseEffect.h"

using namespace db;

bool db::runsPerRow(mlir::Operation* operation) {
    if (mlir::db::CallSubquery call = mlir::dyn_cast<mlir::db::CallSubquery>(operation)) {
        return !call.getCarriesScope();
    } else if (mlir::db::ExistsSubquery exists = mlir::dyn_cast<mlir::db::ExistsSubquery>(operation)) {
        return !exists.getCarriesScope();
    } else if (mlir::db::CountSubquery count = mlir::dyn_cast<mlir::db::CountSubquery>(operation)) {
        return !count.getCarriesScope();
    } else if (mlir::db::CollectSubquery collect = mlir::dyn_cast<mlir::db::CollectSubquery>(operation)) {
        return !collect.getCarriesScope();
    }

    return false;
}

bool db::lowersInsideItsRows(mlir::Operation* operation) {
    const bool sharesItsState = mlir::isa<mlir::db::Limit, mlir::db::RemoveDuplicates>(operation);
    const bool keepsToItsRows = mlir::isa<mlir::db::DependentJoin,
                                          mlir::db::FilterOp,
                                          mlir::db::Case,
                                          mlir::db::LazyCase,
                                          mlir::db::Coalesce,
                                          mlir::db::ExistsSubquery,
                                          mlir::db::CountSubquery,
                                          mlir::db::CollectSubquery>(operation);

    // A walk gathers the nodes it must end on in a loop of their own
    mlir::db::ExplorePaths walk = mlir::dyn_cast<mlir::db::ExplorePaths>(operation);
    const bool walksFromItsRows = walk && !walk.getEndNodes();

    if (sharesItsState || keepsToItsRows || walksFromItsRows || mlir::db::isEdgeHop(operation)) {
        return true;
    }

    mlir::db::CarrySet carrySet;
    const bool changesRows = mlir::db::matchCarrySet(operation, carrySet);
    const bool aggregates = mlir::isa<mlir::db::AggregateOpInterface>(operation);
    const bool holdsRows = mlir::isa<mlir::db::Materialize, mlir::db::ScanMaterialized>(operation);
    const bool isSource = operation->getNumOperands() == 0 && !operation->hasTrait<mlir::OpTrait::ConstantLike>();

    if (operation->getNumRegions() > 0 || changesRows || aggregates || holdsRows || isSource) {
        return false;
    }

    return hasNoEffectButRaising(operation);
}

bool db::keepsEachRowInItsPlace(mlir::Operation* operation) {
    const bool movesRows = mlir::isa<mlir::db::Limit,
                                     mlir::db::RemoveDuplicates,
                                     mlir::db::DependentJoin,
                                     mlir::db::FilterOp,
                                     mlir::db::ExplorePaths>(operation)
                        || mlir::db::isEdgeHop(operation);

    return !movesRows && lowersInsideItsRows(operation);
}
