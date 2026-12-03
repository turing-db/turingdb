#include "DBLoweringRowFlow.h"

#include "DBOps.h"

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
