#include <gtest/gtest.h>

#include <type_traits>

#include "CardinalityEstimation.h"

#include "DBCostModelSettings.h"
#include "DBRowEstimator.h"

using namespace db;

using mlir::db::CostModelSettings;

static_assert(std::is_constructible_v<mlir::db::RowEstimator, const CardinalityEstimation&, const CostModelSettings&>);
static_assert(!std::is_constructible_v<mlir::db::RowEstimator, CardinalityEstimation&&, const CostModelSettings&>);
static_assert(!std::is_constructible_v<mlir::db::RowEstimator, const CardinalityEstimation&, CostModelSettings&&>);

TEST(RowEstimatorTemporaryTest, BindsOnlyAnEstimationAndSettingsThatOutliveIt) {
    SUCCEED();
}
