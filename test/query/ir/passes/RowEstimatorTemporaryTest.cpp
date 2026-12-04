#include <gtest/gtest.h>

#include <type_traits>

#include "CardinalityEstimation.h"

#include "DBRowEstimator.h"

using namespace db;

static_assert(std::is_constructible_v<mlir::db::RowEstimator, const CardinalityEstimation&>);
static_assert(!std::is_constructible_v<mlir::db::RowEstimator, CardinalityEstimation&&>);

TEST(RowEstimatorTemporaryTest, BindsOnlyAnEstimationThatOutlivesIt) {
    SUCCEED();
}
