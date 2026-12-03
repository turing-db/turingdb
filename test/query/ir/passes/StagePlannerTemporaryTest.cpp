#include <gtest/gtest.h>

#include <type_traits>

#include "DBCostModelSettings.h"
#include "DBStagePlanner.h"

using mlir::db::CostModelSettings;
using mlir::db::DBStagePlanner;
using mlir::db::DBWrittenOrder;

static_assert(std::is_constructible_v<DBStagePlanner, const DBWrittenOrder*, const CostModelSettings&>);
static_assert(!std::is_constructible_v<DBStagePlanner, const DBWrittenOrder*, CostModelSettings&&>);

TEST(StagePlannerTemporaryTest, BindsOnlySettingsThatOutliveIt) {
    SUCCEED();
}
