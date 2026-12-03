#pragma once

#include <stddef.h>
#include <span>
#include <string_view>
#include <variant>

#include "DBPasses.h"

namespace mlir::db {

struct CostModelField {
    std::string_view _name;
    std::variant<size_t CostModelSettings::*, double CostModelSettings::*> _member;
};

// The names a developer and the planner report give the fields of PlannerSettings
class PlannerSettingNames {
public:
    static std::string_view getHashJoinModeName(HashJoinMode mode);
    static bool findHashJoinMode(std::string_view name, HashJoinMode& mode);

    static std::span<const CostModelField> getCostModelFields();
};

}
