#include "DBPlannerSettingNames.h"

#include <array>

using namespace mlir::db;

namespace {

constexpr std::array<HashJoinMode, 3> HASH_JOIN_MODES {
    HashJoinMode::COST_BASED,
    HashJoinMode::ALWAYS,
    HashJoinMode::NEVER,
};

const std::array<CostModelField, 21> COST_MODEL_FIELDS {{
    {"small_cartesian_threshold", &CostModelSettings::_smallCartesianThreshold},
    {"value_hash_join_limit_ratio", &CostModelSettings::_valueHashJoinLimitRatio},
    {"max_limit_for_value_hash_join_heuristic", &CostModelSettings::_maxLimitForValueHashJoinHeuristic},
    {"range_selectivity", &CostModelSettings::_rangeSelectivity},
    {"membership_selectivity_ceiling", &CostModelSettings::_membershipSelectivityCeiling},
    {"string_match_selectivity", &CostModelSettings::_stringMatchSelectivity},
    {"default_distinct_values", &CostModelSettings::_defaultDistinctValues},
    {"boolean_distinct_values", &CostModelSettings::_booleanDistinctValues},
    {"uncountable_rows", &CostModelSettings::_uncountableRows},
    {"storage_read_row_cost", &CostModelSettings::_storageReadRowCost},
    {"string_test_row_cost", &CostModelSettings::_stringTestRowCost},
    {"membership_element_row_cost", &CostModelSettings::_membershipElementRowCost},
    {"container_build_row_cost", &CostModelSettings::_containerBuildRowCost},
    {"vector_function_row_cost", &CostModelSettings::_vectorFunctionRowCost},
    {"key_lookup_row_cost", &CostModelSettings::_keyLookupRowCost},
    {"skipped_edge_cost", &CostModelSettings::_skippedEdgeCost},
    {"label_tested_edge_cost", &CostModelSettings::_labelTestedEdgeCost},
    {"filter_row_cost", &CostModelSettings::_filterRowCost},
    {"filter_copy_cost", &CostModelSettings::_filterCopyCost},
    {"filter_stage_cost", &CostModelSettings::_filterStageCost},
    {"reroot_gain_factor", &CostModelSettings::_rerootGainFactor},
}};

}

std::string_view PlannerSettingNames::getHashJoinModeName(HashJoinMode mode) {
    switch (mode) {
        case HashJoinMode::COST_BASED:
            return "cost_based";
        break;
        case HashJoinMode::ALWAYS:
            return "always";
        break;
        case HashJoinMode::NEVER:
            return "never";
        break;
    }

    return "";
}

bool PlannerSettingNames::findHashJoinMode(std::string_view name, HashJoinMode& mode) {
    for (const HashJoinMode candidate : HASH_JOIN_MODES) {
        if (getHashJoinModeName(candidate) == name) {
            mode = candidate;
            return true;
        }
    }

    return false;
}

std::span<const CostModelField> PlannerSettingNames::getCostModelFields() {
    return COST_MODEL_FIELDS;
}
