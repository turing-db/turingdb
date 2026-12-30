#pragma once

#include <stddef.h>
#include <stdint.h>
#include <unordered_map>

#include "ID.h"
#include "HyperLogLog.h"
#include "indexers/LabelSetIndexer.h"
#include "statistics/MostCommonValues.h"

namespace db {

struct PropertySketch {
    HyperLogLog _distinctValues;
    MostCommonValues _mostCommonValues;

    void insertHash(uint64_t hash);
    void keepMostCommonValues();

    size_t estimateCount(uint64_t hash) const;
};

using LabelSetSketches = LabelSetIndexer<PropertySketch>;

using NodePropertySketches = std::unordered_map<PropertyTypeID, LabelSetSketches>;

using EdgeTypeSketches = std::unordered_map<EdgeTypeID, PropertySketch>;

using EdgePropertySketches = std::unordered_map<PropertyTypeID, EdgeTypeSketches>;

}
