#pragma once

#include <unordered_map>

#include "ID.h"
#include "HyperLogLog.h"
#include "indexers/LabelSetIndexer.h"
#include "statistics/MostCommonValues.h"

namespace db {

struct PropertySketch {
    HyperLogLog _distinctValues;
    MostCommonValues _mostCommonValues;
};

using LabelSetSketches = LabelSetIndexer<PropertySketch>;

using NodePropertySketches = std::unordered_map<PropertyTypeID, LabelSetSketches>;

using EdgeTypeSketches = std::unordered_map<EdgeTypeID, PropertySketch>;

using EdgePropertySketches = std::unordered_map<PropertyTypeID, EdgeTypeSketches>;

}
