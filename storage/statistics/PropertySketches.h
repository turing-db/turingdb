#pragma once

#include <unordered_map>

#include "ID.h"
#include "HyperLogLog.h"
#include "indexers/LabelSetIndexer.h"

namespace db {

using LabelSetSketches = LabelSetIndexer<HyperLogLog>;

using NodePropertySketches = std::unordered_map<PropertyTypeID, LabelSetSketches>;

using EdgeTypeSketches = std::unordered_map<EdgeTypeID, HyperLogLog>;

using EdgePropertySketches = std::unordered_map<PropertyTypeID, EdgeTypeSketches>;

}
