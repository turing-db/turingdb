#pragma once

#include <stddef.h>

#include "datapart/DataPartSpan.h"
#include "metadata/LabelSetHandle.h"

#include "ID.h"

namespace db {

size_t estimateDistinctNodeValues(DataPartSpan parts, const LabelSetHandle& labels, PropertyTypeID ptID);

size_t estimateDistinctEdgeValues(DataPartSpan parts, EdgeTypeID edgeType, PropertyTypeID ptID);

size_t estimateDistinctEdgeValues(DataPartSpan parts, PropertyTypeID ptID);

}
