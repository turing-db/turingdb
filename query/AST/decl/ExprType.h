#pragma once

#include "decl/EvaluatedType.h"
#include "decl/ListShape.h"

namespace db {

class MapShape;

// What the analyzer knows about the value of an expression or a variable. The common type
// is the one every value of an Any converts to without loss, Any where none does. The map
// shape names the keys of a Map the query spelled, or of the maps at the leaves of a List,
// and is null for a map whose keys only its rows know.
struct ExprType {
    EvaluatedType _type {EvaluatedType::Invalid};
    ListShape _shape;
    EvaluatedType _commonType {EvaluatedType::Any};
    const MapShape* _mapShape {nullptr};
};

}
