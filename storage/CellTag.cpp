#include "CellTag.h"

using namespace db;

bool db::holdsItsValue(CellTag tag) {
    switch (tag) {
        case CellTag::String:
        case CellTag::Embedding:
        case CellTag::ListView:
        case CellTag::MapView:
        case CellTag::Path:
        case CellTag::INVALID:
            return false;
        break;

        case CellTag::Int:
        case CellTag::UInt:
        case CellTag::Double:
        case CellTag::Bool:
        case CellTag::Null:
        case CellTag::NodeID:
        case CellTag::EdgeID:
        case CellTag::DateTime:
        case CellTag::Duration:
        case CellTag::Point:
        case CellTag::LabelID:
        case CellTag::EdgeTypeID:
        case CellTag::PropertyTypeID:
        case CellTag::ValueType:
            return true;
        break;
    }

    return false;
}
