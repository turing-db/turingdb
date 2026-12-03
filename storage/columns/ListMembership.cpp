#include "ListMembership.h"

#include "CellTag.h"

using namespace db;

namespace {

// Whether a cell can equal a value IN looks up by hash: a list, a map, a path or an
// embedding equals none of them
bool holdsAHashedMember(CellTag tag) {
    switch (tag) {
        case CellTag::Int:
        case CellTag::UInt:
        case CellTag::Double:
        case CellTag::Bool:
        case CellTag::String:
        case CellTag::NodeID:
        case CellTag::EdgeID:
        case CellTag::DateTime:
        case CellTag::Duration:
        case CellTag::Point:
            return true;
        break;
        case CellTag::Embedding:
        case CellTag::ListView:
        case CellTag::Null:
        case CellTag::MapView:
        case CellTag::Path:
        case CellTag::LabelID:
        case CellTag::EdgeTypeID:
        case CellTag::PropertyTypeID:
        case CellTag::ValueType:
        case CellTag::INVALID:
            return false;
        break;
    }

    return false;
}

}

ListMembership::ListMembership() {
}

ListMembership::~ListMembership() {
}

bool ListMembership::isOf(ListView list) const {
    const std::span<const CellView> held = _list.elements();
    const std::span<const CellView> elements = list.elements();

    return held.data() == elements.data() && held.size() == elements.size();
}

void ListMembership::build(ListView list) {
    _elements.clear();
    _list = list;
    _holdsNull = false;

    for (const CellView element : list) {
        const CellTag tag = element.getTag();

        if (tag == CellTag::Null) {
            _holdsNull = true;
        } else if (holdsAHashedMember(tag)) {
            _elements.insert(element);
        }
    }
}
