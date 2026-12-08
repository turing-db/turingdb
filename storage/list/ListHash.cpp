#include "ListHash.h"

#include <math.h>
#include <stdint.h>
#include <bit>
#include <functional>
#include <limits>

#include "CellTag.h"

#include "ID.h"
#include "PathView.h"
#include "map/MapHash.h"
#include "metadata/PropertyType.h"

using namespace db;

namespace {

size_t combine(size_t seed, size_t value) {
    return seed * 31 + value;
}

template <typename T>
size_t hashValue(const T& value) {
    return std::hash<T> {}(value);
}

}

size_t db::hashNumber(double value) {
    if (value == 0.0) {
        value = 0.0;
    } else if (std::isnan(value)) {
        value = std::numeric_limits<double>::quiet_NaN();
    }

    return combine(static_cast<size_t>(CellTag::Double), hashValue(value));
}

size_t db::hashEmbedding(std::span<const float> embedding) {
    size_t hash = embedding.size();

    for (const float value : embedding) {
        float normalized = value;
        if (value == 0.0f) {
            normalized = 0.0f;
        } else if (std::isnan(value)) {
            normalized = std::numeric_limits<float>::quiet_NaN();
        }

        hash = combine(hash, std::bit_cast<uint32_t>(normalized));
    }

    return hash;
}

size_t db::hashCell(CellView element) {
    const CellTag tag = element.getTag();
    const size_t seed = static_cast<size_t>(tag);

    switch (tag) {
        case CellTag::Int:
            return hashNumber(static_cast<double>(element.getAs<types::Int64::Primitive>()));
        break;
        case CellTag::UInt:
            return hashNumber(static_cast<double>(element.getAs<types::UInt64::Primitive>()));
        break;
        case CellTag::Double:
            return hashNumber(element.getAs<types::Double::Primitive>());
        break;
        case CellTag::Bool:
            return combine(seed, hashValue(element.getAs<types::Bool::Primitive>()));
        break;
        case CellTag::String:
            return combine(seed, hashValue(element.getAs<types::String::Primitive>()));
        break;
        case CellTag::NodeID:
            return combine(seed, hashValue(element.getAs<NodeID>().getValue()));
        break;
        case CellTag::EdgeID:
            return combine(seed, hashValue(element.getAs<EdgeID>().getValue()));
        break;
        case CellTag::DateTime:
            return combine(seed, hashValue(element.getAs<types::DateTime::Primitive>()));
        break;
        case CellTag::Duration:
            return combine(seed, hashValue(element.getAs<types::Duration::Primitive>()));
        break;
        case CellTag::Point:
            return combine(seed, hashValue(element.getAs<types::Point::Primitive>()));
        break;
        case CellTag::LabelID:
            return combine(seed, hashValue(element.getAs<LabelID>().getValue()));
        break;
        case CellTag::EdgeTypeID:
            return combine(seed, hashValue(element.getAs<EdgeTypeID>().getValue()));
        break;
        case CellTag::PropertyTypeID:
            return combine(seed, hashValue(element.getAs<PropertyTypeID>().getValue()));
        break;
        case CellTag::ValueType:
            return combine(seed, hashValue(element.getAs<ValueType>()));
        break;
        case CellTag::Embedding:
            return combine(seed, hashEmbedding(element.getAs<types::Embedding::Primitive>()));
        break;
        case CellTag::ListView:
            return combine(seed, hashList(element.getAs<ListView>()));
        break;
        case CellTag::MapView:
            return combine(seed, hashMap(element.getAs<MapView>()));
        break;
        case CellTag::Path: {
            size_t hash = seed;
            for (const uint64_t id : element.getAs<PathView>().getIDs()) {
                hash = combine(hash, hashValue(id));
            }
            return hash;
        }
        break;
        case CellTag::Null:
        case CellTag::INVALID:
            return seed;
        break;
    }

    return seed;
}

size_t db::hashList(ListView list) {
    size_t hash = list.size();

    for (const CellView element : list) {
        hash = combine(hash, hashCell(element));
    }

    return hash;
}
