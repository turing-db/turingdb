#include "DistinctValueHash.h"

#include <math.h>
#include <bit>
#include <limits>

#include "properties/PropertyContainer.h"

#include "FatalException.h"
#include "Hash.h"

using namespace db;

bool db::isDistinctSketched(ValueType valueType) {
    switch (valueType) {
        case ValueType::Int64:
        case ValueType::UInt64:
        case ValueType::Double:
        case ValueType::String:
        case ValueType::Bool:
        case ValueType::DateTime:
        case ValueType::Duration:
        case ValueType::Point:
            return true;
        break;
        case ValueType::Embedding:
        case ValueType::List:
        case ValueType::Map:
        case ValueType::Invalid:
        case ValueType::_SIZE:
            return false;
        break;
    }

    return false;
}

template <>
uint64_t db::hashDistinctValue<types::Int64>(const types::Int64::Primitive& value) {
    return mixKeyBits(static_cast<uint64_t>(value));
}

template <>
uint64_t db::hashDistinctValue<types::UInt64>(const types::UInt64::Primitive& value) {
    return mixKeyBits(value);
}

template <>
uint64_t db::hashDistinctValue<types::Double>(const types::Double::Primitive& value) {
    double canonical = value;
    if (value == 0.0) {
        canonical = 0.0;
    } else if (isnan(value)) {
        canonical = std::numeric_limits<double>::quiet_NaN();
    }

    return mixKeyBits(std::bit_cast<uint64_t>(canonical));
}

template <>
uint64_t db::hashDistinctValue<types::String>(const types::String::Primitive& value) {
    return hashBytes(std::span {reinterpret_cast<const uint8_t*>(value.data()), value.size()});
}

template <>
uint64_t db::hashDistinctValue<types::Bool>(const types::Bool::Primitive& value) {
    return mixKeyBits(value ? 1 : 0);
}

template <>
uint64_t db::hashDistinctValue<types::DateTime>(const types::DateTime::Primitive& value) {
    return mixKeyBits(static_cast<uint64_t>(value.getMicroseconds()));
}

template <>
uint64_t db::hashDistinctValue<types::Duration>(const types::Duration::Primitive& value) {
    return mixKeyBits(static_cast<uint64_t>(value.getMicroseconds()));
}

template <>
uint64_t db::hashDistinctValue<types::Point>(const types::Point::Primitive& value) {
    return hashBytes(std::span {reinterpret_cast<const uint8_t*>(&value), sizeof(value)});
}

uint64_t db::hashDistinctValueAt(const PropertyContainer& container, size_t offset) {
    uint64_t hash = 0;

    ValueTypeDispatcher {container.getValueType()}.execute([&]<SupportedType T>() {
        if constexpr (DistinctSketchedType<T>) {
            hash = hashDistinctValue<T>(container.cast<T>().get(offset));
        } else {
            throw FatalException("The values of this property type are not sketched");
        }
    });

    return hash;
}
