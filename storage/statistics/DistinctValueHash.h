#pragma once

#include <stddef.h>
#include <stdint.h>
#include <concepts>

#include "metadata/PropertyType.h"

namespace db {

class PropertyContainer;

template <typename T>
concept DistinctSketchedType = std::same_as<T, types::Int64>
    || std::same_as<T, types::UInt64>
    || std::same_as<T, types::Double>
    || std::same_as<T, types::String>
    || std::same_as<T, types::Bool>
    || std::same_as<T, types::DateTime>
    || std::same_as<T, types::Duration>
    || std::same_as<T, types::Point>;

bool isDistinctSketched(ValueType valueType);

// Equal values under DoubleEqual hash equally: -0.0 is 0.0 and every NaN is one value
template <DistinctSketchedType T>
uint64_t hashDistinctValue(const typename T::Primitive& value);

template <>
uint64_t hashDistinctValue<types::Int64>(const types::Int64::Primitive& value);

template <>
uint64_t hashDistinctValue<types::UInt64>(const types::UInt64::Primitive& value);

template <>
uint64_t hashDistinctValue<types::Double>(const types::Double::Primitive& value);

template <>
uint64_t hashDistinctValue<types::String>(const types::String::Primitive& value);

template <>
uint64_t hashDistinctValue<types::Bool>(const types::Bool::Primitive& value);

template <>
uint64_t hashDistinctValue<types::DateTime>(const types::DateTime::Primitive& value);

template <>
uint64_t hashDistinctValue<types::Duration>(const types::Duration::Primitive& value);

template <>
uint64_t hashDistinctValue<types::Point>(const types::Point::Primitive& value);

uint64_t hashDistinctValueAt(const PropertyContainer& container, size_t offset);

}
