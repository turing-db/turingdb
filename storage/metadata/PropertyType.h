#pragma once

#include <map>
#include <optional>
#include <span>

#include "EnumToString.h"
#include "ID.h"
#include "SupportedType.h"

#include "metadata/DateTime.h"
#include "metadata/Duration.h"
#include "metadata/Point.h"

#include "list/EncodedList.h"
#include "list/ListHash.h"
#include "list/ListView.h"
#include "map/EncodedMap.h"
#include "map/MapHash.h"
#include "map/MapView.h"

#include "FatalException.h"

namespace db {

enum class ValueType : uint8_t {
    Invalid = 0,
    Int64,
    UInt64,
    Double,
    String,
    Bool,
    Embedding,
    List,
    DateTime,
    Map,
    Duration,
    Point,

    _SIZE,
};

using ValueTypeName = EnumToString<ValueType>::Create<
    EnumStringPair<ValueType::Invalid, "Invalid">,
    EnumStringPair<ValueType::Int64, "Int64">,
    EnumStringPair<ValueType::UInt64, "UInt64">,
    EnumStringPair<ValueType::Double, "Double">,
    EnumStringPair<ValueType::String, "String">,
    EnumStringPair<ValueType::Bool, "Bool">,
    EnumStringPair<ValueType::Embedding, "Embedding">,
    EnumStringPair<ValueType::List, "List">,
    EnumStringPair<ValueType::DateTime, "DateTime">,
    EnumStringPair<ValueType::Map, "Map">,
    EnumStringPair<ValueType::Duration, "Duration">,
    EnumStringPair<ValueType::Point, "Point">>;

struct CustomBool {
    CustomBool() = default;
    constexpr CustomBool(bool v)
        : _boolean(v)
    {
    }

    CustomBool& operator=(bool v) {
        _boolean = v;
        return *this;
    }

    bool operator==(const CustomBool& other) const {
        return _boolean == other._boolean;
    }

    bool operator||(const CustomBool& other) const {
        return _boolean || other._boolean;
    }

    bool operator!() const {
        return !_boolean;
    }

    operator bool() const { return _boolean; }

    bool _boolean;
};

struct PropertyType {
    PropertyTypeID _id;
    ValueType _valueType {ValueType::Invalid};

    bool isValid() const { return _id.isValid(); }

    bool operator==(const PropertyType& other) const {
        return _id.getValue() == other._id.getValue() && _valueType == other._valueType ;
    }
};

namespace types {

struct Int64 : public PropertyType {
    using Primitive = int64_t;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::Int64;
};

struct UInt64 : public PropertyType {
    using Primitive = uint64_t;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::UInt64;
};

struct Double : public PropertyType {
    using Primitive = double;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::Double;
};

struct String : public PropertyType {
    using Primitive = std::string_view;
    using OwningPrimitive = std::string;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::String;
};

struct Bool : public PropertyType {
    using Primitive = CustomBool;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::Bool;
};

struct Embedding : public PropertyType {
    using Primitive = std::span<const float>;
    using OwningPrimitive = std::vector<float>;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::Embedding;
};

struct List : public PropertyType {
    using Primitive = ListView;
    using OwningPrimitive = EncodedList;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::List;
};

struct DateTime : public PropertyType {
    using Primitive = db::DateTime;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::DateTime;
};

struct Duration : public PropertyType {
    using Primitive = db::Duration;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::Duration;
};

struct Point : public PropertyType {
    using Primitive = db::Point;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::Point;
};

struct Map : public PropertyType {
    using Primitive = MapView;
    using OwningPrimitive = EncodedMap;
    using MandatorySpan = std::span<const Primitive>;
    using OptionalSpan = std::span<const std::optional<Primitive>>;
    static constexpr auto _valueType = ValueType::Map;
};

}

template <typename T>
concept TrivialSupportedType = SupportedType<T>
    && !std::same_as<T, types::String>
    && !std::same_as<T, types::Embedding>
    && !std::same_as<T, types::List>
    && !std::same_as<T, types::Map>;

template <typename T>
concept CollectionSupportedType = std::same_as<T, types::List> || std::same_as<T, types::Map>;

enum class PropertyImportance : uint8_t {
    Mandatory = 0,
    Optional,
};

struct PropertyTypeInfo {
    ValueType _type {ValueType::Invalid};
    size_t _count {0};
};

using PropertyTypeInfos = std::map<PropertyTypeID, PropertyTypeInfo>;

// The equivalence of stored values, which list and map == and the property hash index key
// on: every NaN is one value
struct DoubleEqual {
    bool operator()(double a, double b) const noexcept;
};

struct DoubleHash {
    size_t operator()(double value) const noexcept;
};

struct EmbeddingEqual {
    bool operator()(types::Embedding::Primitive a, types::Embedding::Primitive b) const noexcept;
};

// Cypher's `=`, under which a NaN equals nothing
struct EmbeddingIEEEEqual {
    bool operator()(types::Embedding::Primitive a, types::Embedding::Primitive b) const noexcept;
};

struct ValueTypeDispatcher {
    ValueType _valueType {ValueType::Invalid};

    void execute(const auto& executor) const {
        switch (_valueType) {
            case ValueType::Int64:
                executor.template operator()<types::Int64>();
            break;
            case ValueType::UInt64:
                executor.template operator()<types::UInt64>();
            break;
            case ValueType::Double:
                executor.template operator()<types::Double>();
            break;
            case ValueType::String:
                executor.template operator()<types::String>();
            break;
            case ValueType::Bool:
                executor.template operator()<types::Bool>();
            break;
            case ValueType::Embedding:
                executor.template operator()<types::Embedding>();
            break;
            case ValueType::List:
                executor.template operator()<types::List>();
            break;
            case ValueType::DateTime:
                executor.template operator()<types::DateTime>();
            break;
            case ValueType::Duration:
                executor.template operator()<types::Duration>();
            break;
            case ValueType::Point:
                executor.template operator()<types::Point>();
            break;
            case ValueType::Map:
                executor.template operator()<types::Map>();
            break;
            case ValueType::_SIZE:
            case ValueType::Invalid: {
                throw FatalException("Unsupported property type");
            }
        }
    }
};

}

template <>
struct std::hash<db::CustomBool> {
    std::size_t operator()(const db::CustomBool& cb) const noexcept {
        return std::hash<bool> {}(cb._boolean);
    }
};

// XXX TODO: Better hash function
template <>
struct std::hash<db::PropertyType> {
    std::size_t operator()(const db::PropertyType& pt) const noexcept {
        return std::hash<unsigned short> {}(pt._id.getValue())
             + std::hash<uint8_t> {}(static_cast<uint8_t>(pt._valueType));
    }
};

template <>
struct std::hash<db::ListView> {
    std::size_t operator()(const db::ListView& list) const noexcept {
        return db::hashList(list);
    }
};

template <>
struct std::hash<db::MapView> {
    std::size_t operator()(const db::MapView& map) const noexcept {
        return db::hashMap(map);
    }
};

template <>
struct std::hash<db::types::Embedding::Primitive> {
    std::size_t operator()(const db::types::Embedding::Primitive& embedding) const noexcept {
        return db::hashEmbedding(embedding);
    }
};
