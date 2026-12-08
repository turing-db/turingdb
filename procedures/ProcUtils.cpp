#include "ProcUtils.h"

#include <algorithm>
#include <cmath>
#include <concepts>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include <spdlog/fmt/fmt.h>

#include "views/EntityPropertyView.h"
#include "views/PropertyView.h"
#include "metadata/PropertyTypeMap.h"
#include "metadata/PropertyType.h"
#include "list/ListView.h"
#include "CellView.h"
#include "CellTag.h"
#include "map/MapEntryView.h"
#include "map/MapView.h"
#include "ID.h"
#include "PathView.h"

using namespace db;

namespace {

void appendListValue(std::string& out, ListView list);
void appendMapValue(std::string& out, MapView map);

// Append a float or a double as JSON in its own shortest form; there are no nan/inf tokens, so those become null.
template <std::floating_point Value>
void appendFloatingPoint(std::string& out, Value value) {
    if (std::isfinite(value)) {
        out += fmt::format("{}", value);
    } else {
        out += "null";
    }
}

void appendEmbedding(std::string& out, std::span<const float> embedding) {
    out += '[';

    bool firstElement = true;
    for (const float value : embedding) {
        if (!firstElement) {
            out += ',';
        }
        firstElement = false;
        appendFloatingPoint(out, value);
    }

    out += ']';
}

// Append a single element of a list as its typed JSON representation.
void appendCell(std::string& out, CellView element) {
    switch (element.getTag()) {
        case CellTag::Int:
            out += fmt::format("{}", element.getAs<types::Int64::Primitive>());
        break;
        case CellTag::UInt:
            out += fmt::format("{}", element.getAs<types::UInt64::Primitive>());
        break;
        case CellTag::Double:
            appendFloatingPoint(out, element.getAs<types::Double::Primitive>());
        break;
        case CellTag::Bool:
            out += (static_cast<bool>(element.getAs<types::Bool::Primitive>()) ? "true" : "false");
        break;
        case CellTag::String:
            ProcUtils::appendJsonString(out, element.getAs<types::String::Primitive>());
        break;
        case CellTag::Embedding:
            appendEmbedding(out, element.getAs<types::Embedding::Primitive>());
        break;
        case CellTag::ListView:
            appendListValue(out, element.getAs<ListView>());
        break;
        case CellTag::NodeID:
            out += fmt::format("{}", element.getAs<NodeID>().getValue());
        break;
        case CellTag::EdgeID:
            out += fmt::format("{}", element.getAs<EdgeID>().getValue());
        break;
        case CellTag::DateTime: {
            std::string formatted;
            DateTime::format(formatted, element.getAs<types::DateTime::Primitive>());

            ProcUtils::appendJsonString(out, formatted);
        }
        break;
        case CellTag::Duration: {
            std::string formatted;
            Duration::format(formatted, element.getAs<types::Duration::Primitive>());

            ProcUtils::appendJsonString(out, formatted);
        }
        break;
        case CellTag::Point: {
            std::string formatted;
            Point::format(formatted, element.getAs<types::Point::Primitive>());

            ProcUtils::appendJsonString(out, formatted);
        }
        break;
        case CellTag::MapView:
            appendMapValue(out, element.getAs<MapView>());
        break;
        case CellTag::Path: {
            out += '[';
            bool firstID = true;
            for (const uint64_t id : element.getAs<PathView>().getIDs()) {
                if (!firstID) {
                    out += ',';
                }
                firstID = false;
                out += fmt::format("{}", id);
            }
            out += ']';
        }
        break;
        case CellTag::LabelID:
            out += fmt::format("{}", element.getAs<LabelID>().getValue());
        break;
        case CellTag::EdgeTypeID:
            out += fmt::format("{}", element.getAs<EdgeTypeID>().getValue());
        break;
        case CellTag::PropertyTypeID:
            out += fmt::format("{}", element.getAs<PropertyTypeID>().getValue());
        break;
        case CellTag::ValueType:
            ProcUtils::appendJsonString(out, ValueTypeName::value(element.getAs<ValueType>()));
        break;
        case CellTag::Null:
        case CellTag::INVALID:
            out += "null";
        break;
    }
}

// Append a list as a JSON array of its elements.
void appendListValue(std::string& out, ListView list) {
    out += '[';

    bool firstElem = true;
    for (const CellView element : list) {
        if (!firstElem) {
            out += ',';
        }
        firstElem = false;
        appendCell(out, element);
    }

    out += ']';
}

// Append a map as a JSON object of its entries.
void appendMapValue(std::string& out, MapView map) {
    out += '{';

    bool firstEntry = true;
    for (const MapEntryView entry : map) {
        if (!firstEntry) {
            out += ',';
        }
        firstEntry = false;
        ProcUtils::appendJsonString(out, entry.getKey());
        out += ':';
        appendCell(out, entry.getValue());
    }

    out += '}';
}

// Append a single property value as its typed JSON representation.
void appendPropertyValue(std::string& out, const PropertyVariant& value) {
    std::visit(
        [&](const auto* ptr) {
            using V = std::remove_cvref_t<decltype(*ptr)>;
            if (!ptr) {
                out += "null";
            } else if constexpr (std::is_same_v<V, std::string_view>) {
                ProcUtils::appendJsonString(out, *ptr);
            } else if constexpr (std::is_same_v<V, CustomBool>) {
                out += (static_cast<bool>(*ptr) ? "true" : "false");
            } else if constexpr (std::is_same_v<V, ListView>) {
                appendListValue(out, *ptr);
            } else if constexpr (std::is_same_v<V, DateTime>) {
                std::string formatted;
                DateTime::format(formatted, *ptr);

                ProcUtils::appendJsonString(out, formatted);
            } else if constexpr (std::is_same_v<V, Duration>) {
                std::string formatted;
                Duration::format(formatted, *ptr);

                ProcUtils::appendJsonString(out, formatted);
            } else if constexpr (std::is_same_v<V, Point>) {
                std::string formatted;
                Point::format(formatted, *ptr);

                ProcUtils::appendJsonString(out, formatted);
            } else if constexpr (std::is_same_v<V, MapView>) {
                appendMapValue(out, *ptr);
            } else if constexpr (std::is_same_v<V, std::span<const float>>) {
                appendEmbedding(out, *ptr);
            } else if constexpr (std::is_floating_point_v<V>) {
                appendFloatingPoint(out, *ptr);
            } else {
                out += fmt::format("{}", *ptr);
            }
        },
        value);
}

}

void ProcUtils::appendJsonString(std::string& out, std::string_view s) {
    out += '"';
    for (const char c : s) {
        switch (c) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            case '\b':
                out += "\\b";
                break;
            case '\f':
                out += "\\f";
                break;
            default:
                if (static_cast<unsigned char>(c) < 0x20) {
                    out += fmt::format("\\u{:04x}", static_cast<unsigned char>(c));
                } else {
                    out += c;
                }
        }
    }
    out += '"';
}

void ProcUtils::encodeProperties(const EntityPropertyView& props,
                                 const PropertyTypeMap& propTypes,
                                 std::string& out) {
    // Collect (name, value) and sort by name so the JSON key order is
    // deterministic regardless of the storage layer's property iteration order,
    // keeping the output reproducible across builds and platforms.
    std::vector<std::pair<std::string_view, PropertyVariant>> namedValues;
    for (const PropertyView& pv : props) {
        const auto name = propTypes.getName(pv._id);
        if (!name) {
            continue;
        }
        namedValues.emplace_back(name.value(), pv._value);
    }
    std::sort(namedValues.begin(), namedValues.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

    out.clear();
    out += '{';
    bool first = true;
    for (const auto& [name, value] : namedValues) {
        if (!first) {
            out += ',';
        }
        first = false;
        appendJsonString(out, name);
        out += ':';
        appendPropertyValue(out, value);
    }
    out += '}';
}

void ProcUtils::readIntList(const ListView* view, std::vector<int64_t>& out) {
    out.clear();
    for (const CellView& el : *view) {
        switch (el.getTag()) {
            case CellTag::Int:
                out.push_back(el.getAs<int64_t>());
                break;
            default:
                break;
        }
    }
}
