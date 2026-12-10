#include "PlanOverridesReader.h"

#include <stddef.h>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <nlohmann/json.hpp>
#include <spdlog/fmt/fmt.h>

#include "ID.h"
#include "datapart/DegreeProducts.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"

#include "CardinalityOverrides.h"

#include "FileUtils.h"
#include "TuringException.h"

using namespace db;

namespace {

[[noreturn]] void throwInvalidFile(const fs::Path& path, std::string_view reason) {
    throw TuringException(fmt::format("Invalid overrides file '{}': {}", path.get(), reason));
}

void readLabelSet(const fs::Path& path, const nlohmann::json& names, const GraphMetadata& metadata, LabelSet& labels) {
    const LabelMap& labelMap = metadata.labels();
    for (const nlohmann::json& name : names) {
        const std::string labelName = name.get<std::string>();
        const std::optional<LabelID> labelID = labelMap.get(labelName);
        if (!labelID) {
            throwInvalidFile(path, fmt::format("the statistics file has no label '{}'", labelName));
        }

        labels.set(labelID.value());
    }
}

void readEdgeType(const fs::Path& path,
                  const nlohmann::json& type,
                  const GraphMetadata& metadata,
                  std::optional<EdgeTypeID>& edgeType) {
    if (type.is_null()) {
        return;
    }

    const std::string typeName = type.get<std::string>();
    edgeType = metadata.edgeTypes().get(typeName);
    if (!edgeType) {
        throwInvalidFile(path, fmt::format("the statistics file has no edge type '{}'", typeName));
    }
}

void readDegreeSelection(const fs::Path& path,
                         const nlohmann::json& selection,
                         const GraphMetadata& metadata,
                         std::vector<EdgeTypeID>& edgeTypes,
                         DegreeSelection& degree) {
    const nlohmann::json& types = selection.at("types");
    degree._isEveryType = types.is_null();
    if (!degree._isEveryType && !types.is_array()) {
        throwInvalidFile(path, fmt::format("the degree types {} are neither a list nor null", types.dump()));
    }

    if (!degree._isEveryType) {
        for (const nlohmann::json& type : types) {
            std::optional<EdgeTypeID> edgeType;
            readEdgeType(path, type, metadata, edgeType);
            if (!edgeType) {
                throwInvalidFile(path, "a degree selection names a null edge type");
            }

            edgeTypes.push_back(edgeType.value());
        }
    }

    degree._edgeTypes = edgeTypes;

    const std::string direction = selection.at("direction").get<std::string>();
    if (direction == "out") {
        degree._isOut = true;
    } else if (direction == "in") {
        degree._isOut = false;
    } else {
        throwInvalidFile(path, fmt::format("the direction '{}' is neither 'in' nor 'out'", direction));
    }
}

size_t readCount(const fs::Path& path, const nlohmann::json& entry) {
    const nlohmann::json& count = entry.at("count");
    if (!count.is_number_unsigned()) {
        throwInvalidFile(path, fmt::format("the count {} is not a non-negative integer", count.dump()));
    }

    return count.get<size_t>();
}

void readOverrides(const fs::Path& path,
                   const nlohmann::json& json,
                   const GraphMetadata& metadata,
                   CardinalityOverrides& overrides) {
    if (json.contains("nodes")) {
        for (const nlohmann::json& node : json.at("nodes")) {
            LabelSet labels;
            readLabelSet(path, node.at("labels"), metadata, labels);

            overrides.setNodeCount(labels, readCount(path, node));
        }
    }

    if (json.contains("edges")) {
        for (const nlohmann::json& edge : json.at("edges")) {
            CardinalityOverrides::EdgeKey key;
            readLabelSet(path, edge.at("source"), metadata, key._source);
            readEdgeType(path, edge.at("type"), metadata, key._edgeType);
            readLabelSet(path, edge.at("target"), metadata, key._target);

            overrides.setEdgeCount(key, readCount(path, edge));
        }
    }

    if (json.contains("degree_products")) {
        for (const nlohmann::json& products : json.at("degree_products")) {
            LabelSet labels;
            readLabelSet(path, products.at("labels"), metadata, labels);

            std::vector<EdgeTypeID> firstTypes;
            DegreeSelection first;
            readDegreeSelection(path, products.at("first"), metadata, firstTypes, first);

            std::vector<EdgeTypeID> secondTypes;
            DegreeSelection second;
            readDegreeSelection(path, products.at("second"), metadata, secondTypes, second);

            overrides.setDegreeProducts(labels, first, second, readCount(path, products));
        }
    }
}

}

void PlanOverridesReader::read(const fs::Path& path, const GraphMetadata& metadata, CardinalityOverrides& overrides) {
    std::string content;
    if (!FileUtils::readContent(path.get(), content)) {
        throw TuringException(fmt::format("Cannot read the overrides file '{}'", path.get()));
    }

    const nlohmann::json json = nlohmann::json::parse(content, nullptr, false);
    if (json.is_discarded() || !json.is_object()) {
        throwInvalidFile(path, "it is not a JSON object");
    }

    try {
        readOverrides(path, json, metadata, overrides);
    } catch (const nlohmann::json::exception& error) {
        throwInvalidFile(path, error.what());
    }
}
