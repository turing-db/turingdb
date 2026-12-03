#include "PlanOverridesReader.h"

#include <stddef.h>
#include <optional>
#include <string>
#include <string_view>

#include <nlohmann/json.hpp>
#include <spdlog/fmt/fmt.h>

#include "ID.h"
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
