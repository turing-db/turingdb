#include "StatisticsLoader.h"

#include <memory>
#include <optional>
#include <string>
#include <utility>

#include <nlohmann/json.hpp>
#include <spdlog/fmt/fmt.h>

#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "statistics/StatisticsFormat.h"
#include "versioning/CommitStatistics.h"
#include "writers/MetadataBuilder.h"

#include "BioAssert.h"
#include "FileUtils.h"
#include "TuringException.h"

using namespace db;

namespace {

[[noreturn]] void throwInvalidFile(const fs::Path& path, std::string_view reason) {
    throw TuringException(fmt::format("Invalid statistics file '{}': {}", path.get(), reason));
}

size_t readCount(const fs::Path& path, const nlohmann::json& json) {
    if (!json.is_number_unsigned()) {
        throwInvalidFile(path, fmt::format("{} is not a count", json.dump()));
    }

    return json.get<size_t>();
}

ValueType readValueType(const fs::Path& path, const std::string& name) {
    for (size_t index = 0; index < ValueTypeName::EnumCount; index++) {
        const bool isValid = ValueTypeName::EnumValues[index] != ValueType::Invalid;
        if (isValid && ValueTypeName::Strings[index] == name) {
            return ValueTypeName::EnumValues[index];
        }
    }

    throwInvalidFile(path, fmt::format("unknown property type '{}'", name));
}

LabelSetHandle readLabelSet(const fs::Path& path, MetadataBuilder& builder, const nlohmann::json& names) {
    LabelSet labelSet;
    for (const nlohmann::json& name : names) {
        const std::string& labelName = name.get_ref<const std::string&>();
        const std::optional<LabelID> label = builder.findLabel(labelName);
        if (!label) {
            throwInvalidFile(path, fmt::format("the label '{}' is not in the schema", labelName));
        }

        labelSet.set(*label);
    }

    if (labelSet.empty()) {
        throwInvalidFile(path, "a label set holds no label");
    }

    return builder.getOrCreateLabelSet(labelSet);
}

EdgeTypeID readEdgeType(const fs::Path& path, const MetadataBuilder& builder, const nlohmann::json& name) {
    const std::string& edgeTypeName = name.get_ref<const std::string&>();
    const std::optional<EdgeTypeID> edgeType = builder.findEdgeType(edgeTypeName);
    if (!edgeType) {
        throwInvalidFile(path, fmt::format("the edge type '{}' is not in the schema", edgeTypeName));
    }

    return *edgeType;
}

TypedDegree readTypedDegree(const fs::Path& path, const MetadataBuilder& builder, const nlohmann::json& json) {
    const std::string& direction = json.at("direction").get_ref<const std::string&>();
    const bool isOut = direction == "out";
    if (!isOut && direction != "in") {
        throwInvalidFile(path, fmt::format("unknown degree direction '{}'", direction));
    }

    return TypedDegree {._edgeTypeID = readEdgeType(path, builder, json.at("edge_type")), ._isOut = isOut};
}

void readSchema(const fs::Path& path, const nlohmann::json& section, MetadataBuilder& builder) {
    for (const nlohmann::json& label : section.at("labels")) {
        builder.getOrCreateLabel(label.get_ref<const std::string&>());
    }

    for (const nlohmann::json& edgeType : section.at("edge_types")) {
        builder.getOrCreateEdgeType(edgeType.get_ref<const std::string&>());
    }

    for (const nlohmann::json& propertyType : section.at("property_types")) {
        const std::string& name = propertyType.at("name").get_ref<const std::string&>();
        const ValueType valueType = readValueType(path, propertyType.at("type").get_ref<const std::string&>());
        const PropertyType created = builder.getOrCreatePropertyType(name, valueType);
        if (created._valueType != valueType) {
            throwInvalidFile(path, fmt::format("the property '{}' is listed with two types", name));
        }

        if (!propertyType.contains("dimension")) {
            continue;
        }

        if (valueType != ValueType::Embedding) {
            throwInvalidFile(path, fmt::format("the property '{}' has a dimension but holds no embeddings", name));
        }

        const size_t dimension = readCount(path, propertyType.at("dimension"));
        if (builder.getOrSetEmbeddingDimension(created._id, dimension) != dimension) {
            throwInvalidFile(path, fmt::format("the property '{}' is listed with two dimensions", name));
        }
    }

    for (const nlohmann::json& labelSet : section.at("label_sets")) {
        readLabelSet(path, builder, labelSet);
    }
}

void readNodeCounts(const fs::Path& path,
                    const nlohmann::json& section,
                    MetadataBuilder& builder,
                    CommitStatisticsCounts& counts) {
    for (const nlohmann::json& entry : section.at("entries")) {
        const nlohmann::json& key = entry.at("key");
        counts._nodeCounts.push_back(LabelSetCount {
            ._labelSet = readLabelSet(path, builder, key.at("labels")),
            ._count = readCount(path, entry.at("count")),
        });
    }
}

void readEdgeCounts(const fs::Path& path,
                    const nlohmann::json& section,
                    MetadataBuilder& builder,
                    CommitStatisticsCounts& counts) {
    for (const nlohmann::json& entry : section.at("entries")) {
        const nlohmann::json& key = entry.at("key");
        counts._edgeCounts.push_back(EdgeCount {
            ._edgeTypeID = readEdgeType(path, builder, key.at("edge_type")),
            ._sourceLabelSet = readLabelSet(path, builder, key.at("source_labels")),
            ._targetLabelSet = readLabelSet(path, builder, key.at("target_labels")),
            ._count = readCount(path, entry.at("count")),
        });
    }
}

void readDegreeProducts(const fs::Path& path,
                        const nlohmann::json& section,
                        MetadataBuilder& builder,
                        CommitStatisticsCounts& counts) {
    for (const nlohmann::json& entry : section.at("entries")) {
        const nlohmann::json& key = entry.at("key");
        counts._degreeProducts.push_back(DegreeProduct {
            ._labelSet = readLabelSet(path, builder, key.at("labels")),
            ._first = readTypedDegree(path, builder, key.at("first")),
            ._second = readTypedDegree(path, builder, key.at("second")),
            ._sum = readCount(path, entry.at("sum")),
        });
    }
}

bool isSection(const nlohmann::json& section, std::string_view kind) {
    const bool isKind = section.at("kind").get_ref<const std::string&>() == kind;
    const bool isVersion = section.at("version").get<uint64_t>() == StatisticsFormat::SECTION_VERSION;

    return isKind && isVersion;
}

void readFile(const fs::Path& path,
              const nlohmann::json& json,
              GraphMetadata& metadata,
              CommitStatisticsCounts& counts) {
    const bool isFormat = json.at("format").get_ref<const std::string&>() == StatisticsFormat::FORMAT_NAME;
    if (!isFormat) {
        throwInvalidFile(path, "it is not a TuringDB statistics file");
    }

    const uint64_t version = json.at("version").get<uint64_t>();
    if (version != StatisticsFormat::FORMAT_VERSION) {
        throwInvalidFile(path, fmt::format("version {} is not version {}", version, StatisticsFormat::FORMAT_VERSION));
    }

    const nlohmann::json& sections = json.at("sections");
    const nlohmann::json* schema = nullptr;
    for (const nlohmann::json& section : sections) {
        if (isSection(section, StatisticsFormat::SCHEMA_SECTION)) {
            schema = &section;
        }
    }

    if (!schema) {
        throwInvalidFile(path, "it holds no schema");
    }

    const std::unique_ptr<MetadataBuilder> builder = MetadataBuilder::create(metadata, &metadata);
    readSchema(path, *schema, *builder);

    for (const nlohmann::json& section : sections) {
        if (isSection(section, StatisticsFormat::NODE_COUNTS_SECTION)) {
            readNodeCounts(path, section, *builder, counts);
        } else if (isSection(section, StatisticsFormat::EDGE_COUNTS_SECTION)) {
            readEdgeCounts(path, section, *builder, counts);
        } else if (isSection(section, StatisticsFormat::DEGREE_PRODUCTS_SECTION)) {
            readDegreeProducts(path, section, *builder, counts);
        }
    }
}

}

void StatisticsLoader::load(const fs::Path& path, GraphMetadata& metadata, CommitStatistics& statistics) {
    const bool isEmpty = metadata.labels().getCount() == 0
                      && metadata.edgeTypes().getCount() == 0
                      && metadata.propTypes().getCount() == 0
                      && metadata.labelsets().getCount() == 0;
    bioassert(isEmpty, "A statistics file is loaded into an empty metadata");

    std::string content;
    if (!FileUtils::readContent(path.get(), content)) {
        throw TuringException(fmt::format("Cannot read the statistics file '{}'", path.get()));
    }

    const nlohmann::json json = nlohmann::json::parse(content, nullptr, false);
    if (json.is_discarded()) {
        throwInvalidFile(path, "it is not JSON");
    }

    GraphMetadata staged;
    CommitStatisticsCounts counts;
    try {
        readFile(path, json, staged, counts);
    } catch (const nlohmann::json::exception& error) {
        throwInvalidFile(path, error.what());
    }

    statistics.load(counts);
    metadata = std::move(staged);
}
