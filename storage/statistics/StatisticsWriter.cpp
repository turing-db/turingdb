#include "StatisticsWriter.h"

#include <string>
#include <vector>

#include <nlohmann/json.hpp>
#include <spdlog/fmt/fmt.h>

#include "metadata/GraphMetadata.h"
#include "statistics/StatisticsFormat.h"
#include "versioning/CommitStatistics.h"
#include "views/GraphView.h"

#include "FileUtils.h"
#include "TuringException.h"

using namespace db;

namespace {

void writeLabelNames(const LabelMap& labels, const LabelSetHandle& labelSet, nlohmann::json& names) {
    std::vector<LabelID> labelIDs;
    labelSet.decompose(labelIDs);

    names = nlohmann::json::array();
    for (const LabelID label : labelIDs) {
        names.push_back(labels.getName(label).value());
    }
}

void writeTypedDegree(const EdgeTypeMap& edgeTypes, const TypedDegree& degree, nlohmann::json& json) {
    json = {
        {"edge_type", edgeTypes.getName(degree._edgeTypeID).value()},
        {"direction", degree._isOut ? "out" : "in"},
    };
}

void writeSection(std::string_view kind, nlohmann::json& section) {
    section["kind"] = kind;
    section["version"] = StatisticsFormat::SECTION_VERSION;
}

void writeSchema(const GraphMetadata& metadata, nlohmann::json& section) {
    writeSection(StatisticsFormat::SCHEMA_SECTION, section);

    const LabelMap& labelMap = metadata.labels();
    nlohmann::json& labels = section["labels"];
    labels = nlohmann::json::array();
    for (const LabelMap::Pair& pair : labelMap) {
        labels.push_back(*pair._name);
    }

    nlohmann::json& edgeTypes = section["edge_types"];
    edgeTypes = nlohmann::json::array();
    for (const EdgeTypeMap::Pair& pair : metadata.edgeTypes()) {
        edgeTypes.push_back(*pair._name);
    }

    nlohmann::json& propertyTypes = section["property_types"];
    propertyTypes = nlohmann::json::array();
    for (const PropertyTypeMap::Pair& pair : metadata.propTypes()) {
        nlohmann::json& propertyType = propertyTypes.emplace_back();
        propertyType["name"] = *pair._name;
        propertyType["type"] = ValueTypeName::value(pair._pt._valueType);

        if (pair._embeddingDimension) {
            propertyType["dimension"] = *pair._embeddingDimension;
        }
    }

    nlohmann::json& labelSets = section["label_sets"];
    labelSets = nlohmann::json::array();
    for (const LabelSetMap::Pair& pair : metadata.labelsets()) {
        writeLabelNames(labelMap, LabelSetHandle {*pair._value}, labelSets.emplace_back());
    }
}

void writeNodeCounts(const GraphMetadata& metadata, const CommitStatisticsCounts& counts, nlohmann::json& section) {
    writeSection(StatisticsFormat::NODE_COUNTS_SECTION, section);

    const LabelMap& labels = metadata.labels();
    nlohmann::json& entries = section["entries"];
    entries = nlohmann::json::array();
    for (const LabelSetCount& count : counts._nodeCounts) {
        nlohmann::json& entry = entries.emplace_back();
        writeLabelNames(labels, count._labelSet, entry["key"]["labels"]);
        entry["count"] = count._count;
    }
}

void writeEdgeCounts(const GraphMetadata& metadata, const CommitStatisticsCounts& counts, nlohmann::json& section) {
    writeSection(StatisticsFormat::EDGE_COUNTS_SECTION, section);

    const LabelMap& labels = metadata.labels();
    const EdgeTypeMap& edgeTypes = metadata.edgeTypes();
    nlohmann::json& entries = section["entries"];
    entries = nlohmann::json::array();
    for (const EdgeCount& count : counts._edgeCounts) {
        nlohmann::json& entry = entries.emplace_back();
        nlohmann::json& key = entry["key"];
        writeLabelNames(labels, count._sourceLabelSet, key["source_labels"]);
        key["edge_type"] = edgeTypes.getName(count._edgeTypeID).value();
        writeLabelNames(labels, count._targetLabelSet, key["target_labels"]);
        entry["count"] = count._count;
    }
}

void writeDegreeProducts(const GraphMetadata& metadata, const CommitStatisticsCounts& counts, nlohmann::json& section) {
    writeSection(StatisticsFormat::DEGREE_PRODUCTS_SECTION, section);

    const LabelMap& labels = metadata.labels();
    const EdgeTypeMap& edgeTypes = metadata.edgeTypes();
    nlohmann::json& entries = section["entries"];
    entries = nlohmann::json::array();
    for (const DegreeProduct& product : counts._degreeProducts) {
        nlohmann::json& entry = entries.emplace_back();
        nlohmann::json& key = entry["key"];
        writeLabelNames(labels, product._labelSet, key["labels"]);
        writeTypedDegree(edgeTypes, product._first, key["first"]);
        writeTypedDegree(edgeTypes, product._second, key["second"]);
        entry["sum"] = product._sum;
    }
}

}

void StatisticsWriter::write(const GraphView& view, const fs::Path& path) {
    const GraphMetadata& metadata = view.metadata();
    CommitStatistics& statistics = view.statistics();

    CommitStatisticsCounts counts;
    statistics.getCounts(view.dataparts(), view.tombstones(), counts);

    nlohmann::json json;
    json["format"] = StatisticsFormat::FORMAT_NAME;
    json["version"] = StatisticsFormat::FORMAT_VERSION;

    nlohmann::json& sections = json["sections"];
    sections = nlohmann::json::array();
    writeSchema(metadata, sections.emplace_back());
    writeNodeCounts(metadata, counts, sections.emplace_back());
    writeEdgeCounts(metadata, counts, sections.emplace_back());
    writeDegreeProducts(metadata, counts, sections.emplace_back());

    const std::string content = json.dump(2) + "\n";
    if (!FileUtils::writeFile(path.get(), content)) {
        throw TuringException(fmt::format("Cannot write the statistics file '{}'", path.get()));
    }
}
