#include "DataPartLoader.h"

#include <algorithm>

#include "datapart/DataPart.h"
#include "datapart/EdgeCounts.h"
#include "datapart/DegreeProducts.h"
#include "DumpConfig.h"
#include "DumpResult.h"
#include "FilePageReader.h"
#include "FileResult.h"
#include "Graph.h"
#include "StringIndexerLoader.h"
#include "indexers/StringPropertyIndexer.h"
#include "metadata/PropertyType.h"
#include "properties/PropertyContainer.h"
#include "properties/PropertyManager.h"
#include "indexers/EdgeIndexer.h"
#include "DataPartInfoLoader.h"
#include "EdgeIndexerLoader.h"
#include "EdgeCountsLoader.h"
#include "DegreeProductsLoader.h"
#include "NodeContainerLoader.h"
#include "EdgeContainerLoader.h"
#include "PropertyContainerLoader.h"
#include "PropertyIndexerLoader.h"
#include "statistics/DistinctValueHash.h"
#include "statistics/PropertySketchBuilder.h"
#include "versioning/VersionController.h"

#include "BioAssert.h"

using namespace db;

namespace {

bool rangesFitTheirContainers(const PropertyManager& properties) {
    for (const auto& [ptID, indexer] : properties.indexers()) {
        const auto containerIt = properties.find(ptID);
        const size_t valueCount = containerIt == properties.end() ? 0 : containerIt->second->size();

        for (const auto& [labelset, ranges] : indexer) {
            for (const PropertyRange& range : ranges) {
                const bool fits = range._offset <= valueCount && range._count <= valueCount - range._offset;
                if (!fits) {
                    return false;
                }
            }
        }
    }

    return true;
}

bool entriesPrecede(const PropertyManager& properties, size_t endID) {
    const auto precedes = [endID](EntityID entityID) {
        return entityID.getValue() < endID;
    };

    for (const auto& [ptID, container] : properties) {
        const bool valuesPrecede = std::ranges::all_of(container->ids(), precedes);
        const bool nullsPrecede = std::ranges::all_of(container->nullIds(), precedes);
        if (!valuesPrecede || !nullsPrecede) {
            return false;
        }
    }

    return true;
}

}

DumpResult<WeakArc<DataPart>> DataPartLoader::load(DataPartID partID,
                                                   const fs::Path& dataPartDir,
                                                   const GraphMetadata& metadata,
                                                   DataPartSpan earlierParts,
                                                   VersionController* versionController) {
    Profile profile("DataPartLoader::load");

    if (!dataPartDir.exists()) {
        return DumpError::result(DumpErrorType::DATAPART_DOES_NOT_EXIST);
    }

    WeakArc<DataPart> part = versionController->createDataPart(0, 0, partID);

    // Loading info
    {
        Profile profile("DataPartLoader::load <info>");

        const fs::Path infoFile = dataPartDir / "info";
        auto reader = fs::FilePageReader::open(infoFile, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_INFO, reader.error());
        }

        DataPartInfoLoader loader(reader.value());

        auto res = loader.load(*part);
        if (!res) {
            return res.get_unexpected();
        }
    }

    // Loading nodes
    const fs::Path nodesFile = dataPartDir / "nodes";
    if (nodesFile.exists()) {
        auto reader = fs::FilePageReader::open(nodesFile, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_NODES, reader.error());
        }

        NodeContainerLoader loader(reader.value());

        auto res = loader.load(metadata);
        if (!res) {
            return res.get_unexpected();
        }

        part->_nodes = std::move(res.value());
    } else {
        auto* ptr = new NodeContainer(part->_firstNodeID, 0);
        part->_nodes = std::unique_ptr<NodeContainer> {ptr};
    }

    // Loading edges
    const fs::Path edgesFile = dataPartDir / "edges";
    if (edgesFile.exists()) {
        auto reader = fs::FilePageReader::open(edgesFile, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_EDGES, reader.error());
        }

        EdgeContainerLoader loader(reader.value());

        auto res = loader.load();
        if (!res) {
            return res.get_unexpected();
        }

        part->_edges = std::move(res.value());
        part->_firstEdgeID = part->_edges->getFirstEdgeID();
    } else {
        auto* ptr = new EdgeContainer(part->_firstNodeID, part->_firstEdgeID, {}, {});
        part->_edges = std::unique_ptr<EdgeContainer> {ptr};
    }

    // Loading edge indexer
    const fs::Path edgeIndexerFile = dataPartDir / "edge-indexer";
    if (edgeIndexerFile.exists()) {
        auto reader = fs::FilePageReader::open(edgeIndexerFile, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_EDGE_INDEXER, reader.error());
        }

        EdgeIndexerLoader loader(reader.value());

        auto res = loader.load(metadata, *part->_edges);
        if (!res) {
            return res.get_unexpected();
        }

        part->_edgeIndexer = std::move(res.value());
    }

    // Loading edge counts, or counting them for a part dumped without them
    const fs::Path edgeCountsFile = dataPartDir / "edge-counts";
    if (edgeCountsFile.exists()) {
        auto reader = fs::FilePageReader::open(edgeCountsFile, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_EDGE_COUNTS, reader.error());
        }

        EdgeCountsLoader loader(reader.value());

        if (auto res = loader.load(metadata, *part->_edgeCounts); !res) {
            return res.get_unexpected();
        }
    } else if (part->_edgeIndexer) {
        part->_edgeCounts = EdgeCounts::create(*part->_edgeIndexer, *part->_nodes);
    }

    // Loading degree products, or computing them for a part dumped without them
    const fs::Path degreeProductsFile = dataPartDir / "degree-products";
    if (degreeProductsFile.exists()) {
        auto reader = fs::FilePageReader::open(degreeProductsFile, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_DEGREE_PRODUCTS, reader.error());
        }

        DegreeProductsLoader loader(reader.value());

        if (auto res = loader.load(metadata, *part->_degreeProducts); !res) {
            return res.get_unexpected();
        }
    } else if (part->_edgeIndexer) {
        part->_degreeProducts = DegreeProducts::create(*part->_edges, *part->_edgeIndexer, *part->_nodes, earlierParts);
    }

    // Listing files in the folder
    auto files = dataPartDir.listDir();
    if (!files) {
        return DumpError::result(DumpErrorType::CANNOT_LIST_DATAPART_FILES, files.error());
    }

    part->_nodeProperties = std::make_unique<PropertyManager>();
    part->_edgeProperties = std::make_unique<PropertyManager>();

    // Loading properties
    const auto loadProperties = [&](PropertyManager& manager,
                                    StringPropertyIndexer& idxer,
                                    std::string_view filename) -> DumpResult<void> {
        const auto ptID = GraphDumpHelper::getIntegerSuffix(filename, PREFIX_SIZE);
        if (!ptID) {
            return DumpError::result(DumpErrorType::INCORRECT_PROPERTY_TYPE_ID);
        }

        auto reader = fs::FilePageReader::open(dataPartDir / filename, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_NODE_PROPS, reader.error());
        }

        const auto pt = metadata.propTypes().get(ptID.value());
        if (!pt) {
            return DumpError::result(DumpErrorType::INCORRECT_PROPERTY_TYPE_ID);
        }

        // Lambda to store trivial properties
        const auto storeTrivialContainer = [&]<TrivialSupportedType T>(PropertyManager& manager) -> DumpResult<void> {
            TrivialPropertyContainerLoader<T> loader(reader.value());

            auto props = loader.load();
            if (!props) {
                return props.get_unexpected();
            }

            auto* ptr = props.value().release();
            manager._containers.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));

            if constexpr (std::is_same_v<T, types::UInt64>) {
                manager._uint64s.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));
            } else if constexpr (std::is_same_v<T, types::Int64>) {
                manager._int64s.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));
            } else if constexpr (std::is_same_v<T, types::Double>) {
                manager._doubles.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));
            } else if constexpr (std::is_same_v<T, types::Bool>) {
                manager._bools.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));
            } else if constexpr (std::is_same_v<T, types::DateTime>) {
                manager._dateTimes.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));
            } else if constexpr (std::is_same_v<T, types::Duration>) {
                manager._durations.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));
            } else if constexpr (std::is_same_v<T, types::Point>) {
                manager._points.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));
            } else {
                bioassert(false, "Missing trivial property type");
            }

            return {};
        };

        // Lambda to store string properties
        const auto storeStringContainer =
            [&](PropertyManager& manager,
                StringPropertyIndexer& idxer) -> DumpResult<void> {
            StringPropertyContainerLoader loader(reader.value());

            auto props = loader.load();
            if (!props) {
                return props.get_unexpected();
            }

            auto* ptr = props.value().release();
            manager._containers.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));

            manager._strings.emplace(pt->_id, static_cast<PropertyContainer*>(ptr));

            return {};
        };

        const auto storeCollectionContainer = [&]<CollectionSupportedType T>(PropertyManager& manager) -> DumpResult<void> {
            CollectionPropertyContainerLoader<T> loader(reader.value());

            auto props = loader.load();
            if (!props) {
                return props.get_unexpected();
            }

            auto* container = props.value().release();
            manager._containers.emplace(pt->_id, static_cast<PropertyContainer*>(container));

            if constexpr (std::is_same_v<T, types::List>) {
                manager._lists.emplace(pt->_id, static_cast<PropertyContainer*>(container));
            } else {
                manager._maps.emplace(pt->_id, static_cast<PropertyContainer*>(container));
            }

            return {};
        };

        switch (pt->_valueType) {
            case ValueType::UInt64: {
                if (auto res = storeTrivialContainer.operator()<types::UInt64>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::Int64: {
                if (auto res = storeTrivialContainer.operator()<types::Int64>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::Double: {
                if (auto res = storeTrivialContainer.operator()<types::Double>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::String: {
                if (auto res = storeStringContainer(manager, idxer); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::Bool: {
                if (auto res = storeTrivialContainer.operator()<types::Bool>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::Embedding: {
                EmbeddingPropertyContainerLoader loader(reader.value());

                auto props = loader.load();
                if (!props) {
                    return props.get_unexpected();
                }

                auto* container = props.value().release();
                manager._containers.emplace(pt->_id, static_cast<PropertyContainer*>(container));
                manager._embeddings.emplace(pt->_id, static_cast<PropertyContainer*>(container));
                break;
            }
            case ValueType::List: {
                if (auto res = storeCollectionContainer.operator()<types::List>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::DateTime: {
                if (auto res = storeTrivialContainer.operator()<types::DateTime>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::Duration: {
                if (auto res = storeTrivialContainer.operator()<types::Duration>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::Point: {
                if (auto res = storeTrivialContainer.operator()<types::Point>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::Map: {
                if (auto res = storeCollectionContainer.operator()<types::Map>(manager); !res) {
                    return res.get_unexpected();
                }
                break;
            }
            case ValueType::Invalid:
            case ValueType::_SIZE:
                bioassert(false, "Invalid value type");
        }

        return {};
    };

    // Loading node property indexer
    const fs::Path nodePropertyIndexerFile = dataPartDir / "node-prop-indexer";

    if (nodePropertyIndexerFile.exists()) {
        Profile profile("DataPartLoader::load <node-prop-indexer>");

        auto reader = fs::FilePageReader::open(nodePropertyIndexerFile, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_NODE_PROP_INDEXER, reader.error());
        }

        PropertyIndexerLoader loader(reader.value());

        auto res = loader.load(metadata, part->_nodeProperties->_indexers);
        if (!res) {
            return res.get_unexpected();
        }
    }

    // Loading edge property indexer
    const fs::Path edgePropertyIndexerFile = dataPartDir / "edge-prop-indexer";

    if (edgePropertyIndexerFile.exists()) {
        Profile profile("DataPartLoader::load <edge-prop-indexer>");

        auto reader = fs::FilePageReader::open(edgePropertyIndexerFile, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_DATAPART_EDGE_PROP_INDEXER, reader.error());
        }

        PropertyIndexerLoader loader(reader.value());

        auto res = loader.load(metadata, part->_edgeProperties->_indexers);
        if (!res) {
            return res.get_unexpected();
        }
    }

    for (auto& child : files.value()) {
        const auto& childStr = child.filename();

        if (childStr.find(NODE_PROPS_PREFIX) != std::string::npos) {
            Profile profile("DataPartLoader::load <node-props>");

            // node properties
            if (auto res = loadProperties(*part->_nodeProperties, *part->_nodeStrPropIdx, childStr); !res) {
                return res.get_unexpected();
            }
        } else if (childStr.find(EDGE_PROPS_PREFIX) != std::string::npos) {
            Profile profile("DataPartLoader::load <edge-props>");
            // edge properties
            if (auto res = loadProperties(*part->_edgeProperties, *part->_edgeStrPropIdx, childStr); !res) {
                return res.get_unexpected();
            }
        }
    }

#ifndef DISABLE_STRING_INDEX
    // Load node StringIndexer
    {
        const fs::Path nodeStrIndexerFile = dataPartDir / "node-string-prop-indexer";
        const fs::Path nodeStrIndexerFileAlt = dataPartDir / "node-string-prop-indexer-owners";

        if (!nodeStrIndexerFile.exists() || !nodeStrIndexerFileAlt.exists()) {
            return DumpError::result(
                DumpErrorType::CANNOT_OPEN_DATAPART_NODE_STR_PROP_INDEXER);
        }

        auto reader = fs::FilePageReader::open(nodeStrIndexerFile, DumpConfig::PAGE_SIZE);
        auto auxReader =
            fs::FilePageReader::open(nodeStrIndexerFileAlt, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(
                DumpErrorType::CANNOT_OPEN_DATAPART_NODE_PROP_INDEXER, reader.error());
        }
        if (!auxReader) {
            return DumpError::result(
                DumpErrorType::CANNOT_OPEN_DATAPART_NODE_PROP_INDEXER, auxReader.error());
        }

        auto nodeStringIndexLoader =
            StringIndexerLoader(reader.value(), auxReader.value());

        auto res = nodeStringIndexLoader.load();
        if (!res) {
            return DumpError::result(
                DumpErrorType::CANNOT_OPEN_DATAPART_NODE_STR_PROP_INDEXER);
        }
        part->_nodeStrPropIdx = std::move(res.value());
    }

    // Load edge StringIndexer
    {
        const fs::Path edgeStrIndexerFile = dataPartDir / "edge-string-prop-indexer";
        const fs::Path edgeStrIndexerFileAlt = dataPartDir / "edge-string-prop-indexer-owners";

        if (!edgeStrIndexerFile.exists() || !edgeStrIndexerFileAlt.exists()) {
            return DumpError::result(
                DumpErrorType::CANNOT_OPEN_DATAPART_EDGE_STR_PROP_INDEXER);
        }

        auto reader = fs::FilePageReader::open(edgeStrIndexerFile, DumpConfig::PAGE_SIZE);
        auto auxReader =
            fs::FilePageReader::open(edgeStrIndexerFileAlt, DumpConfig::PAGE_SIZE);
        if (!reader) {
            return DumpError::result(
                DumpErrorType::CANNOT_OPEN_DATAPART_EDGE_PROP_INDEXER, reader.error());
        }
        if (!auxReader) {
            return DumpError::result(
                DumpErrorType::CANNOT_OPEN_DATAPART_EDGE_PROP_INDEXER, auxReader.error());
        }

        auto edgeStringIndexLoader =
            StringIndexerLoader(reader.value(), auxReader.value());

        auto res = edgeStringIndexLoader.load();
        if (!res) {
            return DumpError::result(
                DumpErrorType::CANNOT_OPEN_DATAPART_EDGE_STR_PROP_INDEXER);
        }

        part->_edgeStrPropIdx = std::move(res.value());
    }
#endif

    const bool nodeRangesFit = rangesFitTheirContainers(*part->_nodeProperties);
    const bool edgeRangesFit = rangesFitTheirContainers(*part->_edgeProperties);
    if (!nodeRangesFit || !edgeRangesFit) {
        return DumpError::result(DumpErrorType::COULD_NOT_READ_PROP_INDEXER);
    }

    const size_t endNodeID = part->getFirstNodeID().getValue() + part->getNodeContainerSize();
    const size_t endEdgeID = part->getFirstEdgeID().getValue() + part->getEdgeContainerSize();
    const bool nodeEntriesPrecede = entriesPrecede(*part->_nodeProperties, endNodeID);
    const bool edgeEntriesPrecede = entriesPrecede(*part->_edgeProperties, endEdgeID);
    if (!nodeEntriesPrecede || !edgeEntriesPrecede) {
        return DumpError::result(DumpErrorType::COULD_NOT_READ_PROPS);
    }

    for (const auto& [ptID, container] : *part->_nodeProperties) {
        if (!isDistinctSketched(container->getValueType())) {
            continue;
        }

        LabelSetSketches& sketches = part->_nodePropertySketches[ptID];

        const LabelSetPropertyIndexer* indexer = part->_nodeProperties->tryGetIndexer(ptID);
        if (indexer) {
            PropertySketchBuilder::sketchNodeProperty(*container, *indexer, sketches);
        }
    }

    for (const auto& [ptID, container] : *part->_edgeProperties) {
        if (!isDistinctSketched(container->getValueType())) {
            continue;
        }

        EdgeTypeSketches& sketches = part->_edgePropertySketches[ptID];
        PropertySketchBuilder::sketchEdgeProperty(*container, *part->_edges, earlierParts, sketches);
    }

    part->_initialized = true;

    return part;
}
