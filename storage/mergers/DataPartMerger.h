#pragma once

#include <stddef.h>

#include <memory>
#include <unordered_map>

#include "ID.h"
#include "datapart/DataPartSpan.h"
#include "metadata/PropertyType.h"
#include "views/GraphView.h"

namespace db {
class MetadataBuilder;
class GraphView;
class DataPartBuilder;
class EmbeddingContainer;
class PropertyManager;
class TombstoneRanges;

template <SupportedType T>
class TypedPropertyContainer;

class DataPartMerger {
public:
    DataPartMerger(const CommitData* commitData,
                   MetadataBuilder& metadataBuilder);

    std::unique_ptr<DataPartBuilder> merge(DataPartSpan dataParts) const;

private:
    using PropertyCounts = std::unordered_map<PropertyTypeID, size_t>;
    using PropertyRanges = std::unordered_map<PropertyTypeID, TombstoneRanges>;

    GraphView _graphView;
    MetadataBuilder& _metadataBuilder;

    void mergeProperties(const PropertyManager& partProperties,
                         const PropertyRanges& keptRanges,
                         const PropertyCounts& keptCounts,
                         PropertyCounts& mergedCounts,
                         PropertyManager& mergedProperties) const;

    template <SupportedType T>
    static auto& getMutableValues(TypedPropertyContainer<T>& container);

    size_t getEmbeddingDimension(PropertyTypeID propertyID, const EmbeddingContainer& partValues) const;
};
}
