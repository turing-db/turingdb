#include "MetadataBuilder.h"

#include <mutex>
#include <shared_mutex>

#include "Profiler.h"
#include "metadata/LabelMap.h"
#include "metadata/LabelSetMap.h"
#include "metadata/EdgeTypeMap.h"
#include "metadata/PropertyTypeMap.h"
#include "metadata/GraphMetadata.h"
#include "metadata/TokenName.h"

using namespace db;

LabelID MetadataBuilder::getOrCreateLabel(std::string_view labelName) {
    TokenName::throwIfInvalid(labelName);

    std::unique_lock lock(_spinLock);

    return _metadata->_labelMap.getOrCreate(labelName);
}

std::optional<LabelID> MetadataBuilder::findLabel(std::string_view labelName) const {
    std::shared_lock lock(_spinLock);

    return _metadata->_labelMap.get(labelName);
}

LabelSetHandle MetadataBuilder::getOrCreateLabelSet(const LabelSet& labelset) {
    std::unique_lock lock(_spinLock);

    return _metadata->_labelsetMap.getOrCreate(labelset);
}

void MetadataBuilder::forEachLabelSet(const LabelSetVisitor& visit) const {
    std::shared_lock lock(_spinLock);

    for (const LabelSetMap::Pair& pair : _metadata->labelsets()) {
        visit(pair._id, *pair._value);
    }
}

EdgeTypeID MetadataBuilder::getOrCreateEdgeType(std::string_view edgeTypeName) {
    TokenName::throwIfInvalid(edgeTypeName);

    std::unique_lock lock(_spinLock);

    return _metadata->_edgeTypeMap.getOrCreate(edgeTypeName);
}

std::optional<EdgeTypeID> MetadataBuilder::findEdgeType(std::string_view edgeTypeName) const {
    std::shared_lock lock(_spinLock);

    return _metadata->_edgeTypeMap.get(edgeTypeName);
}

PropertyType MetadataBuilder::getOrCreatePropertyType(std::string_view propTypeName, ValueType valueType) {
    TokenName::throwIfInvalid(propTypeName);

    std::unique_lock lock(_spinLock);

    return  _metadata->_propTypeMap.getOrCreate(propTypeName, valueType);
}

std::optional<PropertyType> MetadataBuilder::findPropertyType(std::string_view propTypeName) const {
    std::shared_lock lock(_spinLock);

    return _metadata->_propTypeMap.get(propTypeName);
}

std::optional<PropertyType> MetadataBuilder::findPropertyType(PropertyTypeID propTypeID) const {
    std::shared_lock lock(_spinLock);

    return _metadata->_propTypeMap.get(propTypeID);
}

std::optional<std::string_view> MetadataBuilder::findPropertyTypeName(PropertyTypeID propTypeID) const {
    std::shared_lock lock(_spinLock);

    return _metadata->_propTypeMap.getName(propTypeID);
}

std::optional<size_t> MetadataBuilder::findEmbeddingDimension(PropertyTypeID propTypeID) const {
    std::shared_lock lock(_spinLock);

    return _metadata->_propTypeMap.getEmbeddingDimension(propTypeID);
}

size_t MetadataBuilder::getOrSetEmbeddingDimension(PropertyTypeID propTypeID, size_t dimension) {
    std::unique_lock lock(_spinLock);

    return _metadata->_propTypeMap.getOrSetEmbeddingDimension(propTypeID, dimension);
}

std::unique_ptr<MetadataBuilder> MetadataBuilder::create(const GraphMetadata& prevMetadata, GraphMetadata* metadata) {
    Profile profile("MetadataBuilder::create");

    auto* ptr = new MetadataBuilder;
    ptr->_metadata = metadata;

    return std::unique_ptr<MetadataBuilder>(ptr);
}
