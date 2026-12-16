#include "PropertyStatistics.h"

#include "datapart/DataPart.h"
#include "properties/PropertyManager.h"

using namespace db;

namespace {

void addContainerSizes(const PropertyManager& properties, PropertyCounts& counts) {
    for (const auto& [ptID, container] : properties) {
        counts.add(ptID, container->size());
    }
}

}

PropertyStatistics::PropertyStatistics()
{
}

PropertyStatistics::~PropertyStatistics() {
}

void PropertyStatistics::sum(DataPartSpan parts,
                             const PropertyCounts& staleNodeProperties,
                             const PropertyCounts& staleEdgeProperties) {
    _nodeValues.clear();
    _edgeValues.clear();

    for (const WeakArc<DataPart>& part : parts) {
        addContainerSizes(part->nodeProperties(), _nodeValues);
        addContainerSizes(part->edgeProperties(), _edgeValues);
    }

    _nodeValues.subtract(staleNodeProperties);
    _edgeValues.subtract(staleEdgeProperties);
}
