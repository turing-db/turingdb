#pragma once

#include <stddef.h>
#include <stdint.h>

#include <optional>
#include <type_traits>

#include "ID.h"
#include "metadata/PropertyType.h"
#include "versioning/CommitWriteBuffer.h"
#include "views/GraphView.h"

#include "NLValueStore.h"
#include "NLWrittenValues.h"

namespace db {

template <typename T>
std::optional<typename T::Primitive> readPendingProperty(NLWrittenValues& written,
                                                         NLValueStore& values,
                                                         const CommitWriteBuffer::UntypedProperties& properties,
                                                         PropertyTypeID propertyTypeID) {
    for (const CommitWriteBuffer::UntypedProperty& property : properties) {
        if (property.propertyID == propertyTypeID) {
            return written.read<T>(property.value, values);
        }
    }

    return std::nullopt;
}

// A pending row names its entity by the ID it will commit as, so the write buffer is
// indexed by what is left once the committed space is taken off
template <typename ID, typename T>
std::optional<typename T::Primitive> readPendingEntityProperty(CommitWriteBuffer* writeBuffer,
                                                               NLWrittenValues& written,
                                                               NLValueStore& values,
                                                               const GraphView* view,
                                                               uint64_t id,
                                                               PropertyTypeID propertyTypeID) {
    if constexpr (std::is_same_v<ID, NodeID>) {
        const size_t offset = id - committedNodeCount(view);
        return readPendingProperty<T>(written, values, writeBuffer->getPendingNode(offset).properties, propertyTypeID);
    } else {
        const size_t offset = id - committedEdgeCount(view);
        return readPendingProperty<T>(written, values, writeBuffer->getPendingEdge(offset).properties, propertyTypeID);
    }
}

}
