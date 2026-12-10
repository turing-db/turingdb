#include "NLMergeExecutor.h"

#include <stdint.h>

#include <algorithm>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>
#include <variant>
#include <vector>

#include <spdlog/fmt/bundled/format.h>

#include "iterators/GetInEdgesIterator.h"
#include "iterators/GetOutEdgesIterator.h"
#include "iterators/GetPropertiesWithNullIterator.h"
#include "iterators/ScanNodesByLabelIterator.h"
#include "columns/ColumnOptVector.h"
#include "metadata/PropertyType.h"
#include "reader/GraphReader.h"

#include "versioning/CommitWriteBuffer.h"
#include "views/GraphView.h"
#include "writers/MetadataBuilder.h"

#include "NLRuntimeProperty.h"
#include "NLExecutionContext.h"
#include "NLExecutor.h"
#include "NLWriteProperties.h"
#include "NLWrittenValues.h"

#include "IRException.h"
#include "BioAssert.h"

using namespace db;

namespace {

template <typename Property>
void appendMergeKey(const std::vector<Property>& properties, size_t row, NLSerializedKey& key) {
    for (const Property& property : properties) {
        property._keyAppend(property._values, row, key);
    }
}

// The graph holds the values from before the change, so an entity the change updated is
// keyed by the value it wrote rather than by the one the graph holds
template <typename ID, typename T>
void fetchMergeProperty(const GraphView& view,
                        NLWrittenValues& written,
                        NLValueStore& readValues,
                        PropertyTypeID propertyTypeID,
                        const ColumnVector<ID>* ids,
                        Column* output) {
    auto* typed = static_cast<ColumnOptVector<typename T::Primitive>*>(output);

    GetPropertiesWithNullChunkWriter<ID, T> writer(view, propertyTypeID, ids);
    writer.setOutput(typed);
    writer.fill(ids->size());

    if (!written.hasUpdates()) {
        return;
    }

    const auto& entities = ids->getRaw();
    for (size_t row = 0; row < entities.size(); row++) {
        const NLWrittenValues::Value* update = written.findUpdate(entities[row], propertyTypeID);
        if (update) {
            typed->setOptional(row, written.read<T>(*update, readValues));
        }
    }

    typed->dropAllValidMask();
}

void fetchMergeNodeProperty(const GraphView& view,
                            NLWrittenValues& written,
                            NLValueStore& readValues,
                            const NLMergeScanProperty& property,
                            const ColumnNodeIDs* nodes) {
    const auto fetch = [&]<SupportedType T>() {
        fetchMergeProperty<NodeID, T>(view, written, readValues, property._propertyType._id, nodes, property._values);
    };

    ValueTypeDispatcher(property._propertyType._valueType).execute(fetch);
}

void fetchMergeEdgeProperty(const GraphView& view,
                            NLWrittenValues& written,
                            NLValueStore& readValues,
                            const NLMergeScanProperty& property,
                            const ColumnEdgeIDs* edges) {
    const auto fetch = [&]<SupportedType T>() {
        fetchMergeProperty<EdgeID, T>(view, written, readValues, property._propertyType._id, edges, property._values);
    };

    ValueTypeDispatcher(property._propertyType._valueType).execute(fetch);
}

// One value a write staged, as the single row of the property's scratch column: null for
// a null @param value
void readStagedValue(NLWrittenValues& written,
                     NLValueStore& readValues,
                     const CommitWriteBuffer::SupportedTypeVariant* value,
                     const NLMergeScanProperty& property) {
    const auto read = [&]<SupportedType T>() {
        auto* column = static_cast<ColumnOptVector<typename T::Primitive>*>(property._values);
        column->clear();

        if (value) {
            column->resizeValid(1);
            column->setOptional(0, written.read<T>(*value, readValues));
        } else {
            column->pushNull();
        }
    };

    ValueTypeDispatcher(property._propertyType._valueType).execute(read);
}

// The value a pending entity was written with for one property, as the single row of the
// property's scratch column: null when it was written without one
void readPendingValue(NLWrittenValues& written,
                      NLValueStore& readValues,
                      const CommitWriteBuffer::UntypedProperties& values,
                      const NLMergeScanProperty& property) {
    for (const CommitWriteBuffer::UntypedProperty& value : values) {
        if (value.propertyID == property._propertyType._id) {
            readStagedValue(written, readValues, &value.value, property);
            return;
        }
    }

    readStagedValue(written, readValues, nullptr, property);
}

// The key a pending entity's own values serialize into, which a row's asked-for values are
// compared against
void appendPendingKey(NLWrittenValues& written,
                      NLValueStore& readValues,
                      const NLMergeScanProperties& properties,
                      const CommitWriteBuffer::UntypedProperties& values,
                      NLSerializedKey& key) {
    readValues.clear();

    for (const NLMergeScanProperty& property : properties) {
        readPendingValue(written, readValues, values, property);
        property._keyAppend(property._values, 0, key);
    }
}

// A row an OPTIONAL MATCH did not match holds an invalid ID, which names no node of the
// graph and none of the write buffer either: there is nothing to match the pattern against
// and nothing to hang what it would write off
void throwIfBoundNodeIsNull(const NLMergeData::Node& node, size_t rowCount) {
    const ColumnNodeIDs* bound = node._boundColumn;
    const ColumnVector<CustomBool>* pending = node._boundPending;

    for (size_t row = 0; row < rowCount; row++) {
        const bool isPending = pending && (*pending)[row];

        if (!isPending && !(*bound)[row].isValid()) {
            throw IRException("Cannot merge a pattern on a null node");
        }
    }
}

[[noreturn]] void throwNullKey(std::string_view name) {
    throw IRException(fmt::format("MERGE cannot match on property '{}', which is null", name));
}

// A null matches no stored value, so a merge keyed on one would write the pattern again
// on every run
void throwIfKeyIsNull(const MetadataBuilder* metadataBuilder,
                      const std::vector<NLMergeProperty>& properties,
                      const NLMergeWorkingSet::PropertiesPerRow& extracted) {
    for (size_t index = 0; index < properties.size(); index++) {
        const bool holdsNull = !std::ranges::all_of(extracted[index], [](const CommitWriteBuffer::UntypedProperty& property) {
            return holdsValue(property.value);
        });

        if (holdsNull) {
            const PropertyTypeID propertyTypeID = properties[index]._propertyType._id;
            const std::optional<std::string_view> name = metadataBuilder->findPropertyTypeName(propertyTypeID);
            bioassert(name, "Property type {} is not in the change's metadata", propertyTypeID.getValue());

            throwNullKey(*name);
        }
    }
}

// A property written from tagged cells is still untyped only on a step with no row
void extractMergeProperty(const NLMergeProperty& property,
                          size_t rowCount,
                          CommitWriteBuffer::UntypedProperties& extracted) {
    const PropertyType& type = property._propertyType;

    if (!type.isValid()) {
        extracted.clear();
    } else if (property._runtimeProperty) {
        extractCellProperties(property._values, rowCount, nullptr, type._id, type._valueType, extracted);
    } else {
        extractColumnProperties(property._values, rowCount, nullptr, type, extracted);
    }
}

}

NLMergeExecutor::NLMergeExecutor(NLExecutionContext* context, NLMergeData* data)
    : _context(context),
    _data(data),
    _work(data->getWorkingSet()),
    _writeBuffer(context->getWriteBuffer()),
    _view(context->getView()),
    _firstPendingNodeID(committedNodeCount(_view)),
    _firstPendingEdgeID(committedEdgeCount(_view))
{
}

NLMergeExecutor::~NLMergeExecutor() {
}

void NLMergeExecutor::run() {
    bioassert(_writeBuffer, "nl.merge requires an active write transaction");

    const Column* rowCarrier = _data->getRowCarrier();

    // A pattern reading no column at all stands on its own, and runs over the single
    // row its literals are - the row db.create_node writes without a cardinality
    const size_t rowCount = rowCarrier ? rowCarrier->size() : 1;

    clearResults();
    typeCellProperties(rowCount);
    extractProperties(rowCount);

    const std::vector<NLMergeData::Node>& nodes = _data->nodes();
    const std::vector<NLMergeData::Hop>& hops = _data->hops();
    const MetadataBuilder* metadataBuilder = _context->getMetadataBuilder();

    for (size_t nodeIndex = 0; nodeIndex < nodes.size(); nodeIndex++) {
        const NLMergeData::Node& node = nodes[nodeIndex];

        if (node._boundColumn) {
            throwIfBoundNodeIsNull(node, rowCount);
        }

        throwIfKeyIsNull(metadataBuilder, node._properties, _work->_nodeProperties[nodeIndex]);
    }

    for (size_t hopIndex = 0; hopIndex < hops.size(); hopIndex++) {
        throwIfKeyIsNull(metadataBuilder, hops[hopIndex]._properties, _work->_hopProperties[hopIndex]);
    }

    _work->_candidates.resize(nodes.size());
    _work->_candidateKeys.resize(nodes.size());

    for (size_t row = 0; row < rowCount; row++) {
        matchRow(row);
    }

    gatherCarriedColumns();
}

void NLMergeExecutor::clearResults() {
    // A bound node has no output of its own: its rows come back through the carry set
    for (const NLMergeData::Node& node : _data->nodes()) {
        if (node._output) {
            node._output->clear();
            node._outputPending->clear();
        }
    }

    for (const NLMergeData::Hop& hop : _data->hops()) {
        hop._output->clear();
        hop._outputPending->clear();
    }

    _data->getCreated()->clear();
    _data->getIndices()->clear();
}

void NLMergeExecutor::typeCellProperties(size_t rowCount) {
    for (NLMergeData::Node& node : _data->nodes()) {
        if (!node._index) {
            continue;
        }

        NLMergeScanProperties& writtenProperties = node._index->writtenProperties();
        for (size_t index = 0; index < node._properties.size(); index++) {
            typeCellProperty(node._properties[index], writtenProperties[index], rowCount);
        }
    }

    for (NLMergeData::Hop& hop : _data->hops()) {
        for (size_t index = 0; index < hop._properties.size(); index++) {
            typeCellProperty(hop._properties[index], hop._writtenProperties[index], rowCount);
        }
    }
}

void NLMergeExecutor::typeCellProperty(NLMergeProperty& property, NLMergeScanProperty& written, size_t rowCount) {
    NLRuntimeProperty* runtimeProperty = property._runtimeProperty;
    const bool typed = !runtimeProperty || property._propertyType.isValid();
    if (typed) {
        return;
    }

    const bool resolved = runtimeProperty->resolve(_context->getMetadataBuilder(), property._values, rowCount, nullptr);
    if (!resolved && rowCount > 0) {
        throwNullKey(runtimeProperty->getName());
    } else if (!resolved) {
        return;
    }

    const PropertyType& type = runtimeProperty->getType();
    property._propertyType = type;

    if (!written._propertyType.isValid()) {
        written._propertyType = type;
        written._values = allocOptValueColumn(_data->getMemory(), type._valueType, 1);
        written._keyAppend = NLExecutor::selectOptKeyAppendFunction(chunkKindFromValueType(type._valueType));
    }
}

void NLMergeExecutor::extractProperties(size_t rowCount) {
    const std::vector<NLMergeData::Node>& nodes = _data->nodes();
    const std::vector<NLMergeData::Hop>& hops = _data->hops();

    _work->_nodeProperties.resize(nodes.size());
    for (size_t nodeIndex = 0; nodeIndex < nodes.size(); nodeIndex++) {
        const std::vector<NLMergeProperty>& properties = nodes[nodeIndex]._properties;
        // The extractor clears each buffer it fills, so a step reuses what the last one
        // allocated
        NLMergeWorkingSet::PropertiesPerRow& extracted = _work->_nodeProperties[nodeIndex];
        extracted.resize(properties.size());

        for (size_t index = 0; index < properties.size(); index++) {
            extractMergeProperty(properties[index], rowCount, extracted[index]);
        }
    }

    _work->_hopProperties.resize(hops.size());
    for (size_t hopIndex = 0; hopIndex < hops.size(); hopIndex++) {
        const std::vector<NLMergeProperty>& properties = hops[hopIndex]._properties;
        NLMergeWorkingSet::PropertiesPerRow& extracted = _work->_hopProperties[hopIndex];
        extracted.resize(properties.size());

        for (size_t index = 0; index < properties.size(); index++) {
            extractMergeProperty(properties[index], rowCount, extracted[index]);
        }
    }
}

// One scan of the spec's label set with one property fetch per key property per chunk,
// rather than a lookup per row of the merge
void NLMergeExecutor::buildNodeIndex(NLMergeNodeIndex* index) {
    index->markBuilt();

    if (!index->isMatchable()) {
        return;
    }

    const LabelSetHandle labelset(index->getLabels());
    const std::vector<NLMergeScanProperty>& scanProperties = index->scanProperties();
    ColumnNodeIDs* nodes = index->getScanNodes();

    ScanNodesByLabelChunkWriter scan(*_view, labelset);
    scan.setNodeIDs(nodes);

    NLWrittenValues& written = _context->getWrittenValues();
    written.indexUpdates(_writeBuffer);

    NLSerializedKey key;
    while (scan.isValid()) {
        scan.fill(_context->getChunkSize());

        const size_t rowCount = nodes->size();
        if (rowCount == 0) {
            continue;
        }

        _readValues.clear();
        for (const NLMergeScanProperty& property : scanProperties) {
            fetchMergeNodeProperty(*_view, written, _readValues, property, nodes);
        }

        for (size_t row = 0; row < rowCount; row++) {
            key.clear();
            appendMergeKey(scanProperties, row, key);

            index->add(key.getBytes(), {._id=(*nodes)[row].getValue(), ._pending=false});
        }
    }

    index->setNextNodeUpdate(_writeBuffer->updatedNodes().size());
}

void NLMergeExecutor::collectCandidates(size_t row) {
    const std::vector<NLMergeData::Node>& nodes = _data->nodes();

    for (size_t nodeIndex = 0; nodeIndex < nodes.size(); nodeIndex++) {
        const NLMergeData::Node& node = nodes[nodeIndex];
        std::vector<NLMergeRef>& candidates = _work->_candidates[nodeIndex];
        std::unordered_set<uint64_t>& keys = _work->_candidateKeys[nodeIndex];
        candidates.clear();
        keys.clear();

        if (node._boundColumn) {
            const bool pending = node._boundPending && (*node._boundPending)[row];
            const uint64_t boundID = (*node._boundColumn)[row].getValue();
            const uint64_t id = pending ? boundID - _firstPendingNodeID : boundID;

            candidates.push_back({._id=id, ._pending=pending});
            keys.insert(candidates.back().asKey());
        } else {
            NLMergeNodeIndex* index = node._index;
            if (!index->isBuilt()) {
                buildNodeIndex(index);
            }

            rekeyUpdatedNodes(index);
            absorbPendingNodes(index);

            NLSerializedKey& key = _work->_key;
            key.clear();
            appendRowKey(node._properties, index->writtenProperties(), _work->_nodeProperties[nodeIndex], row, key);

            for (const NLMergeRef& candidate : index->find(key.getBytes())) {
                const bool holds = !isDeletedNode(candidate)
                                   && (!index->hasChanged(candidate) || holdsTheKey(index, candidate, key));

                if (holds && keys.insert(candidate.asKey()).second) {
                    candidates.push_back(candidate);
                }
            }
        }
    }
}

// The updates since the index last looked, to the graph's nodes and to the ones this query
// wrote: a node whose key values one of them changed is keyed again under its new values.
// A node the index has not taken in yet is read as it stands when it is.
void NLMergeExecutor::rekeyUpdatedNodes(NLMergeNodeIndex* index) {
    const NLMergeScanProperties& keyProperties = index->writtenProperties();
    const auto isKeyProperty = [&keyProperties](PropertyTypeID property) {
        return std::ranges::any_of(keyProperties, [property](const NLMergeScanProperty& keyProperty) {
            return keyProperty._propertyType._id == property;
        });
    };

    const CommitWriteBuffer::UpdatedNodes& updates = _writeBuffer->updatedNodes();
    for (size_t position = index->getNextNodeUpdate(); position < updates.size(); position++) {
        const CommitWriteBuffer::NodeUpdate& update = updates[position];

        if (isKeyProperty(update._updatedValue.propertyID)) {
            rekeyNode(index, {._id=update._idToUpdate.getValue(), ._pending=false});
        }
    }

    index->setNextNodeUpdate(updates.size());

    const std::vector<NLWrittenValues::PendingNodeUpdate>& pendingUpdates = _context->getWrittenValues().pendingNodeUpdates();
    for (size_t position = index->getNextPendingNodeUpdate(); position < pendingUpdates.size(); position++) {
        const NLWrittenValues::PendingNodeUpdate& update = pendingUpdates[position];
        const bool takenIn = update._offset < index->getNextPendingNode();

        if (takenIn && isKeyProperty(update._property)) {
            rekeyNode(index, {._id=update._offset, ._pending=true});
        }
    }

    index->setNextPendingNodeUpdate(pendingUpdates.size());
}

void NLMergeExecutor::rekeyNode(NLMergeNodeIndex* index, const NLMergeRef& node) {
    const LabelSetHandle labelset(index->getWriteLabels());

    const LabelSetHandle nodeLabels = node._pending
                                      ? _writeBuffer->getPendingNode(node._id).labelsetHandle
                                      : _view->read().getNodeLabelSet(NodeID(node._id));
    if (!nodeLabels.hasAtLeastLabels(labelset)) {
        return;
    }

    NLSerializedKey& key = _work->_scanKey;
    key.clear();
    appendCurrentKey(index, node, key);

    index->add(key.getBytes(), node);
    index->markChanged(node);
}

void NLMergeExecutor::appendCurrentKey(NLMergeNodeIndex* index, const NLMergeRef& node, NLSerializedKey& key) {
    const NLMergeScanProperties& keyProperties = index->writtenProperties();
    NLWrittenValues& written = _context->getWrittenValues();

    if (node._pending) {
        appendPendingKey(written, _readValues, keyProperties, _writeBuffer->getPendingNode(node._id).properties, key);
        return;
    }

    ColumnNodeIDs* nodes = index->getScanNodes();
    nodes->clear();
    nodes->push_back(NodeID(node._id));

    written.indexUpdates(_writeBuffer);

    _readValues.clear();
    for (const NLMergeScanProperty& property : keyProperties) {
        fetchMergeNodeProperty(*_view, written, _readValues, property, nodes);
        property._keyAppend(property._values, 0, key);
    }
}

bool NLMergeExecutor::holdsTheKey(NLMergeNodeIndex* index, const NLMergeRef& node, const NLSerializedKey& key) {
    NLSerializedKey& currentKey = _work->_scanKey;
    currentKey.clear();
    appendCurrentKey(index, node, currentKey);

    return currentKey == key;
}

bool NLMergeExecutor::isDeletedNode(const NLMergeRef& node) const {
    if (node._pending) {
        return _writeBuffer->deletedPendingNodes().contains(node._id);
    }

    return _view->isDeleted(NodeID(node._id));
}

// A node this change wrote, whichever clause or statement wrote it, is in no graph the
// index scanned: it is taken in once the write is done, so a later row or merge binds it
// rather than writing a second copy
void NLMergeExecutor::absorbPendingNodes(NLMergeNodeIndex* index) {
    const size_t pendingCount = _writeBuffer->numPendingNodes();
    const size_t firstOffset = index->getNextPendingNode();
    if (firstOffset >= pendingCount) {
        return;
    }

    const LabelSetHandle labelset(index->getWriteLabels());
    const CommitWriteBuffer::DeletedPendingEntities& deleted = _writeBuffer->deletedPendingNodes();
    NLWrittenValues& written = _context->getWrittenValues();
    NLSerializedKey& key = _work->_scanKey;

    for (size_t offset = firstOffset; offset < pendingCount; offset++) {
        const CommitWriteBuffer::PendingNode& node = _writeBuffer->getPendingNode(offset);
        if (deleted.contains(offset) || !node.labelsetHandle.hasAtLeastLabels(labelset)) {
            continue;
        }

        key.clear();
        appendPendingKey(written, _readValues, index->writtenProperties(), node.properties, key);

        index->add(key.getBytes(), {._id=offset, ._pending=true});
    }

    index->setNextPendingNode(pendingCount);
}

void NLMergeExecutor::absorbPendingEdges() {
    NLMergePendingEdges* pendingEdges = _data->getPendingEdges();

    const size_t pendingCount = _writeBuffer->numPendingEdges();
    const size_t firstOffset = pendingEdges->getNextPendingEdge();
    if (firstOffset >= pendingCount) {
        return;
    }

    const CommitWriteBuffer::DeletedPendingEntities& deleted = _writeBuffer->deletedPendingEdges();

    for (size_t offset = firstOffset; offset < pendingCount; offset++) {
        if (deleted.contains(offset)) {
            continue;
        }

        const CommitWriteBuffer::PendingEdge& edge = _writeBuffer->getPendingEdge(offset);
        pendingEdges->add(asMergeRef(edge.src), asMergeRef(edge.tgt), edge.edgeType, offset);
    }

    pendingEdges->setNextPendingEdge(pendingCount);
}

bool NLMergeExecutor::holdsTheHopValues(const NLMergeData::Hop& hop, uint64_t offset) {
    NLSerializedKey& key = _work->_scanKey;
    key.clear();

    const CommitWriteBuffer::PendingEdge& edge = _writeBuffer->getPendingEdge(offset);
    appendPendingKey(_context->getWrittenValues(), _readValues, hop._writtenProperties, edge.properties, key);

    return key == _work->_hopKey;
}

void NLMergeExecutor::matchRow(size_t row) {
    collectCandidates(row);

    const std::vector<NLMergeData::Hop>& hops = _data->hops();
    const size_t nodeCount = _data->nodes().size();

    std::vector<NLMergePartialMatch>& matches = _work->_matches;
    matches.clear();
    for (const NLMergeRef& candidate : _work->_candidates.front()) {
        NLMergePartialMatch& match = matches.emplace_back();

        // The walk appends one node and one edge per hop, so the whole chain fits the
        // allocation the first node forces
        match._nodes.reserve(nodeCount);
        match._edges.reserve(hops.size());
        match._nodes.push_back(candidate);
    }

    for (size_t hopIndex = 0; hopIndex < hops.size() && !matches.empty(); hopIndex++) {
        buildHopKeys(hopIndex, row);

        extendHop(hopIndex);
    }

    if (matches.empty()) {
        writeRow(row);
        return;
    }

    for (const NLMergePartialMatch& match : matches) {
        emitRow(match, row, /*created=*/false);
    }
}

// The values the hop asks for, which a candidate edge's own values are compared against
void NLMergeExecutor::buildHopKeys(size_t hopIndex, size_t row) {
    const NLMergeData::Hop& hop = _data->hops()[hopIndex];

    _work->_hopKey.clear();
    appendRowKey(hop._properties, hop._writtenProperties, _work->_hopProperties[hopIndex], row, _work->_hopKey);
}

// A value held in a tagged cell is keyed as the value it was staged as, read back the way
// a pending entity's value is, so the two keys compare
void NLMergeExecutor::appendRowKey(const std::vector<NLMergeProperty>& properties,
                                   const NLMergeScanProperties& writtenProperties,
                                   const NLMergeWorkingSet::PropertiesPerRow& staged,
                                   size_t row,
                                   NLSerializedKey& key) {
    NLWrittenValues& written = _context->getWrittenValues();

    for (size_t index = 0; index < properties.size(); index++) {
        const NLMergeProperty& property = properties[index];
        const NLMergeScanProperty& writtenProperty = writtenProperties[index];

        if (property._runtimeProperty) {
            _readValues.clear();
            readStagedValue(written, _readValues, &staged[index][row].value, writtenProperty);
            writtenProperty._keyAppend(writtenProperty._values, 0, key);
        } else {
            property._keyAppend(property._values, row, key);
        }
    }
}

void NLMergeExecutor::extendHop(size_t hopIndex) {
    const NLMergeData::Hop& hop = _data->hops()[hopIndex];
    const std::unordered_set<uint64_t>& targets = _work->_candidateKeys[hopIndex + 1];

    absorbPendingEdges();
    const NLMergePendingEdges* pendingEdges = _data->getPendingEdges();

    collectGraphExtensions(hop, hopIndex);

    const bool followsOutgoing = hop._direction != NLMergeDirection::Backward;
    const bool followsIncoming = hop._direction != NLMergeDirection::Forward;

    std::vector<NLMergePartialMatch>& matches = _work->_matches;
    std::vector<NLMergePartialMatch>& extended = _work->_extended;

    extended.clear();
    for (const NLMergePartialMatch& match : matches) {
        const NLMergeRef source = match._nodes.back();

        // Cypher binds each relationship of a pattern to an edge of its own, so a hop
        // cannot walk back along one the match already holds
        const auto extendWith = [&](const NLMergeRef& edge, const NLMergeRef& target) {
            if (std::ranges::find(match._edges, edge) != end(match._edges)) {
                return;
            }

            NLMergePartialMatch& grown = extended.emplace_back(match);
            grown._edges.push_back(edge);
            grown._nodes.push_back(target);
        };

        const auto runIt = _work->_extensionRuns.find(source.asKey());
        if (runIt != end(_work->_extensionRuns)) {
            const auto [first, last] = runIt->second;
            for (size_t index = first; index < last; index++) {
                const NLMergeExtension& extension = _work->_extensions[index];
                extendWith(extension._edge, extension._target);
            }
        }

        // An undirected hop follows both ways round, and a self-loop is on both sides of
        // its own node: the outgoing pass has it, so the incoming one leaves it alone
        const auto extendWithPending = [&](std::span<const NLMergePendingEdges::Entry> entries,
                                           bool skipSelfLoops) {
            for (const NLMergePendingEdges::Entry& entry : entries) {
                if (skipSelfLoops && entry._other == source) {
                    continue;
                }

                const bool deleted = _writeBuffer->deletedPendingEdges().contains(entry._offset);
                const bool sameType = entry._edgeType == hop._writeEdgeType;
                const bool onACandidate = targets.contains(entry._other.asKey());

                if (!deleted && sameType && onACandidate && holdsTheHopValues(hop, entry._offset)) {
                    extendWith({._id=entry._offset, ._pending=true}, entry._other);
                }
            }
        };

        if (followsOutgoing) {
            extendWithPending(pendingEdges->outOf(source), /*skipSelfLoops=*/false);
        }

        if (followsIncoming) {
            extendWithPending(pendingEdges->into(source), /*skipSelfLoops=*/followsOutgoing);
        }
    }

    matches.swap(extended);
}

void NLMergeExecutor::collectGraphExtensions(const NLMergeData::Hop& hop, size_t hopIndex) {
    _work->_extensions.clear();
    _work->_extensionRuns.clear();

    // A type the schema does not have is on no committed edge, so only a pending one can
    // extend the match
    if (!hop._matchEdgeType.isValid()) {
        return;
    }

    ColumnNodeIDs* sources = hop._scanSources;
    sources->clear();

    // Two partial matches reaching the same node scan its edges once: the runs below are
    // keyed by source node, so a second copy of one would fold into its run and extend
    // every match that reached it a second time.
    std::unordered_set<uint64_t>& sourceKeys = _work->_scanSourceKeys;
    sourceKeys.clear();

    for (const NLMergePartialMatch& match : _work->_matches) {
        const NLMergeRef source = match._nodes.back();
        if (source._pending) {
            continue;
        }

        if (sourceKeys.insert(source.asKey()).second) {
            sources->push_back(NodeID(source._id));
        }
    }

    if (sources->empty()) {
        return;
    }

    const bool followsOutgoing = hop._direction != NLMergeDirection::Backward;
    const bool followsIncoming = hop._direction != NLMergeDirection::Forward;

    if (followsOutgoing) {
        collectDirectedExtensions(hop, hopIndex, /*outgoing=*/true);
    }

    if (followsIncoming) {
        collectDirectedExtensions(hop, hopIndex, /*outgoing=*/false);
    }

    dropExtensionsWithOtherProperties(hop);
    groupExtensionsBySource();
}

void NLMergeExecutor::collectDirectedExtensions(const NLMergeData::Hop& hop, size_t hopIndex, bool outgoing) {
    const std::unordered_set<uint64_t>& targets = _work->_candidateKeys[hopIndex + 1];
    const ColumnNodeIDs* sources = hop._scanSources;

    // An undirected hop scans both ways round, and a self-loop is an out-edge and an
    // in-edge of the one node: the outgoing pass has it already
    const bool undirected = hop._direction == NLMergeDirection::Undirected;
    const bool skipSelfLoops = undirected && !outgoing;

    const auto collect = [&](const EdgeRecord& record) {
        if (record._edgeTypeID != hop._matchEdgeType || _view->isDeleted(record._edgeID)) {
            return;
        }

        if (skipSelfLoops && record._otherID == record._nodeID) {
            return;
        }

        const NLMergeRef target {._id=record._otherID.getValue(), ._pending=false};
        if (!targets.contains(target.asKey())) {
            return;
        }

        _work->_extensions.push_back({._source={._id=record._nodeID.getValue(), ._pending=false},
                                      ._edge={._id=record._edgeID.getValue(), ._pending=false},
                                      ._target=target});
    };

    if (outgoing) {
        const GetOutEdgesRange outEdges(*_view, sources);
        for (const EdgeRecord& record : outEdges) {
            collect(record);
        }
    } else {
        const GetInEdgesRange inEdges(*_view, sources);
        for (const EdgeRecord& record : inEdges) {
            collect(record);
        }
    }
}

void NLMergeExecutor::dropExtensionsWithOtherProperties(const NLMergeData::Hop& hop) {
    const std::vector<NLMergeScanProperty>& scanProperties = hop._scanProperties;
    std::vector<NLMergeExtension>& extensions = _work->_extensions;
    if (scanProperties.empty() || extensions.empty()) {
        return;
    }

    ColumnEdgeIDs* edges = hop._scanEdges;
    edges->clear();
    for (const NLMergeExtension& extension : extensions) {
        edges->push_back(EdgeID(extension._edge._id));
    }

    NLWrittenValues& written = _context->getWrittenValues();
    written.indexUpdates(_writeBuffer);

    _readValues.clear();
    for (const NLMergeScanProperty& property : scanProperties) {
        fetchMergeEdgeProperty(*_view, written, _readValues, property, edges);
    }

    std::vector<NLMergeExtension>& kept = _work->_keptExtensions;
    NLSerializedKey& key = _work->_scanKey;

    kept.clear();
    for (size_t index = 0; index < extensions.size(); index++) {
        key.clear();
        appendMergeKey(scanProperties, index, key);

        if (key == _work->_hopKey) {
            kept.push_back(extensions[index]);
        }
    }

    extensions.swap(kept);
}

void NLMergeExecutor::groupExtensionsBySource() {
    std::vector<NLMergeExtension>& extensions = _work->_extensions;

    std::ranges::stable_sort(extensions, [](const NLMergeExtension& lhs, const NLMergeExtension& rhs) {
        return lhs._source.asKey() < rhs._source.asKey();
    });

    size_t first = 0;
    while (first < extensions.size()) {
        const uint64_t sourceKey = extensions[first]._source.asKey();

        size_t last = first + 1;
        while (last < extensions.size() && extensions[last]._source.asKey() == sourceKey) {
            last++;
        }

        _work->_extensionRuns[sourceKey] = {first, last};
        first = last;
    }
}

void NLMergeExecutor::emitRow(const NLMergePartialMatch& match, size_t row, bool created) {
    const std::vector<NLMergeData::Node>& nodes = _data->nodes();
    const std::vector<NLMergeData::Hop>& hops = _data->hops();

    for (size_t nodeIndex = 0; nodeIndex < nodes.size(); nodeIndex++) {
        const NLMergeData::Node& node = nodes[nodeIndex];
        if (!node._output) {
            continue;
        }

        const NLMergeRef& entity = match._nodes[nodeIndex];
        const uint64_t nodeID = entity._pending ? entity._id + _firstPendingNodeID : entity._id;

        node._output->push_back(NodeID(nodeID));
        node._outputPending->push_back(entity._pending);
    }

    for (size_t hopIndex = 0; hopIndex < hops.size(); hopIndex++) {
        const NLMergeRef& edge = match._edges[hopIndex];
        const uint64_t edgeID = edge._pending ? edge._id + _firstPendingEdgeID : edge._id;

        hops[hopIndex]._output->push_back(EdgeID(edgeID));
        hops[hopIndex]._outputPending->push_back(edge._pending);
    }

    _data->getCreated()->push_back(created);
    _data->getIndices()->push_back(row);
}

void NLMergeExecutor::writeRow(size_t row) {
    const std::vector<NLMergeData::Node>& nodes = _data->nodes();
    const std::vector<NLMergeData::Hop>& hops = _data->hops();

    NLMergePartialMatch written;
    written._nodes.reserve(nodes.size());
    written._edges.reserve(hops.size());

    for (size_t nodeIndex = 0; nodeIndex < nodes.size(); nodeIndex++) {
        const NLMergeData::Node& node = nodes[nodeIndex];

        if (node._boundColumn) {
            written._nodes.push_back(_work->_candidates[nodeIndex].front());
        } else {
            written._nodes.push_back(writeNode(node, nodeIndex, row));
        }
    }

    for (size_t hopIndex = 0; hopIndex < hops.size(); hopIndex++) {
        const NLMergeData::Hop& hop = hops[hopIndex];

        // An undirected hop is written pointing forward, the way Cypher writes it
        const bool backward = hop._direction == NLMergeDirection::Backward;
        const NLMergeRef& source = backward ? written._nodes[hopIndex + 1] : written._nodes[hopIndex];
        const NLMergeRef& target = backward ? written._nodes[hopIndex] : written._nodes[hopIndex + 1];

        written._edges.push_back(writeEdge(hop, hopIndex, row, source, target));
    }

    emitRow(written, row, /*created=*/true);
}

NLMergeRef NLMergeExecutor::writeNode(const NLMergeData::Node& node, size_t nodeIndex, size_t row) {
    const uint64_t offset = _writeBuffer->numPendingNodes();

    CommitWriteBuffer::PendingNode& pending = _writeBuffer->newPendingNode();
    pending.labelsetHandle = node._labelSetHandle;

    for (const CommitWriteBuffer::UntypedProperties& values : _work->_nodeProperties[nodeIndex]) {
        pending.properties.push_back(values[row]);
    }

    return {._id=offset, ._pending=true};
}

NLMergeRef NLMergeExecutor::writeEdge(const NLMergeData::Hop& hop,
                                  size_t hopIndex,
                                  size_t row,
                                  const NLMergeRef& source,
                                  const NLMergeRef& target) {
    const CommitWriteBuffer::ExistingOrPendingNode sourceNode = asWriteBufferNode(source);
    const CommitWriteBuffer::ExistingOrPendingNode targetNode = asWriteBufferNode(target);

    const bool sourceIsDeleted = _writeBuffer->isDeletedNode(sourceNode);
    const bool targetIsDeleted = _writeBuffer->isDeletedNode(targetNode);
    if (sourceIsDeleted || targetIsDeleted) {
        throw IRException("Cannot create an edge on a node this change deleted");
    }

    const uint64_t offset = _writeBuffer->numPendingEdges();

    CommitWriteBuffer::PendingEdge& pending = _writeBuffer->newPendingEdge(sourceNode, targetNode);
    pending.edgeType = hop._writeEdgeType;

    for (const CommitWriteBuffer::UntypedProperties& values : _work->_hopProperties[hopIndex]) {
        pending.properties.push_back(values[row]);
    }

    return {._id=offset, ._pending=true};
}

CommitWriteBuffer::ExistingOrPendingNode NLMergeExecutor::asWriteBufferNode(const NLMergeRef& ref) {
    if (ref._pending) {
        return CommitWriteBuffer::PendingNodeOffset(ref._id);
    }

    return NodeID(ref._id);
}

NLMergeRef NLMergeExecutor::asMergeRef(const CommitWriteBuffer::ExistingOrPendingNode& node) {
    if (const NodeID* committed = std::get_if<NodeID>(&node)) {
        return {._id=committed->getValue(), ._pending=false};
    }

    return {._id=std::get<CommitWriteBuffer::PendingNodeOffset>(node), ._pending=true};
}

void NLMergeExecutor::gatherCarriedColumns() {
    const ColumnVector<size_t>* indices = _data->getIndices();

    for (const NLCarriedColumn& carried : _data->carriedColumns()) {
        const NLGatherFunction gather = carried.getGatherFunc();
        gather(carried.getInput(), indices->getRaw(), carried.getOutput());
    }
}
