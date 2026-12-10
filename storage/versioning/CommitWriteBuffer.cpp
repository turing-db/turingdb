#include "CommitWriteBuffer.h"

#include <variant>
#include <vector>

#include <range/v3/view/reverse.hpp>

#include "Graph.h"
#include "ID.h"
#include "columns/ColumnVector.h"
#include "iterators/GetInEdgesIterator.h"
#include "iterators/GetOutEdgesIterator.h"
#include "metadata/PropertyType.h"
#include "reader/GraphReader.h"
#include "versioning/MetadataRebaser.h"
#include "versioning/EntityIDRebaser.h"
#include "writers/DataPartBuilder.h"
#include "Tombstones.h"

using namespace db;
namespace rg = ranges;
namespace rv = rg::views;

namespace {

template <typename T>
struct PrimitiveToTag;

template <typename T>
struct PrimitiveToTag<std::optional<T>> {
    using Type = PrimitiveToTag<T>::Type;
};

template <>
struct PrimitiveToTag<types::Int64::Primitive> {
    using Type = types::Int64;
};
template <>
struct PrimitiveToTag<types::UInt64::Primitive> {
    using Type = types::UInt64;
};
template <>
struct PrimitiveToTag<types::Double::Primitive> {
    using Type = types::Double;
};
template <>
struct PrimitiveToTag<std::string> {
    using Type = types::String;
};
template <>
struct PrimitiveToTag<types::Bool::Primitive> {
    using Type = types::Bool;
};
template <>
struct PrimitiveToTag<types::DateTime::Primitive> {
    using Type = types::DateTime;
};
template <>
struct PrimitiveToTag<types::Duration::Primitive> {
    using Type = types::Duration;
};
template <>
struct PrimitiveToTag<types::Point::Primitive> {
    using Type = types::Point;
};
template <>
struct PrimitiveToTag<types::Embedding::OwningPrimitive> {
    using Type = types::Embedding;
};
template <>
struct PrimitiveToTag<types::List::OwningPrimitive> {
    using Type = types::List;
};
template <>
struct PrimitiveToTag<types::Map::OwningPrimitive> {
    using Type = types::Map;
};

// Registers one staged property on the builder, unless a more recent update already
// registered it - the updates are replayed newest first, so the first registration wins.
//
// A list arrives as its owning encoding rather than as a value of the property's
// Primitive, so it takes an overload of its own instead of the template that passes
// T::Primitive straight through.
template <typename T>
void addNodePropertyValue(DataPartBuilder& builder, NodeID nodeID, PropertyTypeID propID, const T& value) {
    using Type = typename PrimitiveToTag<T>::Type;

    if (builder.hasProperty<Type>(nodeID, propID)) {
        return;
    }

    builder.addNodeProperty<Type>(nodeID, propID, value);
}

template <typename T>
void addEdgePropertyValue(DataPartBuilder& builder,
                          const EdgeRecord& edge,
                          PropertyTypeID propID,
                          const T& value,
                          LabelSetHandle srcLblSet = {}) {
    using Type = typename PrimitiveToTag<T>::Type;

    if (builder.hasProperty<Type>(edge._edgeID, propID)) {
        return;
    }

    builder.addEdgeProperty<Type>(edge, propID, value, srcLblSet);
}

}

CommitWriteBuffer::CommitWriteBuffer(CommitJournal& journal, GraphView view)
    : _journal(journal),
    _view(view)
{
}

CommitWriteBuffer::PendingNode& CommitWriteBuffer::newPendingNode() {
    return _pendingNodes.emplace_back();
}

CommitWriteBuffer::PendingEdge& CommitWriteBuffer::newPendingEdge(ExistingOrPendingNode src,
                                                                  ExistingOrPendingNode tgt) {
    auto& pendingEdge = _pendingEdges.emplace_back(); // Create an empty edge
    pendingEdge.src = src; // Assign src and target
    pendingEdge.tgt = tgt;
    return pendingEdge;
}

// Called when executing a DELETE NODES query
void CommitWriteBuffer::addDeletedNodes(const std::vector<NodeID>& newDeletedNodes) {
    _deletedNodes.insert(newDeletedNodes.begin(), newDeletedNodes.end());
}

void CommitWriteBuffer::addDeletedNode(const NodeID& newDeletedNode) {
    _deletedNodes.insert(newDeletedNode);
}

// Called when executing a DELETE EDGES query
void CommitWriteBuffer::addDeletedEdges(const std::vector<EdgeID>& newDeletedEdges) {
    _deletedEdges.insert(newDeletedEdges.begin(), newDeletedEdges.end());
}

void CommitWriteBuffer::addDeletedEdge(const EdgeID& newDeletedEdge) {
    _deletedEdges.insert(newDeletedEdge);
}

void CommitWriteBuffer::addNodeUpdate(NodeID id, UntypedProperty& updatedProperty) {
    _updatedNodes.emplace_back(id, updatedProperty);
}

void CommitWriteBuffer::addEdgeUpdate(EdgeID id, UntypedProperty& updatedProperty) {
    _updatedEdges.emplace_back(id, updatedProperty);
}

void CommitWriteBuffer::addHangingEdges(const GraphView& view) {
    // TODO: With the new @ref WriteProcessor, we already have the column. Update this
    // function to take the ColumnVector<NodeID> explicitly so we do not need to construct
    // it in this function
    ColumnVector<NodeID> deletedNodesCol;
    deletedNodesCol.reserve(_deletedNodes.size());

    // Collate all deleted nodes in a column to pass to edge iterators
    for (const NodeID deletedNode : _deletedNodes) {
        deletedNodesCol.push_back(deletedNode);
    }

    { // Add the out edges of all deleted nodes
        const GetOutEdgesRange outEdgesRg(view, &deletedNodesCol);
        for (const EdgeRecord& record : outEdgesRg) {
            // Only add edges which are not already deleted
            if (!view.tombstones().containsEdge(record._edgeID)) {
                _deletedEdges.insert(record._edgeID);
            }
        }
    }

    { // Add the in edges of all deleted nodes
        const GetInEdgesRange inEdgesRg(view, &deletedNodesCol);
        for (const EdgeRecord& record : inEdgesRg) {
            // Only add edges which are not already deleted
            if (!view.tombstones().containsEdge(record._edgeID)) {
                _deletedEdges.insert(record._edgeID);
            }
        }
    }
}

NodeID CommitWriteBuffer::buildPendingNode(DataPartBuilder& builder, PendingNode& node) {
    const NodeID nodeID = builder.addNode(node.labelsetHandle);

    // Adding node properties
    for (auto& [propID, value] : node.properties) {
        std::visit(
            [&](auto&& val) {
                using T = std::decay_t<decltype(val)>;
                using Type = typename PrimitiveToTag<T>::Type;
                // A more recent update already registered this property; skip.
                if (builder.hasProperty<Type>(nodeID, propID)) {
                    return;
                }
                builder.addNodeProperty<Type>(nodeID, propID, std::forward<T>(val));
            },
            value);
        _journal.addWrittenNodeProperty(propID);
    }

    _journal.addWrittenNode(nodeID);

    return nodeID;
}

void CommitWriteBuffer::buildPendingNodes(DataPartBuilder& builder, std::vector<NodeID>& builtNodeIDs) {
    builtNodeIDs.resize(_pendingNodes.size());

    for (size_t offset = 0; offset < _pendingNodes.size(); offset++) {
        if (!_deletedPendingNodes.contains(offset)) {
            builtNodeIDs[offset] = buildPendingNode(builder, _pendingNodes[offset]);
        }
    }
}

void CommitWriteBuffer::buildPendingEdge(DataPartBuilder& builder, PendingEdge& edge, std::span<const NodeID> builtNodeIDs) {
    bioassert(!touchesDeletedNode(edge), "A live pending edge touches a node its change deleted");

    const NodeID srcID = builtIDOf(edge.src, builtNodeIDs);
    const NodeID tgtID = builtIDOf(edge.tgt, builtNodeIDs);

    const EdgeTypeID edgeTypeID = edge.edgeType;
    const EdgeRecord newEdgeRecord = builder.addEdge(edgeTypeID, srcID, tgtID);

    const EdgeID newEdgeID = newEdgeRecord._edgeID;

    for (auto& [propID, value] : edge.properties) {
        std::visit(
            [&](auto&& val) {
                using T = std::decay_t<decltype(val)>;
                using Type = typename PrimitiveToTag<T>::Type;
                // A more recent update already registered this property; skip.
                if (builder.hasProperty<Type>(newEdgeID, propID)) {
                    return;
                }
                builder.addEdgeProperty<Type>({newEdgeID, srcID, tgtID, edgeTypeID},
                                              propID, std::forward<T>(val));
            },
            value);
        _journal.addWrittenEdgeProperty(propID);
    }

    _journal.addWrittenEdge(newEdgeID);
}

void CommitWriteBuffer::buildPendingEdges(DataPartBuilder& builder, std::span<const NodeID> builtNodeIDs) {
    for (size_t offset = 0; offset < _pendingEdges.size(); offset++) {
        if (!_deletedPendingEdges.contains(offset)) {
            buildPendingEdge(builder, _pendingEdges[offset], builtNodeIDs);
        }
    }
}

// A node or edge this commit creates and deletes again gets no slot in the datapart.
// A tombstone for it would hold the builder's ID, which DataPart::load reassigns to
// another entity when it sorts the nodes by label set and the edges by source.
void CommitWriteBuffer::buildPending(DataPartBuilder& builder) {
    std::vector<NodeID> builtNodeIDs;
    buildPendingNodes(builder, builtNodeIDs);
    buildPendingEdges(builder, builtNodeIDs);
}

bool CommitWriteBuffer::containsLiveCreates() const {
    const bool hasLiveNodes = _pendingNodes.size() > _deletedPendingNodes.size();
    const bool hasLiveEdges = _pendingEdges.size() > _deletedPendingEdges.size();

    return hasLiveNodes || hasLiveEdges;
}

void CommitWriteBuffer::addDeletedPendingNode(PendingNodeOffset offset) {
    _deletedPendingNodes.insert(offset);
}

void CommitWriteBuffer::addDeletedPendingEdge(size_t offset) {
    _deletedPendingEdges.insert(offset);
}

void CommitWriteBuffer::addHangingPendingEdges() {
    for (size_t offset = 0; offset < _pendingEdges.size(); offset++) {
        if (touchesDeletedNode(_pendingEdges[offset])) {
            _deletedPendingEdges.insert(offset);
        }
    }
}

bool CommitWriteBuffer::hasPendingEdgesOn(const ExistingOrPendingNode& node) const {
    for (size_t offset = 0; offset < _pendingEdges.size(); offset++) {
        if (_deletedPendingEdges.contains(offset)) {
            continue;
        }

        const PendingEdge& edge = _pendingEdges[offset];
        if (edge.src == node || edge.tgt == node) {
            return true;
        }
    }

    return false;
}

bool CommitWriteBuffer::isDeletedNode(const ExistingOrPendingNode& node) const {
    if (const PendingNodeOffset* offset = std::get_if<PendingNodeOffset>(&node)) {
        return _deletedPendingNodes.contains(*offset);
    }

    return _deletedNodes.contains(std::get<NodeID>(node));
}

bool CommitWriteBuffer::touchesDeletedNode(const PendingEdge& edge) const {
    return isDeletedNode(edge.src) || isDeletedNode(edge.tgt);
}

void CommitWriteBuffer::applyNodeUpdates(DataPartBuilder& builder) {
    // Iterate through updates in reverse: most recent update take precedence
    while(!_updatedNodes.empty()) {
        auto& [nodeID, property] = _updatedNodes.back();
        auto& [propID, value] = property;
        std::visit(
            [&](auto&& val) {
                using T = std::decay_t<decltype(val)>;
                using Type = typename PrimitiveToTag<T>::Type;
                // A more recent update already registered this property; skip.
                if (builder.hasProperty<Type>(nodeID, propID)) {
                    return;
                }
                builder.addNodeProperty<Type>(nodeID, propID, std::forward<T>(val));
            },
            value);

        _journal.addWrittenNode(nodeID);
        _journal.addWrittenNodeProperty(propID);
        _updatedNodes.pop_back();
    }
}

void CommitWriteBuffer::applyExistingEdgeUpdate(DataPartBuilder& builder,
                                  const EdgeRecord& record,
                                  CommitWriteBuffer::UntypedProperty& prop) {
    auto& [pid, val] = prop;
    std::visit(
        [&](auto&& value) {
            using T = std::decay_t<decltype(value)>;
            using Type = typename PrimitiveToTag<T>::Type;
            // A more recent update already registered this property; skip.
            if (builder.hasProperty<Type>(record._edgeID, pid)) {
                return;
            }
            builder.addEdgeProperty<Type>(record, pid, std::forward<T>(value));
        },
        val);

    _journal.addWrittenEdge(record._edgeID);
    _journal.addWrittenEdgeProperty(pid);
}

void CommitWriteBuffer::applyEdgeUpdates(DataPartBuilder& builder) {
    const GraphReader reader = _view.read();

    // Iterate newest -> oldest so the first registration wins.
    for (auto& [edgeID, property] : rv::reverse(_updatedEdges)) {
        const EdgeRecord* existingEdge = reader.getEdge(edgeID);
        bioassert(existingEdge, "An edge update names an edge no committed datapart holds");

        applyExistingEdgeUpdate(builder, *existingEdge, property);
    }
}

void CommitWriteBuffer::applyUpdates(DataPartBuilder& builder) {
    applyNodeUpdates(builder);
    applyEdgeUpdates(builder);
}

void CommitWriteBuffer::applyDeletions(Tombstones& tombstones) {
    // Apply symbolic/implicit deletions
    tombstones.addNodeTombstones(_deletedNodes);
    tombstones.addEdgeTombstones(_deletedEdges);
    // Delete nodes/edges should be in the "write set" of this commit
    _journal.addWrittenNodes(_deletedNodes);
    _journal.addWrittenEdges(_deletedEdges);

    const GraphReader reader = _view.read();

    {
        for (const NodeID deletedNode : _deletedNodes) {
            const NodeView nv = reader.getNodeView(deletedNode);
            const EntityPropertyView& properties = nv.properties();

            for (const auto& [pid, _] : properties) {
                _journal.addWrittenNodeProperty(pid);
            }
        }
    }

    {
        for (const EdgeID deletedEdge : _deletedEdges) {
            const EdgeView ev = reader.getEdgeView(deletedEdge);
            const EntityPropertyView& properties = ev.properties();

            for (const auto& [pid, _] : properties) {
                _journal.addWrittenEdgeProperty(pid);
            }
        }
    }
}

void CommitWriteBuffer::addPendingIndex(const WeakArc<Index>& index) {
    _pendingIndexes.push_back(index);
}

void CommitWriteBuffer::addDroppedIndex(const WeakArc<Index>& index) {
    _droppedIndexes.push_back(index);
}

void CommitWriteBufferRebaser::rebase() {
    bioassert(_idRebaser, "Invalid _idRebaser");
    // We only need to rebase things which refer to a concrete NodeID or EdgeID.
    // Since pending nodes don't yet have an ID, we do not need to rebase them.
    // Since pending edges don't yet have an ID, we do not need to rebase them.
    // We need to rebase pending edges which have a concrete NodeID as src or tgt.
    for (CommitWriteBuffer::PendingEdge& edge : _buffer->pendingEdges()) {
        // We only care about edges that refer to NodeIDs
        if (const NodeID* oldSrcID = std::get_if<NodeID>(&edge.src)) {
            edge.src = NodeID {_idRebaser->rebaseNodeID(*oldSrcID)};
        }
        if (const NodeID* oldTgtID = std::get_if<NodeID>(&edge.tgt)) {
            edge.tgt = NodeID {_idRebaser->rebaseNodeID(*oldTgtID)};
        }
    }

    // Rebase delete sets
    {
        CommitWriteBuffer::DeletedEdges& deletedEdges = _buffer->_deletedEdges;
        CommitWriteBuffer::DeletedEdges temp(deletedEdges.size());
        for (const EdgeID edge : deletedEdges) {
            temp.insert(_idRebaser->rebaseEdgeID(edge));
        }
        deletedEdges.swap(temp);
    }
    {
        CommitWriteBuffer::DeletedNodes& deletedNodes = _buffer->_deletedNodes;
        CommitWriteBuffer::DeletedNodes temp(deletedNodes.size());
        for (const NodeID node : deletedNodes) {
            temp.insert(_idRebaser->rebaseNodeID(node));
        }
        deletedNodes.swap(temp);
    }

    // Rebase node/edge updates
    {
        CommitWriteBuffer::UpdatedNodes& updatedNodes = _buffer->_updatedNodes;
        for (auto& [n, _]  : updatedNodes) {
            n = _idRebaser->rebaseNodeID(n);
        }
    }

    {
        CommitWriteBuffer::UpdatedEdges& updatedEdges = _buffer->_updatedEdges;
        for (auto& [e, _]  : updatedEdges) {
            e = _idRebaser->rebaseEdgeID(e);
        }
    }
}

void CommitWriteBufferRebaser::rebaseIndexes(Commit::CommitSpan commitsSinceBranch) {
    bioassert(!commitsSinceBranch.empty(), "No commits provided to rebase");

    std::vector<WeakArc<Index>>& incomingIndexes = _buffer->_pendingIndexes;
    const std::unique_ptr<Commit>& newHeadCommit = commitsSinceBranch.back();
    const CommitHistory& newHeadHistory = newHeadCommit->history();

    // Combine the indexes on the change under rebase with the indexes on main
    // TODO: Leaves the same property possibly indexed by multiple indexers; find
    // resolution strategy
    const CommitHistory::IndexSpan newHeadIndexes = newHeadHistory.validIndexes();
    for (const WeakArc<Index>& newHeadIndex : newHeadIndexes) {
        incomingIndexes.push_back(newHeadIndex);
    }

    // Find all the properties that are now invalid due to property updates
    WriteSet<PropertyTypeID> modifiedNodeProperties;
    WriteSet<PropertyTypeID> modifiedEdgeProperties;
    for (const auto& commit : commitsSinceBranch) {
        const CommitHistory& pastHistory = commit->history();
        const CommitJournal& pastJournal = pastHistory.journal();

        const WriteSet<PropertyTypeID>& pastNodeProps = pastJournal.nodePropertyWriteSet();
        const WriteSet<PropertyTypeID>& pastEdgeProps = pastJournal.edgePropertyWriteSet();

        WriteSet<PropertyTypeID>::setUnion(modifiedNodeProperties, pastNodeProps);
        WriteSet<PropertyTypeID>::setUnion(modifiedEdgeProperties, pastEdgeProps);
    }

    const auto invalidatedIndex = [&](const WeakArc<Index>& index){
        const bool isNode = index->isNodeIndex();
        const PropertyTypeID indexedProp = index->property();

        const WriteSet<PropertyTypeID>& invalidSet =
            isNode ? modifiedNodeProperties : modifiedEdgeProperties;

        return invalidSet.contains(indexedProp);
    };

    // Remove indexes that are now invalid
    std::erase_if(incomingIndexes, invalidatedIndex);

    // Remove any duplicates that might be added due to intermediate COMMITs
    auto [newEnd, oldEnd] = std::ranges::unique(incomingIndexes);
    incomingIndexes.erase(newEnd, oldEnd);
}

NodeID CommitWriteBuffer::provisionalIDOf(const ExistingOrPendingNode& node, size_t firstPendingNodeID) {
    if (std::holds_alternative<NodeID>(node)) {
        return std::get<NodeID>(node);
    }

    return NodeID(firstPendingNodeID + std::get<PendingNodeOffset>(node));
}

NodeID CommitWriteBuffer::builtIDOf(const ExistingOrPendingNode& node, std::span<const NodeID> builtNodeIDs) {
    if (const NodeID* existing = std::get_if<NodeID>(&node)) {
        return *existing;
    }

    return builtNodeIDs[std::get<PendingNodeOffset>(node)];
}

size_t db::committedNodeCount(const GraphView* view) {
    if (!view || !view->isValid()) {
        return 0;
    }

    const GraphReader reader = view->read();
    return reader.getTotalNodesAllocated();
}

size_t db::committedEdgeCount(const GraphView* view) {
    if (!view || !view->isValid()) {
        return 0;
    }

    const GraphReader reader = view->read();
    return reader.getTotalEdgesAllocated();
}
