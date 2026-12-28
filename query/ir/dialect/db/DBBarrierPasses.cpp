#include "DBPasses.h"

#include <stddef.h>
#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "mlir/IR/Attributes.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/Value.h"
#include "mlir/IR/Visitors.h"

#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"
#include "llvm/ADT/StringRef.h"

#include "DBOps.h"
#include "DBCarriedColumns.h"
#include "DBPassUtils.h"

namespace mlir::db {

#define GEN_PASS_DEF_REMOVEUNOBSERVEDBARRIERS
#include "DBPasses.h.inc"

namespace {

// What an op reads of the graph, or what it changes in it: the nodes a scan finds, which a
// created node joins for its labels; the edges a hop or an edge scan finds; a bound node or
// edge, that is that it still exists, its labels, its type and its two ends; and a property
// of a node or of an edge, by key.
struct GraphFootprint {
    bool _everything {false};
    bool _anyNodeSet {false};
    llvm::SmallVector<ArrayAttr, 2> _nodeLabelSets;
    bool _edgeSet {false};
    bool _boundNodes {false};
    bool _boundEdges {false};
    bool _anyNodeProperty {false};
    bool _anyEdgeProperty {false};
    llvm::SmallVector<llvm::StringRef, 2> _nodeProperties;
    llvm::SmallVector<llvm::StringRef, 2> _edgeProperties;

    // The column of the nodes or edges the op reads or writes row by row, when it has one
    Value _entity;

    bool isEmpty() const {
        return !_everything
            && !_anyNodeSet
            && _nodeLabelSets.empty()
            && !_edgeSet
            && !_boundNodes
            && !_boundEdges
            && !_anyNodeProperty
            && !_anyEdgeProperty
            && _nodeProperties.empty()
            && _edgeProperties.empty();
    }
};

// The property names a MERGE matches on, one list per node or edge of its pattern
void appendPropertyNames(ArrayAttr namesPerEntity, llvm::SmallVectorImpl<llvm::StringRef>& names) {
    for (const Attribute entityNames : namesPerEntity) {
        for (const Attribute name : cast<ArrayAttr>(entityNames)) {
            names.push_back(cast<StringAttr>(name).getValue());
        }
    }
}

void readFootprintOf(Operation* op, GraphFootprint& reads) {
    if (GetNodeProperties get = dyn_cast<GetNodeProperties>(op)) {
        reads._nodeProperties.push_back(get.getProperty());
        reads._entity = get.getInputNodes();
    } else if (GetEdgeProperties get = dyn_cast<GetEdgeProperties>(op)) {
        reads._edgeProperties.push_back(get.getProperty());
        reads._entity = get.getInputEdges();
    } else if (ScanNodesByLabel scan = dyn_cast<ScanNodesByLabel>(op)) {
        reads._nodeLabelSets.push_back(scan.getLabels());
        reads._entity = scan.getResult();
    } else if (ScanNodes scan = dyn_cast<ScanNodes>(op)) {
        reads._anyNodeSet = true;
        reads._entity = scan.getResult();
    } else if (ScanNodesByPropertyValue scan = dyn_cast<ScanNodesByPropertyValue>(op)) {
        reads._anyNodeSet = true;
        reads._nodeProperties.push_back(scan.getProperty());
    } else if (isa<ConstScanNodes, FetchNodes>(op)) {
        reads._anyNodeSet = true;
        reads._boundNodes = true;
    } else if (isa<ScanEdges,
                   ScanEdgesByType,
                   ConstScanEdges,
                   FetchEdges,
                   ScanOutEdgesByLabelSrc,
                   ScanInEdgesByLabelTgt,
                   ScanOutEdgesByLabelTgt,
                   ScanInEdgesByLabelSrc,
                   ScanOutEdgesByLabelSrcTgt,
                   ScanInEdgesByLabelSrcTgt,
                   GetOutEdges,
                   GetInEdges,
                   GetEdges,
                   GetOutEdgesByType,
                   GetInEdgesByType,
                   GetOutEdgesByLabel,
                   GetInEdgesByLabel,
                   GetOutEdgesByTypeAndLabel,
                   GetInEdgesByTypeAndLabel,
                   ExplorePaths,
                   ExpandPath,
                   ShortestPath>(op)) {
        reads._edgeSet = true;
        reads._boundNodes = true;
        reads._boundEdges = true;
    } else if (isa<Labels, GetNodeLabelSet>(op)) {
        reads._boundNodes = true;
        reads._entity = op->getOperand(0);
    } else if (isa<EdgeType, StartNode, EndNode, GetEdgeTypes>(op)) {
        reads._boundEdges = true;
        reads._entity = op->getOperand(0);
    } else if (isa<Keys, PropertyMap>(op)) {
        reads._anyNodeProperty = true;
        reads._anyEdgeProperty = true;
        reads._entity = op->getOperand(0);
    } else if (Merge merge = dyn_cast<Merge>(op)) {
        reads._anyNodeSet = true;
        reads._edgeSet = true;
        reads._boundNodes = true;
        reads._boundEdges = true;
        appendPropertyNames(merge.getNodePropNames(), reads._nodeProperties);
        appendPropertyNames(merge.getEdgePropNames(), reads._edgeProperties);
    } else if (isa<VectorSearch, CallProcedure>(op) || op->hasTrait<OpTrait::ReadsGraph>()) {
        reads._everything = true;
    }
}

void writeFootprintOf(Operation* op, GraphFootprint& writes) {
    if (SetNodeProperty set = dyn_cast<SetNodeProperty>(op)) {
        writes._nodeProperties.push_back(set.getProperty());
        writes._entity = set.getInputNodes();
    } else if (SetEdgeProperty set = dyn_cast<SetEdgeProperty>(op)) {
        writes._edgeProperties.push_back(set.getProperty());
        writes._entity = set.getInputEdges();
    } else if (SetNodeProperties set = dyn_cast<SetNodeProperties>(op)) {
        writes._anyNodeProperty = true;
        writes._entity = set.getInputNodes();
    } else if (SetEdgeProperties set = dyn_cast<SetEdgeProperties>(op)) {
        writes._anyEdgeProperty = true;
        writes._entity = set.getInputEdges();
    } else if (CreateNode create = dyn_cast<CreateNode>(op)) {
        writes._nodeLabelSets.push_back(create.getLabels());
    } else if (isa<CreateEdge>(op)) {
        writes._edgeSet = true;
    } else if (isa<Merge>(op)) {
        writes._anyNodeSet = true;
        writes._edgeSet = true;
    } else if (DeleteNode deleteNode = dyn_cast<DeleteNode>(op)) {
        writes._anyNodeSet = true;
        writes._boundNodes = true;
        writes._anyNodeProperty = true;
        writes._edgeSet = true;
        writes._boundEdges = true;
        writes._anyEdgeProperty = true;
        writes._entity = deleteNode.getInputNodes();
    } else if (DeleteEdge deleteEdge = dyn_cast<DeleteEdge>(op)) {
        writes._edgeSet = true;
        writes._boundEdges = true;
        writes._anyEdgeProperty = true;
        writes._entity = deleteEdge.getInputEdges();
    } else if (op->hasTrait<OpTrait::WritesGraph>()) {
        writes._everything = true;
    }
}

// A scan of the nodes holding every label of @param scanned finds a node created with the
// labels @param created when those hold them all
bool scanFindsCreatedNode(ArrayAttr scanned, ArrayAttr created) {
    return llvm::all_of(scanned, [created](Attribute label) {
        return llvm::is_contained(created, label);
    });
}

// The column @param column takes its entities from, each in one row at most across every
// row of the query: what a CREATE made, or distinct values made in the query's own block.
// Null where that is not proved: a scan in a body runs once per row it is handed.
Value sourceHoldingEachEntityOnce(Value column) {
    const Value source = distinctValuesSource(column);
    if (!source) {
        return Value();
    }

    Operation* const definingOp = source.getDefiningOp();
    Operation* const holder = definingOp->getParentOp();
    const bool created = isa<CreateNode, CreateEdge>(definingOp);
    const bool standsInTheQueryBlock = holder && holder->getDialect() != definingOp->getDialect();

    return (created || standsInTheQueryBlock) ? source : Value();
}

// An op that takes in every row before it hands any on, whatever the query writes
bool readsItsRowsToTheirEnd(Operation* op) {
    return isa<Sort, GroupAggregate, Collect, UnwindCollect, Count>(op);
}

// What one op reads of the graph and what it writes, each with the source its rows take their
// entity from. Two ops made for two rows of one source never touch the same node or edge.
struct OpFootprint {
    GraphFootprint _reads;
    GraphFootprint _writes;
    Value _readSource;
    Value _writeSource;
};

void collectFootprints(Operation* root, llvm::SmallVectorImpl<OpFootprint>& footprints) {
    root->walk([&footprints](Operation* nested) {
        OpFootprint footprint;
        readFootprintOf(nested, footprint._reads);
        writeFootprintOf(nested, footprint._writes);

        if (footprint._reads.isEmpty() && footprint._writes.isEmpty()) {
            return;
        }

        footprint._readSource = sourceHoldingEachEntityOnce(footprint._reads._entity);
        footprint._writeSource = sourceHoldingEachEntityOnce(footprint._writes._entity);
        footprints.push_back(footprint);
    });
}

// The keys a FootprintIndex files an op under and looks ops up under: two ops conflict where
// their keys meet. A read of any node looks up NodeSet, which every write of nodes is filed
// under, and a read of nodes looks up AnyNodeSet, which a write of any node is filed under.
// The property keys pair the same way, and every op is filed under Any.
enum class Touch {
    Any,
    Everything,
    Deletes,
    NodeSet,
    AnyNodeSet,
    EdgeSet,
    BoundNodes,
    BoundEdges,
    NodeProperty,
    AnyNodeProperty,
    EdgeProperty,
    AnyEdgeProperty,
    _SIZE,
};

struct TouchKeys {
    llvm::SmallVector<Touch, 12> _touches;
    llvm::SmallVector<ArrayAttr, 2> _labelSets;
    llvm::SmallVector<llvm::StringRef, 2> _nodeProperties;
    llvm::SmallVector<llvm::StringRef, 2> _edgeProperties;
};

bool holdsNodes(const GraphFootprint& footprint) {
    return footprint._anyNodeSet || !footprint._nodeLabelSets.empty();
}

bool holdsNodeProperties(const GraphFootprint& footprint) {
    return footprint._anyNodeProperty || !footprint._nodeProperties.empty();
}

bool holdsEdgeProperties(const GraphFootprint& footprint) {
    return footprint._anyEdgeProperty || !footprint._edgeProperties.empty();
}

bool deletes(const GraphFootprint& footprint) {
    return footprint._boundNodes || footprint._boundEdges;
}

void appendTouches(llvm::ArrayRef<std::pair<bool, Touch>> touches, TouchKeys& keys) {
    for (const auto& [makes, touch] : touches) {
        if (makes) {
            keys._touches.push_back(touch);
        }
    }
}

void appendPropertyKeys(const GraphFootprint& footprint, TouchKeys& keys) {
    keys._nodeProperties.append(footprint._nodeProperties.begin(), footprint._nodeProperties.end());
    keys._edgeProperties.append(footprint._edgeProperties.begin(), footprint._edgeProperties.end());
}

// The keys a write is filed under
void collectWrittenKeys(const GraphFootprint& writes, TouchKeys& keys) {
    const std::array<std::pair<bool, Touch>, 12> touches {{
        {true, Touch::Any},
        {writes._everything, Touch::Everything},
        {deletes(writes), Touch::Deletes},
        {holdsNodes(writes), Touch::NodeSet},
        {writes._anyNodeSet, Touch::AnyNodeSet},
        {writes._edgeSet, Touch::EdgeSet},
        {writes._boundNodes, Touch::BoundNodes},
        {writes._boundEdges, Touch::BoundEdges},
        {holdsNodeProperties(writes), Touch::NodeProperty},
        {writes._anyNodeProperty, Touch::AnyNodeProperty},
        {holdsEdgeProperties(writes), Touch::EdgeProperty},
        {writes._anyEdgeProperty, Touch::AnyEdgeProperty},
    }};
    appendTouches(touches, keys);

    keys._labelSets.append(writes._nodeLabelSets.begin(), writes._nodeLabelSets.end());
    appendPropertyKeys(writes, keys);
}

// The keys a read looks up the writes it can observe under
void collectObservedKeys(const GraphFootprint& reads, TouchKeys& keys) {
    const std::array<std::pair<bool, Touch>, 11> touches {{
        {reads._everything, Touch::Any},
        {true, Touch::Everything},
        {reads._anyNodeSet, Touch::NodeSet},
        {holdsNodes(reads), Touch::AnyNodeSet},
        {reads._edgeSet, Touch::EdgeSet},
        {reads._boundNodes, Touch::BoundNodes},
        {reads._boundEdges, Touch::BoundEdges},
        {reads._anyNodeProperty, Touch::NodeProperty},
        {holdsNodeProperties(reads), Touch::AnyNodeProperty},
        {reads._anyEdgeProperty, Touch::EdgeProperty},
        {holdsEdgeProperties(reads), Touch::AnyEdgeProperty},
    }};
    appendTouches(touches, keys);

    keys._labelSets.append(reads._nodeLabelSets.begin(), reads._nodeLabelSets.end());
    appendPropertyKeys(reads, keys);
}

// The keys a write looks up the writes under that leave another graph when the two are made
// in the other order. Creating nodes or edges commutes with every write but a delete.
void collectOverwrittenKeys(const GraphFootprint& writes, TouchKeys& keys) {
    const std::array<std::pair<bool, Touch>, 7> touches {{
        {writes._everything || deletes(writes), Touch::Any},
        {true, Touch::Everything},
        {true, Touch::Deletes},
        {writes._anyNodeProperty, Touch::NodeProperty},
        {holdsNodeProperties(writes), Touch::AnyNodeProperty},
        {writes._anyEdgeProperty, Touch::EdgeProperty},
        {holdsEdgeProperties(writes), Touch::AnyEdgeProperty},
    }};
    appendTouches(touches, keys);

    appendPropertyKeys(writes, keys);
}

struct Witness {
    size_t _position {0};
    Value _source;
};

// The first op filed under a key, and the first after it whose rows come from another source.
// An op meets every op but those of its own source, so one of the two answers for all of them.
struct Witnesses {
    std::optional<Witness> _first;
    std::optional<Witness> _otherSource;
};

void addWitness(Witnesses& witnesses, const Witness& witness) {
    if (!witnesses._first) {
        witnesses._first = witness;
    } else if (!witnesses._otherSource) {
        const Value firstSource = witnesses._first->_source;
        const bool isOfAnotherSource = firstSource && witness._source != firstSource;
        if (isOfAnotherSource) {
            witnesses._otherSource = witness;
        }
    }
}

const Witness* meetableWitness(const Witnesses& witnesses, Value source) {
    if (!witnesses._first) {
        return nullptr;
    } else if (!source || witnesses._first->_source != source) {
        return &*witnesses._first;
    } else if (witnesses._otherSource) {
        return &*witnesses._otherSource;
    }

    return nullptr;
}

void reachWitness(const Witness* witness, std::optional<size_t>& furthest) {
    const bool reachesFurther = witness && (!furthest || witness->_position > *furthest);
    if (reachesFurther) {
        furthest = witness->_position;
    }
}

struct KeyWitnesses {
    std::array<Witnesses, std::to_underlying(Touch::_SIZE)> _touches;
    llvm::SmallDenseMap<ArrayAttr, Witnesses, 4> _labelSets;
    llvm::DenseMap<llvm::StringRef, Witnesses> _nodeProperties;
    llvm::DenseMap<llvm::StringRef, Witnesses> _edgeProperties;
};

void fileWitness(KeyWitnesses& witnesses, const TouchKeys& keys, const Witness& witness) {
    for (const Touch touch : keys._touches) {
        addWitness(witnesses._touches[std::to_underlying(touch)], witness);
    }

    for (const ArrayAttr labels : keys._labelSets) {
        addWitness(witnesses._labelSets[labels], witness);
    }

    for (const llvm::StringRef name : keys._nodeProperties) {
        addWitness(witnesses._nodeProperties[name], witness);
    }

    for (const llvm::StringRef name : keys._edgeProperties) {
        addWitness(witnesses._edgeProperties[name], witness);
    }
}

void clearWitnesses(KeyWitnesses& witnesses) {
    std::ranges::fill(witnesses._touches, Witnesses());
    witnesses._labelSets.clear();
    witnesses._nodeProperties.clear();
    witnesses._edgeProperties.clear();
}

void reachNamedWitnesses(const llvm::DenseMap<llvm::StringRef, Witnesses>& witnesses,
                         llvm::ArrayRef<llvm::StringRef> names,
                         Value source,
                         std::optional<size_t>& furthest) {
    for (const llvm::StringRef name : names) {
        const auto filed = witnesses.find(name);
        if (filed != witnesses.end()) {
            reachWitness(meetableWitness(filed->second, source), furthest);
        }
    }
}

// Which label sets a lookup's own label sets meet: a read's scanned set meets every created
// set holding it, and a write's created set every scanned set it holds
enum class LabelSetLookup {
    ScannedAmongCreated,
    CreatedAmongScanned,
};

// Raises @param furthest to the position of each op filed under @param keys that an op whose
// rows come from @param source can meet
void reachWitnesses(const KeyWitnesses& witnesses,
                    const TouchKeys& keys,
                    Value source,
                    LabelSetLookup lookup,
                    std::optional<size_t>& furthest) {
    for (const Touch touch : keys._touches) {
        reachWitness(meetableWitness(witnesses._touches[std::to_underlying(touch)], source), furthest);
    }

    for (const ArrayAttr labels : keys._labelSets) {
        for (const auto& [filedLabels, filed] : witnesses._labelSets) {
            const bool meets = lookup == LabelSetLookup::ScannedAmongCreated ? scanFindsCreatedNode(labels, filedLabels)
                                                                             : scanFindsCreatedNode(filedLabels, labels);
            if (meets) {
                reachWitness(meetableWitness(filed, source), furthest);
            }
        }
    }

    reachNamedWitnesses(witnesses._nodeProperties, keys._nodeProperties, source, furthest);
    reachNamedWitnesses(witnesses._edgeProperties, keys._edgeProperties, source, furthest);
}

// The ops a sweep has taken in: the reads filed by what they observe, the writes by what they
// touch. An op is looked up before it is filed, so it never conflicts with itself: a MERGE
// matches against what it wrote for earlier rows, and one op makes its writes in row order.
class FootprintIndex {
public:
    void insert(const OpFootprint& footprint, size_t position) {
        if (!footprint._reads.isEmpty()) {
            TouchKeys keys;
            collectObservedKeys(footprint._reads, keys);
            fileWitness(_reads, keys, Witness {._position = position, ._source = footprint._readSource});
        }

        if (!footprint._writes.isEmpty()) {
            TouchKeys keys;
            collectWrittenKeys(footprint._writes, keys);
            fileWitness(_writes, keys, Witness {._position = position, ._source = footprint._writeSource});
        }
    }

    // Raises @param furthest to the position of each op taken in that can conflict with
    // @param footprint's op for another row
    void reachConflicts(const OpFootprint& footprint, std::optional<size_t>& furthest) const {
        if (!footprint._reads.isEmpty()) {
            TouchKeys observedKeys;
            collectObservedKeys(footprint._reads, observedKeys);
            reachWitnesses(_writes, observedKeys, footprint._readSource, LabelSetLookup::ScannedAmongCreated, furthest);
        }

        if (!footprint._writes.isEmpty()) {
            TouchKeys writtenKeys;
            collectWrittenKeys(footprint._writes, writtenKeys);
            reachWitnesses(_reads, writtenKeys, footprint._writeSource, LabelSetLookup::CreatedAmongScanned, furthest);

            TouchKeys overwrittenKeys;
            collectOverwrittenKeys(footprint._writes, overwrittenKeys);
            reachWitnesses(_writes, overwrittenKeys, footprint._writeSource, LabelSetLookup::ScannedAmongCreated, furthest);
        }
    }

    void clear() {
        clearWitnesses(_reads);
        clearWitnesses(_writes);
    }

private:
    KeyWitnesses _reads;
    KeyWitnesses _writes;
};

// The rows behind each db.each_row of one block, which run one at a time: the ops up to the
// next barrier or op that reads its rows to their end. The db.each_row are decided last to
// first, so the sweep takes the block in backwards.
class EachRowSweep {
public:
    explicit EachRowSweep(Block* block)
        : _next(&block->back())
    {
    }

    // Whether a read behind @param eachRow can observe a write behind it made for another row,
    // or two writes behind it can overwrite each other
    bool splitsConflictingRows(EachRow eachRow) {
        Operation* const eachRowOp = eachRow.getOperation();
        for (Operation* op = _next; op != eachRowOp; op = op->getPrevNode()) {
            takeIn(op);
        }

        _next = eachRowOp->getPrevNode();

        return _conflicts;
    }

    void endRows() {
        _index.clear();
        _conflicts = false;
    }

private:
    FootprintIndex _index;
    bool _conflicts {false};
    Operation* _next {nullptr};

    void takeIn(Operation* op) {
        if (isa<AllRows, EachRow>(op) || readsItsRowsToTheirEnd(op)) {
            endRows();
        } else if (!_conflicts) {
            llvm::SmallVector<OpFootprint, 4> footprints;
            collectFootprints(op, footprints);

            for (const OpFootprint& footprint : footprints) {
                std::optional<size_t> conflict;
                _index.reachConflicts(footprint, conflict);
                _conflicts = _conflicts || conflict.has_value();
                _index.insert(footprint, 0);
            }
        }
    }
};

// The db.all_rows of one block, decided first to last. One stands between the ops since the
// last one kept and the ops up to the next op that reads its rows to their end. The furthest
// op behind each op that it can conflict with is found once, taking the block in backwards.
class AllRowsSweep {
public:
    explicit AllRowsSweep(Block* block)
    {
        llvm::SmallVector<Operation*, 64> ops;
        for (Operation& op : *block) {
            ops.push_back(&op);
        }

        _ops.resize(ops.size());

        FootprintIndex behind;
        llvm::SmallVector<OpFootprint, 4> footprints;
        for (size_t position = ops.size(); position-- > 0;) {
            Operation* const op = ops[position];
            if (isa<AllRows>(op)) {
                _positions[op] = position;
                continue;
            }

            SweptOp& swept = _ops[position];
            swept._endsAStretch = readsItsRowsToTheirEnd(op);
            if (swept._endsAStretch) {
                behind.clear();
            }

            footprints.clear();
            collectFootprints(op, footprints);

            for (const OpFootprint& footprint : footprints) {
                behind.reachConflicts(footprint, swept._furthestConflict);
            }

            for (const OpFootprint& footprint : footprints) {
                behind.insert(footprint, position);
            }
        }
    }

    // Whether a read ahead of @param barrier can observe a write behind it made for another
    // row, or the other way round, or a write ahead of it can overwrite one behind it
    bool separatesConflictingOps(AllRows barrier) {
        const size_t position = _positions.at(barrier.getOperation());

        for (; _nextToTakeIn < position; _nextToTakeIn++) {
            const SweptOp& swept = _ops[_nextToTakeIn];
            const bool reachesFurther = swept._furthestConflict && (!_aheadConflict || *swept._furthestConflict > *_aheadConflict);

            if (swept._endsAStretch) {
                _aheadConflict.reset();
            } else if (reachesFurther) {
                _aheadConflict = swept._furthestConflict;
            }
        }

        _nextToTakeIn = position + 1;

        return _aheadConflict && *_aheadConflict > position;
    }

    void keep() {
        _aheadConflict.reset();
    }

private:
    struct SweptOp {
        bool _endsAStretch {false};
        std::optional<size_t> _furthestConflict;
    };

    std::vector<SweptOp> _ops;
    llvm::DenseMap<Operation*, size_t> _positions;
    size_t _nextToTakeIn {0};
    std::optional<size_t> _aheadConflict;
};

// The sweep of each block holding a barrier, made when the first of its barriers is decided
class BarrierSweeps {
public:
    bool splitsConflictingRows(EachRow eachRow) {
        return eachRowSweepOf(eachRow->getBlock()).splitsConflictingRows(eachRow);
    }

    bool separatesConflictingOps(AllRows barrier) {
        return allRowsSweepOf(barrier->getBlock()).separatesConflictingOps(barrier);
    }

    void keep(Operation* barrier) {
        if (isa<EachRow>(barrier)) {
            eachRowSweepOf(barrier->getBlock()).endRows();
        } else {
            allRowsSweepOf(barrier->getBlock()).keep();
        }
    }

private:
    llvm::DenseMap<Block*, std::unique_ptr<EachRowSweep>> _eachRowSweeps;
    llvm::DenseMap<Block*, std::unique_ptr<AllRowsSweep>> _allRowsSweeps;

    EachRowSweep& eachRowSweepOf(Block* block) {
        std::unique_ptr<EachRowSweep>& sweep = _eachRowSweeps[block];
        if (!sweep) {
            sweep = std::make_unique<EachRowSweep>(block);
        }

        return *sweep;
    }

    AllRowsSweep& allRowsSweepOf(Block* block) {
        std::unique_ptr<AllRowsSweep>& sweep = _allRowsSweeps[block];
        if (!sweep) {
            sweep = std::make_unique<AllRowsSweep>(block);
        }

        return *sweep;
    }
};

// Whether the rows @param barrier takes in are a step some op above it already holds whole:
// the one row of a body run per row, or the step a kept barrier hands on, through the
// arguments of the bodies that carry it.
bool takesInAStepHeldWhole(AllRows barrier) {
    Operation* op = barrier.getOperation();
    llvm::SmallVector<Value, 8> columns(barrier.getColumns().begin(), barrier.getColumns().end());

    for (;;) {
        Block* const block = op->getBlock();

        bool handedByABarrier = !columns.empty();
        for (const Value column : columns) {
            handedByABarrier = handedByABarrier && column.getDefiningOp<AllRows>();
        }

        if (handedByABarrier) {
            return true;
        }

        for (const Value column : columns) {
            const BlockArgument argument = dyn_cast<BlockArgument>(column);
            if (!argument || argument.getOwner() != block) {
                return false;
            }
        }

        Operation* const holder = block->getParentOp();
        CallSubquery call = dyn_cast_or_null<CallSubquery>(holder);
        Conditional conditional = dyn_cast_or_null<Conditional>(holder);

        if (call && !call.getCarriesScope()) {
            return true;
        } else if (!call && !(conditional && conditional.getCarriesScope())) {
            return false;
        }

        RegionCarrySet carrySet;
        if (!matchRegionCarrySet(*block->getParent(), carrySet)) {
            return false;
        }

        const OperandRange carried = holder->getOperands().slice(carrySet._operandOffset, carrySet._count);
        columns.assign(carried.begin(), carried.end());
        op = holder;
    }
}

void handColumnsStraightOn(Operation* stepOp) {
    for (size_t columnIndex = 0; columnIndex < stepOp->getNumResults(); columnIndex++) {
        stepOp->getResult(static_cast<unsigned>(columnIndex)).replaceAllUsesWith(stepOp->getOperand(static_cast<unsigned>(columnIndex)));
    }

    stepOp->erase();
}

struct RemoveUnobservedBarriers : public impl::RemoveUnobservedBarriersBase<RemoveUnobservedBarriers> {
    void runOnOperation() override {
        // The ops that hand rows on one at a time are decided first: a barrier behind a
        // kept one takes in single rows, not a step held whole. Then the barriers, in the
        // order the program runs them, so each sees the ones kept ahead of it.
        llvm::SmallVector<Operation*, 16> worklist;
        getOperation()->walk<WalkOrder::PreOrder>([&worklist](AllRows barrier) {
            worklist.push_back(barrier.getOperation());
        });
        std::reverse(worklist.begin(), worklist.end());

        getOperation()->walk<WalkOrder::PreOrder>([&worklist](EachRow eachRow) {
            worklist.push_back(eachRow.getOperation());
        });

        BarrierSweeps sweeps;
        llvm::SmallPtrSet<Operation*, 16> erased;
        llvm::SmallPtrSet<Operation*, 16> kept;
        while (!worklist.empty()) {
            Operation* const op = worklist.pop_back_val();
            if (erased.contains(op) || kept.contains(op)) {
                continue;
            }

            EachRow eachRow = dyn_cast<EachRow>(op);
            const bool isNeeded = eachRow ? sweeps.splitsConflictingRows(eachRow)
                                          : sweeps.separatesConflictingOps(cast<AllRows>(op)) && !takesInAStepHeldWhole(cast<AllRows>(op));
            if (isNeeded) {
                sweeps.keep(op);
                kept.insert(op);
                continue;
            }

            // A barrier that goes leaves the next one in its block to stand between the
            // reads and the writes it stood between
            for (Operation* next = op->getNextNode(); next && !eachRow; next = next->getNextNode()) {
                if (isa<AllRows>(next) && !erased.contains(next)) {
                    worklist.push_back(next);
                    break;
                }
            }

            erased.insert(op);
            handColumnsStraightOn(op);
        }
    }
};

}

}
