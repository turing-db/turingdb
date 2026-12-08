#include "DBPasses.h"

#include <stddef.h>
#include <algorithm>

#include "mlir/IR/Attributes.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/Value.h"
#include "mlir/IR/Visitors.h"

#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"
#include "llvm/ADT/StringRef.h"

#include "DBOps.h"
#include "DBCarriedColumns.h"

namespace mlir::db {

#define GEN_PASS_DEF_REMOVEUNOBSERVEDBARRIERS
#include "DBPasses.h.inc"

namespace {

// What an op reads of the graph, or what it changes in it:
// - the node set: which nodes a scan finds. A created node joins the scans of its labels.
// - the edge set: which edges a hop or an edge scan finds.
// - a bound node or edge: that it still exists, its labels, its type and its two ends.
// - a property of a node or of an edge, by key.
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

struct FootprintOfOp {
    Operation* _op {nullptr};
    GraphFootprint _footprint;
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

bool sharesAProperty(bool firstAny,
                     llvm::ArrayRef<llvm::StringRef> first,
                     bool secondAny,
                     llvm::ArrayRef<llvm::StringRef> second) {
    const bool firstHasOne = firstAny || !first.empty();
    const bool secondHasOne = secondAny || !second.empty();

    if (firstAny || secondAny) {
        return firstHasOne && secondHasOne;
    }

    return llvm::any_of(first, [second](llvm::StringRef key) {
        return llvm::is_contained(second, key);
    });
}

// A scan of the nodes holding every label of @param scanned finds a node created with the
// labels @param created when those hold them all
bool scanFindsCreatedNode(ArrayAttr scanned, ArrayAttr created) {
    return llvm::all_of(scanned, [created](Attribute label) {
        return llvm::is_contained(created, label);
    });
}

bool readsTheWrittenNodeSet(const GraphFootprint& reads, const GraphFootprint& writes) {
    const bool readsNodeSet = reads._anyNodeSet || !reads._nodeLabelSets.empty();
    const bool writesNodeSet = writes._anyNodeSet || !writes._nodeLabelSets.empty();

    if (reads._anyNodeSet || writes._anyNodeSet) {
        return readsNodeSet && writesNodeSet;
    }

    for (const ArrayAttr scanned : reads._nodeLabelSets) {
        for (const ArrayAttr created : writes._nodeLabelSets) {
            if (scanFindsCreatedNode(scanned, created)) {
                return true;
            }
        }
    }

    return false;
}

bool canObserve(const GraphFootprint& reads, const GraphFootprint& writes) {
    if (reads.isEmpty() || writes.isEmpty()) {
        return false;
    } else if (reads._everything || writes._everything) {
        return true;
    }

    return readsTheWrittenNodeSet(reads, writes)
        || (reads._edgeSet && writes._edgeSet)
        || (reads._boundNodes && writes._boundNodes)
        || (reads._boundEdges && writes._boundEdges)
        || sharesAProperty(reads._anyNodeProperty, reads._nodeProperties, writes._anyNodeProperty, writes._nodeProperties)
        || sharesAProperty(reads._anyEdgeProperty, reads._edgeProperties, writes._anyEdgeProperty, writes._edgeProperties);
}

// Whether two writes leave another graph when made in the other order. Creating nodes or
// edges commutes with every write but a delete.
bool canOverwrite(const GraphFootprint& first, const GraphFootprint& second) {
    if (first.isEmpty() || second.isEmpty()) {
        return false;
    } else if (first._everything || second._everything) {
        return true;
    }

    const bool firstDeletes = first._boundNodes || first._boundEdges;
    const bool secondDeletes = second._boundNodes || second._boundEdges;

    return firstDeletes
        || secondDeletes
        || sharesAProperty(first._anyNodeProperty, first._nodeProperties, second._anyNodeProperty, second._nodeProperties)
        || sharesAProperty(first._anyEdgeProperty, first._edgeProperties, second._anyEdgeProperty, second._edgeProperties);
}

// The column every row of @param column takes its entity from, each entity in one row at
// most: a scan of the nodes in the query's own block or the entities a CREATE made, reached
// through ops that hand each row on once or not at all and through the arguments of a body.
// A null Value where that is not proved: a hop, an UNWIND or a product repeats the entities
// it carries, and a scan in a body runs once per row the body is handed.
Value sourceHoldingEachEntityOnce(Value column) {
    while (column) {
        if (const BlockArgument argument = dyn_cast<BlockArgument>(column)) {
            Operation* const holder = argument.getOwner()->getParentOp();
            if (!holder || !isa<CallSubquery, Conditional>(holder)) {
                return Value();
            }

            column = carriedColumnOf(argument);
            continue;
        }

        Operation* const definingOp = column.getDefiningOp();
        if (isa<CreateNode, CreateEdge>(definingOp)) {
            return column;
        } else if (isa<ScanNodes, ScanNodesByLabel, ScanNodesByPropertyValue>(definingOp)) {
            Operation* const holder = definingOp->getParentOp();
            const bool standsInTheQueryBlock = holder && holder->getDialect() != definingOp->getDialect();

            return standsInTheQueryBlock ? column : Value();
        } else if (!isa<AllRows, EachRow, FilterOp, Limit, Skip, RemoveDuplicates>(definingOp)) {
            return Value();
        }

        CarrySet carrySet;
        const size_t resultIndex = cast<OpResult>(column).getResultNumber();
        if (!matchCarrySet(definingOp, carrySet) || resultIndex >= carrySet._count) {
            return Value();
        }

        column = definingOp->getOperand(static_cast<unsigned>(carrySet._operandOffset + resultIndex));
    }

    return Value();
}

// Whether two ops, made for two rows, can touch the same node or edge. They cannot when both
// go by the entity of their row and every row takes it from one scan that holds each entity
// once.
bool canMeetForTwoRows(const FootprintOfOp& first, const FootprintOfOp& second) {
    const Value firstScan = sourceHoldingEachEntityOnce(first._footprint._entity);

    return !firstScan || firstScan != sourceHoldingEachEntityOnce(second._footprint._entity);
}

// Whether the read, made for one row, can observe the write made for another row. A MERGE
// matches against what it wrote for earlier rows by itself.
bool canObserveForAnotherRow(const FootprintOfOp& read, const FootprintOfOp& write) {
    return read._op != write._op && canObserve(read._footprint, write._footprint) && canMeetForTwoRows(read, write);
}

// Whether two write ops, each made for its own row, leave another graph when the rows come in
// another order. One op makes its writes in row order by itself.
bool canOverwriteForAnotherRow(const FootprintOfOp& first, const FootprintOfOp& second) {
    return first._op != second._op && canOverwrite(first._footprint, second._footprint) && canMeetForTwoRows(first, second);
}

bool anyReadObservesAWrite(llvm::ArrayRef<FootprintOfOp> reads, llvm::ArrayRef<FootprintOfOp> writes) {
    for (const FootprintOfOp& write : writes) {
        for (const FootprintOfOp& read : reads) {
            if (canObserveForAnotherRow(read, write)) {
                return true;
            }
        }
    }

    return false;
}

bool anyWriteOverwritesAnother(llvm::ArrayRef<FootprintOfOp> firstWrites, llvm::ArrayRef<FootprintOfOp> secondWrites) {
    for (const FootprintOfOp& first : firstWrites) {
        for (const FootprintOfOp& second : secondWrites) {
            if (canOverwriteForAnotherRow(first, second)) {
                return true;
            }
        }
    }

    return false;
}

// An op that takes in every row before it hands any on, whatever the query writes
bool readsItsRowsToTheirEnd(Operation* op) {
    return isa<Sort, GroupAggregate, Collect, UnwindCollect, Count>(op);
}

void collectFootprints(Operation* root,
                       llvm::SmallVectorImpl<FootprintOfOp>& reads,
                       llvm::SmallVectorImpl<FootprintOfOp>& writes) {
    root->walk([&reads, &writes](Operation* nested) {
        FootprintOfOp read {._op = nested};
        readFootprintOf(nested, read._footprint);

        if (!read._footprint.isEmpty()) {
            reads.push_back(read);
        }

        FootprintOfOp write {._op = nested};
        writeFootprintOf(nested, write._footprint);

        if (!write._footprint.isEmpty()) {
            writes.push_back(write);
        }
    });
}

// Whether a read behind @param eachRow can observe a write behind it made for another row, or
// two writes behind it can overwrite each other. What stands behind it is the clause or the
// body it was emitted for: the ops up to the next op that sets the step of the rows.
bool splitsConflictingRows(EachRow eachRow) {
    llvm::SmallVector<FootprintOfOp, 8> reads;
    llvm::SmallVector<FootprintOfOp, 4> writes;

    for (Operation* op = eachRow->getNextNode(); op; op = op->getNextNode()) {
        if (isa<AllRows, EachRow>(op) || readsItsRowsToTheirEnd(op)) {
            break;
        }

        collectFootprints(op, reads, writes);
    }

    return anyReadObservesAWrite(reads, writes) || anyWriteOverwritesAnother(writes, writes);
}

// Whether @param barrier stands between a read and a write the read can observe for another
// row, or between two writes that can overwrite each other, with no barrier kept ahead of it
// already between the two. The ops looked at are the ones of its block between the ops that
// read their rows to their end, with all they hold.
bool separatesConflictingOps(AllRows barrier) {
    Operation* const barrierOp = barrier.getOperation();

    llvm::SmallVector<FootprintOfOp, 16> readsAhead;
    llvm::SmallVector<FootprintOfOp, 4> writesAhead;
    for (Operation* op = barrierOp->getPrevNode(); op; op = op->getPrevNode()) {
        if (isa<AllRows>(op) || readsItsRowsToTheirEnd(op)) {
            break;
        }

        collectFootprints(op, readsAhead, writesAhead);
    }

    llvm::SmallVector<FootprintOfOp, 16> readsBehind;
    llvm::SmallVector<FootprintOfOp, 4> writesBehind;
    for (Operation* op = barrierOp->getNextNode(); op; op = op->getNextNode()) {
        collectFootprints(op, readsBehind, writesBehind);

        if (readsItsRowsToTheirEnd(op)) {
            break;
        }
    }

    return anyReadObservesAWrite(readsAhead, writesBehind)
        || anyReadObservesAWrite(readsBehind, writesAhead)
        || anyWriteOverwritesAnother(writesAhead, writesBehind);
}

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

        llvm::SmallPtrSet<Operation*, 16> erased;
        while (!worklist.empty()) {
            Operation* const op = worklist.pop_back_val();
            if (erased.contains(op)) {
                continue;
            }

            EachRow eachRow = dyn_cast<EachRow>(op);
            const bool isNeeded = eachRow ? splitsConflictingRows(eachRow)
                                          : separatesConflictingOps(cast<AllRows>(op)) && !takesInAStepHeldWhole(cast<AllRows>(op));
            if (isNeeded) {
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
