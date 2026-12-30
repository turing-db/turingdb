#include "DBPasses.h"

#include <deque>
#include <memory>
#include <optional>
#include <string>

#include "mlir/IR/Builders.h"
#include "mlir/IR/IRMapping.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/PatternMatch.h"
#include "mlir/IR/ValueRange.h"

#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SetVector.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"

#include "IRConstantColumn.h"
#include "DBOps.h"
#include "DBCrossProducts.h"
#include "DBFilterUtils.h"
#include "DBLineageClimbs.h"
#include "DBPassUtils.h"
#include "DBPassWorklist.h"
#include "DBRemarks.h"
#include "DBRowCone.h"
#include "DBRowEstimator.h"
#include "DBStagePlanner.h"
#include "DBWrittenOrder.h"

namespace mlir::db {

#define GEN_PASS_DEF_PUSHDOWNFILTERS
#define GEN_PASS_DEF_MERGEFILTERS
#define GEN_PASS_DEF_STAGEFILTERCONJUNCTS
#include "DBPasses.h.inc"

namespace {

// A filter whose mask reads the columns on the rows of one op, such as an edge and its type, or
// a node it binds and a column carried through it, and where its mask should be rebuilt: right
// after that op, over each input's column on its rows, in the order of the inputs.
struct PushablePredicate {
    llvm::SmallVector<Value, 2> _anchors;
    MaskCone _cone;
    Operation* _producer {nullptr};
};

bool madeByOneOp(llvm::ArrayRef<Value> anchors) {
    Operation* const producer = anchors.front().getDefiningOp();

    return llvm::all_of(anchors, [producer](Value anchor) {
        return anchor.getDefiningOp() == producer;
    });
}

// The anchor a predicate can be rebuilt on instead of @param anchor: the equalities the climb
// crossed hold whole classes of columns to the same node, and where one of the class was
// scanned for, the predicate reads that node off the scan. Applying it there is what spares
// the walk between the two. The class is closed over the equalities rather than read a pair
// at a time, so a column held to the scan through an intermediate is still found.
Value scannedAnchorEqualTo(Value anchor, llvm::ArrayRef<ColumnEquality> anchorEqualities) {
    if (!anchor || isNodeSource(anchor.getDefiningOp())) {
        return {};
    }

    llvm::SmallVector<Value, 4> anchorClass {anchor};
    llvm::SmallPtrSet<void*, 4> seen {anchor.getAsOpaquePointer()};

    for (size_t index = 0; index < anchorClass.size(); index++) {
        for (const ColumnEquality& equality : anchorEqualities) {
            const Value lhs = equality.first;
            const Value rhs = equality.second;
            const Value held = lhs == anchorClass[index] ? rhs : (rhs == anchorClass[index] ? lhs : Value {});
            if (!held || !seen.insert(held.getAsOpaquePointer()).second) {
                continue;
            }

            if (isNodeSource(held.getDefiningOp())) {
                return held;
            }

            anchorClass.push_back(held);
        }
    }

    return {};
}

// A predicate whose inputs are bound at several ops is bound once the last of them has run: it
// can be rebuilt on the rows of the one that carries every other input, which this returns
Operation* bindOnTheRowsOfOneProducer(llvm::ArrayRef<Value> inputs,
                                      LineageClimbs& climbs,
                                      llvm::SmallVectorImpl<Value>& anchors,
                                      bool& crossedRowOp) {
    llvm::SmallSetVector<Operation*, 4> producers;
    for (const Value anchor : anchors) {
        if (anchor) {
            producers.insert(anchor.getDefiningOp());
        }
    }

    for (Operation* const producer : producers) {
        llvm::SmallVector<Value, 2> columns;
        bool crossed = false;

        for (const Value input : inputs) {
            const Value column = climbs.columnOnTheRowsOf(input, producer, crossed);
            if (!column) {
                break;
            }

            columns.push_back(column);
        }

        if (columns.size() == inputs.size()) {
            anchors.assign(columns.begin(), columns.end());
            crossedRowOp = crossed;
            return producer;
        }
    }

    return nullptr;
}

// Where the equalities the climbs crossed hold every anchor to a scanned node, the predicate
// is the scan's to apply
void holdAnchorsToTheirScan(llvm::SmallVectorImpl<Value>& anchors,
                            llvm::ArrayRef<ColumnEquality> anchorEqualities,
                            bool& crossedRowOp) {
    llvm::SmallVector<Value, 2> equatedAnchors;
    for (const Value anchor : anchors) {
        const Value equatedAnchor = scannedAnchorEqualTo(anchor, anchorEqualities);
        if (!equatedAnchor) {
            break;
        }

        equatedAnchors.push_back(equatedAnchor);
    }

    const bool scansEveryAnchor = equatedAnchors.size() == anchors.size() && madeByOneOp(equatedAnchors);
    if (scansEveryAnchor) {
        anchors.assign(equatedAnchors.begin(), equatedAnchors.end());
        crossedRowOp = true;
    }
}

bool matchPushablePredicate(Value predicate,
                            FilterOp filter,
                            const DBWrittenOrder& order,
                            LineageClimbs& climbs,
                            PushablePredicate& pushable) {
    Operation* const predicateDef = predicate.getDefiningOp();
    if (!predicateDef || !computesFromTheRow(predicateDef)) {
        return false;
    }

    pushable._cone = collectMaskCone(predicate);
    if (pushable._cone._inputs.empty()) {
        return false;
    }

    bool crossedRowOp = false;
    bool anchorsEveryInput = true;
    llvm::SmallVector<ColumnEquality, 4> anchorEqualities;
    for (const Value input : pushable._cone._inputs) {
        const Value inputAnchor = climbs.climb(input, crossedRowOp, anchorEqualities);
        anchorsEveryInput = anchorsEveryInput && inputAnchor;
        pushable._anchors.push_back(inputAnchor);
    }

    // Over the rows of an op that only carries its inputs, an equality of two node columns stays
    // where it is: the climbs of the filters below it read it to hold their columns to a scan,
    // and the join and reroot passes match it there
    llvm::SmallVector<ColumnEquality, 2> columnEqualities;
    collectColumnEqualities(predicate, columnEqualities);

    if (anchorsEveryInput && madeByOneOp(pushable._anchors)) {
        holdAnchorsToTheirScan(pushable._anchors, anchorEqualities, crossedRowOp);
        pushable._producer = pushable._anchors.front().getDefiningOp();
    } else if (!columnEqualities.empty()) {
        return false;
    } else {
        pushable._producer = bindOnTheRowsOfOneProducer(pushable._cone._inputs.getArrayRef(),
                                                        climbs,
                                                        pushable._anchors,
                                                        crossedRowOp);
    }

    // Crossing only filters leaves the predicate over the rows the anchor produced already:
    // moving it would swap two filters over the same rows, or step between a constraint
    // filter and the op that is about to absorb it.
    if (!pushable._producer || !crossedRowOp) {
        return false;
    }

    // A filter pushed to just after the anchor's producer cuts the rows of every op between the
    // two, so a write among them would no longer run on the rows the filter drops. A write the
    // producer holds has run on every row by then.
    return !order.writesBetween(pushable._producer, filter.getOperation());
}

// The conjuncts of @param mask a filter can test apart: an `and` raising on no row holds where
// both its sides do. One over a type-erased cell raises on a cell holding no boolean whatever
// the other side holds, so it stays one conjunct.
void collectSeparableConjuncts(Value mask, llvm::SmallSetVector<Value, 4>& conjuncts) {
    llvm::SmallVector<Value> pending {mask};
    while (!pending.empty()) {
        const Value conjunct = pending.pop_back_val();

        AndOp conjunction = conjunct.getDefiningOp<AndOp>();
        if (conjunction && AndOp::isSpeculatableOver(conjunction.getLhs(), conjunction.getRhs())) {
            pending.push_back(conjunction.getRhs());
            pending.push_back(conjunction.getLhs());
        } else {
            conjuncts.insert(conjunct);
        }
    }
}

// Conjuncts of one filter tested together right after one op, rebuilt over the columns their
// inputs are on that op's rows
struct ConjunctPush {
    Operation* _producer {nullptr};
    mlir::IRMapping _anchors;
    llvm::SmallVector<Value, 2> _conjuncts;
    llvm::SmallVector<Operation*> _coneOps;
    llvm::SmallPtrSet<Operation*, 8> _inCone;
};

void appendConeOps(llvm::ArrayRef<Operation*> coneOps, ConjunctPush& push) {
    for (Operation* const coneOp : coneOps) {
        if (push._inCone.insert(coneOp).second) {
            push._coneOps.push_back(coneOp);
        }
    }
}

void takeAnchors(const PushablePredicate& pushable, ConjunctPush& push) {
    push._producer = pushable._producer;

    for (const auto [input, anchor] : llvm::zip_equal(pushable._cone._inputs, pushable._anchors)) {
        push._anchors.map(input, anchor);
    }
}

bool joinsThePush(const PushablePredicate& pushable, const ConjunctPush& push) {
    if (pushable._producer != push._producer) {
        return false;
    }

    for (const auto [input, anchor] : llvm::zip_equal(pushable._cone._inputs, pushable._anchors)) {
        const Value mapped = push._anchors.lookupOrNull(input);
        if (mapped && mapped != anchor) {
            return false;
        }
    }

    return true;
}

// Where the conjuncts of one filter's mask are tested. Those bound above the op the whole mask
// would move to go right after the op binding them, each alone. The rest go where the whole
// mask would, or stay in the filter if it cannot move.
struct ConjunctPlacement {
    std::deque<ConjunctPush> _earlier;
    ConjunctPush _rest;
    llvm::SmallVector<Value, 4> _kept;
};

void addEarlierConjunct(Value conjunct, const PushablePredicate& pushable, ConjunctPlacement& placement) {
    std::deque<ConjunctPush>& pushes = placement._earlier;
    const auto found = llvm::find_if(pushes, [&pushable](const ConjunctPush& push) {
        return joinsThePush(pushable, push);
    });

    ConjunctPush& push = found != pushes.end() ? *found : pushes.emplace_back();
    takeAnchors(pushable, push);
    push._conjuncts.push_back(conjunct);
    appendConeOps(pushable._cone._ops, push);
}

bool runsBefore(Operation* op, Operation* other) {
    return op->getBlock() == other->getBlock() && op->isBeforeInBlock(other);
}

bool placeConjuncts(FilterOp filter, const DBWrittenOrder& order, LineageClimbs& climbs, ConjunctPlacement& placement) {
    const Value mask = filter.getMask();

    PushablePredicate whole;
    const bool movesWhole = matchPushablePredicate(mask, filter, order, climbs, whole);

    llvm::SmallSetVector<Value, 4> conjuncts;
    collectSeparableConjuncts(mask, conjuncts);
    const bool separates = conjuncts.size() > 1;

    for (const Value conjunct : conjuncts) {
        PushablePredicate pushable;
        const bool moves = separates && matchPushablePredicate(conjunct, filter, order, climbs, pushable);
        const bool boundAboveTheWhole = moves && (!movesWhole || runsBefore(pushable._producer, whole._producer));

        if (boundAboveTheWhole) {
            addEarlierConjunct(conjunct, pushable, placement);
        } else {
            placement._kept.push_back(conjunct);
        }
    }

    if (!movesWhole) {
        return !placement._earlier.empty();
    }

    ConjunctPush& rest = placement._rest;
    if (placement._earlier.empty()) {
        takeAnchors(whole, rest);
        rest._conjuncts.push_back(mask);
        appendConeOps(whole._cone._ops, rest);
    } else if (!placement._kept.empty()) {
        takeAnchors(whole, rest);
        for (const Value conjunct : placement._kept) {
            rest._conjuncts.push_back(conjunct);
            appendConeOps(collectMaskCone(conjunct)._ops, rest);
        }
    }

    placement._kept.clear();

    return true;
}

void pushConjuncts(ConjunctPush& push, Location loc, mlir::RewriterBase& rewriter) {
    Operation* const producer = push._producer;

    llvm::SmallVector<Value> liveColumns;
    llvm::SmallVector<Type> liveTypes;
    for (const Value result : producer->getResults()) {
        if (!result.use_empty()) {
            liveColumns.push_back(result);
            liveTypes.push_back(result.getType());
        }
    }

    rewriter.setInsertionPointAfter(producer);

    llvm::SmallPtrSet<Operation*, 8> boundaryReaders;
    for (Operation* const coneOp : push._coneOps) {
        boundaryReaders.insert(rewriter.clone(*coneOp, push._anchors));
    }

    llvm::SmallVector<Value, 2> conjuncts;
    for (const Value conjunct : push._conjuncts) {
        conjuncts.push_back(push._anchors.lookupOrDefault(conjunct));
    }

    const Value mask = conjoin(conjuncts, loc, rewriter);
    FilterOp pushed = rewriter.create<FilterOp>(loc, liveTypes, mask, liveColumns);
    boundaryReaders.insert(pushed.getOperation());

    Block* const block = producer->getBlock();
    const auto readPastTheBoundary = [block, &boundaryReaders](OpOperand& use) {
        return !boundaryReaders.contains(block->findAncestorOpInBlock(*use.getOwner()));
    };

    for (const auto [column, kept] : llvm::zip_equal(liveColumns, pushed.getFilteredColumns())) {
        column.replaceUsesWithIf(kept, readPastTheBoundary);
    }
}

void applyPlacement(FilterOp filter, ConjunctPlacement& placement, LineageClimbs& climbs, mlir::RewriterBase& rewriter) {
    const Location loc = filter.getLoc();
    const MaskCone maskCone = collectMaskCone(filter.getMask());

    for (ConjunctPush& push : placement._earlier) {
        pushConjuncts(push, loc, rewriter);
    }

    if (placement._rest._producer) {
        pushConjuncts(placement._rest, loc, rewriter);
    }

    if (placement._kept.empty()) {
        bypassFilter(filter);
        rewriter.eraseOp(filter);
    } else {
        climbs.forget(filter.getOperation());

        rewriter.setInsertionPoint(filter);
        const Value keptMask = conjoin(placement._kept, loc, rewriter);
        rewriter.modifyOpInPlace(filter, [&filter, keptMask]() {
            filter.getMaskMutable().assign(keptMask);
        });
    }

    eraseUnusedRowCone(maskCone._ops, rewriter);
}

// A rewrite frees the ops it erases, and MLIR builds a new op in the memory one freed: the
// climbs of a run drop what they hold about an op as it is erased
class ForgetErasedClimbs : public mlir::RewriterBase::Listener {
public:
    ForgetErasedClimbs(LineageClimbs* climbs)
        : _climbs(climbs)
    {
    }

    void notifyOperationErased(Operation* op) override {
        _climbs->forget(op);
    }

private:
    LineageClimbs* _climbs {nullptr};
};

struct PushDownFilters : public impl::PushDownFiltersBase<PushDownFilters> {
    void runOnOperation() override {
        llvm::SmallVector<FilterOp> filters;
        getOperation()->walk([&filters](FilterOp filter) {
            filters.push_back(filter);
        });

        DBWrittenOrder order;
        order.build(getOperation());

        LineageClimbs climbs;
        ForgetErasedClimbs listener(&climbs);
        mlir::IRRewriter rewriter(&getContext(), &listener);

        for (FilterOp filter : filters) {
            ConjunctPlacement placement;
            if (placeConjuncts(filter, order, climbs, placement)) {
                applyPlacement(filter, placement, climbs, rewriter);
            }
        }
    }
};

// A filter over the rows another filter keeps, and nothing else reads. The two masks hold over
// the rows of the op below both, so a conjunct of the upper one joins the lower mask, unless it
// may raise: there it would run on the rows the lower one removes, and it stays above.
struct StackedFilters {
    FilterOp _upper;
    FilterOp _lower;
    llvm::SmallPtrSet<Operation*, 8> _between;
    llvm::SmallVector<Value, 4> _merged;
    llvm::SmallVector<Value, 2> _kept;
};

// Whether @param conjunct can be computed ahead of the lower filter instead: every op computing
// it @param between the two filters is a row computation that raises on no row, and an `and`
// joining it to @param lowerMask raises on no row either
bool computesAheadOf(Value conjunct, Value lowerMask, const llvm::SmallPtrSetImpl<Operation*>& between) {
    if (!AndOp::isSpeculatableOver(lowerMask, conjunct)) {
        return false;
    }

    llvm::SmallVector<Value> pending {conjunct};
    llvm::SmallPtrSet<Operation*, 8> visited;
    while (!pending.empty()) {
        Operation* const def = pending.pop_back_val().getDefiningOp();
        const bool boundAhead = !def || !between.contains(def);

        if (boundAhead || !visited.insert(def).second) {
            continue;
        } else if (!computesFromTheRow(def) || raisesOnSomeRows(def)) {
            return false;
        }

        ::db::collectValuesRead(def, pending);
    }

    return true;
}

bool matchStackedFilters(FilterOp upper, StackedFilters& stacked) {
    FilterOp lower = dyn_cast_or_null<FilterOp>(filteredSource(upper));
    if (!lower || lower->getBlock() != upper->getBlock() || !readsOnlyIntoTheFilter(lower, upper)) {
        return false;
    }

    Operation* const upperOp = upper.getOperation();
    for (Operation* op = lower->getNextNode(); op != upperOp; op = op->getNextNode()) {
        stacked._between.insert(op);
    }

    llvm::SmallVector<Value, 4> conjuncts;
    collectConjuncts(upper.getMask(), conjuncts);

    const Value lowerMask = lower.getMask();
    for (const Value conjunct : conjuncts) {
        if (computesAheadOf(conjunct, lowerMask, stacked._between)) {
            stacked._merged.push_back(conjunct);
        } else {
            stacked._kept.push_back(conjunct);
        }
    }

    stacked._upper = upper;
    stacked._lower = lower;

    return !stacked._merged.empty();
}

void mergeStackedFilters(StackedFilters& stacked, mlir::RewriterBase& rewriter) {
    FilterOp upper = stacked._upper;
    FilterOp lower = stacked._lower;
    const llvm::SmallPtrSetImpl<Operation*>& between = stacked._between;
    const Location loc = upper.getLoc();

    const auto computedBetween = [&between](Operation* op) {
        return between.contains(op) && computesFromTheRow(op) && !raisesOnSomeRows(op);
    };

    MaskCone cone;
    llvm::SmallPtrSet<Operation*, 8> visited;
    for (const Value conjunct : stacked._merged) {
        collectConePostOrder(conjunct, computedBetween, visited, cone);
    }

    mlir::IRMapping mapping;
    for (const auto [filtered, column] : llvm::zip_equal(lower.getFilteredColumns(), lower.getColumnsToFilter())) {
        mapping.map(filtered, column);
    }

    rewriter.setInsertionPoint(lower);
    cloneRowCone(cone._ops, mapping, rewriter);

    llvm::SmallVector<Value, 4> conjuncts {lower.getMask()};
    for (const Value conjunct : stacked._merged) {
        conjuncts.push_back(mapping.lookupOrDefault(conjunct));
    }

    const Value mask = conjoin(conjuncts, loc, rewriter);
    rewriter.modifyOpInPlace(lower, [&lower, mask]() {
        lower.getMaskMutable().assign(mask);
    });

    const Value upperMask = upper.getMask();
    if (stacked._kept.empty()) {
        bypassFilter(upper);
        rewriter.eraseOp(upper);
    } else {
        rewriter.setInsertionPoint(upper);
        const Value keptMask = conjoin(stacked._kept, loc, rewriter);

        rewriter.modifyOpInPlace(upper, [&upper, keptMask]() {
            upper.getMaskMutable().assign(keptMask);
        });
    }

    eraseUnusedConjunction(upperMask, rewriter);
    eraseUnusedRowCone(cone._ops, rewriter);
}

struct MergeFilters : public impl::MergeFiltersBase<MergeFilters> {
    void runOnOperation() override {
        runFilterWorklist<StackedFilters>(getOperation(), matchStackedFilters, mergeStackedFilters);
    }
};

void stageConjuncts(const DBStagePlanner::FilterStages& stages, mlir::RewriterBase& rewriter) {
    FilterOp filter = stages._filter;
    const Location location = filter.getLoc();
    const Operation::operand_range columns = filter.getColumnsToFilter();
    const llvm::ArrayRef<Value> conjuncts = stages._conjuncts;
    const llvm::ArrayRef<Operation*> moved = stages._moved;
    const llvm::ArrayRef<Value> carried = stages._carried;

    mlir::IRMapping mapping;
    rewriter.setInsertionPoint(filter);

    llvm::SmallVector<Value, 4> stageMasks;
    llvm::SmallVector<Value> operands;
    llvm::SmallVector<Type> types;
    const auto addOperand = [&mapping, &operands, &types](Value column) {
        const Value operand = mapping.lookupOrDefault(column);
        operands.push_back(operand);
        types.push_back(operand.getType());
    };

    DBStagePlanner::StageEnd stageStart;
    FilterOp stageFilter;
    for (const DBStagePlanner::StageEnd& stageEnd : stages._stageEnds) {
        cloneRowCone(moved.slice(stageStart._ops, stageEnd._ops - stageStart._ops), mapping, rewriter);

        stageMasks.clear();
        for (const Value conjunct : conjuncts.slice(stageStart._conjuncts, stageEnd._conjuncts - stageStart._conjuncts)) {
            stageMasks.push_back(mapping.lookupOrDefault(conjunct));
        }

        const llvm::ArrayRef<Value> stageCarried = carried.slice(stageStart._carried, stageEnd._carried - stageStart._carried);
        operands.clear();
        types.clear();
        for (const Value column : columns) {
            addOperand(column);
        }

        for (const Value column : stageCarried) {
            addOperand(column);
        }

        const Value stageMask = conjoin(stageMasks, location, rewriter);
        stageFilter = rewriter.create<FilterOp>(location, types, stageMask, operands);

        const ResultRange kept = stageFilter.getFilteredColumns();
        const size_t columnCount = columns.size();
        for (size_t index = 0; index < columnCount; index++) {
            mapping.map(columns[index], kept[index]);
        }

        for (size_t index = 0; index < stageCarried.size(); index++) {
            mapping.map(stageCarried[index], kept[columnCount + index]);
        }

        stageStart = stageEnd;
    }

    rewriter.replaceOp(filter, stageFilter.getResults());
    for (Operation* const joint : stages._joints) {
        eraseIfUnused(joint, rewriter);
    }

    eraseUnusedRowCone(moved, rewriter);
}

void appendConjunctShare(Value conjunct, llvm::function_ref<double(Value)> selectivityOf, std::string& text) {
    Operation* const def = conjunct.getDefiningOp();
    text += def ? def->getName().getStringRef() : llvm::StringRef("a column");
    text += " keeps ";
    appendShare(selectivityOf(conjunct), text);
}

void appendConjunctShares(llvm::ArrayRef<Value> conjuncts, llvm::function_ref<double(Value)> selectivityOf, std::string& text) {
    for (size_t index = 0; index < conjuncts.size(); index++) {
        if (index > 0) {
            text += ", ";
        }

        appendConjunctShare(conjuncts[index], selectivityOf, text);
    }
}

void appendStagesEstimate(const DBStagePlanner::FilterStages& stages,
                          llvm::function_ref<double(Value)> selectivityOf,
                          std::string& text) {
    const llvm::ArrayRef<Value> conjuncts = stages._conjuncts;

    size_t begin = 0;
    for (size_t stage = 0; stage < stages._stageEnds.size(); stage++) {
        const size_t end = stages._stageEnds[stage]._conjuncts;
        if (stage > 0) {
            text += "; ";
        }

        text += "stage " + std::to_string(stage + 1) + ": ";
        appendConjunctShares(conjuncts.slice(begin, end - begin), selectivityOf, text);
        begin = end;
    }
}

struct StageFilterConjuncts : public impl::StageFilterConjunctsBase<StageFilterConjuncts> {
    StageFilterConjuncts() {}

    StageFilterConjuncts(const DBPassContext* context)
        : _context(context)
    {
    }

    void runOnOperation() override {
        if (!_context->_estimation) {
            return;
        }

        Operation* const root = getOperation();

        llvm::SmallVector<FilterOp> candidates;
        bool holdsAWrite = false;
        root->walk([&candidates, &holdsAWrite](Operation* op) {
            holdsAWrite = holdsAWrite || isGraphWrite(op);

            FilterOp filter = dyn_cast<FilterOp>(op);
            if (!filter) {
                return;
            }

            const Value mask = filter.getMask();
            const bool readOnlyByTheFilter = mask.hasOneUse();
            if (readOnlyByTheFilter && mask.getDefiningOp<AndOp>()) {
                candidates.push_back(filter);
            }
        });

        if (candidates.empty()) {
            return;
        }

        DBWrittenOrder writtenOrder;
        if (holdsAWrite) {
            writtenOrder.build(root);
        }

        const RowEstimator estimator(*_context->_estimation, _context->_settings._costModel);
        WalkKnowledge knowledge;
        root->walk([&estimator, &knowledge](Operation* op) {
            const std::optional<double> seeded = estimateSourceRows(op, estimator, knowledge);
            if (!seeded) {
                estimateRowMultiplier(op, estimator, knowledge);
            }

            knowledge.handOn(op);
        });

        ConeCache cache;
        const auto nodeOf = [&cache](Value column) {
            return cache.climbFilters(column);
        };

        const auto selectivityOf = [&estimator, &knowledge, &nodeOf](Value predicate) {
            return estimator.getPredicateSelectivity(predicate, nodeOf, knowledge);
        };

        DBStagePlanner planner(&writtenOrder, &estimator, &knowledge);
        std::deque<DBStagePlanner::FilterStages> plans;
        for (const FilterOp filter : candidates) {
            DBStagePlanner::FilterStages& stages = plans.emplace_back();
            if (!planner.plan(filter, selectivityOf, stages)) {
                reportOneStage(filter, planner, selectivityOf);
                plans.pop_back();
            } else {
                reportStages(stages, selectivityOf);
            }
        }

        mlir::IRRewriter rewriter(&getContext());
        for (const DBStagePlanner::FilterStages& stages : llvm::reverse(plans)) {
            stageConjuncts(stages, rewriter);
        }
    }

private:
    const DBPassContext* _context {&defaultPassContext};

    void reportOneStage(FilterOp filter, const DBStagePlanner& planner, llvm::function_ref<double(Value)> selectivityOf) {
        if (!hasRemarkEngine(getOperation())) {
            return;
        }

        remark::detail::InFlightRemark kept = remarkMissed(*this, filter, "KeptOneStage");
        kept << remark::reason("no cut between two stages of its conjuncts is both possible and cheaper than one stage");

        if (!kept) {
            return;
        }

        llvm::SmallVector<Value, 4> conjuncts;
        planner.getWeighedConjuncts(conjuncts);

        std::string estimate;
        appendConjunctShares(conjuncts, selectivityOf, estimate);
        kept << remark::detail::Remark::Arg(REMARK_ESTIMATE_KEY, estimate);
    }

    void reportStages(const DBStagePlanner::FilterStages& stages, llvm::function_ref<double(Value)> selectivityOf) {
        if (!hasRemarkEngine(getOperation())) {
            return;
        }

        remark::detail::InFlightRemark staged = remarkPassed(*this, stages._filter, "StagedConjuncts");
        staged << remark::reason("the cheap and selective conjuncts run first, over the rows the stages before them keep")
               << remark::metric("Stages", stages._stageEnds.size());

        if (!staged) {
            return;
        }

        std::string estimate;
        appendStagesEstimate(stages, selectivityOf, estimate);
        staged << remark::detail::Remark::Arg(REMARK_ESTIMATE_KEY, estimate);
    }
};

}

std::unique_ptr<Pass> createStageFilterConjuncts(const DBPassContext* context) {
    return std::make_unique<StageFilterConjuncts>(context);
}

}
