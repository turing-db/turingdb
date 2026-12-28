#include "DBPasses.h"

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <memory>
#include <optional>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/IRMapping.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/PatternMatch.h"
#include "mlir/IR/Value.h"
#include "mlir/Interfaces/SideEffectInterfaces.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/DenseSet.h"
#include "llvm/ADT/Hashing.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallVector.h"

#include "IRConstantColumn.h"
#include "DBOps.h"
#include "DBCarriedColumns.h"
#include "DBPassUtils.h"
#include "DBRowEstimator.h"

#include "BioAssert.h"

namespace mlir::db {

#define GEN_PASS_DEF_FORMDEPENDENTFACTORS
#include "DBPasses.h.inc"

namespace {

// What one hop or walk and the ops after it come to: the ops that move into the factor, and
// what each value of the chain becomes once the join stands where the chain was. A value of the
// chain is a column of the rows the start op read, as some op carries it (_rowColumns), a value
// the factor computes (_insideValues), or a value an op left outside computes (_outsideRoots).
struct FactorMatch {
    Operation* _start {nullptr};
    llvm::SmallVector<Value, 4> _keys;
    llvm::DenseSet<Value> _keySet;
    llvm::SmallVector<std::pair<Value, Operation*>, 2> _recomputed;
    llvm::DenseSet<Value> _recomputedSet;
    llvm::SmallVector<Operation*, 16> _insideOps;
    llvm::DenseSet<Operation*> _insideSet;
    llvm::SmallVector<Operation*, 4> _hoisted;
    llvm::DenseSet<Operation*> _hoistedSet;
    llvm::DenseMap<Value, Value> _rowColumns;
    llvm::DenseSet<Value> _insideValues;
    llvm::DenseMap<Value, Value> _outsideRoots;
    bool _outsideMayRaise {false};
};

class ErasedOps : public RewriterBase::Listener {
public:
    void notifyOperationErased(Operation* op) override { _erased.insert(op); }

    bool contains(Operation* op) const { return _erased.contains(op); }

private:
    llvm::DenseSet<Operation*> _erased;
};

bool hasBody(Operation* op) {
    return llvm::any_of(op->getRegions(), [](Region& region) { return !region.empty(); });
}

bool startsAFactor(Operation* op) {
    return (isEdgeHop(op) || isa<ExplorePaths>(op)) && !hasBody(op);
}

bool changesRows(Operation* op) {
    return startsAFactor(op) || isa<FilterOp>(op);
}

bool mayRaise(Operation* op) {
    const WalkResult walked = op->walk([](Operation* nested) {
        const bool raises = nested->getNumRegions() == 0 && !isMemoryEffectFree(nested);
        return raises ? WalkResult::interrupt() : WalkResult::advance();
    });

    return walked.wasInterrupted();
}

bool isCarriedOperand(const CarrySet& carrySet, size_t operandIndex) {
    return operandIndex >= carrySet._operandOffset && operandIndex < carrySet._operandOffset + carrySet._count;
}

// The bodies a factor may be formed in: the function's and those of a WHEN nested in WHENs alone,
// so that the factor can move to any of them. A body run once per row, or one whose rows an op
// pads or merges, is left alone.
bool holdsFactors(Block* block) {
    for (Block* current = block; current; current = current->getParentOp()->getBlock()) {
        Operation* const parent = current->getParentOp();
        if (isa<func::FuncOp>(parent)) {
            return true;
        } else if (!isa<Conditional>(parent)) {
            return false;
        }
    }

    return false;
}

// Whether the rows hand @param column on as it is, past the ops reading it: to the output, to
// the yield of a body, or as a grouping key. Such a column is the context the rows share, as the
// destination of a journey is, rather than a value of each row's own.
bool handsOnUnchanged(Value column) {
    llvm::SmallVector<Value, 8> versions {column};

    while (!versions.empty()) {
        const Value version = versions.pop_back_val();
        for (OpOperand& use : version.getUses()) {
            Operation* const user = use.getOwner();
            const size_t operandIndex = use.getOperandNumber();

            CarrySet carrySet;
            AggregateOpInterface aggregate = dyn_cast<AggregateOpInterface>(user);
            const bool groupsBy = aggregate && llvm::is_contained(aggregate.getGroupingKeys(), version);

            if (isa<Output, Yield>(user) || groupsBy) {
                return true;
            } else if (matchCarrySet(user, carrySet) && isCarriedOperand(carrySet, operandIndex)) {
                versions.push_back(user->getResult(static_cast<unsigned>(carrySet._resultOffset + operandIndex - carrySet._operandOffset)));
            }
        }
    }

    return false;
}

// The op computing @param column from @param key alone, constants aside, where both sit in one
// row of the rows the start op reads, as the labels of a first stop sit beside it
Operation* recomputationFromKey(Value column, Value key) {
    Value current = column;
    Value keyVersion = key;

    while (current && keyVersion) {
        Operation* const definition = current.getDefiningOp();
        if (!definition) {
            return nullptr;
        }

        ColumnCarrierOpInterface carrier = dyn_cast<ColumnCarrierOpInterface>(definition);
        const bool sharesTheCarrier = carrier && keyVersion.getDefiningOp() == definition;
        if (sharesTheCarrier) {
            current = carrier.getRowSource(cast<OpResult>(current));
            keyVersion = carrier.getRowSource(cast<OpResult>(keyVersion));
            continue;
        }

        const bool computesFromTheKey = definition->getNumRegions() == 0
                                     && definition->getNumResults() == 1
                                     && computesAValuePerRow(definition)
                                     && isMemoryEffectFree(definition)
                                     && llvm::all_of(definition->getOperands(), [keyVersion](Value operand) {
                                            return operand == keyVersion || ::db::isRunInvariant(operand);
                                        });

        return computesFromTheKey && llvm::is_contained(definition->getOperands(), keyVersion) ? definition : nullptr;
    }

    return nullptr;
}

// Whether @param user stays outside the factor: an op of the chain's block it does not take
// in, or one nested in such an op, other than a branch op it hoists
bool usesOutside(const FactorMatch& match, Operation* user) {
    Block* const chainBlock = match._start->getBlock();
    Operation* ancestor = user;
    while (ancestor && ancestor->getBlock() != chainBlock) {
        ancestor = ancestor->getParentOp();
    }

    const bool inside = (ancestor && match._insideSet.contains(ancestor)) || match._hoistedSet.contains(user);
    return !inside;
}

bool isReadOutside(const FactorMatch& match, Value value) {
    return llvm::any_of(value.getUses(), [&match](OpOperand& use) { return usesOutside(match, use.getOwner()); });
}

// The first op of the factor making a value the rows outside read that holds only for the
// step that made it
Operation* firstStepScopedProducer(const FactorMatch& match) {
    for (Operation* const op : match._insideOps) {
        for (const OpResult result : op->getResults()) {
            if (isStepScopedColumn(result) && match._insideValues.contains(result) && isReadOutside(match, result)) {
                return op;
            }
        }
    }

    return nullptr;
}

class FactorMatcher {
public:
    FactorMatcher(FactorMatch& match, Operation* stopBefore)
        : _match(match),
        _stopBefore(stopBefore)
    {
    }

    bool matchStart(Operation* start) {
        CarrySet carrySet;
        if (!matchCarrySet(start, carrySet)) {
            return false;
        }

        const Value source = start->getOperand(0);
        if (distinctValuesSource(source)) {
            return false;
        }

        llvm::SmallVector<Value, 4> conditions;
        collectConditions(start, carrySet, conditions);
        const bool readsTheSourceAlone = llvm::all_of(llvm::drop_begin(conditions), [](Value condition) {
            return ::db::isRunInvariant(condition);
        });
        if (!readsTheSourceAlone) {
            return false;
        }

        _match._start = start;
        _match._keys.push_back(source);
        _match._keySet.insert(source);

        for (size_t carriedIndex = 0; carriedIndex < carrySet._count; carriedIndex++) {
            const Value carried = start->getOperand(static_cast<unsigned>(carrySet._operandOffset + carriedIndex));
            Operation* const recomputation = recomputationFromKey(carried, source);
            if (recomputation && _match._recomputedSet.insert(carried).second) {
                _match._recomputed.emplace_back(carried, recomputation);
            }
        }

        addInsideOp(start, carrySet);

        return true;
    }

    // Takes the ops after the start into the factor while they obey the rule, and stops at the
    // first op that changes the rows and reads anything else of them
    void matchChain() {
        for (Operation* op = _match._start->getNextNode(); op && !op->hasTrait<OpTrait::IsTerminator>(); op = op->getNextNode()) {
            if (op == _stopBefore) {
                return;
            }

            llvm::SmallVector<Value, 8> reads;
            ::db::collectValuesRead(op, reads);

            const bool readsTheChain = llvm::any_of(reads, [this](Value value) { return isChainValue(value); });
            if (!readsTheChain) {
                continue;
            }

            CarrySet carrySet;
            const bool isRowOp = changesRows(op) && matchCarrySet(op, carrySet);

            if (isRowOp) {
                llvm::SmallVector<Value, 4> conditions;
                collectConditions(op, carrySet, conditions);

                if (_match._outsideMayRaise || hasBody(op) || !takeAvailable(conditions)) {
                    return;
                }

                addInsideOp(op, carrySet);
            } else if (computesAValuePerRow(op)) {
                if (!mayRaise(op) && takeAvailable(reads)) {
                    addInsideOp(op, carrySet);
                } else {
                    addOutsideOp(op);
                }
            } else {
                return;
            }
        }
    }

private:
    FactorMatch& _match;
    Operation* _stopBefore {nullptr};
    llvm::DenseMap<Value, bool> _handsOn;

    // The operands a row op reads rather than carries: those outside its carry set, and the
    // carried column a walk ends on
    static void collectConditions(Operation* op, const CarrySet& carrySet, llvm::SmallVectorImpl<Value>& conditions) {
        for (OpOperand& operand : op->getOpOperands()) {
            if (!isCarriedOperand(carrySet, operand.getOperandNumber())) {
                conditions.push_back(operand.get());
            }
        }

        ExplorePaths exploration = dyn_cast<ExplorePaths>(op);
        const std::optional<uint64_t> endColumn = exploration ? exploration.getEndColumn() : std::nullopt;
        if (endColumn) {
            conditions.push_back(op->getOperand(static_cast<unsigned>(carrySet._operandOffset + *endColumn)));
        }
    }

    bool isChainValue(Value value) const {
        return _match._rowColumns.contains(value) || _match._insideValues.contains(value) || _match._outsideRoots.contains(value);
    }

    bool isAvailable(Value value) const {
        const auto rowColumn = _match._rowColumns.find(value);
        if (rowColumn != _match._rowColumns.end()) {
            return _match._keySet.contains(rowColumn->second) || _match._recomputedSet.contains(rowColumn->second);
        } else if (_match._insideValues.contains(value)) {
            return true;
        } else if (_match._outsideRoots.contains(value)) {
            return false;
        }

        return ::db::isRunInvariant(value);
    }

    // Whether the factor can compute over @param values, once each column of the rows they read
    // that the rows hand on unchanged has joined the key
    bool takeAvailable(llvm::ArrayRef<Value> values) {
        llvm::SmallVector<Value, 2> newKeys;
        for (const Value value : values) {
            if (isAvailable(value)) {
                continue;
            }

            const auto rowColumn = _match._rowColumns.find(value);
            if (rowColumn == _match._rowColumns.end() || !rowsHandOn(rowColumn->second)) {
                return false;
            }

            newKeys.push_back(rowColumn->second);
        }

        for (const Value key : newKeys) {
            if (_match._keySet.insert(key).second) {
                _match._keys.push_back(key);
            }
        }

        return true;
    }

    void addInsideOp(Operation* op, const CarrySet& carrySet) {
        _match._insideOps.push_back(op);
        _match._insideSet.insert(op);

        ColumnCarrierOpInterface carrier = dyn_cast<ColumnCarrierOpInterface>(op);
        const bool carries = changesRows(op) && carrier;

        for (const OpResult result : op->getResults()) {
            const Value source = carries ? carrier.getRowSource(result) : Value();
            const Value rowColumn = source ? _match._rowColumns.lookup(source) : Value();
            const Value outsideRoot = source ? _match._outsideRoots.lookup(source) : Value();
            const bool isStartOperand = op == _match._start && source && isCarriedOrSource(op, source);

            if (isStartOperand) {
                _match._rowColumns[result] = source;
            } else if (rowColumn) {
                _match._rowColumns[result] = rowColumn;
            } else if (outsideRoot) {
                _match._outsideRoots[result] = outsideRoot;
            } else {
                _match._insideValues.insert(result);
            }
        }
    }

    bool rowsHandOn(Value rowColumn) {
        const auto known = _handsOn.find(rowColumn);
        if (known != _handsOn.end()) {
            return known->second;
        }

        bool handsOn = false;
        for (const OpResult result : _match._start->getResults()) {
            const auto found = _match._rowColumns.find(result);
            if (found != _match._rowColumns.end() && found->second == rowColumn && handsOnUnchanged(result)) {
                handsOn = true;
                break;
            }
        }

        _handsOn[rowColumn] = handsOn;
        return handsOn;
    }

    static bool isCarriedOrSource(Operation* op, Value value) {
        return llvm::is_contained(op->getOperands(), value);
    }

    void addOutsideOp(Operation* op) {
        if (mayRaise(op)) {
            _match._outsideMayRaise = true;
        }

        for (const OpResult result : op->getResults()) {
            _match._outsideRoots[result] = result;
        }

        collectHoistable(op);
    }

    // The ops of a CASE branch, or of another body the op carries columns into, that read only
    // what the factor computes and cannot raise: computed once per row of the factor, rather than
    // for the rows reaching the branch
    void collectHoistable(Operation* op) {
        for (Region& region : op->getRegions()) {
            RegionCarrySet regionCarrySet;
            if (region.empty() || !matchRegionCarrySet(region, regionCarrySet)) {
                continue;
            }

            llvm::DenseSet<Value> hoistedValues;
            for (Operation& nested : region.front()) {
                const bool hoistable = nested.getNumRegions() == 0
                                    && nested.getNumResults() == 1
                                    && !nested.hasTrait<OpTrait::IsTerminator>()
                                    && computesAValuePerRow(&nested)
                                    && isMemoryEffectFree(&nested)
                                    && llvm::all_of(nested.getOperands(), [this, &hoistedValues](Value operand) {
                                           return readsTheFactor(operand) || hoistedValues.contains(operand);
                                       });

                const bool readsAColumn = llvm::any_of(nested.getOperands(), [](Value operand) { return isa<BlockArgument>(operand); });

                if (hoistable && readsAColumn) {
                    _match._hoisted.push_back(&nested);
                    _match._hoistedSet.insert(&nested);
                    hoistedValues.insert(nested.getResult(0));
                }
            }
        }
    }

    bool readsTheFactor(Value operand) const {
        if (const BlockArgument argument = dyn_cast<BlockArgument>(operand)) {
            const Value carried = carriedColumnOf(argument);
            return carried && isChainValue(carried) && isAvailable(carried);
        }

        return ::db::isRunInvariant(operand);
    }
};

class FactorBuilder {
public:
    FactorBuilder(const FactorMatch& match, RewriterBase& rewriter)
        : _match(match),
        _rewriter(rewriter)
    {
    }

    void build() {
        Operation* const start = _match._start;
        const Location loc = start->getLoc();
        _rewriter.setInsertionPoint(start);

        llvm::SmallVector<Type, 4> keyTypes;
        for (const Value key : _match._keys) {
            keyTypes.push_back(key.getType());
        }

        DependentFactor factor = _rewriter.create<DependentFactor>(loc, keyTypes);
        _body = &factor.getBody().front();
        _rewriter.setInsertionPointToEnd(_body);

        for (const auto [key, argument] : llvm::zip_equal(_match._keys, _body->getArguments())) {
            _mapping.map(key, argument);
            track(key, argument);
        }

        for (const auto& [column, recomputation] : _match._recomputed) {
            materializeInvariants(recomputation);

            IRMapping keyMapping = _mapping;
            for (const Value operand : recomputation->getOperands()) {
                if (!::db::isRunInvariant(operand)) {
                    keyMapping.map(operand, _body->getArgument(0));
                }
            }

            Operation* const clone = _rewriter.clone(*recomputation, keyMapping);
            _mapping.map(column, clone->getResult(0));
            if (isColumnReadOutside(column)) {
                track(column, clone->getResult(0));
            }
        }

        for (Operation* const op : _match._insideOps) {
            materializeInvariants(op);
            if (changesRows(op)) {
                cloneRowOp(op);
            } else {
                Operation* const clone = _rewriter.clone(*op, _mapping);
                trackResults(op, clone);
            }
        }

        llvm::SmallVector<Value, 4> hoistedValues;
        for (Operation* const hoisted : _match._hoisted) {
            materializeInvariants(hoisted);
            IRMapping hoistMapping = _mapping;
            for (const Value operand : hoisted->getOperands()) {
                if (const BlockArgument argument = dyn_cast<BlockArgument>(operand)) {
                    hoistMapping.map(argument, currentVersion(carriedColumnOf(argument)));
                }
            }

            Operation* const clone = _rewriter.clone(*hoisted, hoistMapping);
            _mapping.map(hoisted->getResult(0), clone->getResult(0));
            hoistedValues.push_back(clone->getResult(0));
        }

        llvm::SmallVector<Value, 8> yielded;
        for (const Value key : _match._keys) {
            yielded.push_back(currentVersion(key));
        }

        llvm::DenseMap<Value, size_t> yieldPositions;
        for (const auto [index, key] : llvm::enumerate(_match._keys)) {
            _yieldPositionOf[key] = index;
        }

        for (const Value value : _tracked) {
            if (_match._keySet.contains(value)) {
                continue;
            }

            const Value current = currentVersion(value);
            if (yieldPositions.try_emplace(current, yielded.size()).second) {
                yielded.push_back(current);
            }
            _yieldPositionOf[value] = yieldPositions.lookup(current);
        }

        for (const auto [hoisted, value] : llvm::zip_equal(_match._hoisted, hoistedValues)) {
            _yieldPositionOf[hoisted->getResult(0)] = yielded.size();
            yielded.push_back(value);
        }

        _rewriter.create<Yield>(loc, yielded);

        buildJoin(factor, yielded);
    }

private:
    const FactorMatch& _match;
    RewriterBase& _rewriter;
    Block* _body {nullptr};
    IRMapping _mapping;
    llvm::SmallVector<Value, 8> _tracked;
    llvm::DenseMap<Value, Value> _currentVersions;
    llvm::DenseMap<Value, size_t> _yieldPositionOf;

    void track(Value original, Value version) {
        if (_currentVersions.try_emplace(original, version).second) {
            _tracked.push_back(original);
        }
    }

    // The value the factor tracks for @param original: the column itself for a version of a key
    // or of a column the factor computes again from the key
    Value trackedOriginal(Value original) const {
        const auto rowColumn = _match._rowColumns.find(original);
        if (rowColumn == _match._rowColumns.end()) {
            return original;
        }

        const Value column = rowColumn->second;
        const bool tracksTheColumn = _match._keySet.contains(column) || _match._recomputedSet.contains(column);

        return tracksTheColumn ? column : original;
    }

    Value currentVersion(Value original) const {
        return _currentVersions.lookup(trackedOriginal(original));
    }

    bool isReadOutside(Value value) const {
        return ::mlir::db::isReadOutside(_match, value);
    }

    bool isColumnReadOutside(Value column) const {
        for (Operation* const op : _match._insideOps) {
            for (const OpResult result : op->getResults()) {
                const auto rowColumn = _match._rowColumns.find(result);
                if (rowColumn != _match._rowColumns.end() && rowColumn->second == column && isReadOutside(result)) {
                    return true;
                }
            }
        }

        return false;
    }

    void trackResults(Operation* op, Operation* clone) {
        for (const auto [result, cloned] : llvm::zip_equal(op->getResults(), clone->getResults())) {
            mapResult(result, cloned);
        }
    }

    // Clones a constant or a parameter computation the op reads from outside the factor, so
    // that two factors over equal ops hold equal bodies
    void materializeInvariants(Operation* op) {
        llvm::SmallVector<Value, 8> reads;
        ::db::collectValuesRead(op, reads);

        llvm::SmallVector<Operation*, 8> pending;
        for (const Value value : reads) {
            Operation* const definition = value.getDefiningOp();
            const bool needsClone = definition && !_mapping.contains(value) && !_body->getParentOp()->isAncestor(definition)
                                 && !_match._insideSet.contains(definition) && ::db::isRunInvariant(value);
            if (needsClone) {
                pending.push_back(definition);
            }
        }

        llvm::SmallVector<Operation*, 8> order;
        llvm::DenseSet<Operation*> visited;
        llvm::SmallVector<std::pair<Operation*, bool>, 8> stack;
        for (Operation* const definition : pending) {
            stack.emplace_back(definition, false);
        }

        while (!stack.empty()) {
            const auto [definition, expanded] = stack.pop_back_val();
            if (expanded) {
                order.push_back(definition);
                continue;
            } else if (!visited.insert(definition).second) {
                continue;
            }

            stack.emplace_back(definition, true);
            for (const Value operand : definition->getOperands()) {
                Operation* const operandDefinition = operand.getDefiningOp();
                if (operandDefinition && !_mapping.contains(operand) && !visited.contains(operandDefinition)) {
                    stack.emplace_back(operandDefinition, false);
                }
            }
        }

        for (Operation* const definition : order) {
            _rewriter.clone(*definition, _mapping);
        }
    }

    void cloneRowOp(Operation* op) {
        CarrySet carrySet;
        const bool carries = matchCarrySet(op, carrySet);
        bioassert(carries, "A row op of a factor has a carry set");

        llvm::SmallVector<size_t, 8> kept;
        for (size_t carriedIndex = 0; carriedIndex < carrySet._count; carriedIndex++) {
            const Value carried = op->getOperand(static_cast<unsigned>(carrySet._operandOffset + carriedIndex));
            if (_mapping.contains(carried)) {
                kept.push_back(carriedIndex);
            }
        }

        Operation* const clone = _rewriter.clone(*op, _mapping);
        trimCarrySet(clone, carrySet, kept, _rewriter);
        Operation* trimmed = clone->getPrevNode();
        _rewriter.eraseOp(clone);
        _rewriter.setInsertionPointToEnd(_body);

        for (const Value result : op->getResults()) {
            _mapping.erase(result);
        }

        llvm::SmallVector<Value, 8> extras;
        for (const Value original : _tracked) {
            const Value current = _currentVersions.lookup(original);
            const bool carriedAlready = llvm::any_of(trimmed->getResults(), [trimmed, current](OpResult result) {
                return cast<ColumnCarrierOpInterface>(trimmed).getRowSource(result) == current;
            });
            if (!carriedAlready && !llvm::is_contained(extras, current)) {
                extras.push_back(current);
            }
        }

        for (const Value extra : extras) {
            trimmed = appendCarriedColumn(trimmed, extra, _rewriter).getDefiningOp();
            _rewriter.setInsertionPointToEnd(_body);
        }

        ColumnCarrierOpInterface carrier = cast<ColumnCarrierOpInterface>(trimmed);
        for (const Value original : _tracked) {
            const Value current = _currentVersions.lookup(original);
            for (const OpResult result : trimmed->getResults()) {
                if (carrier.getRowSource(result) == current) {
                    _currentVersions[original] = result;
                    break;
                }
            }
        }

        for (size_t resultIndex = 0; resultIndex < carrySet._resultOffset; resultIndex++) {
            mapResult(op->getResult(static_cast<unsigned>(resultIndex)), trimmed->getResult(static_cast<unsigned>(resultIndex)));
        }

        for (size_t keptIndex = 0; keptIndex < kept.size(); keptIndex++) {
            const size_t originalIndex = carrySet._resultOffset + kept[keptIndex];
            const size_t trimmedIndex = carrySet._resultOffset + keptIndex;
            mapResult(op->getResult(static_cast<unsigned>(originalIndex)), trimmed->getResult(static_cast<unsigned>(trimmedIndex)));
        }
    }

    void mapResult(Value original, Value cloned) {
        _mapping.map(original, cloned);
        const bool tracksIt = _match._insideValues.contains(original) && isReadOutside(original);
        if (tracksIt) {
            track(original, cloned);
        }
    }

    void buildJoin(DependentFactor factor, llvm::ArrayRef<Value> yielded) {
        llvm::SmallVector<Value, 8> carried;
        llvm::DenseMap<Value, size_t> carriedPositions;
        for (Operation* const op : _match._insideOps) {
            for (const OpResult result : op->getResults()) {
                const auto rowColumn = _match._rowColumns.find(result);
                const bool computedInside = rowColumn != _match._rowColumns.end()
                                         && (_match._keySet.contains(rowColumn->second) || _match._recomputedSet.contains(rowColumn->second));
                if (rowColumn == _match._rowColumns.end() || computedInside || !isReadOutside(result)) {
                    continue;
                }

                if (carriedPositions.try_emplace(rowColumn->second, carried.size()).second) {
                    carried.push_back(rowColumn->second);
                }
            }
        }

        llvm::SmallVector<Type, 16> resultTypes;
        for (const Value key : _match._keys) {
            resultTypes.push_back(key.getType());
        }
        for (const Value value : yielded.drop_front(_match._keys.size())) {
            resultTypes.push_back(value.getType());
        }
        for (const Value column : carried) {
            resultTypes.push_back(column.getType());
        }

        _rewriter.setInsertionPoint(_match._start);
        DependentJoin join = _rewriter.create<DependentJoin>(_match._start->getLoc(),
                                                             resultTypes,
                                                             factor.getResult(),
                                                             _match._keys,
                                                             carried,
                                                             ValueRange());

        const auto joinResult = [&join](size_t index) { return join->getResult(static_cast<unsigned>(index)); };

        for (Operation* const op : _match._insideOps) {
            for (const OpResult result : op->getResults()) {
                if (!isReadOutside(result)) {
                    continue;
                }

                Value replacement;
                const auto rowColumn = _match._rowColumns.find(result);
                const auto outsideRoot = _match._outsideRoots.find(result);
                if (rowColumn != _match._rowColumns.end() && _match._keySet.contains(rowColumn->second)) {
                    replacement = joinResult(llvm::find(_match._keys, rowColumn->second) - _match._keys.begin());
                } else if (rowColumn != _match._rowColumns.end() && !_match._recomputedSet.contains(rowColumn->second)) {
                    replacement = joinResult(yielded.size() + carriedPositions.lookup(rowColumn->second));
                } else if (outsideRoot != _match._outsideRoots.end()) {
                    replacement = outsideRoot->second;
                } else {
                    replacement = joinResult(_yieldPositionOf.lookup(trackedOriginal(result)));
                }

                _rewriter.replaceUsesWithIf(result, replacement, [this](OpOperand& use) {
                    return usesOutside(_match, use.getOwner());
                });
            }
        }

        for (Operation* const hoisted : llvm::reverse(_match._hoisted)) {
            bool appended = false;
            const Value value = joinResult(_yieldPositionOf.lookup(hoisted->getResult(0)));
            const size_t position = carryIntoRegions(hoisted->getParentOp(), value, _rewriter, appended);
            const BlockArgument argument = carriedArgument(*hoisted->getParentRegion(), position);
            _rewriter.replaceAllUsesWith(hoisted->getResult(0), argument);
            _rewriter.eraseOp(hoisted);
        }

        for (Operation* const op : llvm::reverse(_match._insideOps)) {
            _rewriter.eraseOp(op);
        }

        for (const auto& [column, recomputation] : _match._recomputed) {
            eraseUnusedRowConeOf(recomputation, _rewriter);
        }
    }
};

bool expandsRows(Operation* op) {
    return isEdgeHop(op) || isa<ExplorePaths>(op);
}

// The rows reaching the start of a chain, where the graph's counts measure them, the rows the
// start makes of one, and what the walk through the start knows: the same for every cut of the
// chain
struct ReachingRows {
    WalkKnowledge _knowledge;
    HopEstimate _start;
    double _rows {0};
    bool _areCounted {false};
};

// What a factor's body does for each row reaching its join: the work it does, and the rows it
// yields with the columns of each
struct FactorBody {
    double _work {0};
    double _rows {0};
    double _yieldedColumns {0};
};

// What a factor gains per row reaching its join, on RowCostOpInterface's scale. A row whose key
// an earlier row held saves the work of the body. Every row pays a lookup and the gathers that
// hand the body's rows back. A key new to the table stores the body's rows: each is looked up
// under its key and has its columns copied. An expansion's work is making rows, which a gather of
// them does as well, so an expansion counts for the rows it makes and for the edges it reads and
// makes no row of.
class FactorCosts {
public:
    explicit FactorCosts(const DBPassContext* context)
        : _context(context),
        _costModel(context ? context->_settings._costModel : CostModelSettings())
    {
    }

    void countReachingRows(const FactorMatch& match, ReachingRows& reaching) {
        const RowEstimator* const estimator = getEstimator();

        std::optional<double> counted;
        if (estimator) {
            counted = estimateCountedRows(match._keys.front(), *estimator, reaching._knowledge);
        }

        reaching._areCounted = counted.has_value();
        reaching._rows = counted.value_or(0);
        reaching._start = walkExpansion(match._start, reaching._knowledge);
        reaching._knowledge.handOn(match._start);
    }

    // The share of the rows whose key an earlier row held. Where the graph counts the rows, no
    // more keys are distinct than the nodes carrying the labels of each key column. Where it
    // cannot, every row is taken to repeat its key: the join measures the repeats while it runs.
    double getRepeatedShare(llvm::ArrayRef<Value> keys, const ReachingRows& reaching) {
        if (!reaching._areCounted) {
            return 1;
        } else if (reaching._rows <= 0) {
            return 0;
        }

        double distinctKeys = 1;
        for (const Value key : keys) {
            distinctKeys *= getDistinctValuesBound(key, reaching);
        }

        return std::max(0.0, 1.0 - distinctKeys / reaching._rows);
    }

    double getGain(const FactorMatch& match, const ReachingRows& reaching) {
        FactorBody body;
        measureBody(match, reaching, body);

        const double share = getRepeatedShare(match._keys, reaching);
        const double copies = body._rows * body._yieldedColumns * _costModel._filterCopyCost;
        const double stores = body._rows * _costModel._keyLookupRowCost + copies;
        const double gathers = copies;

        return share * body._work - (1 - share) * stores - gathers - _costModel._keyLookupRowCost;
    }

private:
    const DBPassContext* _context {nullptr};
    const CostModelSettings _costModel;
    std::unique_ptr<RowEstimator> _estimator;

    void measureBody(const FactorMatch& match, const ReachingRows& reaching, FactorBody& body) {
        WalkKnowledge knowledge = reaching._knowledge;
        llvm::DenseMap<Value, bool> constantColumns;

        // A row no count measures is taken to find an edge of the start, as it is to repeat its key
        const double startRows = reaching._start._rows;
        double rows = reaching._areCounted ? startRows : std::max(1.0, startRows);
        double work = getSkippedEdgesWork(reaching._start);

        for (Operation* const op : llvm::drop_begin(match._insideOps)) {
            if (expandsRows(op)) {
                const HopEstimate expansion = walkExpansion(op, knowledge);
                work += rows * getSkippedEdgesWork(expansion);
                rows *= expansion._rows;
            } else if (FilterOp filter = dyn_cast<FilterOp>(op)) {
                const double kept = getSelectivity(filter, knowledge);
                const double carried = static_cast<double>(filter.getColumnsToFilter().size());
                work += rows * (_costModel._filterRowCost + kept * carried * _costModel._filterCopyCost);
                rows *= kept;
            } else {
                work += rows * estimateRowCost(op, _costModel, constantColumns);
            }

            knowledge.handOn(op);
        }

        size_t yieldedColumns = match._hoisted.size();
        for (Operation* const hoisted : match._hoisted) {
            work += rows * estimateRowCost(hoisted, _costModel, constantColumns);
        }

        for (Operation* const op : match._insideOps) {
            for (const OpResult result : op->getResults()) {
                if (match._insideValues.contains(result) && isReadOutside(match, result)) {
                    yieldedColumns++;
                }
            }
        }

        body._work = work;
        body._rows = rows;
        body._yieldedColumns = static_cast<double>(yieldedColumns);
    }

    // The most distinct values @param key holds over the rows: one per node carrying the labels
    // known of a node column, and one per row of any other column
    double getDistinctValuesBound(Value key, const ReachingRows& reaching) {
        if (!isNodeColumn(key)) {
            return reaching._rows;
        }

        return std::min(reaching._rows, getEstimator()->getLabelledNodes(reaching._knowledge._labels.lookup(key)));
    }

    // An estimator sums the graph's counts when it is built, which costs more than matching
    // a chain: it is built for the first chain that matches
    const RowEstimator* getEstimator() {
        if (!_estimator && _context && _context->_estimation) {
            _estimator = std::make_unique<RowEstimator>(*_context->_estimation, _costModel);
        }

        return _estimator.get();
    }

    // The rows @param op makes per row it reads, and the edges it reads to make them: an edge per
    // row where no count tells them apart
    HopEstimate walkExpansion(Operation* op, WalkKnowledge& knowledge) {
        const RowEstimator* const estimator = getEstimator();
        if (estimator && isEdgeHop(op)) {
            return estimateHop(op, *estimator, knowledge);
        }

        const std::optional<double> multiplier = estimator ? estimateRowMultiplier(op, *estimator, knowledge) : std::nullopt;
        const double rows = multiplier ? *multiplier : _costModel._uncountableRows;
        return HopEstimate {._rows = rows, ._edgesRead = rows};
    }

    double getSkippedEdgesWork(const HopEstimate& expansion) const {
        return std::max(0.0, expansion._edgesRead - expansion._rows) * _costModel._skippedEdgeCost;
    }

    double getSelectivity(FilterOp filter, WalkKnowledge& knowledge) {
        const RowEstimator* const estimator = getEstimator();
        if (!estimator) {
            return _costModel._rangeSelectivity;
        }

        return estimator->getSelectivity(filter.getMask(), [](Value column) { return column; }, knowledge);
    }
};

// The chain from @param start, ending before @param stopBefore where it is set, and before the
// first op whose value the table could not keep past its step
bool matchChainFrom(Operation* start, Operation* stopBefore, FactorMatch& match) {
    while (true) {
        FactorMatch attempt;
        FactorMatcher matcher(attempt, stopBefore);
        if (!matcher.matchStart(start)) {
            return false;
        }

        matcher.matchChain();

        Operation* const producer = firstStepScopedProducer(attempt);
        if (producer == start) {
            return false;
        } else if (!producer) {
            match = attempt;
            return true;
        }

        stopBefore = producer;
    }
}

// The factor from @param start that gains the most, if any gains: the chain cut before one of
// its expansions, or whole. An expansion at its end only adds rows to gather back.
bool matchFactor(Operation* start, FactorCosts& costs, FactorMatch& match) {
    if (!startsAFactor(start) || start->getParentOfType<DependentFactor>() || !holdsFactors(start->getBlock())) {
        return false;
    }

    FactorMatch whole;
    if (!matchChainFrom(start, nullptr, whole) || whole._insideOps.size() < 2) {
        return false;
    }

    // The source of the start is a key of every cut: where its rows cannot repeat it, none gains
    ReachingRows reaching;
    costs.countReachingRows(whole, reaching);
    if (costs.getRepeatedShare(whole._keys.front(), reaching) <= 0) {
        return false;
    }

    llvm::SmallVector<Operation*, 4> ends;
    for (Operation* const op : llvm::drop_begin(whole._insideOps)) {
        if (expandsRows(op)) {
            ends.push_back(op);
        }
    }
    ends.push_back(nullptr);

    double bestGain = 0;
    bool found = false;
    for (Operation* const end : ends) {
        FactorMatch candidate;
        if (!end) {
            candidate = whole;
        } else if (!matchChainFrom(start, end, candidate)) {
            continue;
        }

        if (candidate._insideOps.size() < 2) {
            continue;
        }

        const double gain = costs.getGain(candidate, reaching);
        if (gain > bestGain) {
            bestGain = gain;
            match = candidate;
            found = true;
        }
    }

    return found;
}

}

struct FormDependentFactors : public impl::FormDependentFactorsBase<FormDependentFactors> {
    FormDependentFactors() {}

    FormDependentFactors(const DBPassContext* context)
        : _context(context)
    {
    }

    void runOnOperation() override {
        Operation* const root = getOperation();
        const WalkResult writes = root->walk([](Operation* op) {
            return op->hasTrait<OpTrait::WritesGraph>() ? WalkResult::interrupt() : WalkResult::advance();
        });
        if (writes.wasInterrupted()) {
            return;
        }

        ErasedOps erased;
        IRRewriter rewriter(root->getContext(), &erased);
        FactorCosts costs(_context);

        bool rewritten = true;
        while (rewritten) {
            rewritten = false;

            llvm::SmallVector<Operation*, 16> candidates;
            root->walk([&candidates](Operation* op) {
                if (startsAFactor(op)) {
                    candidates.push_back(op);
                }
            });

            // A start the chain of an earlier start takes in is formed with it. The others form
            // last first, so that each reads the chain an earlier factor has not yet cut.
            llvm::DenseSet<Operation*> takenIn;
            llvm::DenseSet<Operation*> unmatched;
            for (Operation* const start : candidates) {
                FactorMatch match;
                if (!matchFactor(start, costs, match)) {
                    unmatched.insert(start);
                    continue;
                }

                for (Operation* const op : llvm::drop_begin(match._insideOps)) {
                    takenIn.insert(op);
                }
            }

            for (Operation* const start : llvm::reverse(candidates)) {
                const bool staysUnmatched = !rewritten && unmatched.contains(start);
                if (staysUnmatched || erased.contains(start) || takenIn.contains(start)) {
                    continue;
                }

                FactorMatch match;
                if (!matchFactor(start, costs, match)) {
                    continue;
                }

                FactorBuilder builder(match, rewriter);
                builder.build();
                rewritten = true;
            }
        }
    }

private:
    const DBPassContext* _context {nullptr};

};

std::unique_ptr<Pass> createFormDependentFactors(const DBPassContext* context) {
    return std::make_unique<FormDependentFactors>(context);
}

#define GEN_PASS_DEF_SHAREDEPENDENTFACTORS
#include "DBPasses.h.inc"

namespace {

llvm::hash_code hashFactorBody(DependentFactor factor) {
    llvm::hash_code hash = llvm::hash_value(factor.getKeyCount());
    factor.getBody().walk([&hash](Operation* op) {
        hash = llvm::hash_combine(hash, op->getName(), op->getAttrDictionary(), op->getNumOperands(), op->getNumResults());
    });

    return hash;
}

// The op of the innermost block holding every join of @param factor that comes first and holds
// one of them: where the factor goes so that it dominates its joins and runs no earlier than
// the first needs it
Operation* firstJoinAncestor(DependentFactor factor) {
    llvm::SmallVector<Operation*, 4> joins;
    for (Operation* const user : factor->getUsers()) {
        joins.push_back(user);
    }

    Block* block = joins.front()->getBlock();
    for (Operation* const join : joins) {
        while (!block->findAncestorOpInBlock(*join)) {
            block = block->getParentOp()->getBlock();
        }
    }

    Operation* first = nullptr;
    for (Operation* const join : joins) {
        Operation* const ancestor = block->findAncestorOpInBlock(*join);
        if (!first || ancestor->isBeforeInBlock(first)) {
            first = ancestor;
        }
    }

    return first;
}

}

struct ShareDependentFactors : public impl::ShareDependentFactorsBase<ShareDependentFactors> {
    void runOnOperation() override {
        llvm::SmallVector<DependentFactor, 8> factors;
        getOperation()->walk([&factors](DependentFactor factor) {
            factors.push_back(factor);
        });

        IRRewriter rewriter(getOperation()->getContext());
        llvm::DenseMap<llvm::hash_code, llvm::SmallVector<DependentFactor, 2>> kept;
        llvm::SmallVector<DependentFactor, 8> shared;

        for (DependentFactor factor : factors) {
            llvm::SmallVector<DependentFactor, 2>& equalHash = kept[hashFactorBody(factor)];
            const auto equal = llvm::find_if(equalHash, [factor](DependentFactor candidate) {
                const bool sameFunction = candidate->getParentOfType<func::FuncOp>() == factor->getParentOfType<func::FuncOp>();
                return sameFunction && OperationEquivalence::isEquivalentTo(candidate, factor, OperationEquivalence::IgnoreLocations);
            });

            if (equal == equalHash.end()) {
                equalHash.push_back(factor);
                shared.push_back(factor);
                continue;
            }

            rewriter.replaceAllUsesWith(factor.getResult(), equal->getResult());
            rewriter.eraseOp(factor);
        }

        for (DependentFactor factor : llvm::reverse(shared)) {
            if (factor->use_empty()) {
                continue;
            }

            Operation* const anchor = firstJoinAncestor(factor);
            if (anchor != factor->getNextNode()) {
                rewriter.moveOpBefore(factor, anchor);
            }
        }
    }
};

}
