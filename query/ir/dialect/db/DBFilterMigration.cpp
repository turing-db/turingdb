#include "DBPasses.h"

#include <stddef.h>

#include <algorithm>
#include <functional>
#include <limits>
#include <memory>
#include <queue>
#include <tuple>
#include <vector>

#include "mlir/IR/IRMapping.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/PatternMatch.h"

#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/MapVector.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SetVector.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"

#include "IRConstantColumn.h"
#include "DBCarriedColumns.h"
#include "DBColumnChecks.h"
#include "DBCrossProducts.h"
#include "DBFilterUtils.h"
#include "DBOps.h"
#include "DBPassUtils.h"
#include "DBRowCone.h"
#include "DBRowEstimator.h"
#include "DBStagePlanner.h"
#include "DBWrittenOrder.h"

namespace mlir::db {

#define GEN_PASS_DEF_MIGRATEFILTERCONJUNCTS
#include "DBPasses.h.inc"

namespace {

// An item of a run of hops and filters: the run's start, a hop, or a conjunct of a filter, each
// after its parent. A hop follows the hop before it, a conjunct the hop its filter follows.
struct RunItem {
    double _selectivity {1.0};
    double _cost {0.0};
    size_t _parent {0};
    size_t _hops {0};
    bool _isHop {false};
    Value _conjunct;
    FilterOp _filter {nullptr};
    size_t _inputs {0};
};

// The conjuncts of one filter that move, each with the count of hops after the filter it goes
// past
struct FilterMoves {
    FilterOp _filter {nullptr};
    llvm::SmallVector<std::pair<Value, size_t>, 2> _conjuncts;
};

// The ops computing a conjunct that nothing else reads, in the order they run, and the columns
// they read besides
struct ExclusiveCone {
    llvm::SmallVector<Operation*> _ops;
    llvm::SmallSetVector<Value, 4> _inputs;
};

// A row computation a conjunct moves past: it raises on no row, so none of the rows the conjunct
// no longer removes before it can raise there
bool computesFromTheRowWithoutRaising(Operation* op) {
    return computesFromTheRow(op) && !raisesOnSomeRows(op);
}

double rankOf(double selectivity, double cost) {
    if (cost > 0) {
        return (selectivity - 1.0) / cost;
    } else if (selectivity < 1.0) {
        return -std::numeric_limits<double>::infinity();
    } else if (selectivity > 1.0) {
        return std::numeric_limits<double>::infinity();
    } else {
        return 0.0;
    }
}

// Horn's algorithm for a sequence under out-tree precedence (Horn 1972), which Hellerstein's
// predicate migration orders a pipeline's predicates by: the item of least rank runs right
// after its parent, and the two are then one item, until one sequence is left
void orderByRank(llvm::ArrayRef<RunItem> items, llvm::SmallVectorImpl<size_t>& order) {
    const size_t itemCount = items.size();

    std::vector<double> selectivities(itemCount);
    std::vector<double> costs(itemCount);
    std::vector<size_t> leaders(itemCount);
    std::vector<size_t> nexts(itemCount, 0);
    std::vector<size_t> tails(itemCount);
    std::vector<size_t> versions(itemCount, 0);

    using Candidate = std::tuple<double, size_t, size_t>;
    std::priority_queue<Candidate, std::vector<Candidate>, std::greater<Candidate>> candidates;

    for (size_t index = 0; index < itemCount; index++) {
        selectivities[index] = items[index]._selectivity;
        costs[index] = items[index]._cost;
        leaders[index] = index;
        tails[index] = index;

        if (index > 0) {
            candidates.emplace(rankOf(selectivities[index], costs[index]), index, 0);
        }
    }

    const auto leaderOf = [&leaders](size_t index) {
        size_t leader = index;
        while (leaders[leader] != leader) {
            leader = leaders[leader];
        }

        while (leaders[index] != leader) {
            const size_t next = leaders[index];
            leaders[index] = leader;
            index = next;
        }

        return leader;
    };

    while (!candidates.empty()) {
        const auto [rank, item, version] = candidates.top();
        candidates.pop();

        if (leaders[item] != item || versions[item] != version) {
            continue;
        }

        const size_t parent = leaderOf(items[item]._parent);

        costs[parent] += selectivities[parent] * costs[item];
        selectivities[parent] *= selectivities[item];
        nexts[tails[parent]] = item;
        tails[parent] = tails[item];
        leaders[item] = parent;
        versions[parent]++;

        if (parent != 0) {
            candidates.emplace(rankOf(selectivities[parent], costs[parent]), parent, versions[parent]);
        }
    }

    order.clear();
    for (size_t index = 0;; index = nexts[index]) {
        order.push_back(index);
        if (index == tails[0]) {
            break;
        }
    }
}

// The rows a sequence of the run's items tests and makes, per row the run starts with, and the
// rows after each hop
double estimateRunCost(llvm::ArrayRef<RunItem> items, llvm::ArrayRef<size_t> order, llvm::SmallVectorImpl<double>& rowsAfterHops) {
    double rows = 1.0;
    double cost = 0.0;
    for (const size_t index : order) {
        const RunItem& item = items[index];
        cost += rows * item._cost;
        rows *= item._selectivity;

        if (item._isHop) {
            rowsAfterHops[item._hops] = rows;
        }
    }

    return cost;
}

// The conjuncts of @param mask that `and`s each read once join into it, which a filter can drop
// one by one
void collectOwnConjuncts(Value mask, llvm::SmallVectorImpl<Value>& conjuncts) {
    llvm::SmallVector<Value> pending {mask};
    while (!pending.empty()) {
        const Value value = pending.pop_back_val();
        AndOp conjunction = value.getDefiningOp<AndOp>();

        if (!value.hasOneUse()) {
            continue;
        } else if (conjunction) {
            pending.push_back(conjunction.getRhs());
            pending.push_back(conjunction.getLhs());
        } else {
            conjuncts.push_back(value);
        }
    }
}

void collectExclusiveCone(Value conjunct, Block* block, llvm::DenseMap<Value, bool>& constantColumns, ExclusiveCone& exclusive) {
    MaskCone cone;
    collectRowCone({conjunct}, block, cone);

    llvm::SmallPtrSet<Operation*, 8> exclusiveOps;
    Operation* const conjunctOp = conjunct.getDefiningOp();
    for (Operation* const op : llvm::reverse(cone._ops)) {
        const bool readByTheConeAlone = llvm::all_of(op->getUsers(), [&exclusiveOps](Operation* user) {
            return exclusiveOps.contains(user);
        });

        if (op == conjunctOp || readByTheConeAlone) {
            exclusiveOps.insert(op);
        }
    }

    exclusive._ops.clear();
    exclusive._inputs.clear();
    for (Operation* const op : cone._ops) {
        if (!exclusiveOps.contains(op)) {
            continue;
        }

        exclusive._ops.push_back(op);

        llvm::SmallVector<Value> reads;
        ::db::collectValuesRead(op, reads);
        for (const Value read : reads) {
            Operation* const def = read.getDefiningOp();
            const bool computedInTheCone = def && exclusiveOps.contains(def);
            if (!computedInTheCone && !::db::yieldsConstantColumn(read, constantColumns)) {
                exclusive._inputs.insert(read);
            }
        }
    }
}

// The column @param op hands @param column on as: a hop's own result for the node it walks
// from, and otherwise a carried column, appended to its carry set where it does not carry it
Value carryPast(Operation* op, Value column, mlir::RewriterBase& rewriter) {
    if (isEdgeHop(op) && op->getOperand(0) == column) {
        return op->getResult(hopInputResult(op));
    }

    return carryThrough(op, column, rewriter);
}

// The items of a run of hops and filters in a block, its start first
struct BlockRun {
    llvm::SmallVector<RunItem> _items;
    size_t _hopCount {0};
};

class FilterMigration {
public:
    FilterMigration(const RowEstimator& estimator, const CostModelSettings& costModel)
        : _estimator(estimator),
        _costModel(costModel),
        _planner(&_writtenOrder, &estimator, &_knowledge)
    {
    }

    void estimate(Operation* root) {
        root->walk([this](Operation* op) {
            if (isEdgeHop(op)) {
                _hopEstimates[op] = estimateHop(op, _estimator, _knowledge);
            } else if (!estimateSourceRows(op, _estimator, _knowledge)) {
                estimateRowMultiplier(op, _estimator, _knowledge);
            }

            _knowledge.handOn(op);
        });
    }

    void plan(Operation* root, std::vector<FilterMoves>& moves) {
        root->walk([this, &moves](Block* block) {
            BlockRun run;
            startRun(run);

            for (Operation& op : *block) {
                if (isEdgeHop(&op)) {
                    addHop(&op, run);
                } else if (FilterOp filter = dyn_cast<FilterOp>(&op)) {
                    addFilter(filter, block, run);
                } else if (!computesFromTheRowWithoutRaising(&op)) {
                    planRun(run, moves);
                    startRun(run);
                }
            }

            planRun(run, moves);
        });
    }

    void apply(llvm::ArrayRef<FilterMoves> moves, mlir::RewriterBase& rewriter) {
        for (const FilterMoves& filterMoves : llvm::reverse(moves)) {
            moveConjuncts(filterMoves, rewriter);
        }
    }

private:
    const RowEstimator& _estimator;
    const CostModelSettings& _costModel;
    const DBWrittenOrder _writtenOrder;
    WalkKnowledge _knowledge;
    DBStagePlanner _planner;
    llvm::DenseMap<Operation*, HopEstimate> _hopEstimates;
    ConeCache _cache;
    llvm::DenseMap<Value, bool> _constantColumns;

    static void startRun(BlockRun& run) {
        run._items.clear();
        run._items.push_back(RunItem {});
        run._hopCount = 0;
    }

    static size_t lastHopItem(const BlockRun& run) {
        for (size_t index = run._items.size(); index > 0; index--) {
            if (run._items[index - 1]._isHop) {
                return index - 1;
            }
        }

        return 0;
    }

    // A hop finds the edges of each node it reads, tests each of them, and copies every column
    // it hands on onto each row it makes
    void addHop(Operation* hop, BlockRun& run) {
        const HopEstimate estimate = _hopEstimates.lookup(hop);
        const double handedOn = static_cast<double>(hop->getNumResults());
        const double typeTestedEdges = std::max(0.0, estimate._edgesRead - estimate._labelTestedEdges);

        RunItem item;
        item._isHop = true;
        item._parent = lastHopItem(run);
        item._hops = ++run._hopCount;
        item._selectivity = estimate._rows;
        item._cost = _costModel._storageReadRowCost
                   + typeTestedEdges * _costModel._skippedEdgeCost
                   + estimate._labelTestedEdges * _costModel._labelTestedEdgeCost
                   + estimate._rows * handedOn * _costModel._filterCopyCost;

        run._items.push_back(item);
    }

    void addFilter(FilterOp filter, Block* block, BlockRun& run) {
        llvm::SmallVector<Value, 4> conjuncts;
        collectOwnConjuncts(filter.getMask(), conjuncts);

        const auto nodeOf = [this](Value column) {
            return _cache.climbFilters(column);
        };

        const size_t parent = lastHopItem(run);
        for (const Value conjunct : conjuncts) {
            ExclusiveCone cone;
            collectExclusiveCone(conjunct, block, _constantColumns, cone);

            const bool computedInTheCone = !cone._ops.empty() && cone._ops.back() == conjunct.getDefiningOp();
            if (!computedInTheCone || mayHoldAnyType(conjunct)) {
                continue;
            }

            double cost = _costModel._filterRowCost;
            for (Operation* const op : cone._ops) {
                cost += _planner.rowCostOf(op);
            }

            RunItem item;
            item._parent = parent;
            item._hops = run._hopCount;
            item._conjunct = conjunct;
            item._filter = filter;
            item._inputs = cone._inputs.size();
            item._cost = cost;
            item._selectivity = std::clamp(_estimator.getPredicateSelectivity(conjunct, nodeOf, _knowledge), 0.0, 1.0);

            run._items.push_back(item);
        }
    }

    // Moves the conjuncts Horn's order puts past later hops, when the rows they no longer test
    // save more than carrying the columns they read past those hops costs
    void planRun(const BlockRun& run, std::vector<FilterMoves>& moves) {
        const bool hopAfterAFilter = run._hopCount > 0 && llvm::any_of(run._items, [&run](const RunItem& item) {
            return item._conjunct && item._hops < run._hopCount;
        });

        if (!hopAfterAFilter) {
            return;
        }

        const llvm::ArrayRef<RunItem> items = run._items;

        llvm::SmallVector<size_t> written;
        for (size_t index = 0; index < items.size(); index++) {
            written.push_back(index);
        }

        llvm::SmallVector<size_t> ranked;
        orderByRank(items, ranked);

        llvm::SmallVector<double> rowsAfterHops(run._hopCount + 1, 0.0);
        const double writtenCost = estimateRunCost(items, written, rowsAfterHops);
        double rankedCost = estimateRunCost(items, ranked, rowsAfterHops);

        llvm::SmallVector<std::pair<size_t, size_t>> moved;
        size_t hopsBefore = 0;
        for (const size_t index : ranked) {
            const RunItem& item = items[index];
            if (item._isHop) {
                hopsBefore = item._hops;
            } else if (item._conjunct && hopsBefore > item._hops) {
                moved.emplace_back(index, hopsBefore);

                for (size_t hop = item._hops + 1; hop <= hopsBefore; hop++) {
                    rankedCost += rowsAfterHops[hop] * static_cast<double>(item._inputs) * _costModel._filterCopyCost;
                }
            }
        }

        if (moved.empty() || rankedCost >= writtenCost) {
            return;
        }

        llvm::stable_sort(moved);

        for (const auto& [index, hopsBeforeTarget] : moved) {
            const RunItem& item = items[index];
            const bool sameFilter = !moves.empty() && moves.back()._filter == item._filter;
            if (!sameFilter) {
                moves.push_back(FilterMoves {._filter = item._filter});
            }

            moves.back()._conjuncts.emplace_back(item._conjunct, hopsBeforeTarget - item._hops);
        }
    }

    void moveConjuncts(const FilterMoves& filterMoves, mlir::RewriterBase& rewriter) {
        FilterOp source = filterMoves._filter;
        Operation* current = source.getOperation();
        Block* const block = current->getBlock();

        llvm::SmallVector<std::pair<Value, size_t>, 2> pending(filterMoves._conjuncts.begin(), filterMoves._conjuncts.end());
        llvm::stable_sort(pending, [](const auto& lhs, const auto& rhs) {
            return lhs.second < rhs.second;
        });

        llvm::DenseMap<Value, bool> constantColumns;
        llvm::MapVector<Value, Value> carried;
        llvm::SmallVector<ExclusiveCone, 2> cones(pending.size());
        for (size_t index = 0; index < pending.size(); index++) {
            collectExclusiveCone(pending[index].first, block, constantColumns, cones[index]);
            for (const Value input : cones[index]._inputs) {
                carried.insert({input, input});
            }
        }

        llvm::SmallVector<Value, 2> moved;
        size_t hopsPassed = 0;
        size_t next = 0;

        carryAllPast(current, carried, rewriter);
        FilterOp origin = cast<FilterOp>(current);

        while (next < pending.size()) {
            Operation* const following = current->getNextNode();
            if (!following) {
                break;
            } else if (computesFromTheRowWithoutRaising(following)) {
                current = following;
                continue;
            } else if (!isEdgeHop(following) && !isa<FilterOp>(following)) {
                break;
            }

            current = following;
            carryAllPast(current, carried, rewriter);
            if (!isEdgeHop(current)) {
                continue;
            }

            hopsPassed++;

            rewriter.setInsertionPointAfter(current);

            llvm::SmallVector<Value, 2> arriving;
            while (next < pending.size() && pending[next].second == hopsPassed) {
                arriving.push_back(cloneCone(pending[next].first, cones[next], carried, rewriter));
                moved.push_back(pending[next].first);
                next++;
            }

            if (arriving.empty()) {
                continue;
            }

            if (Operation* const added = insertAfterHop(current, arriving, rewriter)) {
                current = added;
                carryAllPast(current, carried, rewriter);
            }
        }

        if (!moved.empty()) {
            dropConjuncts(origin, moved, rewriter);
        }
    }

    // Carries every pending column through @param op, a hop or a filter, which a rebuild of the
    // op then names the rebuilt op of
    static void carryAllPast(Operation*& op, llvm::MapVector<Value, Value>& carried, mlir::RewriterBase& rewriter) {
        for (auto& [input, column] : carried) {
            if (column.getDefiningOp() == op) {
                continue;
            }

            llvm::SmallVector<std::pair<Value*, unsigned>> handedOnByTheOp;
            for (auto& [otherInput, otherColumn] : carried) {
                if (otherColumn.getDefiningOp() == op) {
                    handedOnByTheOp.emplace_back(&otherColumn, cast<OpResult>(otherColumn).getResultNumber());
                }
            }

            const Value handedOn = carryPast(op, column, rewriter);
            Operation* const rebuilt = handedOn.getDefiningOp();
            if (rebuilt != op) {
                const unsigned appended = cast<OpResult>(handedOn).getResultNumber();
                for (const auto& [slot, resultNumber] : handedOnByTheOp) {
                    *slot = rebuilt->getResult(resultNumber < appended ? resultNumber : resultNumber + 1);
                }

                op = rebuilt;
            }

            column = handedOn;
        }
    }

    static Value cloneCone(Value conjunct, const ExclusiveCone& cone, const llvm::MapVector<Value, Value>& carried, mlir::RewriterBase& rewriter) {
        mlir::IRMapping mapping;
        for (const Value input : cone._inputs) {
            mapping.map(input, carried.lookup(input));
        }

        for (Operation* const op : cone._ops) {
            rewriter.clone(*op, mapping);
        }

        return mapping.lookup(conjunct);
    }

    // The conjuncts @param arriving, computed at the rewriter's insertion point, go into the filter
    // on the hop's rows, or into a filter of their own there, which this returns
    static Operation* insertAfterHop(Operation* hop, llvm::ArrayRef<Value> arriving, mlir::RewriterBase& rewriter) {
        Operation* followingOp = hop->getNextNode();
        while (followingOp && computesFromTheRowWithoutRaising(followingOp)) {
            followingOp = followingOp->getNextNode();
        }

        FilterOp following = dyn_cast_or_null<FilterOp>(followingOp);
        if (following && !mayHoldAnyType(following.getMask())) {
            llvm::SmallVector<Value, 4> conjuncts {following.getMask()};
            llvm::append_range(conjuncts, arriving);

            rewriter.setInsertionPoint(following);
            const Value mask = conjoin(conjuncts, following.getLoc(), rewriter);
            rewriter.modifyOpInPlace(following, [&following, mask]() {
                following.getMaskMutable().assign(mask);
            });

            return nullptr;
        }

        llvm::SmallVector<Value> liveColumns;
        llvm::SmallVector<Type> types;
        for (const Value result : hop->getResults()) {
            if (!result.use_empty()) {
                liveColumns.push_back(result);
                types.push_back(result.getType());
            }
        }

        const Value mask = conjoin(arriving, hop->getLoc(), rewriter);
        FilterOp filter = rewriter.create<FilterOp>(hop->getLoc(), types, mask, liveColumns);

        Block* const block = hop->getBlock();
        Operation* const filterOp = filter.getOperation();
        const auto readPastTheFilter = [block, filterOp](OpOperand& use) {
            Operation* const reader = block->findAncestorOpInBlock(*use.getOwner());
            return reader && reader != filterOp && filterOp->isBeforeInBlock(reader);
        };

        for (const auto [index, column] : llvm::enumerate(liveColumns)) {
            column.replaceUsesWithIf(filter->getResult(static_cast<unsigned>(index)), readPastTheFilter);
        }

        return filterOp;
    }
};

}

struct MigrateFilterConjuncts : public impl::MigrateFilterConjunctsBase<MigrateFilterConjuncts> {
    MigrateFilterConjuncts() {}

    MigrateFilterConjuncts(const DBPassContext* context)
        : _context(context)
    {
    }

    void runOnOperation() override {
        if (!_context->_estimation) {
            return;
        }

        Operation* const root = getOperation();

        bool holdsAWrite = false;
        root->walk([&holdsAWrite](Operation* op) {
            holdsAWrite = holdsAWrite || isGraphWrite(op);
        });

        if (holdsAWrite) {
            return;
        }

        const RowEstimator estimator(*_context->_estimation, _context->_settings._costModel);
        FilterMigration migration(estimator, _context->_settings._costModel);
        migration.estimate(root);

        std::vector<FilterMoves> moves;
        migration.plan(root, moves);
        if (moves.empty()) {
            return;
        }

        mlir::IRRewriter rewriter(&getContext());
        migration.apply(moves, rewriter);
    }

private:
    const DBPassContext* _context {&defaultPassContext};
};

std::unique_ptr<Pass> createMigrateFilterConjuncts(const DBPassContext* context) {
    return std::make_unique<MigrateFilterConjuncts>(context);
}

}
