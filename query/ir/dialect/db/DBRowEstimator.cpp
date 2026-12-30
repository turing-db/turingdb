#include "DBRowEstimator.h"

#include <math.h>
#include <deque>
#include <utility>

#include "mlir/IR/ValueRange.h"

#include "IRConstantColumn.h"
#include "DBCarriedColumns.h"
#include "DBPatternWalk.h"
#include "DBRowCone.h"

using namespace mlir;
using namespace mlir::db;

namespace {

std::optional<int64_t> literalInteger(Value value) {
    ConstantOp constant = value.getDefiningOp<ConstantOp>();
    const IntegerAttr integer = constant ? dyn_cast<IntegerAttr>(constant.getValue()) : IntegerAttr();
    if (!integer) {
        return std::nullopt;
    }

    return integer.getInt();
}

double estimateListedEntities(size_t literalCount, mlir::OperandRange boundIDs, const CostModelSettings& costModel) {
    double listed = static_cast<double>(literalCount);
    for (const Value bound : boundIDs) {
        const bool listsIDs = isa<storage::ListType>(::db::declaredColumnElement(bound));
        listed += listsIDs ? estimateListLength(bound, costModel) : 1.0;
    }

    return listed;
}

struct RegionRows {
    double _rows {1};
    bool _countedASource {false};
};

double estimateRegionRows(const RegionRows& region, const CostModelSettings& costModel) {
    return region._countedASource ? region._rows : costModel._uncountableRows;
}

bool fusesIntoScanByPropertyValue(FilterOp filter, Value start, const SeedPattern& pattern) {
    const auto readsTheStart = [&pattern, start](Value column) {
        return patternOrigin(column, pattern) == start;
    };

    const MaskCone cone = collectMaskCone(filter.getMask());
    const bool readsTheStartAlone = llvm::all_of(cone._inputs, [&readsTheStart](Value input) {
        return readsTheStart(input) || ::db::isRunInvariant(input);
    });

    if (!readsTheStartAlone) {
        return false;
    }

    llvm::SmallVector<Value> conjuncts;
    collectConjuncts(filter.getMask(), conjuncts);

    return llvm::any_of(conjuncts, [&readsTheStart](Value conjunct) {
        EqOp equality = conjunct.getDefiningOp<EqOp>();
        PropertyEquality property;
        return equality && matchPropertyEquality(equality, property) && readsTheStart(property._read.getInputNodes());
    });
}

// The types each hop of the pattern keeps by a filter of its edges' types, which a later pass
// fuses into the hop
void collectHopTypeChecks(const SeedPattern& pattern, llvm::DenseMap<Operation*, ArrayAttr>& hopTypes) {
    const auto origin = [&pattern](Value column) {
        return patternOrigin(column, pattern);
    };

    for (FilterOp filter : pattern._filters) {
        CheckEdgeTypeConstraint check = filter.getMask().getDefiningOp<CheckEdgeTypeConstraint>();
        Operation* const hop = check ? findTypedHop(check.getEdgeTypeIds(), origin) : nullptr;
        if (hop && isEdgeHop(hop)) {
            hopTypes[hop] = check.getEdgeTypes();
        }
    }
}

// A body the cost walk reaches, with what is known at the op holding it: a label its filter
// checks holds of its own rows alone, not of a sibling body's or of the rows outside it
struct PendingBody {
    Region* _body {nullptr};
    double _runsPerRow {0};
    WalkKnowledge _knowledge;
    bool _walked {false};
};

void handOnCarriedColumns(Region& body, WalkKnowledge& knowledge) {
    if (body.empty()) {
        return;
    }

    for (const BlockArgument argument : body.front().getArguments()) {
        if (const Value carried = carriedColumnOf(argument)) {
            knowledge.handOn(carried, argument);
        }
    }
}

// The rows @param op leaves per row it reads in a body
double estimateBodyRows(Operation* op, const RowEstimator* estimator, WalkKnowledge& knowledge, const CostModelSettings& costModel) {
    FilterOp filter = dyn_cast<FilterOp>(op);
    if (expandsRows(op)) {
        return estimateExpansion(op, estimator, knowledge, costModel)._rows;
    } else if (!estimator) {
        return 1;
    } else if (filter) {
        return estimator->getSelectivity(filter.getMask(), [](Value column) { return column; }, knowledge);
    }

    return estimateRowMultiplier(op, *estimator, knowledge).value_or(1.0);
}

RegionRows countFactorRows(Region& factor, const RowEstimator& estimator, llvm::DenseMap<Operation*, double>& rowsPerKey) {
    const CostModelSettings& costModel = estimator.getCostModel();

    llvm::DenseMap<Region*, RegionRows> regionRows;
    WalkKnowledge knowledge;
    knowledge._rowsPerKey = rowsPerKey;

    const auto columnItself = [](Value column) {
        return column;
    };

    const auto countRows = [&](Operation* op) {
        if (isa<DependentFactor>(op)) {
            return;
        }

        RegionRows nested;
        if (HashJoin join = dyn_cast<HashJoin>(op)) {
            const double leftRows = estimateRegionRows(regionRows.lookup(&join.getLeftFactor()), costModel);
            const double rightRows = estimateRegionRows(regionRows.lookup(&join.getRightFactor()), costModel);
            nested = RegionRows {std::min(leftRows, rightRows), true};
        } else {
            for (Region& region : op->getRegions()) {
                const RegionRows counted = regionRows.lookup(&region);
                nested._rows *= counted._rows;
                nested._countedASource = nested._countedASource || counted._countedASource;
            }
        }

        RegionRows& rows = regionRows[op->getParentRegion()];
        rows._rows *= nested._rows;
        rows._countedASource = rows._countedASource || nested._countedASource;

        if (FilterOp filter = dyn_cast<FilterOp>(op)) {
            rows._rows *= estimator.getSelectivity(filter.getMask(), columnItself, knowledge);
            return;
        }

        AggregateOpInterface aggregate = dyn_cast<AggregateOpInterface>(op);
        if (aggregate && aggregate.getGroupingKeys().empty()) {
            rows = RegionRows {1, true};
            return;
        }

        const std::optional<double> seeded = estimateSourceRows(op, estimator, knowledge);
        if (seeded) {
            rows._countedASource = true;
            rows._rows *= *seeded;
            return;
        }

        const std::optional<double> multiplier = estimateRowMultiplier(op, estimator, knowledge);
        if (multiplier) {
            rows._rows *= *multiplier;
        }
    };

    factor.walk([&](Operation* op) {
        countRows(op);
        knowledge.handOn(op);
    });

    rowsPerKey = knowledge._rowsPerKey;

    return regionRows.lookup(&factor);
}

}

bool mlir::db::collectScanLabels(ArrayAttr labelNames, const ::db::GraphMetadata& metadata, ::db::LabelSet& labels) {
    const ::db::LabelMap& labelMap = metadata.labels();
    bool resolvesEveryLabel = true;
    for (const Attribute labelAttr : labelNames) {
        const StringAttr nameAttr = dyn_cast<StringAttr>(labelAttr);
        if (!nameAttr) {
            continue;
        }

        const llvm::StringRef name = nameAttr.getValue();
        const std::optional<::db::LabelID> label = labelMap.get(std::string_view(name.data(), name.size()));

        if (label) {
            labels.set(*label);
        } else {
            resolvesEveryLabel = false;
        }
    }

    return resolvesEveryLabel;
}

size_t mlir::db::estimateIndexedEdges(ArrayAttr labelNames,
                                      bool indexedByTarget,
                                      const ::db::GraphMetadata& metadata,
                                      const ::db::CardinalityEstimation& estimation) {
    ::db::LabelSet labels;
    if (!collectScanLabels(labelNames, metadata, labels)) {
        return 0;
    } else if (indexedByTarget) {
        return estimation.estimateInEdgeCount(labels);
    }

    return estimation.estimateOutEdgeCount(labels);
}

bool mlir::db::countListElements(Value list, double& count) {
    Operation* const def = list.getDefiningOp();

    if (ConstantOp constant = dyn_cast_or_null<ConstantOp>(def)) {
        const ArrayAttr elements = dyn_cast<ArrayAttr>(constant.getValue());
        if (!elements) {
            return false;
        }

        count = static_cast<double>(elements.size());
        return true;
    } else if (MakeList built = dyn_cast_or_null<MakeList>(def)) {
        count = static_cast<double>(built.getElements().size());
        return true;
    } else if (Range range = dyn_cast_or_null<Range>(def)) {
        const Value stepColumn = range.getStep();
        const std::optional<int64_t> start = literalInteger(range.getStart());
        const std::optional<int64_t> end = literalInteger(range.getEnd());
        const std::optional<int64_t> step = stepColumn ? literalInteger(stepColumn) : std::optional<int64_t>(1);

        const bool countsLiterals = start && end && step && *step != 0;
        if (!countsLiterals) {
            return false;
        }

        const double steps = (static_cast<double>(*end) - static_cast<double>(*start)) / static_cast<double>(*step);

        count = steps < 0 ? 0 : floor(steps) + 1;
        return true;
    }

    return false;
}

double mlir::db::estimateListLength(Value list, const CostModelSettings& costModel) {
    double count = 0;
    if (!countListElements(list, count)) {
        return costModel._uncountableRows;
    }

    return count;
}

void mlir::db::collectEdgeTypes(ArrayAttr names, const ::db::GraphMetadata& metadata, llvm::SmallVectorImpl<::db::EdgeTypeID>& edgeTypes) {
    const ::db::EdgeTypeMap& edgeTypeMap = metadata.edgeTypes();
    for (const Attribute nameAttr : names) {
        const StringAttr name = dyn_cast<StringAttr>(nameAttr);
        if (!name) {
            continue;
        }

        const llvm::StringRef nameRef = name.getValue();
        const std::optional<::db::EdgeTypeID> edgeType = edgeTypeMap.get(std::string_view(nameRef.data(), nameRef.size()));
        if (edgeType && !llvm::is_contained(edgeTypes, *edgeType)) {
            edgeTypes.push_back(*edgeType);
        }
    }
}

Operation* mlir::db::findTypedHop(Value edgeTypes, llvm::function_ref<Value(Value)> nodeOf) {
    Value column = nodeOf(edgeTypes);
    size_t resultIndex = EDGE_TYPES_RESULT;
    if (GetEdgeTypes read = column.getDefiningOp<GetEdgeTypes>()) {
        column = nodeOf(read.getInputEdges());
        resultIndex = EDGE_IDS_RESULT;
    }

    const OpResult result = dyn_cast<OpResult>(column);
    if (!result || result.getResultNumber() != resultIndex) {
        return nullptr;
    }

    Operation* const owner = result.getOwner();
    if (!isEdgeHop(owner) && !isEdgeScan(owner)) {
        return nullptr;
    }

    return owner;
}

Value WalkKnowledge::getBoundNode(Value column) const {
    const Value bound = _boundNodes.lookup(column);
    return bound ? bound : column;
}

void WalkKnowledge::handOn(Operation* op) {
    ColumnCarrierOpInterface carrier = dyn_cast<ColumnCarrierOpInterface>(op);
    if (!carrier) {
        return;
    }

    for (const OpResult result : op->getResults()) {
        if (const Value rowSource = carrier.getRowSource(result)) {
            handOn(rowSource, result);
        }
    }
}

void WalkKnowledge::handOn(Value rowSource, Value column) {
    const auto labels = _labels.find(rowSource);
    if (labels != _labels.end()) {
        const ::db::LabelSet sourceLabels = labels->second;
        _labels[column] = sourceLabels;
    }

    if (Operation* const reachingHop = _reachingHops.lookup(rowSource)) {
        _reachingHops[column] = reachingHop;
    }

    const auto lastSide = _lastSides.find(rowSource);
    if (lastSide != _lastSides.end()) {
        const NodeSide sourceSide = lastSide->second;
        _lastSides[column] = sourceSide;
    }

    const Value boundNode = getBoundNode(rowSource);
    _boundNodes[column] = boundNode;
}

RowEstimator::RowEstimator(const ::db::CardinalityEstimation& estimation, const CostModelSettings& costModel)
    : _metadata(estimation.getMetadata()),
    _estimation(estimation),
    _costModel(costModel),
    _nodeCount(static_cast<double>(_estimation.estimateNodeCount(::db::LabelSet {}))),
    _edgeCount(static_cast<double>(_estimation.estimateEdgeCount()))
{
}

double RowEstimator::getLabelledNodes(const ::db::LabelSet& labels) const {
    if (labels.empty()) {
        return _nodeCount;
    }

    return static_cast<double>(_estimation.estimateNodeCount(labels));
}

double RowEstimator::scanNodes(Value nodes, ArrayAttr labelNames, WalkKnowledge& knowledge) const {
    if (!labelNames) {
        return _nodeCount;
    }

    ::db::LabelSet labels;
    if (!collectScanLabels(labelNames, _metadata, labels)) {
        return 0;
    }

    knowledge._labels[nodes] = labels;

    return getLabelledNodes(labels);
}

double RowEstimator::scanNodesByPropertyValue(ScanNodesByPropertyValue scan, WalkKnowledge& knowledge) const {
    const std::optional<ArrayAttr> labels = scan.getLabels();
    const double scanned = scanNodes(scan.getResult(), labels ? *labels : ArrayAttr(), knowledge);

    const TypedAttr value = scan.getValueAttr();
    const Type element = value ? value.getType() : ::db::declaredColumnElement(scan.getBoundValue());

    const ::db::LabelSet scannedLabels = knowledge._labels.lookup(scan.getResult());
    const ComparedValues values = getPropertyValues(scan.getProperty(), scannedLabels, element, scanned);

    return scanned * values._heldShare * getEqualityShare(values._distinct);
}

double RowEstimator::scanEdges(Operation* scan,
                               ArrayAttr sourceNames,
                               ArrayAttr targetNames,
                               ArrayAttr typeNames,
                               WalkKnowledge& knowledge) const {
    HopEdges edges;
    const bool resolvesSource = !sourceNames || collectScanLabels(sourceNames, _metadata, edges._near);
    const bool resolvesTarget = !targetNames || collectScanLabels(targetNames, _metadata, edges._far);
    if (typeNames) {
        narrowTypes(typeNames, edges);
    }

    const Value sources = scan->getResult(0);
    const Value targets = scan->getResult(EDGE_TARGETS_RESULT);

    knowledge._labels[sources] = edges._near;
    knowledge._labels[targets] = edges._far;
    knowledge._hops[scan] = edges;
    knowledge._reachingHops[targets] = scan;
    knowledge._lastSides[sources] = NodeSide {._hop = scan, ._isOut = true};
    knowledge._lastSides[targets] = NodeSide {._hop = scan, ._isOut = false};

    if (!resolvesSource || !resolvesTarget) {
        return 0;
    }

    return countHopEdges(edges);
}

HopEstimate RowEstimator::walkHop(Operation* hop,
                                  bool walksBackward,
                                  Value from,
                                  Value to,
                                  ArrayAttr keptTypes,
                                  WalkKnowledge& knowledge) const {
    HopEdges edges;
    edges._near = knowledge._labels.lookup(from);
    edges._far = knowledge._labels.lookup(to);
    edges._leavesSource = isReverseHop(hop) == walksBackward;
    edges._walksBoth = isa<GetEdges>(hop);

    bool reachesLabelledNodes = true;
    std::optional<HopEdges> labelTested;
    if (isEdgeHop(hop)) {
        const ArrayAttr hopTypes = hop->getAttrOfType<ArrayAttr>("edge_types");
        const ArrayAttr types = hopTypes ? hopTypes : keptTypes;
        if (types) {
            narrowTypes(types, edges);
        }

        const ArrayAttr reachedLabels = hop->getAttrOfType<ArrayAttr>("labels");
        if (reachedLabels && !walksBackward) {
            labelTested = edges;
            reachesLabelledNodes = collectScanLabels(reachedLabels, _metadata, edges._far);
        }
    }

    HopEdges read;
    read._near = edges._near;
    read._leavesSource = edges._leavesSource;
    read._walksBoth = edges._walksBoth;

    const bool relatesToEarlierHops = isEdgeHop(hop) && !edges._walksBoth;

    double rowsLift = 1;
    double readLift = 1;
    const auto previous = knowledge._lastSides.find(from);
    if (relatesToEarlierHops && previous != knowledge._lastSides.end()) {
        const NodeSide previousSide = previous->second;
        const HopEdges& previousEdges = knowledge._hops.find(previousSide._hop)->second;
        const ::db::DegreeSelection previousDegree = selectionOf(previousEdges, previousSide._isOut);

        rowsLift = getDegreeLift(edges._near, previousDegree, selectionOf(edges, edges._leavesSource));
        readLift = getDegreeLift(edges._near, previousDegree, selectionOf(read, read._leavesSource));
    }

    knowledge._labels[to] = edges._far;
    knowledge._hops[hop] = edges;
    knowledge._reachingHops[to] = hop;

    if (relatesToEarlierHops) {
        knowledge._lastSides[from] = NodeSide {._hop = hop, ._isOut = edges._leavesSource};
        knowledge._lastSides[to] = NodeSide {._hop = hop, ._isOut = !edges._leavesSource};
    } else {
        knowledge._lastSides.erase(from);
        knowledge._lastSides.erase(to);
    }

    const double nodes = getLabelledNodes(edges._near);
    if (nodes == 0) {
        return HopEstimate {};
    }

    HopEstimate estimate;
    estimate._edgesRead = readLift * countHopEdges(read) / nodes;
    if (reachesLabelledNodes) {
        estimate._rows = rowsLift * countHopEdges(edges) / nodes;
    }

    if (labelTested) {
        estimate._labelTestedEdges = rowsLift * countHopEdges(*labelTested) / nodes;
    }

    if (relatesToEarlierHops) {
        const Value near = knowledge.getBoundNode(from);
        const Value far = knowledge.getBoundNode(to);

        knowledge._walkedHops[hop] = WalkedHop {._near = near, ._far = far, ._rows = estimate._rows};
        knowledge._hopsAtNodes[near].push_back(hop);
        knowledge._hopsAtNodes[far].push_back(hop);
    }

    return estimate;
}

double RowEstimator::keepLabelled(ArrayAttr alternatives, Value node, WalkKnowledge& knowledge) const {
    const double kept = shareLabelled(alternatives, node, knowledge);

    ::db::LabelSet shared;
    addSharedLabels(alternatives, shared);
    knowledge._labels[node].merge(shared);

    const auto reaching = knowledge._reachingHops.find(node);
    if (reaching != knowledge._reachingHops.end()) {
        knowledge._hops[reaching->second]._far.merge(shared);
    }

    return kept;
}

double RowEstimator::getSelectivity(Value mask, llvm::function_ref<Value(Value)> nodeOf, WalkKnowledge& knowledge) const {
    llvm::SmallVector<Value, 4> conjuncts;
    collectConjuncts(mask, conjuncts);

    double kept = 1;
    for (const Value conjunct : conjuncts) {
        const LabelCheck check = readLabelCheck(conjunct);
        CheckEdgeTypeConstraint typeCheck = conjunct.getDefiningOp<CheckEdgeTypeConstraint>();

        if (check._alternatives) {
            kept *= keepLabelled(check._alternatives, nodeOf(check._nodes), knowledge);
        } else if (typeCheck) {
            kept *= keepTyped(typeCheck, nodeOf, knowledge);
        } else {
            kept *= getPredicateSelectivity(conjunct, nodeOf, knowledge);
        }
    }

    return kept;
}

double RowEstimator::getPredicateSelectivity(Value predicate, llvm::function_ref<Value(Value)> nodeOf, const WalkKnowledge& knowledge) const {
    llvm::DenseMap<Value, double> kept;
    llvm::SmallVector<Value> pending {predicate};

    while (!pending.empty()) {
        const Value current = pending.back();
        if (kept.count(current)) {
            pending.pop_back();
            continue;
        }

        Operation* const def = current.getDefiningOp();
        if (!isa_and_nonnull<AndOp, OrOp, XorOp, NotOp>(def)) {
            kept[current] = getLeafSelectivity(current, nodeOf, knowledge);
            pending.pop_back();
            continue;
        }

        bool operandsPending = false;
        for (const Value operand : def->getOperands()) {
            if (!kept.count(operand)) {
                pending.push_back(operand);
                operandsPending = true;
            }
        }

        if (operandsPending) {
            continue;
        }

        const double first = kept.lookup(def->getOperand(0));
        const double second = def->getNumOperands() > 1 ? kept.lookup(def->getOperand(1)) : 0;

        if (isa<AndOp>(def)) {
            kept[current] = first * second;
        } else if (isa<OrOp>(def)) {
            kept[current] = first + second - first * second;
        } else if (isa<XorOp>(def)) {
            kept[current] = first + second - 2 * first * second;
        } else {
            kept[current] = std::max(0.0, getNonNullShare(def->getOperand(0), nodeOf, knowledge) - first);
        }

        pending.pop_back();
    }

    return kept.lookup(predicate);
}

RowEstimator::LabelCheck RowEstimator::readLabelCheck(Value predicate) {
    CheckLabelConstraint check = predicate.getDefiningOp<CheckLabelConstraint>();
    if (!check) {
        return {};
    }

    GetNodeLabelSet labelSet = check.getLabelsetIds().getDefiningOp<GetNodeLabelSet>();
    if (!labelSet) {
        return {};
    }

    return LabelCheck {._alternatives = check.getAlternatives(), ._nodes = labelSet.getInputNodes()};
}

void RowEstimator::appendLabels(const ::db::LabelSet& labels, StatisticKey& key) {
    for (const uint64_t word : labels.integers()) {
        key.push_back(word);
    }
}

void RowEstimator::appendDegree(const ::db::DegreeSelection& degree, StatisticKey& key) {
    key.push_back(degree._isOut ? 1 : 0);
    key.push_back(degree._isEveryType ? 1 : 0);
    key.push_back(degree._edgeTypes.size());
    for (const ::db::EdgeTypeID edgeType : degree._edgeTypes) {
        key.push_back(edgeType.getValue());
    }
}

double RowEstimator::countEdges(const ::db::LabelSet& source, const HopEdges& edges, const ::db::LabelSet& target) const {
    StatisticKey key {EDGE_COUNT_KEY};
    appendLabels(source, key);
    appendLabels(target, key);
    appendDegree(selectionOf(edges, true), key);

    const auto [known, isNew] = _statistics.try_emplace(key, 0);
    if (!isNew) {
        return known->second;
    }

    double count = 0;
    if (!edges._isTyped) {
        count = static_cast<double>(_estimation.estimateEdgeCount(source, target));
    } else {
        for (const ::db::EdgeTypeID edgeType : edges._types) {
            count += static_cast<double>(_estimation.estimateEdgeCount(source, edgeType, target));
        }
    }

    known->second = count;

    return count;
}

double RowEstimator::sumDegreeProducts(const ::db::LabelSet& labels,
                                       const ::db::DegreeSelection& first,
                                       const ::db::DegreeSelection& second) const {
    StatisticKey key {DEGREE_PRODUCTS_KEY};
    appendLabels(labels, key);
    appendDegree(first, key);
    appendDegree(second, key);

    const auto [known, isNew] = _statistics.try_emplace(key, 0);
    if (isNew) {
        known->second = static_cast<double>(_estimation.estimateDegreeProducts(labels, first, second));
    }

    return known->second;
}

double RowEstimator::countDistinctNodeValues(const ::db::LabelSet& labels, ::db::PropertyTypeID ptID) const {
    StatisticKey key {DISTINCT_NODE_VALUES_KEY, ptID.getValue()};
    appendLabels(labels, key);

    const auto [known, isNew] = _statistics.try_emplace(key, 0);
    if (isNew) {
        known->second = static_cast<double>(_estimation.estimateDistinctNodeValues(labels, ptID));
    }

    return known->second;
}

double RowEstimator::countNodesWithProperty(const ::db::LabelSet& labels, ::db::PropertyTypeID ptID) const {
    StatisticKey key {NODES_WITH_PROPERTY_KEY, ptID.getValue()};
    appendLabels(labels, key);

    const auto [known, isNew] = _statistics.try_emplace(key, 0);
    if (isNew) {
        known->second = static_cast<double>(_estimation.estimateNodesWithProperty(labels, ptID));
    }

    return known->second;
}

double RowEstimator::countHopEdges(const HopEdges& edges) const {
    const ::db::LabelSet& source = edges._leavesSource ? edges._near : edges._far;
    const ::db::LabelSet& target = edges._leavesSource ? edges._far : edges._near;

    double count = countEdges(source, edges, target);
    if (edges._walksBoth) {
        count += countEdges(target, edges, source);
    }

    return count;
}

::db::DegreeSelection RowEstimator::selectionOf(const HopEdges& edges, bool isOut) {
    return ::db::DegreeSelection {._edgeTypes = edges._types, ._isEveryType = !edges._isTyped, ._isOut = isOut};
}

double RowEstimator::countSelectedEdges(const ::db::LabelSet& labels, const ::db::DegreeSelection& degree) const {
    HopEdges edges;
    edges._near = labels;
    edges._types.assign(degree._edgeTypes.begin(), degree._edgeTypes.end());
    edges._isTyped = !degree._isEveryType;
    edges._leavesSource = degree._isOut;

    return countHopEdges(edges);
}

double RowEstimator::getDegreeLift(const ::db::LabelSet& labels,
                                   const ::db::DegreeSelection& previous,
                                   const ::db::DegreeSelection& next) const {
    // Over an overridden label set, the graph's products would scale the lift by the
    // override's factor: assume uniform degrees unless the products are overridden too.
    const bool isOverridden = _estimation.isOverridden(labels);
    const bool hasOverriddenProducts = isOverridden && _estimation.isDegreeProductsOverridden(labels, previous, next);
    if (isOverridden && !hasOverriddenProducts) {
        return 1;
    }

    const double nodes = getLabelledNodes(labels);
    const double previousEdges = countSelectedEdges(labels, previous);
    const double nextEdges = countSelectedEdges(labels, next);
    if (nodes == 0 || previousEdges == 0 || nextEdges == 0) {
        return 1;
    }

    const double products = sumDegreeProducts(labels, previous, next);

    return (products / previousEdges) / (nextEdges / nodes);
}

void RowEstimator::narrowTypes(ArrayAttr typeNames, HopEdges& edges) const {
    llvm::SmallVector<::db::EdgeTypeID, 2> named;
    collectEdgeTypes(typeNames, _metadata, named);

    if (edges._isTyped) {
        llvm::erase_if(edges._types, [&named](::db::EdgeTypeID edgeType) {
            return !llvm::is_contained(named, edgeType);
        });
    } else {
        edges._types.assign(named.begin(), named.end());
        edges._isTyped = true;
    }
}

void RowEstimator::addSharedLabels(ArrayAttr alternatives, ::db::LabelSet& labels) const {
    llvm::DenseSet<Attribute> sharedNames;
    addSharedLabelNames(alternatives, sharedNames);

    const ::db::LabelMap& labelMap = _metadata.labels();
    for (const Attribute name : sharedNames) {
        const StringAttr nameAttr = dyn_cast<StringAttr>(name);
        if (!nameAttr) {
            continue;
        }

        const llvm::StringRef nameRef = nameAttr.getValue();
        const std::optional<::db::LabelID> label = labelMap.get(std::string_view(nameRef.data(), nameRef.size()));
        if (label) {
            labels.set(*label);
        }
    }
}

double RowEstimator::shareLabelled(ArrayAttr alternatives, const ::db::LabelSet& known) const {
    const double knownNodes = getLabelledNodes(known);
    if (knownNodes == 0) {
        return 0;
    }

    double kept = 0;
    for (const Attribute alternative : alternatives) {
        ::db::LabelSet labels;
        if (collectScanLabels(cast<ArrayAttr>(alternative), _metadata, labels)) {
            labels.merge(known);
            kept += getLabelledNodes(labels);
        }
    }

    return std::min(1.0, kept / knownNodes);
}

double RowEstimator::shareLabelled(ArrayAttr alternatives, Value node, const WalkKnowledge& knowledge) const {
    const auto reaching = knowledge._reachingHops.find(node);
    if (reaching == knowledge._reachingHops.end()) {
        return shareLabelled(alternatives, knowledge._labels.lookup(node));
    }

    const HopEdges& edges = knowledge._hops.find(reaching->second)->second;
    const double walked = countHopEdges(edges);
    if (walked == 0) {
        return 0;
    }

    double kept = 0;
    for (const Attribute alternative : alternatives) {
        HopEdges labelled = edges;
        if (collectScanLabels(cast<ArrayAttr>(alternative), _metadata, labelled._far)) {
            kept += countHopEdges(labelled);
        }
    }

    return std::min(1.0, kept / walked);
}

double RowEstimator::shareTyped(CheckEdgeTypeConstraint check,
                                llvm::function_ref<Value(Value)> nodeOf,
                                const WalkKnowledge& knowledge) const {
    Operation* const hop = findTypedHop(check.getEdgeTypeIds(), nodeOf);
    const auto walkedEdges = hop ? knowledge._hops.find(hop) : knowledge._hops.end();

    HopEdges edges = walkedEdges != knowledge._hops.end() ? walkedEdges->second : HopEdges {};
    const double walked = countHopEdges(edges);
    if (walked == 0) {
        return 0;
    }

    narrowTypes(check.getEdgeTypes(), edges);

    return countHopEdges(edges) / walked;
}

double RowEstimator::keepTyped(CheckEdgeTypeConstraint check,
                               llvm::function_ref<Value(Value)> nodeOf,
                               WalkKnowledge& knowledge) const {
    const double kept = shareTyped(check, nodeOf, knowledge);

    Operation* const hop = findTypedHop(check.getEdgeTypeIds(), nodeOf);
    const auto walkedEdges = hop ? knowledge._hops.find(hop) : knowledge._hops.end();
    if (walkedEdges != knowledge._hops.end()) {
        narrowTypes(check.getEdgeTypes(), walkedEdges->second);
    }

    return kept;
}

double RowEstimator::getEqualityShare(double distinctValues) const {
    return distinctValues >= 1 ? 1 / distinctValues : 1 / _costModel._defaultDistinctValues;
}

RowEstimator::ComparedValues RowEstimator::getPropertyValues(StringRef property, const ::db::LabelSet& labels, Type element, double nodes) const {
    const std::optional<::db::PropertyType> propertyType = _metadata.propTypes().get(std::string_view {property});
    const bool hasStatistics = propertyType && !_estimation.isOverridden(labels);

    if (hasStatistics) {
        const double distinctValues = countDistinctNodeValues(labels, propertyType->_id);
        const double holdingNodes = std::min(countNodesWithProperty(labels, propertyType->_id), nodes);
        if (distinctValues >= 1 && holdingNodes >= 1) {
            return {._distinct = std::min(distinctValues, holdingNodes), ._heldShare = holdingNodes / nodes};
        }
    }

    const bool isBoolean = element && (isa<storage::BoolType>(element) || element.isInteger(1));
    const double defaultValues = isBoolean ? _costModel._booleanDistinctValues : std::min(_costModel._defaultDistinctValues, nodes);

    return {._distinct = defaultValues};
}

RowEstimator::ComparedValues RowEstimator::getComparedValues(Value side, llvm::function_ref<Value(Value)> nodeOf, const WalkKnowledge& knowledge) const {
    const Value entityColumn = comparedEntityColumn(side);
    GetNodeProperties propertyRead = nodeOf(side).getDefiningOp<GetNodeProperties>();

    if (entityColumn && isNodeColumn(entityColumn)) {
        return {._distinct = getLabelledNodes(knowledge._labels.lookup(nodeOf(entityColumn)))};
    } else if (propertyRead) {
        const Value propertyColumn = propertyRead.getResult();
        const ::db::LabelSet labels = knowledge._labels.lookup(nodeOf(propertyRead.getInputNodes()));
        const double nodes = getLabelledNodes(labels);

        return getPropertyValues(propertyRead.getProperty(),
                                 labels,
                                 ::db::declaredColumnElement(propertyColumn),
                                 nodes);
    }

    return {};
}

double RowEstimator::getEqualitySelectivity(Value lhs, Value rhs, llvm::function_ref<Value(Value)> nodeOf, const WalkKnowledge& knowledge) const {
    const Value lhsEntity = comparedEntityColumn(lhs);
    const Value rhsEntity = comparedEntityColumn(rhs);
    const bool comparesNodes = lhsEntity && rhsEntity && isNodeColumn(lhsEntity) && isNodeColumn(rhsEntity);

    if (comparesNodes) {
        const Value first = knowledge.getBoundNode(nodeOf(lhsEntity));
        const Value second = knowledge.getBoundNode(nodeOf(rhsEntity));

        double neighbours = 0;
        if (findSharedNeighbours(first, second, knowledge, neighbours)) {
            return 1 / std::max(1.0, neighbours);
        }
    }

    const ComparedValues lhsValues = getComparedValues(lhs, nodeOf, knowledge);
    const ComparedValues rhsValues = getComparedValues(rhs, nodeOf, knowledge);
    const double heldShare = lhsValues._heldShare * rhsValues._heldShare;

    return heldShare * getEqualityShare(std::max(lhsValues._distinct, rhsValues._distinct));
}

double RowEstimator::getInequalitySelectivity(Value lhs, Value rhs, llvm::function_ref<Value(Value)> nodeOf, const WalkKnowledge& knowledge) const {
    const ComparedValues lhsValues = getComparedValues(lhs, nodeOf, knowledge);
    const ComparedValues rhsValues = getComparedValues(rhs, nodeOf, knowledge);
    const double heldShare = lhsValues._heldShare * rhsValues._heldShare;

    return std::max(0.0, heldShare - getEqualitySelectivity(lhs, rhs, nodeOf, knowledge));
}

bool RowEstimator::findSharedNeighbours(Value first, Value second, const WalkKnowledge& knowledge, double& neighbours) {
    const auto hopsAt = [&knowledge](Value node) {
        const auto hops = knowledge._hopsAtNodes.find(node);
        return hops != knowledge._hopsAtNodes.end() ? llvm::ArrayRef<Operation*>(hops->second) : llvm::ArrayRef<Operation*>();
    };

    bool found = false;
    for (Operation* const firstHop : hopsAt(first)) {
        const WalkedHop& firstEnds = knowledge._walkedHops.find(firstHop)->second;
        const HopEdges& firstEdges = knowledge._hops.find(firstHop)->second;
        const bool firstLeavesShared = firstEnds._far == first;
        const Value shared = firstLeavesShared ? firstEnds._near : firstEnds._far;
        const bool sharedIsFirstSource = firstLeavesShared == firstEdges._leavesSource;

        for (Operation* const secondHop : hopsAt(shared)) {
            const WalkedHop& secondEnds = knowledge._walkedHops.find(secondHop)->second;
            const HopEdges& secondEdges = knowledge._hops.find(secondHop)->second;
            const bool secondLeavesShared = secondEnds._near == shared;
            const Value reached = secondLeavesShared ? secondEnds._far : secondEnds._near;
            const bool sharedIsSecondSource = secondLeavesShared == secondEdges._leavesSource;

            const bool sameEdges = firstEdges._isTyped == secondEdges._isTyped && firstEdges._types == secondEdges._types;
            const bool neighboursOnOneSide = sharedIsFirstSource == sharedIsSecondSource;
            const bool leftByAHop = firstLeavesShared || secondLeavesShared;
            if (secondHop == firstHop || reached != second || !sameEdges || !neighboursOnOneSide || !leftByAHop) {
                continue;
            }

            if (firstLeavesShared) {
                neighbours = std::max(neighbours, firstEnds._rows);
            }

            if (secondLeavesShared) {
                neighbours = std::max(neighbours, secondEnds._rows);
            }

            found = true;
        }
    }

    return found;
}

double RowEstimator::getNonNullShare(Value predicate, llvm::function_ref<Value(Value)> nodeOf, const WalkKnowledge& knowledge) const {
    Operation* const def = predicate.getDefiningOp();

    if (isa_and_nonnull<EqOp, NeqOp>(def)) {
        const double lhsShare = getComparedValues(def->getOperand(0), nodeOf, knowledge)._heldShare;
        const double rhsShare = getComparedValues(def->getOperand(1), nodeOf, knowledge)._heldShare;

        return lhsShare * rhsShare;
    } else if (InOp membership = dyn_cast_or_null<InOp>(def)) {
        return getComparedValues(membership.getLhs(), nodeOf, knowledge)._heldShare;
    }

    return 1;
}

double RowEstimator::getMembershipSelectivity(InOp membership, llvm::function_ref<Value(Value)> nodeOf, const WalkKnowledge& knowledge) const {
    MakeList list = membership.getRhs().getDefiningOp<MakeList>();
    double elements = 0;

    if (list) {
        const double heldShare = getComparedValues(membership.getLhs(), nodeOf, knowledge)._heldShare;

        double missed = 1;
        for (const Value listed : list.getElements()) {
            missed *= 1 - getEqualitySelectivity(membership.getLhs(), listed, nodeOf, knowledge) / heldShare;
        }

        return heldShare * (1 - missed);
    } else if (!countListElements(membership.getRhs(), elements)) {
        return _costModel._membershipSelectivityCeiling;
    }

    const ComparedValues values = getComparedValues(membership.getLhs(), nodeOf, knowledge);
    const double elementShare = values._heldShare * getEqualityShare(values._distinct);

    return std::min(_costModel._membershipSelectivityCeiling, elementShare * elements);
}

double RowEstimator::getLeafSelectivity(Value predicate, llvm::function_ref<Value(Value)> nodeOf, const WalkKnowledge& knowledge) const {
    Operation* const def = predicate.getDefiningOp();

    if (EqOp equality = dyn_cast_or_null<EqOp>(def)) {
        return getEqualitySelectivity(equality.getLhs(), equality.getRhs(), nodeOf, knowledge);
    } else if (NeqOp inequality = dyn_cast_or_null<NeqOp>(def)) {
        return getInequalitySelectivity(inequality.getLhs(), inequality.getRhs(), nodeOf, knowledge);
    } else if (isa_and_nonnull<GtOp, LtOp, GteOp, LteOp>(def)) {
        return _costModel._rangeSelectivity;
    } else if (isa_and_nonnull<StartsWithOp, EndsWithOp, ContainsOp>(def)) {
        return _costModel._stringMatchSelectivity;
    } else if (InOp membership = dyn_cast_or_null<InOp>(def)) {
        return getMembershipSelectivity(membership, nodeOf, knowledge);
    } else if (CheckEdgeTypeConstraint typeCheck = dyn_cast_or_null<CheckEdgeTypeConstraint>(def)) {
        return shareTyped(typeCheck, nodeOf, knowledge);
    } else if (const LabelCheck check = readLabelCheck(predicate); check._alternatives) {
        return shareLabelled(check._alternatives, nodeOf(check._nodes), knowledge);
    }

    return 1;
}

std::optional<double> mlir::db::estimateSourceRows(Operation* op, const RowEstimator& estimator, WalkKnowledge& knowledge) {
    if (ConstScanNodes constScan = dyn_cast<ConstScanNodes>(op)) {
        return estimateListedEntities(constScan.getNodeIDs().size(), constScan.getBoundIDs(), estimator.getCostModel());
    } else if (ConstScanEdges constScan = dyn_cast<ConstScanEdges>(op)) {
        const double listed = estimateListedEntities(constScan.getEdgeIDs().size(), constScan.getBoundIDs(), estimator.getCostModel());
        return constScan.getUndirected() ? 2 * listed : listed;
    } else if (UnwindConst unwind = dyn_cast<UnwindConst>(op)) {
        return static_cast<double>(unwind.getElements().size());
    } else if (ScanNodesByLabel byLabel = dyn_cast<ScanNodesByLabel>(op)) {
        return estimator.scanNodes(byLabel.getResult(), byLabel.getLabels(), knowledge);
    } else if (ScanNodes scan = dyn_cast<ScanNodes>(op)) {
        return estimator.scanNodes(scan.getResult(), ArrayAttr(), knowledge);
    } else if (ScanNodesByPropertyValue byValue = dyn_cast<ScanNodesByPropertyValue>(op)) {
        return estimator.scanNodesByPropertyValue(byValue, knowledge);
    } else if (EdgeScanLabels scanLabels; readEdgeScanLabels(op, scanLabels)) {
        return estimator.scanEdges(op, scanLabels._source, scanLabels._target, ArrayAttr(), knowledge);
    } else if (ScanEdgesByType byType = dyn_cast<ScanEdgesByType>(op)) {
        return estimator.scanEdges(op, ArrayAttr(), ArrayAttr(), byType.getEdgeTypes(), knowledge);
    }

    return std::nullopt;
}

std::optional<double> mlir::db::estimateRowMultiplier(Operation* op, const RowEstimator& estimator, WalkKnowledge& knowledge) {
    if (Unwind unwind = dyn_cast<Unwind>(op)) {
        return estimateListLength(unwind.getSource(), estimator.getCostModel());
    } else if (DependentJoin join = dyn_cast<DependentJoin>(op)) {
        return estimateRowsPerKey(join.getFactorOp(), estimator, knowledge);
    } else if (!isEdgeHop(op)) {
        return std::nullopt;
    }

    return estimateHop(op, estimator, knowledge)._rows;
}

HopEstimate mlir::db::estimateHop(Operation* hop, const RowEstimator& estimator, WalkKnowledge& knowledge) {
    return estimator.walkHop(hop, false, hop->getOperand(0), hop->getResult(hopReachedResult(hop)), ArrayAttr(), knowledge);
}

bool mlir::db::expandsRows(Operation* op) {
    return isEdgeHop(op) || isa<ExplorePaths>(op);
}

HopEstimate mlir::db::estimateExpansion(Operation* op, const RowEstimator* estimator, WalkKnowledge& knowledge, const CostModelSettings& costModel) {
    if (estimator && isEdgeHop(op)) {
        return estimateHop(op, *estimator, knowledge);
    }

    const std::optional<double> multiplier = estimator ? estimateRowMultiplier(op, *estimator, knowledge) : std::nullopt;
    const double rows = multiplier ? *multiplier : costModel._uncountableRows;
    return HopEstimate {._rows = rows, ._edgesRead = rows};
}

double mlir::db::estimateRowCost(Operation* op,
                                 const RowEstimator* estimator,
                                 const WalkKnowledge& knowledge,
                                 const CostModelSettings& costModel,
                                 llvm::DenseMap<Value, bool>& constantColumns) {
    double cost = 0;
    std::deque<PendingBody> bodies;

    const auto costOp = [&](Operation* current, double runsPerRow, const WalkKnowledge& known) {
        const bool computesAColumn = current->getNumResults() != 0;
        if (computesAColumn && ::db::yieldsConstantColumn(current->getResult(0), constantColumns)) {
            return;
        }

        if (computesAColumn) {
            RowCostOpInterface costed = dyn_cast<RowCostOpInterface>(current);
            cost += runsPerRow * (costed ? costed.getRowCost(costModel) : 1.0);
        }

        ElementBodyOpInterface elementBody = dyn_cast<ElementBodyOpInterface>(current);
        const double bodyRunsPerRow = elementBody ? runsPerRow * estimateListLength(elementBody.getElementList(), costModel) : runsPerRow;
        for (Region& region : current->getRegions()) {
            bodies.push_back(PendingBody {._body = &region, ._runsPerRow = bodyRunsPerRow, ._knowledge = known});
        }
    };

    costOp(op, 1.0, knowledge);
    while (!bodies.empty()) {
        PendingBody& pending = bodies.back();
        if (pending._walked) {
            bodies.pop_back();
            continue;
        }

        pending._walked = true;
        WalkKnowledge& bodyKnowledge = pending._knowledge;
        handOnCarriedColumns(*pending._body, bodyKnowledge);

        double rows = pending._runsPerRow;
        for (Operation& nested : pending._body->getOps()) {
            costOp(&nested, rows, bodyKnowledge);
            rows *= estimateBodyRows(&nested, estimator, bodyKnowledge, costModel);
            bodyKnowledge.handOn(&nested);
        }
    }

    return cost;
}

double mlir::db::estimateRowCost(Operation* op, const CostModelSettings& costModel, llvm::DenseMap<Value, bool>& constantColumns) {
    const WalkKnowledge knowledge;
    return estimateRowCost(op, nullptr, knowledge, costModel, constantColumns);
}

double mlir::db::estimateFactorRows(Region& factor, const RowEstimator& estimator) {
    llvm::DenseMap<Operation*, double> rowsPerKey;
    return estimateRegionRows(countFactorRows(factor, estimator, rowsPerKey), estimator.getCostModel());
}

double mlir::db::estimateRowsPerKey(DependentFactor factor, const RowEstimator& estimator, WalkKnowledge& knowledge) {
    Operation* const factorOp = factor.getOperation();
    const auto known = knowledge._rowsPerKey.find(factorOp);
    if (known != knowledge._rowsPerKey.end()) {
        return known->second;
    }

    const double rows = countFactorRows(factor.getBody(), estimator, knowledge._rowsPerKey)._rows;
    knowledge._rowsPerKey[factorOp] = rows;

    return rows;
}

std::optional<double> mlir::db::estimateCountedRows(Value column, const RowEstimator& estimator, WalkKnowledge& knowledge) {
    llvm::SmallVector<Operation*, 8> chain;
    Value current = column;

    while (current) {
        Operation* const op = current.getDefiningOp();
        if (!op) {
            return std::nullopt;
        }

        chain.push_back(op);

        if (FilterOp filter = dyn_cast<FilterOp>(op)) {
            current = filter.getColumnsToFilter().front();
        } else if (isEdgeHop(op)) {
            current = op->getOperand(0);
        } else if (DependentJoin join = dyn_cast<DependentJoin>(op)) {
            current = join.getKeys().front();
        } else {
            current = Value();
        }
    }

    Operation* const source = chain.pop_back_val();
    const std::optional<double> seeded = estimateSourceRows(source, estimator, knowledge);
    if (!seeded) {
        return std::nullopt;
    }

    const auto columnItself = [](Value side) {
        return side;
    };

    double rows = *seeded;
    for (Operation* const op : llvm::reverse(chain)) {
        if (FilterOp filter = dyn_cast<FilterOp>(op)) {
            rows *= estimator.getSelectivity(filter.getMask(), columnItself, knowledge);
        } else if (const std::optional<double> multiplier = estimateRowMultiplier(op, estimator, knowledge)) {
            rows *= *multiplier;
        }

        knowledge.handOn(op);
    }

    return rows;
}

void mlir::db::estimateWalk(const SeedPattern& pattern,
                            Value start,
                            ArrayAttr startLabels,
                            llvm::ArrayRef<WalkEvent> events,
                            const JunctionJoins* joins,
                            const RowEstimator& estimator,
                            WalkEstimate& estimate) {
    const auto nodeOf = [&pattern, joins](Value column) {
        const Value patternColumn = joins ? junctionSource(joins->_junction, climbFilters(column)) : Value();
        return patternOrigin(patternColumn ? patternColumn : column, pattern);
    };

    llvm::DenseMap<Operation*, ArrayAttr> hopTypes;
    collectHopTypeChecks(pattern, hopTypes);

    WalkKnowledge knowledge;
    double rows = estimator.getNodeCount();
    if (startLabels) {
        rows *= estimator.keepLabelled(ArrayAttr::get(startLabels.getContext(), {startLabels}), start, knowledge);
    }

    const bool startsWithFilter = !events.empty() && events.front()._kind == WalkEvent::Kind::Filter;
    const bool scansByPropertyValue = startsWithFilter && fusesIntoScanByPropertyValue(events.front()._filter, start, pattern);

    double cost = scansByPropertyValue ? 0 : rows;
    estimate._startRows = rows;

    double crossedPatternRows = 0;
    double costBeforeCross = 0;
    for (size_t index = 0; index < events.size(); index++) {
        const WalkEvent& event = events[index];
        bool buildsRows = true;

        switch (event._kind) {
            case WalkEvent::Kind::RootLabels: {
                const ArrayAttr rootLabels = cast<ScanNodesByLabel>(pattern._root).getLabels();
                rows *= estimator.keepLabelled(ArrayAttr::get(rootLabels.getContext(), {rootLabels}), pattern._root->getResult(0), knowledge);
            }
            break;
            case WalkEvent::Kind::Filter: {
                FilterOp filter = event._filter;
                rows *= estimator.getSelectivity(filter.getMask(), nodeOf, knowledge);
            }
            break;
            case WalkEvent::Kind::Forward: {
                const PatternStep& step = *event._step;
                const HopEstimate hop = estimator.walkHop(step._op, false, step._from, step._to, hopTypes.lookup(step._op), knowledge);
                cost += rows * hop._edgesRead;
                rows *= hop._rows;
            }
            break;
            case WalkEvent::Kind::Backward: {
                const PatternStep& step = *event._step;
                const HopEstimate hop = estimator.walkHop(step._op, true, step._to, step._from, hopTypes.lookup(step._op), knowledge);
                cost += rows * hop._edgesRead;
                rows *= hop._rows;
            }
            break;
            case WalkEvent::Kind::Cross: {
                estimate._crossesLast = std::all_of(events.begin() + index + 1, events.end(), [](const WalkEvent& next) {
                    return next._kind == WalkEvent::Kind::Join;
                });
                costBeforeCross = cost;

                const bool joinsNext = index + 1 < events.size() && events[index + 1]._kind == WalkEvent::Kind::Join;
                const bool hashes = joinsNext && events[index + 1]._join->_hashes;
                if (hashes) {
                    cost += rows + joins->_crossedRows;
                    buildsRows = false;
                }

                crossedPatternRows = rows;
                rows *= joins->_crossedRows;
            }
            break;
            case WalkEvent::Kind::Join: {
                const JoinConjunct& join = *event._join;
                if (join._equatesKeys) {
                    const double defaultDistinctValues = estimator.getCostModel()._defaultDistinctValues;
                    const double patternKeys = std::min(defaultDistinctValues, crossedPatternRows);
                    const double otherKeys = std::min(defaultDistinctValues, joins->_crossedRows);
                    rows /= std::max({patternKeys, otherKeys, 1.0});
                } else {
                    rows *= estimator.getSelectivity(join._conjunct, nodeOf, knowledge);
                }
            }
            break;
        }

        if (buildsRows) {
            cost += rows;
        }

        if (index == 0 && scansByPropertyValue) {
            estimate._startRows = rows;
        }
    }

    estimate._cost = cost;
    if (estimate._crossesLast) {
        estimate._crossCost = cost - costBeforeCross;
    }
}
