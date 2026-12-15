#include "DBLowering.h"

#include <mlir/IR/Location.h>
#include <type_traits>

#include "mlir/IR/Block.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/Types.h"
#include "mlir/IR/Verifier.h"
#include "llvm/ADT/SetVector.h"

#include "NLChunkTypes.h"
#include "NLOps.h"
#include "DBLoweringChunkTypes.h"
#include "DBLoweringFunctionEmitters.h"
#include "DBLoweringRowFlow.h"

#include "IRConstantColumn.h"
#include "ProcedureManager.h"

#include "views/GraphView.h"

#include "IRException.h"
#include "llvm/Support/Casting.h"

using namespace db;

namespace nl = mlir::nl;
namespace storage = mlir::storage;

namespace {

bool isWithinAnyOf(mlir::Operation* operation, const llvm::SetVector<mlir::Operation*>& operations) {
    for (mlir::Operation* ancestor = operation; ancestor; ancestor = ancestor->getParentOp()) {
        if (operations.contains(ancestor)) {
            return true;
        }
    }

    return false;
}

bool isNestedInAnyOf(mlir::Operation* operation, const llvm::SetVector<mlir::Operation*>& operations) {
    mlir::Operation* const parent = operation->getParentOp();

    return parent && isWithinAnyOf(parent, operations);
}

bool isDefinedWithinAnyOf(mlir::Value value, const llvm::SetVector<mlir::Operation*>& operations) {
    mlir::Operation* const definingOp = value.getDefiningOp();
    mlir::Operation* const definer = definingOp ? definingOp : value.getParentBlock()->getParentOp();

    return isWithinAnyOf(definer, operations);
}

template <typename Key>
void forgetValuesDefinedWithin(const llvm::SetVector<mlir::Operation*>& operations, llvm::DenseMap<Key, mlir::Value>& map) {
    map.remove_if([&operations](const auto& entry) {
        return isDefinedWithinAnyOf(entry.second, operations);
    });
}

void forgetValuesDefinedWithin(const llvm::SetVector<mlir::Operation*>& operations, llvm::StringMap<mlir::Value>& map) {
    for (auto entryIt = map.begin(); entryIt != map.end();) {
        const auto visitedIt = entryIt++;
        if (isDefinedWithinAnyOf(visitedIt->second, operations)) {
            map.erase(visitedIt);
        }
    }
}

// The nl sibling of each db system command. They are copied across one for one -
// same attributes under the same names, each db column result becoming the chunk
// the command fills - so the whole family lowers through one table instead of a
// branch apiece.
const llvm::StringMap<llvm::StringRef> systemCommandSiblings = {
    {mlir::db::LoadGraph::getOperationName(),           nl::LoadGraph::getOperationName()},
    {mlir::db::CreateGraph::getOperationName(),         nl::CreateGraph::getOperationName()},
    {mlir::db::ImportGraph::getOperationName(),         nl::ImportGraph::getOperationName()},
    {mlir::db::ListGraphs::getOperationName(),          nl::ListGraphs::getOperationName()},
    {mlir::db::ListAvailableGraphs::getOperationName(), nl::ListAvailableGraphs::getOperationName()},
    {mlir::db::ChangeCommand::getOperationName(),       nl::ChangeCommand::getOperationName()},
    {mlir::db::CommitChange::getOperationName(),        nl::CommitChange::getOperationName()},
    {mlir::db::LoadCommit::getOperationName(),          nl::LoadCommit::getOperationName()},
    {mlir::db::MergeDataParts::getOperationName(),      nl::MergeDataParts::getOperationName()},
    {mlir::db::S3Connect::getOperationName(),           nl::S3Connect::getOperationName()},
    {mlir::db::S3Transfer::getOperationName(),          nl::S3Transfer::getOperationName()},
    {mlir::db::ShowProcedures::getOperationName(),      nl::ShowProcedures::getOperationName()},
    {mlir::db::InstallExtension::getOperationName(),    nl::InstallExtension::getOperationName()},
    {mlir::db::ShowExtensions::getOperationName(),      nl::ShowExtensions::getOperationName()},
    {mlir::db::CreateVectorIndex::getOperationName(),   nl::CreateVectorIndex::getOperationName()},
    {mlir::db::DeleteVectorIndex::getOperationName(),   nl::DeleteVectorIndex::getOperationName()},
    {mlir::db::ShowVectorIndexes::getOperationName(),   nl::ShowVectorIndexes::getOperationName()},
    {mlir::db::LoadVector::getOperationName(),          nl::LoadVector::getOperationName()},
    {mlir::db::LoadEmbedding::getOperationName(),       nl::LoadEmbedding::getOperationName()},
    {mlir::db::CreatePropertyIndex::getOperationName(), nl::CreatePropertyIndex::getOperationName()},
    {mlir::db::DropIndex::getOperationName(),           nl::DropIndex::getOperationName()},
    {mlir::db::Explain::getOperationName(),             nl::Explain::getOperationName()},
};

}

DBLowering::DBLowering(mlir::MLIRContext* context,
                       const GraphView* view,
                       const ProcedureManager* procedures)
    : _builder(context),
    _view(view),
    _procedures(procedures)
{
    _builder.setListener(&_foldInsertionRecorder);
}

DBLowering::~DBLowering() {
}

DBLowering::FoldInsertionRecorder::FoldInsertionRecorder(llvm::SmallVectorImpl<FoldAttempt*>& foldAttempts)
    : _foldAttempts(foldAttempts)
{
}

DBLowering::FoldInsertionRecorder::~FoldInsertionRecorder() {
}

void DBLowering::FoldInsertionRecorder::notifyOperationInserted(mlir::Operation* operation, mlir::OpBuilder::InsertPoint previous) {
    for (FoldAttempt* attempt : _foldAttempts) {
        attempt->_inserted.insert(operation);
    }
}

mlir::func::FuncOp DBLowering::lower(mlir::func::FuncOp dbFunction, mlir::ModuleOp module) {
    // Check that we didn't failed MLIR verifier
    if (mlir::failed(mlir::verify(dbFunction))) {
        throw IRException("db function failed MLIR verification");
    }

    mlir::Region& dbBody = dbFunction->getRegion(0);
    if (!dbBody.hasOneBlock()) {
        throw IRException("DBLowering expects a db function with a single block");
    }

    mlir::MLIRContext* context = _builder.getContext();
    const mlir::Location loc = _builder.getUnknownLoc();

    // Create nl target function
    llvm::SmallVector<mlir::Type> argumentTypes;
    for (const mlir::BlockArgument argument : dbFunction.getArguments()) {
        argumentTypes.push_back(nl::ChunkType::get(context, columnType(argument)));
    }

    _builder.setInsertionPointToEnd(module.getBody());
    const auto functionType = mlir::FunctionType::get(context, argumentTypes, {});
    auto nlFunction = _builder.create<mlir::func::FuncOp>(loc, dbFunction.getSymName(), functionType);
    if (const mlir::ArrayAttr argumentAttributes = dbFunction.getAllArgAttrs()) {
        nlFunction.setAllArgAttrs(argumentAttributes);
    }
    _entryBlock = nlFunction.addEntryBlock();

    // Create the ReturnOp of the target function right away
    _builder.setInsertionPointToStart(_entryBlock);
    _builder.create<mlir::func::ReturnOp>(loc);

    // Lower each operation of the db function. Top-level scans root their loop
    // in the entry block; a cross product retargets the root per factor.
    _valueMap.clear();
    _propertyTypes.clear();
    _edgeTypeSets.clear();
    _lastHoisted = nullptr;
    _constantColumns.clear();
    _rootBlock = _entryBlock;
    _innermostLoopBody = nullptr;
    _innermostRegionBody = nullptr;
    _innermostCardinality = mlir::Value();
    _limitHandles.clear();
    _loopLimits.clear();
    _optionalMatchLimits.clear();
    _sortTopK.clear();
    _fusedLimits.clear();
    _loweredAhead.clear();
    _blocksHoldingAWrite.clear();
    _dependentBuffers.clear();
    _blockLowering = nullptr;
    _dependentStream = nullptr;
    _buildsRecordMaps = false;
    _keepsRecords = false;
    _laysOutLists = false;
    _namesListsByHandle = false;
    _streamBuffers.clear();

    for (const auto [dbArgument, nlArgument] : llvm::zip_equal(dbFunction.getArguments(), nlFunction.getArguments())) {
        _valueMap[dbArgument] = nlArgument;
    }

    lowerBoundValuesAhead(dbFunction);

    // Find ORDER BY ... LIMIT k: a db.limit capping a db.sort's result fuses into
    // a bounded top-K, so the limit gets no streaming handle and the sort carries
    // the bound. Detect before the limit pre-scan so the fused ones are skipped.
    detectTopKFusion(dbFunction);

    hoistLimitHandles(dbFunction.getBody(), _entryBlock, nullptr);

    const auto lowerFunctionOperation = [this](mlir::Operation& operation) {
        lowerOperation(operation);
    };
    const BlockLowering functionLowering {&dbBody.front(), lowerFunctionOperation, false};
    _blockLowering = &functionLowering;

    for (mlir::Operation& operation : dbBody.front()) {
        lowerOperation(operation);
    }

    _blockLowering = nullptr;

    // Peephole: a terminal LIMIT lowers to an nl.limit_truncate whose only
    // consumer is the nl.output right after it. Fold that pair into a single
    // limit-bearing nl.output, which emits the budgeted prefix off the handle
    // instead of copying it - the copy-free path for a LIMIT that feeds the sink.
    foldTruncatesIntoOutputs(nlFunction);

    // The skip sibling: a terminal SKIP folds its nl.skip_truncate into a
    // skip-bearing nl.output that emits the surviving suffix in place (at an
    // offset) instead of copying it to the front - the copy-free post-skip tail.
    foldSkipTruncatesIntoOutputs(nlFunction);

    foldBroadcastsIntoOutputs(nlFunction);

    eraseUnreadLayouts(nlFunction);

    if (_buildsRecordMaps || _laysOutLists) {
        eraseUnreadValueBuilds(nlFunction);
        eraseUnreadLayouts(nlFunction);
    }

    // Run MLIR verifier on the nlFunction
    if (mlir::failed(mlir::verify(nlFunction))) {
        throw IRException("DBLowering produced an invalid nl function");
    }

    return nlFunction;
}

void DBLowering::lowerOperation(mlir::Operation& operation) {
    if (_loweredAhead.contains(&operation)) {
        return;
    }

    for (const LaidOutOperand& laidOut : llvm::reverse(_laidOutOperands)) {
        _valueMap[laidOut._operand] = laidOut._constantChunk;
    }

    if (readsTheGraphBehindAWrite(operation)) {
        lowerOverReachingRows(operation);
    } else if (computesOnceOverConstants(operation)) {
        lowerOnceOverConstants(operation);
    } else if (computesLazilyOverConstants(operation)) {
        lowerLazilyOverConstants(operation);
    } else if (raisesOverConstants(operation) || readsAKeptValueAlone(operation)) {
        lowerOverReachingRows(operation);
    } else if (readsConstantsAsRows(operation)) {
        lowerWithConstantsLaidOut(operation, rowsReadBy(operation), [this](mlir::Value chunk) {
            return isConstantReadAsRows(chunk);
        });
    } else {
        lowerOperationByKind(operation);
    }

    recordWrite(operation);

    for (const LaidOutOperand& laidOut : _laidOutOperands) {
        _valueMap[laidOut._operand] = laidOut._laidOutChunk;
    }
}

void DBLowering::eraseOp(mlir::Operation* operation) {
    llvm::SetVector<mlir::Operation*> operations;
    operations.insert(operation);

    eraseOps(operations);
}

void DBLowering::eraseOps(const llvm::SetVector<mlir::Operation*>& operations) {
    for (mlir::Operation* operation : operations) {
        forgetErasedValues(operation, _constantColumns);
    }

    forgetValuesDefinedWithin(operations, _valueMap);
    forgetValuesDefinedWithin(operations, _limitHandles);
    forgetValuesDefinedWithin(operations, _propertyTypes);
    forgetValuesDefinedWithin(operations, _edgeTypeSets);
    forgetValuesDefinedWithin(operations, _dependentBuffers);
    forgetValuesDefinedWithin(operations, _dependentBodies);
    forgetValuesDefinedWithin(operations, _dependentChains);

    if (_unspentLimit && isDefinedWithinAnyOf(_unspentLimit, operations)) {
        _unspentLimit = mlir::Value();
    }

    while (_lastHoisted && operations.contains(_lastHoisted)) {
        _lastHoisted = _lastHoisted->getPrevNode();
    }

    const auto isErased = [&operations](mlir::Operation* recorded) {
        return isWithinAnyOf(recorded, operations);
    };

    _loopLimits.remove_if([&isErased](const std::pair<mlir::Operation*, mlir::Operation*>& loopLimit) {
        return isErased(loopLimit.first);
    });

    for (FoldAttempt* attempt : _foldAttempts) {
        attempt->_inserted.remove_if(isErased);
        attempt->_discarded.remove_if(isErased);
    }

    for (mlir::Operation* operation : operations) {
        operation->erase();
    }
}

void DBLowering::eraseUnreadOps(const llvm::SetVector<mlir::Operation*>& discarded) {
    llvm::SetVector<mlir::Operation*> unread;
    llvm::SmallVector<mlir::Operation*, 16> worklist(discarded.begin(), discarded.end());

    while (!worklist.empty()) {
        mlir::Operation* const operation = worklist.pop_back_val();

        const bool everyUserUnread = llvm::all_of(operation->getUsers(), [&unread](mlir::Operation* user) {
            return isWithinAnyOf(user, unread);
        });
        const bool erasable = discarded.contains(operation)
                           && !unread.contains(operation)
                           && everyUserUnread
                           && !isNestedInAnyOf(operation, discarded);
        if (!erasable) {
            continue;
        }

        unread.insert(operation);
        operation->walk([&discarded, &worklist](mlir::Operation* nested) {
            for (const mlir::Value operand : nested->getOperands()) {
                mlir::Operation* const definition = operand.getDefiningOp();
                if (definition && discarded.contains(definition)) {
                    worklist.push_back(definition);
                }
            }
        });
    }

    eraseOps(unread);
}

void DBLowering::lowerOperationByKind(mlir::Operation& operation) {
    storage::AggregateKind aggregateKind {};
    bool aggregateDistinct = false;

    if (mlir::db::ScanNodes scanNodes = mlir::dyn_cast<mlir::db::ScanNodes>(operation)) {
        lowerScanNodes(scanNodes);
    } else if (mlir::db::ScanNodesByLabel scanNodesByLabel = mlir::dyn_cast<mlir::db::ScanNodesByLabel>(operation)) {
        lowerScanNodesByLabel(scanNodesByLabel);
    } else if (mlir::db::ConstScanNodes constScanNodes = mlir::dyn_cast<mlir::db::ConstScanNodes>(operation)) {
        lowerConstScanNodes(constScanNodes);
    } else if (mlir::db::ScanNodesByPropertyValue scanNodesByPropertyValue = mlir::dyn_cast<mlir::db::ScanNodesByPropertyValue>(operation)) {
        lowerScanNodesByPropertyValue(scanNodesByPropertyValue);
    } else if (mlir::db::UnwindConst unwindConst = mlir::dyn_cast<mlir::db::UnwindConst>(operation)) {
        lowerUnwindConst(unwindConst);
    } else if (mlir::db::LoadCSV loadCSV = mlir::dyn_cast<mlir::db::LoadCSV>(operation)) {
        lowerLoadCSV(loadCSV);
    } else if (mlir::db::VectorSearch vectorSearch = mlir::dyn_cast<mlir::db::VectorSearch>(operation)) {
        lowerVectorSearch(vectorSearch);
    } else if (mlir::db::Unwind unwind = mlir::dyn_cast<mlir::db::Unwind>(operation)) {
        lowerUnwind(unwind);
    } else if (mlir::db::UnwindRange unwindRange = mlir::dyn_cast<mlir::db::UnwindRange>(operation)) {
        lowerUnwindRange(unwindRange);
    } else if (mlir::db::UnwindComputed unwindComputed = mlir::dyn_cast<mlir::db::UnwindComputed>(operation)) {
        lowerUnwindComputed(unwindComputed);
    } else if (mlir::db::MakeList makeList = mlir::dyn_cast<mlir::db::MakeList>(operation)) {
        lowerMakeList(makeList);
    } else if (mlir::db::MakeMap makeMap = mlir::dyn_cast<mlir::db::MakeMap>(operation)) {
        lowerMakeMap(makeMap);
    } else if (mlir::db::MergeMaps merge = mlir::dyn_cast<mlir::db::MergeMaps>(operation)) {
        lowerMergeMaps(merge);
    } else if (mlir::db::StaticMapKey mapKey = mlir::dyn_cast<mlir::db::StaticMapKey>(operation)) {
        lowerStaticMapKey(mapKey);
    } else if (mlir::db::DynamicMapKey dynamicMapKey = mlir::dyn_cast<mlir::db::DynamicMapKey>(operation)) {
        lowerDynamicMapKey(dynamicMapKey);
    } else if (mlir::db::ContainerIndex containerIndex = mlir::dyn_cast<mlir::db::ContainerIndex>(operation)) {
        lowerContainerIndex(containerIndex);
    } else if (mlir::db::Range range = mlir::dyn_cast<mlir::db::Range>(operation)) {
        lowerRange(range);
    } else if (mlir::db::Substring substring = mlir::dyn_cast<mlir::db::Substring>(operation)) {
        lowerSubstring(substring);
    } else if (mlir::db::Split split = mlir::dyn_cast<mlir::db::Split>(operation)) {
        lowerSplit(split);
    } else if (mlir::db::Left left = mlir::dyn_cast<mlir::db::Left>(operation)) {
        lowerStringEnd<nl::Left>(left);
    } else if (mlir::db::Right right = mlir::dyn_cast<mlir::db::Right>(operation)) {
        lowerStringEnd<nl::Right>(right);
    } else if (mlir::db::Replace replace = mlir::dyn_cast<mlir::db::Replace>(operation)) {
        lowerReplace(replace);
    } else if (mlir::isa<mlir::db::PointDistance>(operation)) {
        lowerPointFunction<nl::PointDistance>(&operation, _builder.getF64Type());
    } else if (mlir::isa<mlir::db::PointWithinBBox>(operation)) {
        lowerPointFunction<nl::PointWithinBBox>(&operation, _builder.getI1Type());
    } else if (mlir::db::ListSlice listSlice = mlir::dyn_cast<mlir::db::ListSlice>(operation)) {
        lowerListSlice(listSlice);
    } else if (mlir::db::SortMulti sortMulti = mlir::dyn_cast<mlir::db::SortMulti>(operation)) {
        lowerSortMulti(sortMulti);
    } else if (mlir::isa<mlir::db::PercentileCont, mlir::db::PercentileDisc>(operation)) {
        lowerPercentile(&operation);
    } else if (mlir::db::ListComprehension listComprehension = mlir::dyn_cast<mlir::db::ListComprehension>(operation)) {
        lowerListComprehension(listComprehension);
    } else if (mlir::db::ListPredicate listPredicate = mlir::dyn_cast<mlir::db::ListPredicate>(operation)) {
        lowerListPredicate(listPredicate);
    } else if (mlir::db::Reduce reduce = mlir::dyn_cast<mlir::db::Reduce>(operation)) {
        lowerReduce(reduce);
    } else if (mlir::db::AllReduce allReduce = mlir::dyn_cast<mlir::db::AllReduce>(operation)) {
        lowerAllReduce(allReduce);
    } else if (mlir::db::PatternComprehension patternComprehension = mlir::dyn_cast<mlir::db::PatternComprehension>(operation)) {
        lowerPatternComprehension(patternComprehension);
    } else if (mlir::db::ScanEdges scanEdges = mlir::dyn_cast<mlir::db::ScanEdges>(operation)) {
        lowerScanEdges(scanEdges);
    } else if (mlir::db::ConstScanEdges constScanEdges = mlir::dyn_cast<mlir::db::ConstScanEdges>(operation)) {
        lowerConstScanEdges(constScanEdges);
    } else if (mlir::db::ScanEdgesByType scanEdgesByType = mlir::dyn_cast<mlir::db::ScanEdgesByType>(operation)) {
        lowerScanEdgesByType(scanEdgesByType);
    } else if (mlir::db::ScanOutEdgesByLabelSrc scanOutEdgesByLabelSrc = mlir::dyn_cast<mlir::db::ScanOutEdgesByLabelSrc>(operation)) {
        lowerScanOutEdgesByLabelSrc(scanOutEdgesByLabelSrc);
    } else if (mlir::db::ScanInEdgesByLabelTgt scanInEdgesByLabelTgt = mlir::dyn_cast<mlir::db::ScanInEdgesByLabelTgt>(operation)) {
        lowerScanInEdgesByLabelTgt(scanInEdgesByLabelTgt);
    } else if (mlir::db::ScanOutEdgesByLabelTgt scanOutEdgesByLabelTgt = mlir::dyn_cast<mlir::db::ScanOutEdgesByLabelTgt>(operation)) {
        lowerScanOutEdgesByLabelTgt(scanOutEdgesByLabelTgt);
    } else if (mlir::db::ScanInEdgesByLabelSrc scanInEdgesByLabelSrc = mlir::dyn_cast<mlir::db::ScanInEdgesByLabelSrc>(operation)) {
        lowerScanInEdgesByLabelSrc(scanInEdgesByLabelSrc);
    } else if (mlir::db::ScanOutEdgesByLabelSrcTgt scanOutEdgesByLabelSrcTgt = mlir::dyn_cast<mlir::db::ScanOutEdgesByLabelSrcTgt>(operation)) {
        lowerScanOutEdgesByLabelSrcTgt(scanOutEdgesByLabelSrcTgt);
    } else if (mlir::db::ScanInEdgesByLabelSrcTgt scanInEdgesByLabelSrcTgt = mlir::dyn_cast<mlir::db::ScanInEdgesByLabelSrcTgt>(operation)) {
        lowerScanInEdgesByLabelSrcTgt(scanInEdgesByLabelSrcTgt);
    } else if (mlir::db::GetOutEdges getOutEdges = mlir::dyn_cast<mlir::db::GetOutEdges>(operation)) {
        lowerGetOutEdges(getOutEdges);
    } else if (mlir::db::GetInEdges getInEdges = mlir::dyn_cast<mlir::db::GetInEdges>(operation)) {
        lowerGetInEdges(getInEdges);
    } else if (mlir::db::GetEdges getEdges = mlir::dyn_cast<mlir::db::GetEdges>(operation)) {
        lowerGetEdges(getEdges);
    } else if (mlir::db::GetOutEdgesByType getOutEdgesByType = mlir::dyn_cast<mlir::db::GetOutEdgesByType>(operation)) {
        lowerGetOutEdgesByType(getOutEdgesByType);
    } else if (mlir::db::GetInEdgesByType getInEdgesByType = mlir::dyn_cast<mlir::db::GetInEdgesByType>(operation)) {
        lowerGetInEdgesByType(getInEdgesByType);
    } else if (mlir::db::GetOutEdgesByLabel getOutEdgesByLabel = mlir::dyn_cast<mlir::db::GetOutEdgesByLabel>(operation)) {
        lowerGetOutEdgesByLabel(getOutEdgesByLabel);
    } else if (mlir::db::GetInEdgesByLabel getInEdgesByLabel = mlir::dyn_cast<mlir::db::GetInEdgesByLabel>(operation)) {
        lowerGetInEdgesByLabel(getInEdgesByLabel);
    } else if (mlir::db::GetOutEdgesByTypeAndLabel getOutEdgesByTypeAndLabel = mlir::dyn_cast<mlir::db::GetOutEdgesByTypeAndLabel>(operation)) {
        lowerGetOutEdgesByTypeAndLabel(getOutEdgesByTypeAndLabel);
    } else if (mlir::db::GetInEdgesByTypeAndLabel getInEdgesByTypeAndLabel = mlir::dyn_cast<mlir::db::GetInEdgesByTypeAndLabel>(operation)) {
        lowerGetInEdgesByTypeAndLabel(getInEdgesByTypeAndLabel);
    } else if (mlir::db::ExplorePaths explorePaths = mlir::dyn_cast<mlir::db::ExplorePaths>(operation)) {
        lowerExplorePaths(explorePaths);
    } else if (mlir::db::ExpandPath expandPath = mlir::dyn_cast<mlir::db::ExpandPath>(operation)) {
        lowerExpandPath(expandPath);
    } else if (mlir::db::PathLength pathLength = mlir::dyn_cast<mlir::db::PathLength>(operation)) {
        lowerPathLength(pathLength);
    } else if (mlir::db::PathElements pathElements = mlir::dyn_cast<mlir::db::PathElements>(operation)) {
        lowerPathElements(pathElements);
    } else if (mlir::db::MakePath makePath = mlir::dyn_cast<mlir::db::MakePath>(operation)) {
        lowerMakePath(makePath);
    } else if (mlir::db::GetNodeProperties getNodeProperties = mlir::dyn_cast<mlir::db::GetNodeProperties>(operation)) {
        lowerGetNodeProperties(getNodeProperties);
    } else if (mlir::db::GetEdgeProperties getEdgeProperties = mlir::dyn_cast<mlir::db::GetEdgeProperties>(operation)) {
        lowerGetEdgeProperties(getEdgeProperties);
    } else if (mlir::db::GetNodeLabelSet getNodeLabelSet = mlir::dyn_cast<mlir::db::GetNodeLabelSet>(operation)) {
        lowerGetNodeLabelSet(getNodeLabelSet);
    } else if (mlir::db::GetEdgeTypes getEdgeTypes = mlir::dyn_cast<mlir::db::GetEdgeTypes>(operation)) {
        lowerGetEdgeTypes(getEdgeTypes);
    } else if (mlir::db::CheckLabelConstraint checkLabelConstraint = mlir::dyn_cast<mlir::db::CheckLabelConstraint>(operation)) {
        lowerCheckLabelConstraint(checkLabelConstraint);
    } else if (mlir::db::CheckEdgeTypeConstraint checkEdgeTypeConstraint = mlir::dyn_cast<mlir::db::CheckEdgeTypeConstraint>(operation)) {
        lowerCheckEdgeTypeConstraint(checkEdgeTypeConstraint);
    } else if (mlir::db::CreateNode createNode = mlir::dyn_cast<mlir::db::CreateNode>(operation)) {
        lowerCreateNode(createNode);
    } else if (mlir::db::CreateEdge createEdge = mlir::dyn_cast<mlir::db::CreateEdge>(operation)) {
        lowerCreateEdge(createEdge);
    } else if (mlir::db::Merge merge = mlir::dyn_cast<mlir::db::Merge>(operation)) {
        lowerMerge(merge);
    } else if (mlir::db::SetNodeProperty setNodeProperty = mlir::dyn_cast<mlir::db::SetNodeProperty>(operation)) {
        lowerSetNodeProperty(setNodeProperty);
    } else if (mlir::db::SetEdgeProperty setEdgeProperty = mlir::dyn_cast<mlir::db::SetEdgeProperty>(operation)) {
        lowerSetEdgeProperty(setEdgeProperty);
    } else if (mlir::db::SetNodeProperties setNodeProperties = mlir::dyn_cast<mlir::db::SetNodeProperties>(operation)) {
        lowerSetProperties<nl::SetNodeProperties>(setNodeProperties, setNodeProperties.getInputNodes());
    } else if (mlir::db::SetEdgeProperties setEdgeProperties = mlir::dyn_cast<mlir::db::SetEdgeProperties>(operation)) {
        lowerSetProperties<nl::SetEdgeProperties>(setEdgeProperties, setEdgeProperties.getInputEdges());
    } else if (mlir::db::DeleteNode deleteNode = mlir::dyn_cast<mlir::db::DeleteNode>(operation)) {
        lowerDeleteNode(deleteNode);
    } else if (mlir::db::DeleteEdge deleteEdge = mlir::dyn_cast<mlir::db::DeleteEdge>(operation)) {
        lowerDeleteEdge(deleteEdge);
    } else if (mlir::db::CrossProduct crossProduct = mlir::dyn_cast<mlir::db::CrossProduct>(operation)) {
        lowerCrossProduct(crossProduct);
    } else if (mlir::db::HashJoin hashJoin = mlir::dyn_cast<mlir::db::HashJoin>(operation)) {
        lowerHashJoin(hashJoin);
    } else if (mlir::db::DependentJoin dependentJoin = mlir::dyn_cast<mlir::db::DependentJoin>(operation)) {
        lowerDependentJoin(dependentJoin);
    } else if (mlir::db::Union unionOp = mlir::dyn_cast<mlir::db::Union>(operation)) {
        lowerUnion(unionOp);
    } else if (mlir::db::Conditional conditional = mlir::dyn_cast<mlir::db::Conditional>(operation)) {
        lowerConditional(conditional);
    } else if (mlir::db::DistinctSet distinctSet = mlir::dyn_cast<mlir::db::DistinctSet>(operation)) {
        lowerDistinctSet(distinctSet);
    } else if (mlir::db::Materialize materialize = mlir::dyn_cast<mlir::db::Materialize>(operation)) {
        lowerMaterialize(materialize);
    } else if (mlir::db::AllRows allRows = mlir::dyn_cast<mlir::db::AllRows>(operation)) {
        lowerAllRows(allRows);
    } else if (mlir::db::EachRow eachRow = mlir::dyn_cast<mlir::db::EachRow>(operation)) {
        lowerEachRow(eachRow);
    } else if (mlir::db::ScanMaterialized scan = mlir::dyn_cast<mlir::db::ScanMaterialized>(operation)) {
        lowerScanMaterialized(scan);
    } else if (mlir::db::OptionalMatch optionalMatch = mlir::dyn_cast<mlir::db::OptionalMatch>(operation)) {
        lowerOptionalMatch(optionalMatch);
    } else if (mlir::db::CallSubquery callSubquery = mlir::dyn_cast<mlir::db::CallSubquery>(operation)) {
        lowerCallSubquery(callSubquery);
    } else if (mlir::db::ExistsSubquery existsSubquery = mlir::dyn_cast<mlir::db::ExistsSubquery>(operation)) {
        lowerSubqueryExpression<mlir::db::ExistsSubquery, mlir::db::ExistsYield>(existsSubquery);
    } else if (mlir::db::CountSubquery countSubquery = mlir::dyn_cast<mlir::db::CountSubquery>(operation)) {
        lowerSubqueryExpression<mlir::db::CountSubquery, mlir::db::CountSubqueryYield>(countSubquery);
    } else if (mlir::db::CollectSubquery collectSubquery = mlir::dyn_cast<mlir::db::CollectSubquery>(operation)) {
        lowerSubqueryExpression<mlir::db::CollectSubquery, mlir::db::CollectSubqueryYield>(collectSubquery);
    } else if (mlir::db::Limit limit = mlir::dyn_cast<mlir::db::Limit>(operation)) {
        lowerLimit(limit);
    } else if (mlir::db::Skip skip = mlir::dyn_cast<mlir::db::Skip>(operation)) {
        lowerSkip(skip);
    } else if (mlir::db::Sort sort = mlir::dyn_cast<mlir::db::Sort>(operation)) {
        lowerSort(sort);
    } else if (mlir::db::RemoveDuplicates distinct = mlir::dyn_cast<mlir::db::RemoveDuplicates>(operation)) {
        lowerRemoveDuplicates(distinct);
    } else if (mlir::db::Count count = mlir::dyn_cast<mlir::db::Count>(operation)) {
        lowerCount(count);
    } else if (mlir::db::CountScanRows countScanRows = mlir::dyn_cast<mlir::db::CountScanRows>(operation)) {
        lowerCountScanRows(countScanRows);
    } else if (matchOneRowAggregate(&operation, aggregateKind, aggregateDistinct)) {
        lowerAggregate(operation.getOperand(0), operation.getResult(0), aggregateKind, aggregateDistinct);
    } else if (mlir::db::ConstantOp constant = mlir::dyn_cast<mlir::db::ConstantOp>(operation)) {
        lowerConstant(constant);
    } else if (mlir::db::CurrentDateTime currentDateTime = mlir::dyn_cast<mlir::db::CurrentDateTime>(operation)) {
        lowerCurrentDateTime(currentDateTime);
    } else if (mlir::db::BroadcastConstant broadcast = mlir::dyn_cast<mlir::db::BroadcastConstant>(operation)) {
        lowerBroadcastConstant(broadcast);
    } else if (mlir::db::RowConstant rowConstant = mlir::dyn_cast<mlir::db::RowConstant>(operation)) {
        lowerRowConstant(rowConstant);
    } else if (mlir::db::LazyConstant lazy = mlir::dyn_cast<mlir::db::LazyConstant>(operation)) {
        lowerLazyConstant(lazy);
    } else if (mlir::db::ToNullable toNullable = mlir::dyn_cast<mlir::db::ToNullable>(operation)) {
        lowerToNullable(toNullable);
    } else if (mlir::db::CheckedCast checkedCast = mlir::dyn_cast<mlir::db::CheckedCast>(operation)) {
        lowerCheckedCast(checkedCast);
    } else if (mlir::isa<mlir::db::AddOp>(operation)) {
        if (!lowerListJoin(operation)) {
            lowerBinaryOp<nl::Add>(operation, BinaryResultKind::Numeric);
        }
    } else if (mlir::isa<mlir::db::ConcatOp>(operation)) {
        if (!lowerListJoin(operation)) {
            lowerBinaryOp<nl::Concat>(operation, BinaryResultKind::Concat);
        }
    } else if (mlir::isa<mlir::db::ListIndex>(operation)) {
        lowerBinaryOp<nl::ListIndex>(operation, BinaryResultKind::Index);
    } else if (mlir::isa<mlir::db::SubOp>(operation)) {
        lowerBinaryOp<nl::Sub>(operation, BinaryResultKind::Numeric);
    } else if (mlir::isa<mlir::db::MulOp>(operation)) {
        lowerBinaryOp<nl::Mul>(operation, BinaryResultKind::Numeric);
    } else if (mlir::isa<mlir::db::DivOp>(operation)) {
        lowerBinaryOp<nl::Div>(operation, BinaryResultKind::Numeric);
    } else if (mlir::isa<mlir::db::ModOp>(operation)) {
        lowerBinaryOp<nl::Mod>(operation, BinaryResultKind::Numeric);
    } else if (mlir::isa<mlir::db::PowOp>(operation)) {
        lowerBinaryOp<nl::Pow>(operation, BinaryResultKind::Double);
    } else if (mlir::isa<mlir::db::EqOp>(operation)) {
        lowerBinaryOp<nl::Eq>(operation, BinaryResultKind::Comparison);
    } else if (mlir::isa<mlir::db::NeqOp>(operation)) {
        lowerBinaryOp<nl::Neq>(operation, BinaryResultKind::Comparison);
    } else if (mlir::isa<mlir::db::GtOp>(operation)) {
        lowerBinaryOp<nl::Gt>(operation, BinaryResultKind::Comparison);
    } else if (mlir::isa<mlir::db::LtOp>(operation)) {
        lowerBinaryOp<nl::Lt>(operation, BinaryResultKind::Comparison);
    } else if (mlir::isa<mlir::db::GteOp>(operation)) {
        lowerBinaryOp<nl::Gte>(operation, BinaryResultKind::Comparison);
    } else if (mlir::isa<mlir::db::LteOp>(operation)) {
        lowerBinaryOp<nl::Lte>(operation, BinaryResultKind::Comparison);
    } else if (mlir::isa<mlir::db::StartsWithOp>(operation)) {
        lowerBinaryOp<nl::StartsWith>(operation, BinaryResultKind::Boolean);
    } else if (mlir::isa<mlir::db::EndsWithOp>(operation)) {
        lowerBinaryOp<nl::EndsWith>(operation, BinaryResultKind::Boolean);
    } else if (mlir::isa<mlir::db::ContainsOp>(operation)) {
        lowerBinaryOp<nl::Contains>(operation, BinaryResultKind::Boolean);
    } else if (mlir::db::InOp in = mlir::dyn_cast<mlir::db::InOp>(operation)) {
        lowerIn(in);
    } else if (mlir::isa<mlir::db::IndexOf>(operation)) {
        lowerBinaryOp<nl::IndexOf>(operation, BinaryResultKind::Position);
    } else if (mlir::isa<mlir::db::AndOp>(operation)) {
        lowerBinaryOp<nl::And>(operation, BinaryResultKind::Boolean);
    } else if (mlir::isa<mlir::db::OrOp>(operation)) {
        lowerBinaryOp<nl::Or>(operation, BinaryResultKind::Boolean);
    } else if (mlir::isa<mlir::db::XorOp>(operation)) {
        lowerBinaryOp<nl::Xor>(operation, BinaryResultKind::Boolean);
    } else if (mlir::db::NotOp notOp = mlir::dyn_cast<mlir::db::NotOp>(operation)) {
        lowerNot(notOp);
    } else if (mlir::db::IsNullOp isNull = mlir::dyn_cast<mlir::db::IsNullOp>(operation)) {
        lowerNullTest<nl::IsNull>(isNull.getOperand(), isNull.getResult());
    } else if (mlir::db::IsNotNullOp isNotNull = mlir::dyn_cast<mlir::db::IsNotNullOp>(operation)) {
        lowerNullTest<nl::IsNotNull>(isNotNull.getOperand(), isNotNull.getResult());
    } else if (mlir::db::Case caseOp = mlir::dyn_cast<mlir::db::Case>(operation)) {
        lowerCase(caseOp);
    } else if (mlir::db::LazyCase lazyCase = mlir::dyn_cast<mlir::db::LazyCase>(operation)) {
        lowerLazyCase(lazyCase);
    } else if (mlir::db::Coalesce coalesce = mlir::dyn_cast<mlir::db::Coalesce>(operation)) {
        lowerCoalesce(coalesce);
    } else if (mlir::db::FilterOp filter = mlir::dyn_cast<mlir::db::FilterOp>(operation)) {
        lowerFilter(filter);
    } else if (mlir::db::FetchNodes fetch = mlir::dyn_cast<mlir::db::FetchNodes>(operation)) {
        lowerFetchNodes(fetch);
    } else if (mlir::db::FetchEdges fetch = mlir::dyn_cast<mlir::db::FetchEdges>(operation)) {
        lowerFetchEdges(fetch);
    } else if (mlir::db::EntityIDOf entityIDOf = mlir::dyn_cast<mlir::db::EntityIDOf>(operation)) {
        lowerEntityIDOf(entityIDOf);
    } else if (mlir::db::GroupAggregate groupAggregate = mlir::dyn_cast<mlir::db::GroupAggregate>(operation)) {
        lowerGroupAggregate(groupAggregate);
    } else if (mlir::db::Collect collect = mlir::dyn_cast<mlir::db::Collect>(operation)) {
        lowerCollect(collect);
    } else if (mlir::db::UnwindCollect unwindCollect = mlir::dyn_cast<mlir::db::UnwindCollect>(operation)) {
        lowerUnwindCollect(unwindCollect);
    } else if (mlir::db::ShortestPath shortestPath = mlir::dyn_cast<mlir::db::ShortestPath>(operation)) {
        lowerShortestPath(shortestPath);
    } else if (mlir::db::CallProcedure call = mlir::dyn_cast<mlir::db::CallProcedure>(operation)) {
        lowerCallProcedure(call);
    } else if (mlir::db::Output output = mlir::dyn_cast<mlir::db::Output>(operation)) {
        lowerOutput(output);
    } else if (mlir::isa<mlir::db::Head, mlir::db::Last>(operation)) {
        lowerHeadOrLast(operation);
    } else if (lookupUnaryFunctionLowering(operation)) {
        lowerUnaryFunction(&operation);
    } else if (lookupBinaryFunctionLowering(operation)) {
        lowerBinaryFunction(&operation);
    } else if (mlir::isa<mlir::func::ReturnOp>(operation)) {
        // We already added a ReturnOp to the nl function
    } else if (mlir::isa<mlir::db::DependentFactor>(operation)) {
        // The first join of the factor lowers its body
    } else if (!lowerSystemCommand(operation)) {
        throw IRException("DBLowering cannot lower operation '"
                          + operation.getName().getStringRef().str() + "'");
    }
}

bool DBLowering::lowerSystemCommand(mlir::Operation& operation) {
    const auto siblingIt = systemCommandSiblings.find(operation.getName().getStringRef());
    if (siblingIt == systemCommandSiblings.end()) {
        return false;
    }

    // A system command reads no column, so nothing constrains where it sits, and it
    // opens no loop: it materializes its whole (small) result table in one step at
    // function scope, the way nl.count_result materializes its single row.
    setInsertionInto(_entryBlock);

    mlir::MLIRContext* const context = _builder.getContext();

    mlir::OperationState state(_builder.getUnknownLoc(), siblingIt->second);
    state.addAttributes(operation.getAttrs());

    for (const mlir::Value result : operation.getResults()) {
        const mlir::db::ColumnType columnType = mlir::cast<mlir::db::ColumnType>(result.getType());
        state.addTypes(nl::ChunkType::get(context, columnType.getType()));
    }

    mlir::Operation* const nlOperation = _builder.create(state);

    for (size_t resultIndex = 0; resultIndex < operation.getNumResults(); resultIndex++) {
        _valueMap[operation.getResult(resultIndex)] = nlOperation->getResult(resultIndex);
    }

    return true;
}

template <typename NLStringEndOp, typename StringEndOp>
void DBLowering::lowerStringEnd(StringEndOp stringEnd) {
    const mlir::Type stringChunkType = mapValue(stringEnd.getString()).getType();
    const bool stringMayBeNull = mayHoldANull(stringChunkType);

    llvm::SmallVector<mlir::Value, 2> arguments;
    containerCellChunks(stringEnd->getOperands(), arguments);

    mlir::MLIRContext* const context = _builder.getContext();
    const mlir::Type stringType = storage::StringType::get(context);
    const mlir::Type resultElement = stringMayBeNull ? storage::NullableType::get(context, stringType) : stringType;
    const nl::ChunkType resultType = nl::ChunkType::get(context, resultElement);

    setInsertionForNaryOp(arguments);

    NLStringEndOp ends = _builder.create<NLStringEndOp>(_builder.getUnknownLoc(),
                                                        resultType,
                                                        arguments[0],
                                                        arguments[1]);

    _valueMap[stringEnd.getResult()] = ends.getResult();
}

// Two points in different CRSs have no distance and no box, so the result is nullable
// whatever its arguments are
template <typename NLOp>
void DBLowering::lowerPointFunction(mlir::Operation* operation, mlir::Type valueType) {
    llvm::SmallVector<mlir::Value, 3> arguments;
    containerCellChunks(operation->getOperands(), arguments);

    mlir::MLIRContext* const context = _builder.getContext();
    const nl::ChunkType resultType = nl::ChunkType::get(context, storage::NullableType::get(context, valueType));

    setInsertionForNaryOp(arguments);

    NLOp lowered = _builder.create<NLOp>(_builder.getUnknownLoc(), mlir::TypeRange {resultType}, arguments);

    _valueMap[operation->getResult(0)] = lowered.getResult();
}

template <typename SubqueryOp, typename YieldOp>
void DBLowering::lowerSubqueryExpression(SubqueryOp subquery) {
    constexpr bool countsRows = std::is_same_v<SubqueryOp, mlir::db::CountSubquery>;
    constexpr bool collectsValues = std::is_same_v<SubqueryOp, mlir::db::CollectSubquery>;

    const mlir::Location loc = _builder.getUnknownLoc();
    mlir::MLIRContext* const context = _builder.getContext();

    llvm::SmallVector<mlir::Value, 4> inputChunks;
    for (const mlir::Value column : subquery.getInputColumns()) {
        inputChunks.push_back(mapValue(column));
    }

    // The step the accumulator covers is the one binding the columns the subquery answers
    // for, so it is emptied once per chunk of them - and the body's nest and the read of
    // the answers both go there, the read after the nest.
    mlir::Block* const stepBlock = deepestOwnerBlock(inputChunks, _rootBlock);

    // The subquery answers once for each row of the column it states it is sized by. With
    // none, every input holds one value for every row, and it answers once for them all.
    const mlir::Value cardinalityColumn = subquery.getCardinalityColumn();
    const mlir::Value cardinality = cardinalityColumn ? mapValue(cardinalityColumn) : mlir::Value();

    llvm::SmallVector<mlir::Value, 1> cardinalityChunks;
    if (cardinality) {
        cardinalityChunks.push_back(cardinality);
    }

    setInsertionInto(stepBlock);

    mlir::Value state;
    mlir::Value tag;

    if constexpr (collectsValues) {
        nl::RowListsBuffer buffer = _builder.create<nl::RowListsBuffer>(loc, cardinality);
        state = buffer.getState();
        tag = buffer.getTag();
    } else if constexpr (countsRows) {
        nl::CountSubqueryBuffer buffer = _builder.create<nl::CountSubqueryBuffer>(loc, cardinalityChunks);
        state = buffer.getState();
        tag = buffer.getTag();
    } else {
        nl::ExistsBuffer buffer = _builder.create<nl::ExistsBuffer>(loc, cardinalityChunks);
        state = buffer.getState();
        tag = buffer.getTag();
    }

    // A body run one row at a time is handed the step's rows a row at a time, each with its
    // tag, so what it holds is answered for under that row and the answers are read over the
    // whole step. An input holding one value for every row is handed to it as it is. A body
    // carrying the scope, and one over the single empty row, run in the step block as they
    // otherwise would.
    const bool bodyRunsPerRow = runsPerRow(subquery);
    const bool perRow = bodyRunsPerRow && cardinality;

    mlir::Block* bodyRoot = stepBlock;
    llvm::SmallVector<mlir::Value, 4> bodyChunks(inputChunks.begin(), inputChunks.end());
    mlir::Value rowTag;

    if (perRow) {
        llvm::SmallVector<mlir::Value, 4> rowChunks;
        for (const mlir::Value chunk : inputChunks) {
            if (!yieldsConstantColumn(chunk, _constantColumns)) {
                rowChunks.push_back(chunk);
            }
        }

        rowChunks.push_back(tag);

        nl::EachRow eachRow = _builder.create<nl::EachRow>(loc, rowChunks);
        nl::For rowLoop = _builder.create<nl::For>(loc, eachRow.getResult(), mlir::Value());
        bodyRoot = rowLoop.getBody();

        unsigned rowArgument = 0;
        for (mlir::Value& chunk : bodyChunks) {
            if (!yieldsConstantColumn(chunk, _constantColumns)) {
                chunk = bodyRoot->getArgument(rowArgument);
                rowArgument++;
            }
        }

        rowTag = bodyRoot->getArgument(rowArgument);
    }

    // The body reads this step's rows through its block arguments, and the row tag through
    // the trailing one; a body run per row, or with nothing to join onto, takes no tag.
    mlir::Region& body = subquery.getBody();
    mlir::Block& bodyBlock = body.front();
    for (size_t inputIndex = 0; inputIndex < bodyChunks.size(); inputIndex++) {
        _valueMap[bodyBlock.getArgument(static_cast<unsigned>(inputIndex))] = bodyChunks[inputIndex];
    }

    if (bodyBlock.getNumArguments() > inputChunks.size()) {
        _valueMap[bodyBlock.getArgument(static_cast<unsigned>(inputChunks.size()))] = tag;
    }

    if (bodyRunsPerRow) {
        hoistLimitHandles(body, bodyRoot, subquery);
    }

    // A dataflow of its own, rooted where the accumulator sits so its loops nest inside
    // this step; the caller's root and innermost loop are restored once it is lowered.
    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = bodyRoot;
    _innermostLoopBody = nullptr;
    _innermostCardinality = mlir::Value();

    for (mlir::Operation& operation : bodyBlock.without_terminator()) {
        lowerOperation(operation);
    }

    YieldOp yield = mlir::cast<YieldOp>(bodyBlock.getTerminator());

    llvm::SmallVector<mlir::Value, 4> heldChunks;
    for (const mlir::Value column : yield.getColumns()) {
        heldChunks.push_back(mapValue(column));
    }

    mlir::Value heldTag;
    if (const mlir::Value yieldedTag = yield.getTag()) {
        heldTag = mapValue(yieldedTag);
    }

    // A constant holds one cell standing for every row the body produced, so an untagged
    // body is answered off a chunk that carries those rows, where one does
    mlir::Value heldRows;
    if (!heldTag) {
        heldRows = cardinalityDriver(heldChunks);
        if (!heldRows) {
            heldRows = heldChunks.front();
        }
    }

    // The answer is taken where the body left its rows - its innermost loop body - which is
    // the deepest block the tag or the rows it holds are bound in.
    llvm::SmallVector<mlir::Value, 4> answeredChunks = heldChunks;
    answeredChunks.push_back(heldTag ? heldTag : heldRows);

    mlir::Value collectedValue;
    if constexpr (collectsValues) {
        collectedValue = rowListsValueChunk(mapValue(yield.getValue()), heldTag ? heldTag : heldRows);
        answeredChunks.push_back(collectedValue);
    }

    setInsertionInto(deepestOwnerBlock(answeredChunks, bodyRoot));

    if constexpr (collectsValues) {
        _builder.create<nl::RowListsCollect>(loc, state, heldTag, rowTag, collectedValue);
    } else if constexpr (countsRows) {
        _builder.create<nl::CountSubqueryTally>(loc, state, heldTag, rowTag, heldRows);
    } else {
        llvm::SmallVector<mlir::Value, 1> markedRows;
        if (heldRows) {
            markedRows.push_back(heldRows);
        }

        _builder.create<nl::ExistsMark>(loc, state, heldTag, rowTag, markedRows);
    }

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;

    setInsertionInto(stepBlock);

    mlir::Value answer;

    if constexpr (collectsValues) {
        const mlir::Type listType = storage::ListType::get(context, listedElementType(context, collectedValue));
        const nl::ChunkType listChunk = nl::ChunkType::get(context, listType);

        nl::RowListsResult result = _builder.create<nl::RowListsResult>(loc, listChunk, state, cardinality);
        answer = result.getResult();
    } else if constexpr (countsRows) {
        nl::CountSubqueryResult result = _builder.create<nl::CountSubqueryResult>(loc, state, cardinality);
        answer = result.getResult();
    } else {
        const nl::ChunkType boolChunk = nl::ChunkType::get(context, mlir::storage::BoolType::get(context));

        nl::ExistsResult result = _builder.create<nl::ExistsResult>(loc, boolChunk, state, cardinality);
        answer = result.getResult();
    }

    _valueMap[subquery.getResult()] = cardinality ? answer : rowAsConstant(answer);
}

mlir::Type DBLowering::columnType(mlir::Value column) {
    return mlir::cast<mlir::db::ColumnType>(column.getType()).getType();
}

template <typename NLSetProperties, typename DBSetProperties>
void DBLowering::lowerSetProperties(DBSetProperties setProperties, mlir::Value input) {
    const mlir::Location loc = _builder.getUnknownLoc();
    const mlir::Value inputChunk = mapValue(input);
    const mlir::Value valueChunk = mapValue(setProperties.getValue());

    setWriteInsertion(inputChunk, valueChunk);

    _builder.create<NLSetProperties>(loc,
                                     inputChunk,
                                     valueChunk,
                                     mapOptionalMask(setProperties.getPending()),
                                     mapOptionalMask(setProperties.getRows()),
                                     setProperties.getAllPending(),
                                     setProperties.getReplaces(),
                                     setProperties.getCreatedTypesAttr());
}

template <typename NLOp>
void DBLowering::lowerBinaryOp(mlir::Operation& op, BinaryResultKind kind) {
    mlir::Value lhsChunk = mapValue(op.getOperand(0));
    mlir::Value rhsChunk = mapValue(op.getOperand(1));

    const mlir::Type lhsChunkType = lhsChunk.getType();
    const mlir::Type rhsChunkType = rhsChunk.getType();

    const bool readsScalarOperands = kind != BinaryResultKind::Index
                                  && kind != BinaryResultKind::Membership
                                  && kind != BinaryResultKind::Position;

    const bool lhsReadsItsOwnNull = mayHoldANull(lhsChunkType);
    const bool rhsReadsItsOwnNull = mayHoldANull(rhsChunkType);

    const bool nullAgainstRhs = readsScalarOperands
                             && isUntypedNullChunk(rhsChunkType)
                             && !lhsReadsItsOwnNull;

    const bool nullAgainstLhs = readsScalarOperands
                             && isUntypedNullChunk(lhsChunkType)
                             && !rhsReadsItsOwnNull;

    // The null literal meets kernels reading a nullable column on its other side, as a
    // logical operator takes it as an unknown truth value
    if (nullAgainstRhs) {
        lhsChunk = nullableValueChunk(lhsChunk);
    } else if (nullAgainstLhs) {
        rhsChunk = nullableValueChunk(rhsChunk);
    }

    // AND, OR and XOR read a cell's truth value against a nullable boolean
    constexpr bool CONNECTS_TRUTH_VALUES = std::is_same_v<NLOp, nl::And>
                                      || std::is_same_v<NLOp, nl::Or>
                                      || std::is_same_v<NLOp, nl::Xor>;

    if constexpr (CONNECTS_TRUTH_VALUES) {
        const bool lhsHoldsCells = isTaggedCellChunk(lhsChunkType);
        const bool rhsHoldsCells = isTaggedCellChunk(rhsChunkType);

        if (lhsHoldsCells && !rhsHoldsCells && !isUntypedNullChunk(rhsChunkType)) {
            rhsChunk = nullableValueChunk(rhsChunk);
        } else if (rhsHoldsCells && !lhsHoldsCells && !isUntypedNullChunk(lhsChunkType)) {
            lhsChunk = nullableValueChunk(lhsChunk);
        }
    }

    if constexpr (CONNECTS_TRUTH_VALUES) {
        lhsChunk = laidOutNullAs(lhsChunk, _builder.getI1Type());
        rhsChunk = laidOutNullAs(rhsChunk, _builder.getI1Type());
    } else if (readsScalarOperands) {
        const mlir::Type lhsElement = chunkValueElement(_builder, lhsChunk.getType());
        const mlir::Type rhsElement = chunkValueElement(_builder, rhsChunk.getType());

        lhsChunk = laidOutNullAs(lhsChunk, rhsElement);
        rhsChunk = laidOutNullAs(rhsChunk, lhsElement);
    }

    const mlir::Type resultElement = binaryResultElement(kind, lhsChunk.getType(), rhsChunk.getType());
    const nl::ChunkType resultType = nl::ChunkType::get(_builder.getContext(), resultElement);

    setInsertionForBinaryOp(lhsChunk, rhsChunk);

    NLOp nlOp = _builder.create<NLOp>(_builder.getUnknownLoc(), resultType, lhsChunk, rhsChunk);
    _valueMap[op.getResult(0)] = nlOp.getResult();
}

void DBLowering::lowerIn(mlir::db::InOp in) {
    const mlir::Value valueChunk = mapValue(in.getLhs());
    const mlir::Value list = laidOutConstant(mapValue(in.getRhs()));

    const bool looksUpRows = !yieldsConstantColumn(valueChunk, _constantColumns);
    const bool holdsOneList = list && isListChunk(list.getType());

    if (!looksUpRows || !holdsOneList) {
        lowerBinaryOp<nl::In>(*in.getOperation(), BinaryResultKind::Membership);
        return;
    }

    const mlir::Value table = buildMembershipTable(list);

    const mlir::Type resultElement = binaryResultElement(BinaryResultKind::Membership, valueChunk.getType(), list.getType());
    const nl::ChunkType resultType = nl::ChunkType::get(_builder.getContext(), resultElement);

    setInsertionForBinaryOp(valueChunk, table);

    nl::InTable lookup = _builder.create<nl::InTable>(_builder.getUnknownLoc(), resultType, valueChunk, table);
    _valueMap[in.getResult()] = lookup.getResult();
}

mlir::Value DBLowering::buildMembershipTable(mlir::Value listChunk) {
    mlir::Operation* const definition = listChunk.getDefiningOp();

    if (nl::LazySlot listSlot = mlir::dyn_cast_or_null<nl::LazySlot>(definition)) {
        nl::LazyFill tableFill = openLazyFill({listChunk}, listSlot.getFill(), 1);
        nl::MembershipTable table = _builder.create<nl::MembershipTable>(_builder.getUnknownLoc(), listChunk);
        closeLazyFill(tableFill, {table.getTable()});

        return tableFill.getSlot().getValues().front();
    } else if (definition) {
        _builder.setInsertionPointAfter(definition);
    } else {
        _builder.setInsertionPointToStart(ownerBlock(listChunk));
    }

    nl::MembershipTable table = _builder.create<nl::MembershipTable>(_builder.getUnknownLoc(), listChunk);

    return table.getTable();
}

template <typename NLOp>
void DBLowering::lowerNullTest(mlir::Value operand, mlir::Value result) {
    const mlir::Value operandChunk = mapValue(operand);

    mlir::MLIRContext* const context = _builder.getContext();
    const nl::ChunkType resultType = nl::ChunkType::get(context, storage::BoolType::get(context));

    setInsertionForUnaryOp(operandChunk);

    NLOp test = _builder.create<NLOp>(_builder.getUnknownLoc(), resultType, operandChunk);
    _valueMap[result] = test.getResult();
}

mlir::Value DBLowering::mapValue(mlir::Value dbValue) {
    const mlir::Value chunk = walkedValue(dbValue);
    const bool namesRecordsByHandle = _keepsRecords && nl::namesRecordsByHandle(chunk.getType());

    return namesRecordsByHandle ? recordMapsChunk(chunk) : chunk;
}

mlir::Value DBLowering::walkedValue(mlir::Value dbValue) {
    const mlir::Value chunk = carriedValue(dbValue);
    const bool holdsListHandles = _namesListsByHandle && nl::holdsListHandles(chunk.getType());

    return holdsListHandles ? listViewsChunk(chunk) : chunk;
}

mlir::Value DBLowering::movedValue(mlir::Value dbValue) {
    const mlir::Value chunk = carriedValue(dbValue);
    const bool namesRecordsByHandle = _keepsRecords && nl::namesRecordsByHandle(chunk.getType());

    return namesRecordsByHandle ? recordMapsChunk(chunk) : chunk;
}

mlir::Value DBLowering::carriedValue(mlir::Value dbValue) const {
    const auto slotIt = _valueMap.find(dbValue);
    if (slotIt == _valueMap.end()) {
        throw IRException("db column used before the operation that produces it");
    }

    return slotIt->second;
}

mlir::Value DBLowering::recordMapsChunk(mlir::Value handles) {
    for (mlir::Operation* const user : handles.getUsers()) {
        if (nl::RecordToMap built = mlir::dyn_cast<nl::RecordToMap>(user)) {
            return built.getResult();
        }
    }

    mlir::OpBuilder::InsertionGuard guard(_builder);

    // The maps are built row by row, so handles holding one value for every row are read
    // over the one row they stand for, and the maps of that row are that constant's
    const mlir::Value rows = rowsOfConstant(handles);

    _builder.setInsertionPointAfterValue(rows);

    const mlir::Type mapsType = nl::RecordToMap::mapChunkType(rows.getType());
    const mlir::Value maps = _builder.create<nl::RecordToMap>(_builder.getUnknownLoc(), mapsType, rows).getResult();
    _buildsRecordMaps = true;

    return rows == handles ? maps : rowAsConstant(maps);
}

mlir::Value DBLowering::listViewsChunk(mlir::Value handles) {
    for (mlir::Operation* const user : handles.getUsers()) {
        if (nl::LayOutLists laidOut = mlir::dyn_cast<nl::LayOutLists>(user)) {
            return laidOut.getResult();
        }
    }

    mlir::OpBuilder::InsertionGuard guard(_builder);
    _builder.setInsertionPointAfterValue(handles);

    nl::LayOutLists laidOut = _builder.create<nl::LayOutLists>(_builder.getUnknownLoc(), handles);
    _laysOutLists = true;

    return laidOut.getResult();
}

mlir::Value DBLowering::listRefsChunk(mlir::Value lists) {
    mlir::OpBuilder::InsertionGuard guard(_builder);
    _builder.setInsertionPointAfterValue(lists);

    nl::ListRefs handles = _builder.create<nl::ListRefs>(_builder.getUnknownLoc(), lists);
    _namesListsByHandle = true;

    return handles.getResult();
}

void DBLowering::eraseUnreadValueBuilds(mlir::func::FuncOp nlFunction) {
    llvm::SetVector<mlir::Operation*> unread;
    nlFunction.walk([&unread](mlir::Operation* operation) {
        const bool buildsValues = mlir::isa<nl::MakeMap, nl::RecordToMap, nl::LayOutLists>(operation);
        if (buildsValues && operation->use_empty()) {
            unread.insert(operation);
        }
    });

    eraseOps(unread);
}
