#include "NLOps.h"

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallVector.h"

#include "IRViewSource.h"
#include "NLChunkTypes.h"
#include "NullLiteralType.h"

using namespace mlir;
using namespace mlir::nl;

namespace storage = mlir::storage;

namespace {

bool holdsAnyCells(Type chunkType) {
    return isa<storage::AnyType>(cast<ChunkType>(chunkType).getElementType());
}

bool holdsEntityIDs(Type chunkType) {
    const Type element = cast<ChunkType>(chunkType).getElementType();
    return isa<storage::NodeIDType, storage::EdgeIDType>(element);
}

size_t chunkCountOf(Value iterator) {
    return cast<IteratorType>(iterator.getType()).getChunkTypes().size();
}

void setOperandSource(Value operand, db::ViewSource& source) {
    source.setOperands();
    source.addValue(operand);
}

// The carried columns come back as the last positions of a loop's chunks or an op's results:
// each one views the column it carries
void setCarriedSource(size_t position, size_t positionCount, OperandRange carried, db::ViewSource& source) {
    const size_t firstCarried = positionCount - carried.size();
    if (position < firstCarried) {
        source.setItself();
        return;
    }

    setOperandSource(carried[position - firstCarried], source);
}

void setResultOfColumn(Value result, OperandRange columns, db::ViewSource& source) {
    setOperandSource(columns[cast<OpResult>(result).getResultNumber()], source);
}

void setCaseSource(Value result, OperandRange values, Value defaultValue, db::ViewSource& source) {
    if (holdsAnyCells(result.getType())) {
        source.setItself();
        return;
    }

    source.setOperands();
    for (const Value value : values) {
        source.addValue(value);
    }

    if (defaultValue) {
        source.addValue(defaultValue);
    }
}

void setReadOfOperand(Value operand, db::ViewSource& source) {
    if (holdsAnyCells(operand.getType())) {
        source.setItself();
        return;
    }

    setOperandSource(operand, source);
}

// The rows a buffer drains keep, in each column, the views its appends kept as they were: the
// column at @param chunk of every append to @param state
template <typename CollectOp>
void setAppendedSource(Value state, size_t chunk, db::ViewSource& source) {
    source.setBuffer(state.getDefiningOp(), true);

    for (Operation* const user : state.getUsers()) {
        if (CollectOp collect = dyn_cast<CollectOp>(user)) {
            source.addValue(collect.getColumns()[chunk]);
        }
    }
}

// The calls that run each subroutine body of @param function: those of its handle, and those of
// the argument of a body a call binds it to, through as many bodies as pass it on. No call is
// known where a handle goes anywhere but a call.
void fillCallSites(Operation* function, db::ViewSourceCallSites& callSites) {
    llvm::SmallVector<Call> functionCalls;
    llvm::DenseMap<Value, llvm::SmallVector<Operation*, 2>> bodies;
    bool usedElsewhere = false;

    const auto usedByCallsAlone = [](Value handle) {
        return llvm::all_of(handle.getUsers(), [](Operation* user) { return isa<Call>(user); });
    };

    callSites.clear();
    callSites.countWalk();
    function->walk([&](Operation* op) {
        if (Call call = dyn_cast<Call>(op)) {
            functionCalls.push_back(call);
        } else if (Subroutine body = dyn_cast<Subroutine>(op)) {
            bodies[body.getHandle()].push_back(op);
            usedElsewhere = usedElsewhere || !usedByCallsAlone(body.getHandle());

            for (const BlockArgument argument : body.getBody()->getArguments()) {
                const bool namesABody = isa<SubroutineType>(argument.getType());
                usedElsewhere = usedElsewhere || (namesABody && !usedByCallsAlone(argument));
            }
        }
    });

    if (usedElsewhere) {
        callSites.markFilled(function, false);
        return;
    }

    bool changed = true;
    while (changed) {
        changed = false;

        for (Call call : functionCalls) {
            const llvm::SmallVector<Operation*, 2> callees = bodies.lookup(call.getSubroutine());
            const OperandRange arguments = call.getArguments();

            for (size_t argumentIndex = 0; argumentIndex < arguments.size(); argumentIndex++) {
                const Value argument = arguments[argumentIndex];
                if (!isa<SubroutineType>(argument.getType())) {
                    continue;
                }

                const llvm::SmallVector<Operation*, 2> passed = bodies.lookup(argument);
                for (Operation* const callee : callees) {
                    Block* const calleeBody = cast<Subroutine>(callee).getBody();
                    llvm::SmallVector<Operation*, 2>& named = bodies[calleeBody->getArgument(argumentIndex)];

                    for (Operation* const body : passed) {
                        if (!llvm::is_contained(named, body)) {
                            named.push_back(body);
                            changed = true;
                        }
                    }
                }
            }
        }
    }

    for (Call call : functionCalls) {
        for (Operation* const body : bodies.lookup(call.getSubroutine())) {
            callSites.addCall(body, call.getOperation());
        }
    }

    callSites.markFilled(function, true);
}

}

void Constant::getViewSource(Value value, db::ViewSource& source) {
    source.setProgram();
}

void BroadcastConstant::getViewSource(Value value, db::ViewSource& source) {
    setOperandSource(getValue(), source);
}

void RowConstant::getViewSource(Value value, db::ViewSource& source) {
    setOperandSource(getRow(), source);
}

void ToNullable::getViewSource(Value value, db::ViewSource& source) {
    setOperandSource(getOperand(), source);
}

// A list chunk is its operand's column; a null literal is the null cell of the program; any
// other cell is staged in the op's own buffers
void ToAny::getViewSource(Value value, db::ViewSource& source) {
    if (!holdsAnyCells(getResult().getType())) {
        setOperandSource(getOperand(), source);
    } else if (isNullLiteralType(cast<ChunkType>(getOperand().getType()).getElementType())) {
        source.setProgram();
    } else {
        source.setItself();
    }
}

void Case::getViewSource(Value value, db::ViewSource& source) {
    setCaseSource(getResult(), getValues(), getDefaultValue(), source);
}

void CaseMerge::getViewSource(Value value, db::ViewSource& source) {
    setCaseSource(getResult(), getValues(), getDefaultValue(), source);
}

// A value the slot keeps is a buffer of one row, emptied at each step of the slot's block
void LazySlot::getViewSource(Value value, db::ViewSource& source) {
    LazyFill fill = getFill();
    const ResultRange values = getValues();
    const auto kept = llvm::find(values, value);
    if (!fill || kept == values.end()) {
        source.setItself();
        return;
    }

    LazyYield yield = cast<LazyYield>(fill.getBody().front().back());
    source.setBuffer(getOperation(), true);
    source.addValue(yield.getValues()[kept - values.begin()]);
}

// The region runs once each time the slot is emptied, so what it builds lasts as long as the slot
Block* LazyFill::getRegionStepBlock(Region& region) {
    LazySlot slot = getSlot();

    return slot ? slot->getBlock() : nullptr;
}

void FillNulls::getViewSource(Value value, db::ViewSource& source) {
    source.setOperands();
    source.addValue(getValue());
    source.addValue(getFill());
}

void Head::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getOperand(), source);
}

void Last::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getOperand(), source);
}

void Tail::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getOperand(), source);
}

void Trim::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getOperand(), source);
}

void LTrim::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getOperand(), source);
}

void RTrim::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getOperand(), source);
}

void Substring::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getString(), source);
}

void Left::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getString(), source);
}

void Right::getViewSource(Value value, db::ViewSource& source) {
    setReadOfOperand(getString(), source);
}

void GetNodeProperties::getViewSource(Value value, db::ViewSource& source) {
    source.setGraphRead();
}

void GetEdgeProperties::getViewSource(Value value, db::ViewSource& source) {
    source.setGraphRead();
}

// A record kept by handle is read off its table, which lives for the run
void RecordField::getViewSource(Value value, db::ViewSource& source) {
    if (holdsRecordHandles(getRecord().getType())) {
        source.setProgram();
        return;
    }

    setOperandSource(getRecord(), source);
}

void StaticMapKey::getViewSource(Value value, db::ViewSource& source) {
    if (holdsEntityIDs(getMap().getType())) {
        source.setItself();
        return;
    }

    setOperandSource(getMap(), source);
}

void DynamicMapKey::getViewSource(Value value, db::ViewSource& source) {
    if (holdsEntityIDs(getMap().getType())) {
        source.setItself();
        return;
    }

    setOperandSource(getMap(), source);
}

void ContainerIndex::getViewSource(Value value, db::ViewSource& source) {
    if (holdsEntityIDs(getBase().getType())) {
        source.setItself();
        return;
    }

    setOperandSource(getBase(), source);
}

void ListIndex::getViewSource(Value value, db::ViewSource& source) {
    setOperandSource(getLhs(), source);
}

void ListSlice::getViewSource(Value value, db::ViewSource& source) {
    setOperandSource(getList(), source);
}

// Sorted on fields, each list is gathered into the op's own buffers; otherwise it is a slice
void SortMulti::getViewSource(Value value, db::ViewSource& source) {
    if (getFields()) {
        source.setItself();
        return;
    }

    setOperandSource(getList(), source);
}

void ListRefs::getElementsViewSource(Value value, db::ViewSource& source) {
    source.setListsOf(getLists());
}

void JoinLists::getElementsViewSource(Value value, db::ViewSource& source) {
    source.setOperands();
    source.addValue(getLhs());
    source.addValue(getRhs());
}

// A loop variable is a chunk of the iterator, for one step of the body
void For::getViewSource(Value value, db::ViewSource& source) {
    const BlockArgument argument = dyn_cast<BlockArgument>(value);
    db::ViewSourceOpInterface iterator = getIterator().getDefiningOp<db::ViewSourceOpInterface>();
    if (!argument || !iterator) {
        source.setItself();
        return;
    }

    iterator.getChunkViewSource(argument.getArgNumber(), source);
}

void Subroutine::getViewSource(Value value, db::ViewSource& source) {
    const BlockArgument argument = dyn_cast<BlockArgument>(value);
    db::ViewSourceCallSites* const callSites = source.getCallSites();
    Operation* const function = getOperation()->getParentOfType<func::FuncOp>();
    if (!argument || !callSites || !function) {
        source.setItself();
        return;
    }

    if (!callSites->isFilledFor(function)) {
        fillCallSites(function, *callSites);
    }

    if (!callSites->knowsCalls()) {
        source.setItself();
        return;
    }

    source.setCallers();
    for (Operation* const call : callSites->getCalls(getOperation())) {
        source.addValue(cast<Call>(call).getArguments()[argument.getArgNumber()]);
    }
}

void Filter::getViewSource(Value value, db::ViewSource& source) {
    setResultOfColumn(value, getColumns(), source);
}

void Gather::getViewSource(Value value, db::ViewSource& source) {
    setResultOfColumn(value, getColumns(), source);
}

void LimitTruncate::getViewSource(Value value, db::ViewSource& source) {
    setResultOfColumn(value, getColumns(), source);
}

void SkipTruncate::getViewSource(Value value, db::ViewSource& source) {
    setResultOfColumn(value, getColumns(), source);
}

void DistinctFilter::getViewSource(Value value, db::ViewSource& source) {
    setResultOfColumn(value, getColumns(), source);
}

void EachRow::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setOperandSource(getColumns()[chunk], source);
}

void AllRows::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setOperandSource(getColumns()[chunk], source);
}

void Sort::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setAppendedSource<SortCollect>(getState(), chunk, source);
}

void RowDrain::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setAppendedSource<RowCollect>(getState(), chunk, source);
}

void CrossProduct::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    const OperandRange outerColumns = getOuterColumns();
    if (chunk < outerColumns.size()) {
        setOperandSource(outerColumns[chunk], source);
        return;
    }

    setOperandSource(getInnerColumns()[chunk - outerColumns.size()], source);
}

void HashJoinProbe::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    const OperandRange columns = getColumns();
    if (chunk < columns.size()) {
        setOperandSource(columns[chunk], source);
        return;
    }

    setAppendedSource<HashJoinCollect>(getState(), chunk - columns.size(), source);
}

void DependentEnter::getViewSource(Value value, db::ViewSource& source) {
    const ResultRange newKeys = getNewKeys();
    const auto newKey = llvm::find(newKeys, value);
    if (newKey == newKeys.end()) {
        source.setItself();
        return;
    }

    setOperandSource(getKeys()[newKey - newKeys.begin()], source);
}

void DependentProbe::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    const OperandRange columns = getColumns();
    if (chunk < columns.size()) {
        setOperandSource(columns[chunk], source);
        return;
    }

    setAppendedSource<DependentCollect>(getState(), chunk - columns.size(), source);
}

void GetOutEdges::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void GetInEdges::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void GetEdges::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void GetOutEdgesByType::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void GetInEdgesByType::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void GetOutEdgesByLabel::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void GetInEdgesByLabel::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void GetOutEdgesByTypeAndLabel::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void GetInEdgesByTypeAndLabel::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void ExplorePaths::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void FetchNodes::getViewSource(Value value, db::ViewSource& source) {
    const size_t result = cast<OpResult>(value).getResultNumber();
    setCarriedSource(result, getNumResults(), getColumnsToFilter(), source);
}

void FetchEdges::getViewSource(Value value, db::ViewSource& source) {
    const size_t result = cast<OpResult>(value).getResultNumber();
    setCarriedSource(result, getNumResults(), getColumnsToFilter(), source);
}

void UnwindConst::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    source.setProgram();
}

void Unwind::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    if (chunk == 0) {
        setOperandSource(getSource(), source);
        return;
    }

    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void UnwindRange::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void UnwindComputed::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void ProcedureInit::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setCarriedSource(chunk, chunkCountOf(getResult()), getColumnsToFilter(), source);
}

void Merge::getViewSource(Value value, db::ViewSource& source) {
    const size_t result = cast<OpResult>(value).getResultNumber();
    setCarriedSource(result, getNumResults(), getCarriedColumns(), source);
}

void GroupAggregate::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    GroupAggregateBuffer buffer = getState().getDefiningOp<GroupAggregateBuffer>();
    if (!buffer || chunk >= buffer.getKeyCount()) {
        source.setItself();
        return;
    }

    source.setBuffer(buffer, false);
}

void Collect::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    CollectBuffer buffer = getState().getDefiningOp<CollectBuffer>();
    if (!buffer || chunk >= buffer.getKeyCount()) {
        source.setItself();
        return;
    }

    source.setBuffer(buffer, false);
}

void UnwindCollect::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    source.setBuffer(getState().getDefiningOp(), false);
}

void OptionalDrain::getChunkViewSource(size_t chunk, db::ViewSource& source) {
    setAppendedSource<OptionalCollect>(getState(), chunk, source);

    OptionalBuffer buffer = getState().getDefiningOp<OptionalBuffer>();
    const OperandRange inputs = buffer.getInputColumns();
    if (chunk < inputs.size()) {
        source.addValue(inputs[chunk]);
    }
}
