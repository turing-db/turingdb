#include "DBOps.h"

#include "mlir/Interfaces/SideEffectInterfaces.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/DenseSet.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"

#include "DBPassUtils.h"
#include "DBRegionColumns.h"
#include "DBRowCone.h"
#include "IRRaiseEffect.h"

using namespace mlir;
using namespace mlir::db;

namespace {

Value yieldedFactorColumn(Region& leftFactor, Region& rightFactor, size_t resultNumber) {
    Yield leftYield = cast<Yield>(leftFactor.front().getTerminator());
    const OperandRange leftColumns = leftYield.getColumns();
    if (resultNumber < leftColumns.size()) {
        return leftColumns[resultNumber];
    }

    Yield rightYield = cast<Yield>(rightFactor.front().getTerminator());

    return rightYield.getColumns()[resultNumber - leftColumns.size()];
}

size_t factorResultOffset(Region& leftFactor, Region& factor) {
    if (&factor == &leftFactor) {
        return 0;
    }

    Yield leftYield = cast<Yield>(leftFactor.front().getTerminator());

    return leftYield.getColumns().size();
}

// The keyword that introduces each factor region in the textual form
// `db.cross_product factor { ... } factor { ... }`.
const char* const factorKeyword = "factor";

// The keyword db.hash_join spells its two key column indices after.
const char* const keysKeyword = "on";

// Appends the columns yielded by a factor region to resultTypes, failing with a
// diagnostic if the factor is not terminated by a db.yield.
ParseResult appendFactorYieldTypes(OpAsmParser& parser,
                                   Region& factor,
                                   llvm::SmallVectorImpl<Type>& resultTypes) {
    Yield yield = getFactorYield(factor);
    if (!yield) {
        return parser.emitError(parser.getCurrentLocation(),
                                "factor must end with a db.yield");
    }

    for (const Type columnType : yield.getColumns().getTypes()) {
        resultTypes.push_back(columnType);
    }

    return success();
}

// Parses `factor { ... }` into a fresh region of result. The factor takes no
// operands and no block arguments, so the region is parsed with an empty
// argument list.
ParseResult parseFactorRegion(OpAsmParser& parser, OperationState& result) {
    if (parser.parseKeyword(factorKeyword)) {
        return failure();
    }

    Region* factor = result.addRegion();
    return parser.parseRegion(*factor, {});
}

// The results of a two-factor op - db.cross_product, db.hash_join - must be exactly the
// columns the two factors yield: the left factor's yielded columns followed by the right
// factor's. The yields drive the result types during parsing, so this guards the
// programmatic builder path and re-checks parsed IR. Shared by both verifiers.
LogicalResult verifyFactorResults(Operation* op, Region& leftFactor, Region& rightFactor) {
    Yield leftYield = getFactorYield(leftFactor);
    Yield rightYield = getFactorYield(rightFactor);
    if (!leftYield || !rightYield) {
        return op->emitOpError("each factor region must end with a db.yield");
    }

    // Each factor must contribute at least one column. A side's row count is read
    // from its first yielded column during lowering, so a factor that surfaces no
    // column (an empty db.yield) cannot be sized - reject it here at the db level.
    if (leftYield.getColumns().empty() || rightYield.getColumns().empty()) {
        return op->emitOpError("each factor must yield at least one column");
    }

    llvm::SmallVector<Type> expectedResultTypes;
    for (const Type columnType : leftYield.getColumns().getTypes()) {
        expectedResultTypes.push_back(columnType);
    }
    for (const Type columnType : rightYield.getColumns().getTypes()) {
        expectedResultTypes.push_back(columnType);
    }

    const Operation::result_type_range resultTypes = op->getResultTypes();
    if (resultTypes.size() != expectedResultTypes.size()) {
        return op->emitOpError("expects ") << expectedResultTypes.size()
                                           << " results, the columns yielded by the two factors, but has "
                                           << resultTypes.size();
    }

    for (size_t resultIndex = 0; resultIndex < expectedResultTypes.size(); resultIndex++) {
        if (resultTypes[resultIndex] != expectedResultTypes[resultIndex]) {
            return op->emitOpError("result ") << resultIndex << " must be the yielded column type "
                                              << expectedResultTypes[resultIndex];
        }
    }

    return success();
}

// Whether @param column holds the argument @param argument of the factor's body, as the body
// left it: what the ops between them carried row for row, filtered and repeated
bool holdsArgumentAsLeft(Value column, BlockArgument argument) {
    Value climbed = column;
    while (const OpResult result = dyn_cast<OpResult>(climbed)) {
        ColumnCarrierOpInterface carrier = dyn_cast<ColumnCarrierOpInterface>(result.getOwner());
        if (!carrier) {
            return false;
        }

        climbed = carrier.getRowSource(result);
        if (!climbed) {
            return false;
        }
    }

    return climbed == argument;
}

// Whether the rows @param op makes for each row it reads come from that row alone: a column it
// reads ahead of the rows, as db.explore_paths reads its end nodes, holds one value for the run
bool keepsRowsApart(Operation* op, llvm::DenseMap<Value, bool>& invariant) {
    const bool keepsTheRowsItReads = op->hasTrait<OpTrait::KeepsRowsApart>() || op->hasTrait<OpTrait::ConstantLike>() || computesAValuePerRow(op);

    return keepsTheRowsItReads && llvm::all_of(op->getOpOperands(), [&invariant](OpOperand& operand) {
        return !readsAheadOfTheRows(operand) || ::db::isRunInvariant(operand.get(), invariant);
    });
}

// Sets @param rows to the rows @param column holds, named by the first column of the op making
// them or of the block binding them, where it holds any: a value computed per row holds the rows
// of the columns it reads, a constant none. False where those differ from @param rows. The
// columns before it climbed @param visited and @param classified, all matching @param rows.
bool findRowsOf(Value column, Value& rows, llvm::DenseSet<Value>& visited, llvm::DenseMap<Value, bool>& classified) {
    llvm::SmallVector<Value, 8> worklist {column};

    while (!worklist.empty()) {
        const Value current = worklist.pop_back_val();
        if (!visited.insert(current).second || ::db::yieldsConstantColumn(current, classified)) {
            continue;
        }

        Operation* const op = current.getDefiningOp();
        if (op && computesAValuePerRow(op)) {
            llvm::append_range(worklist, op->getOperands());
            continue;
        }

        Value first;
        if (op) {
            first = op->getResult(0);
        } else {
            first = cast<BlockArgument>(current).getOwner()->getArgument(0);
        }

        if (rows && rows != first) {
            return false;
        }

        rows = first;
    }

    return true;
}

}

// Builds the op from just the result types - the left factor's yielded columns
// followed by the right factor's - and creates the two empty factor blocks. The
// caller fills each region and terminates it with a db.yield whose operands
// match the result types contributed by that factor. The insertion guard keeps
// the block creation from leaking out of the builder.
void CrossProduct::build(OpBuilder& builder, OperationState& state, TypeRange resultTypes) {
    const OpBuilder::InsertionGuard guard(builder);

    state.addTypes(resultTypes);

    Region* leftFactor = state.addRegion();
    builder.createBlock(leftFactor);

    Region* rightFactor = state.addRegion();
    builder.createBlock(rightFactor);
}

// Custom syntax, mirroring the disconnected pattern it models:
//
//   %a, %b = db.cross_product factor { ... db.yield %x : ... }
//                             factor { ... db.yield %y : ... }
//
// Nothing is spelled after the regions: the result types are recovered from the
// two factors' yields - the left factor's yielded columns followed by the
// right factor's - matching the result count parsed from the `%a, %b =` list.
ParseResult CrossProduct::parse(OpAsmParser& parser, OperationState& result) {
    const bool regionsFailed = parseFactorRegion(parser, result)
                               || parseFactorRegion(parser, result)
                               || parser.parseOptionalAttrDict(result.attributes);
    if (regionsFailed) {
        return failure();
    }

    Region& leftFactor = *result.regions[0];
    Region& rightFactor = *result.regions[1];
    if (appendFactorYieldTypes(parser, leftFactor, result.types)
        || appendFactorYieldTypes(parser, rightFactor, result.types)) {
        return failure();
    }

    return success();
}

void CrossProduct::print(OpAsmPrinter& printer) {
    printer << " " << factorKeyword << " ";
    printer.printRegion(getLeftFactor());

    printer << " " << factorKeyword << " ";
    printer.printRegion(getRightFactor());

    printer.printOptionalAttrDict((*this)->getAttrs());
}

LogicalResult CrossProduct::verify() {
    return verifyFactorResults(getOperation(), getLeftFactor(), getRightFactor());
}

// Builds the op from the result types - the left factor's yielded columns followed
// by the right factor's - and the two key column indices, and creates the two empty
// factor blocks. The cross product's sibling builder, with the join keys added.
void HashJoin::build(OpBuilder& builder,
                     OperationState& state,
                     TypeRange resultTypes,
                     uint64_t leftKey,
                     uint64_t rightKey) {
    const OpBuilder::InsertionGuard guard(builder);

    state.addTypes(resultTypes);

    const Type keyIndexType = builder.getIntegerType(64, /*isSigned=*/false);
    state.addAttribute(getLeftKeyAttrName(state.name), builder.getIntegerAttr(keyIndexType, leftKey));
    state.addAttribute(getRightKeyAttrName(state.name), builder.getIntegerAttr(keyIndexType, rightKey));

    Region* leftFactor = state.addRegion();
    builder.createBlock(leftFactor);

    Region* rightFactor = state.addRegion();
    builder.createBlock(rightFactor);
}

// Custom syntax, the cross product's with the join keys spelled after the regions:
//
//   %a, %ka, %b, %kb = db.hash_join factor { ... db.yield %x, %k : ... }
//                                   factor { ... db.yield %y, %k : ... } on 1, 1
//
// The result types are recovered from the two factors' yields, exactly as
// db.cross_product recovers them.
ParseResult HashJoin::parse(OpAsmParser& parser, OperationState& result) {
    if (parseFactorRegion(parser, result) || parseFactorRegion(parser, result)) {
        return failure();
    }

    uint64_t leftKey = 0;
    uint64_t rightKey = 0;
    const bool keysFailed = parser.parseKeyword(keysKeyword)
                            || parser.parseInteger(leftKey)
                            || parser.parseComma()
                            || parser.parseInteger(rightKey);
    if (keysFailed) {
        return failure();
    }

    if (parser.parseOptionalAttrDict(result.attributes)) {
        return failure();
    }

    const Type keyIndexType = parser.getBuilder().getIntegerType(64, /*isSigned=*/false);
    result.addAttribute(getLeftKeyAttrName(result.name), IntegerAttr::get(keyIndexType, leftKey));
    result.addAttribute(getRightKeyAttrName(result.name), IntegerAttr::get(keyIndexType, rightKey));

    Region& leftFactor = *result.regions[0];
    Region& rightFactor = *result.regions[1];
    if (appendFactorYieldTypes(parser, leftFactor, result.types)
        || appendFactorYieldTypes(parser, rightFactor, result.types)) {
        return failure();
    }

    return success();
}

void HashJoin::print(OpAsmPrinter& printer) {
    printer << " " << factorKeyword << " ";
    printer.printRegion(getLeftFactor());

    printer << " " << factorKeyword << " ";
    printer.printRegion(getRightFactor());

    printer << " " << keysKeyword << " " << getLeftKey() << ", " << getRightKey();

    printer.printOptionalAttrDict((*this)->getAttrs(), {getLeftKeyAttrName(), getRightKeyAttrName()});
}

// The results line up with the two factors' yields exactly as a cross product's do, and
// each key index has to name a column of its own factor's yield - it is what the join
// matches on, so a key past the end names no column to read.
LogicalResult HashJoin::verify() {
    if (failed(verifyFactorResults(getOperation(), getLeftFactor(), getRightFactor()))) {
        return failure();
    }

    const size_t leftCount = getFactorYield(getLeftFactor()).getColumns().size();
    const size_t rightCount = getFactorYield(getRightFactor()).getColumns().size();

    if (getLeftKey() >= leftCount) {
        return emitOpError("left key column ") << getLeftKey() << " is past the "
                                               << leftCount << " columns the left factor yields";
    }

    if (getRightKey() >= rightCount) {
        return emitOpError("right key column ") << getRightKey() << " is past the "
                                                << rightCount << " columns the right factor yields";
    }

    return success();
}

Value CrossProduct::getRowSource(OpResult result) {
    return yieldedFactorColumn(getLeftFactor(), getRightFactor(), result.getResultNumber());
}

bool CrossProduct::getYieldedResultOffset(Region& region, size_t& resultOffset) {
    resultOffset = factorResultOffset(getLeftFactor(), region);
    return true;
}

Value HashJoin::getRowSource(OpResult result) {
    return yieldedFactorColumn(getLeftFactor(), getRightFactor(), result.getResultNumber());
}

bool HashJoin::getYieldedResultOffset(Region& region, size_t& resultOffset) {
    resultOffset = factorResultOffset(getLeftFactor(), region);
    return true;
}

void DependentFactor::build(OpBuilder& builder, OperationState& state, TypeRange keyTypes) {
    const OpBuilder::InsertionGuard guard(builder);

    state.addTypes(DependentFactorType::get(builder.getContext()));

    const llvm::SmallVector<Location> locations(keyTypes.size(), state.location);
    Region* body = state.addRegion();
    builder.createBlock(body, {}, keyTypes, locations);
}

Yield DependentFactor::getBodyYield() {
    return getFactorYield(getBody());
}

size_t DependentFactor::getKeyCount() {
    return getBody().front().getNumArguments();
}

LogicalResult DependentFactor::verify() {
    return verifyKeyAndYield();
}

LogicalResult DependentFactor::verifyKeyAndYield() {
    Yield yield = getBodyYield();
    if (!yield) {
        return emitOpError("ends in a db.yield");
    }

    const size_t keyCount = getKeyCount();
    if (keyCount == 0) {
        return emitOpError("takes its key as at least one argument");
    } else if (yield.getColumns().size() < keyCount) {
        return emitOpError("leads its yield with its key, as the body left it");
    }

    return success();
}

LogicalResult DependentFactor::verifyRegions() {
    Block& body = getBody().front();
    const size_t keyCount = body.getNumArguments();

    const OperandRange yielded = getBodyYield().getColumns();
    for (size_t keyIndex = 0; keyIndex < keyCount; keyIndex++) {
        const BlockArgument argument = body.getArgument(static_cast<unsigned>(keyIndex));
        if (!holdsArgumentAsLeft(yielded[keyIndex], argument)) {
            return emitOpError("leads its yield with its key, as the body left it: column ")
                   << keyIndex << " does not hold argument " << keyIndex;
        }
    }

    Value rows;
    llvm::DenseSet<Value> visited;
    llvm::DenseMap<Value, bool> classified;
    for (size_t columnIndex = 0; columnIndex < yielded.size(); columnIndex++) {
        if (!findRowsOf(yielded[columnIndex], rows, visited, classified)) {
            return emitOpError("yields columns holding the same rows: column ")
                   << columnIndex << " holds other rows than the columns before it";
        }
    }

    llvm::SmallVector<Value> reads;
    ::db::collectValuesRead(getOperation(), reads);
    llvm::DenseMap<Value, bool> invariant;
    for (const Value read : reads) {
        const bool namesAFactor = isa<DependentFactorType>(read.getType());
        if (!namesAFactor && !::db::isRunInvariant(read, invariant)) {
            return emitOpError("reads its key, constants, parameters and factors alone");
        }
    }

    Operation* effectful = nullptr;
    getOperation()->walk([&effectful](Operation* nested) {
        if (::db::hasNoEffectButRaising(nested)) {
            return WalkResult::advance();
        }

        effectful = nested;
        return WalkResult::interrupt();
    });
    if (effectful) {
        return emitOpError("writes nothing and has no effect but a raise, which ")
               << effectful->getName() << " has";
    }

    for (Operation& op : body.without_terminator()) {
        if (!keepsRowsApart(&op, invariant)) {
            return emitOpError("keeps the rows of each key apart, which ")
                   << op.getName() << " does not";
        }
    }

    return success();
}

DependentFactor DependentJoin::getFactorOp() {
    return getFactor().getDefiningOp<DependentFactor>();
}

ResultRange DependentJoin::getKeyResults() {
    return getResults().take_front(getKeys().size());
}

ResultRange DependentJoin::getFactorResults() {
    return getResults().drop_front(getKeys().size()).drop_back(getColumnsToCarry().size());
}

ResultRange DependentJoin::getCarriedResults() {
    return getResults().take_back(getColumnsToCarry().size());
}

LogicalResult DependentJoin::verify() {
    DependentFactor factor = getFactorOp();
    if (!factor) {
        return emitOpError("names a db.dependent_factor");
    } else if (failed(factor.verifyKeyAndYield())) {
        return failure();
    }

    Yield yield = factor.getBodyYield();
    Block& body = factor.getBody().front();
    const OperandRange keys = getKeys();
    if (keys.size() != body.getNumArguments()) {
        return emitOpError("takes one key column per argument of its factor, ")
               << body.getNumArguments() << ", but has " << keys.size();
    }

    for (size_t keyIndex = 0; keyIndex < keys.size(); keyIndex++) {
        if (keys[keyIndex].getType() != body.getArgument(static_cast<unsigned>(keyIndex)).getType()) {
            return emitOpError("key column ") << keyIndex << " must have the type of its factor's argument";
        }
    }

    llvm::SmallVector<Type> expectedTypes;
    for (const Value key : keys) {
        expectedTypes.push_back(key.getType());
    }
    for (const Value column : yield.getColumns().drop_front(keys.size())) {
        expectedTypes.push_back(column.getType());
    }
    for (const Value column : getColumnsToCarry()) {
        expectedTypes.push_back(column.getType());
    }

    const Operation::result_type_range resultTypes = getResultTypes();
    if (resultTypes.size() != expectedTypes.size()) {
        return emitOpError("expects ") << expectedTypes.size()
                                       << " results, the key, the columns its factor adds and the carry set, but has "
                                       << resultTypes.size();
    }

    for (size_t resultIndex = 0; resultIndex < expectedTypes.size(); resultIndex++) {
        if (resultTypes[resultIndex] != expectedTypes[resultIndex]) {
            return emitOpError("result ") << resultIndex << " must be " << expectedTypes[resultIndex];
        }
    }

    return verifyCondition();
}

Yield DependentJoin::getConditionYield() {
    Region& condition = getCondition();
    const bool endsInAnOp = !condition.empty() && !condition.front().empty();

    return endsInAnOp ? dyn_cast<Yield>(condition.front().back()) : Yield();
}

LogicalResult DependentJoin::verifyCondition() {
    Region& condition = getCondition();
    const OperandRange conditionColumns = getConditionColumns();

    if (condition.empty()) {
        if (!conditionColumns.empty()) {
            return emitOpError("takes condition columns only into a condition");
        }

        return success();
    }

    llvm::SmallVector<Type> argumentTypes;
    for (const Value column : getFactorOp().getBodyYield().getColumns().drop_front(getKeys().size())) {
        argumentTypes.push_back(column.getType());
    }
    for (const Value column : conditionColumns) {
        argumentTypes.push_back(column.getType());
    }

    Block& body = condition.front();
    if (body.getNumArguments() != argumentTypes.size()) {
        return emitOpError("condition takes the columns its factor adds, then its condition columns, ")
               << argumentTypes.size() << " arguments, but takes " << body.getNumArguments();
    }

    for (size_t argumentIndex = 0; argumentIndex < argumentTypes.size(); argumentIndex++) {
        if (body.getArgument(static_cast<unsigned>(argumentIndex)).getType() != argumentTypes[argumentIndex]) {
            return emitOpError("argument ") << argumentIndex << " of its condition must be " << argumentTypes[argumentIndex];
        }
    }

    Yield yield = getConditionYield();
    if (!yield || yield.getColumns().size() != 1) {
        return emitOpError("condition ends in a db.yield of the one column it tests");
    }

    return success();
}

LogicalResult DependentJoin::verifyRegions() {
    Region& condition = getCondition();
    if (condition.empty()) {
        return success();
    }

    for (Operation& op : condition.front().without_terminator()) {
        if (!computesFromTheRow(&op) || raisesOnSomeRows(&op)) {
            return emitOpError("condition computes each row's answer from the row, raising on none, which ")
                   << op.getName() << " does not";
        }
    }

    llvm::SmallVector<Value> reads;
    ::db::collectValuesRead(getOperation(), reads);
    llvm::DenseMap<Value, bool> invariant;
    for (const Value read : llvm::ArrayRef<Value>(reads).drop_front(getNumOperands())) {
        if (!::db::isRunInvariant(read, invariant)) {
            return emitOpError("condition reads its arguments, constants and parameters alone");
        }
    }

    return success();
}

bool DependentJoin::getRegionCarrySet(Region& region, RegionCarrySet& carrySet) {
    if (region.empty()) {
        return false;
    }

    const MutableOperandRange carried = getRegionCarrySetMutable();
    carrySet = RegionCarrySet {._operandOffset = operandRunOffset(carried),
                               ._argumentOffset = getFactorResults().size(),
                               ._count = carried.size(),
                               ._repeatsRows = true};
    return true;
}

MutableOperandRange DependentJoin::getRegionCarrySetMutable() {
    return getConditionColumnsMutable();
}

bool DependentJoin::getCarrySet(CarrySet& carrySet) {
    const MutableOperandRange carried = getCarrySetMutable();
    carrySet = CarrySet {._operandOffset = operandRunOffset(carried),
                         ._resultOffset = getNumResults() - carried.size(),
                         ._count = carried.size()};
    return true;
}

MutableOperandRange DependentJoin::getCarrySetMutable() {
    return getColumnsToCarryMutable();
}

Value DependentJoin::getRowSource(OpResult result) {
    const OperandRange keys = getKeys();
    const size_t resultNumber = result.getResultNumber();
    if (resultNumber < keys.size()) {
        return keys[resultNumber];
    }

    return carrySetRowSource(getOperation(), result);
}

Speculation::Speculatability DependentJoin::getSpeculatability() {
    Operation* const factor = getFactor().getDefiningOp();
    llvm::SmallVector<Operation*, 4> factors {factor};
    llvm::SmallPtrSet<Operation*, 4> reached {factor};

    while (!factors.empty()) {
        Operation* const current = factors.pop_back_val();
        const WalkResult raises = current->walk([&factors, &reached](Operation* nested) {
            DependentJoin join = dyn_cast<DependentJoin>(nested);
            if (!join) {
                return ::db::runsWithoutRaisingItself(nested) ? WalkResult::advance() : WalkResult::interrupt();
            }

            Operation* const joined = join.getFactor().getDefiningOp();
            if (reached.insert(joined).second) {
                factors.push_back(joined);
            }

            return WalkResult::advance();
        });

        if (raises.wasInterrupted()) {
            return Speculation::NotSpeculatable;
        }
    }

    return Speculation::Speculatable;
}

double DependentJoin::getRowCost(const CostModelSettings& costModel) {
    return costModel._storageReadRowCost;
}
