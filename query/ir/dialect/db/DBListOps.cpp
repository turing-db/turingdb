#include "DBOps.h"

#include "llvm/ADT/DenseSet.h"
#include "llvm/ADT/STLExtras.h"

#include "DBHeldTags.h"
#include "DBColumnChecks.h"
#include "DBRegionColumns.h"
#include "DBSpeculation.h"
#include "IRRange.h"
#include "NullLiteralType.h"

using namespace mlir;
using namespace mlir::db;

namespace storage = mlir::storage;

namespace {

// The body of an op over the elements of one row's list: one block taking the element,
// the row tag and one argument per carried column, ending in a yield that names the tag
LogicalResult verifyElementBody(Operation* op, Block& bodyBlock, OperandRange carried) {
    auto yield = dyn_cast_or_null<ComprehensionYield>(bodyBlock.empty() ? nullptr : &bodyBlock.back());
    if (!yield) {
        return op->emitOpError("body region must end with a db.comprehension_yield");
    }

    const size_t expectedArguments = carried.size() + 2;

    if (bodyBlock.getNumArguments() != expectedArguments) {
        return op->emitOpError("body region takes the element and the row tag plus one argument per "
                               "carried column, ")
               << "expected " << expectedArguments << " but has " << bodyBlock.getNumArguments();
    }

    if (!llvm::isa<ColumnType>(bodyBlock.getArgument(0).getType())) {
        return op->emitOpError("body argument 0 must be the column of elements");
    }

    const auto rowTagType = llvm::dyn_cast<ColumnType>(bodyBlock.getArgument(1).getType());

    if (!rowTagType || !rowTagType.getType().isUnsignedInteger(64)) {
        return op->emitOpError("body argument 1 must be the ui64 column of row tags");
    }

    if (!yield.getRowTags()) {
        return op->emitOpError("body must yield the row tag of every surviving element");
    }

    for (size_t carriedIndex = 0; carriedIndex < carried.size(); carriedIndex++) {
        const mlir::Type argumentType = bodyBlock.getArgument(carriedIndex + 2).getType();

        if (argumentType != carried[carriedIndex].getType()) {
            return op->emitOpError("body argument ") << carriedIndex + 2
                                                     << " must have the type of carried column "
                                                     << carriedIndex;
        }
    }

    return success();
}

// A region of a fold over the elements of one row's list: one block taking the element,
// the accumulator and one argument per carried column, ending in a @param YieldOp
template <typename YieldOp>
LogicalResult verifyFoldRegion(Operation* op, Block& block, OperandRange carried, llvm::StringLiteral yieldName) {
    if (block.empty() || !isa<YieldOp>(block.back())) {
        return op->emitOpError("region must end with a ") << yieldName;
    }

    const size_t expectedArguments = carried.size() + 2;

    if (block.getNumArguments() != expectedArguments) {
        return op->emitOpError("region takes the element and the accumulator plus one argument per "
                               "carried column, ")
               << "expected " << expectedArguments << " but has " << block.getNumArguments();
    }

    for (size_t argumentIndex = 0; argumentIndex < 2; argumentIndex++) {
        if (!llvm::isa<ColumnType>(block.getArgument(argumentIndex).getType())) {
            return op->emitOpError("argument ") << argumentIndex << " must be a column";
        }
    }

    for (size_t carriedIndex = 0; carriedIndex < carried.size(); carriedIndex++) {
        const mlir::Type argumentType = block.getArgument(carriedIndex + 2).getType();

        if (argumentType != carried[carriedIndex].getType()) {
            return op->emitOpError("argument ") << carriedIndex + 2
                                                << " must have the type of carried column "
                                                << carriedIndex;
        }
    }

    return success();
}

}

// The body binds the element, the row tag and one argument per carried column, and ends
// naming what each element contributes.
LogicalResult ListComprehension::verify() {
    if (failed(verifyListResult(getOperation(), getResult()))) {
        return failure();
    }

    return verifyElementBody(getOperation(), getBody().front(), getColumnsToFilter());
}

LogicalResult ListPredicate::verify() {
    return verifyElementBody(getOperation(), getBody().front(), getColumnsToFilter());
}

LogicalResult Reduce::verify() {
    return verifyFoldRegion<ReduceYield>(getOperation(), getBody().front(), getColumnsToFilter(), "db.reduce_yield");
}

LogicalResult AllReduce::verify() {
    const OperandRange carried = getColumnsToFilter();

    if (failed(verifyFoldRegion<ReduceYield>(getOperation(), getBody().front(), carried, "db.reduce_yield"))) {
        return failure();
    }

    return verifyFoldRegion<AllReduceYield>(getOperation(), getPredicate().front(), carried, "db.all_reduce_yield");
}

// There is a column for the list to be built out of, and what the op produces is a list.
LogicalResult MakeList::verify() {
    if (getElements().empty()) {
        return emitOpError("requires at least one element column");
    }

    const ColumnType resultColumn = llvm::dyn_cast<ColumnType>(getResult().getType());
    if (!resultColumn) {
        return emitOpError("result must be a column");
    }

    if (!llvm::isa<storage::ListType>(resultColumn.getType())) {
        return emitOpError("result must be a column of lists");
    }

    return success();
}

LogicalResult MakeMap::inferReturnTypes(MLIRContext* context,
                                        std::optional<Location> location,
                                        MakeMap::Adaptor adaptor,
                                        SmallVectorImpl<Type>& inferredReturnTypes) {
    llvm::SmallVector<std::pair<StringAttr, Type>, 8> fields;
    storage::collectRecordFields(adaptor.getKeys(), adaptor.getValues().getTypes(), fields, [](Type valueType) {
        const ColumnType column = llvm::dyn_cast<ColumnType>(valueType);
        return column ? column.getType() : Type();
    });

    const Type record = storage::RecordType::get(context, llvm::MutableArrayRef<std::pair<StringAttr, Type>> {fields});

    inferredReturnTypes.push_back(ColumnType::get(context, record));
    return success();
}

Type StaticMapKey::fieldReadType(Type fieldType) {
    const bool namesItsOwnNull = llvm::isa<NoneType, storage::NullableType>(fieldType) || holdsItsOwnNull(fieldType);

    return namesItsOwnNull ? fieldType : storage::NullableType::get(fieldType.getContext(), fieldType);
}

LogicalResult StaticMapKey::verify() {
    const Type read = llvm::cast<ColumnType>(getResult().getType()).getType();
    if (llvm::isa<storage::AnyType>(read)) {
        return success();
    }

    const storage::RecordType record = storage::recordTypeOf(llvm::cast<ColumnType>(getMap().getType()).getType());
    if (!record) {
        if (llvm::isa<NoneType>(read)) {
            return success();
        }

        return emitOpError("reads a tagged cell, or a value lowering types, out of a column that is not one of records");
    }

    const Type field = record.lookup(getKey());
    if (!field) {
        return emitOpError("reads a tagged cell under a key its record lacks");
    } else if (!llvm::isa<NoneType>(read) && read != fieldReadType(field)) {
        return emitOpError("reads a field of a record under the type of the field, ") << fieldReadType(field);
    }

    return success();
}

LogicalResult MakeMap::verify() {
    const size_t valueCount = getValues().size();
    if (valueCount == 0) {
        return emitOpError("requires at least one value column");
    }

    const ArrayAttr keys = getKeys();
    if (keys.size() != valueCount) {
        return emitOpError("requires one key per value column");
    }

    llvm::SmallDenseSet<StringRef, 8> seenKeys;
    for (const Attribute key : keys) {
        if (!seenKeys.insert(llvm::cast<StringAttr>(key).getValue()).second) {
            return emitOpError("requires distinct keys");
        }
    }

    return success();
}

// A tagged cell may hold a map, and a column whose type lowering resolves may be one
LogicalResult MergeMaps::verify() {
    const OperandRange maps = getMaps();
    if (maps.size() < 2) {
        return emitOpError("requires at least two map columns");
    }

    const auto readsMaps = [](Value column) {
        return isa<storage::MapType, storage::RecordType, storage::AnyType, NoneType>(columnElement(column));
    };

    if (!llvm::all_of(maps, readsMaps)) {
        return emitOpError("operands must be columns of maps");
    }

    return success();
}

LogicalResult ListSlice::verify() {
    return verifyListResult(getOperation(), getResult());
}

// The integers a range spans ride the list it builds, so the result is a column of them.
LogicalResult Range::verify() {
    const ColumnType resultColumn = llvm::dyn_cast<ColumnType>(getResult().getType());
    if (!resultColumn) {
        return emitOpError("result must be a column");
    }

    const storage::ListType listType = llvm::dyn_cast<storage::ListType>(resultColumn.getType());
    if (!listType) {
        return emitOpError("result must be a column of lists");
    }

    if (!llvm::isa<mlir::IntegerType>(listType.getElementType())) {
        return emitOpError("result must be a column of integer lists");
    }

    return success();
}

LogicalResult SortMulti::verify() {
    const Value fields = getFields();
    const Value limit = getLimit();
    const Value skip = getSkip();

    const bool readsLists = isColumnOf<storage::ListType>(getList().getType())
                         && (!fields || isColumnOf<storage::ListType>(fields.getType()));
    const bool readsIntegerBounds = (!limit || isIntegerColumn(limit)) && (!skip || isIntegerColumn(skip));

    if (!readsLists) {
        return emitOpError("sorts a column of lists on a column of lists of fields");
    } else if (!readsIntegerBounds) {
        return emitOpError("limit and skip must be integer columns");
    }

    return success();
}

bool ListComprehension::getRegionCarrySet(Region& region, RegionCarrySet& carrySet) {
    fillTrailingRegionCarrySet(getOperation(), region, getColumnsToFilter().size(), carrySet);
    carrySet._repeatsRows = true;
    return true;
}

bool ListPredicate::getRegionCarrySet(Region& region, RegionCarrySet& carrySet) {
    fillTrailingRegionCarrySet(getOperation(), region, getColumnsToFilter().size(), carrySet);
    carrySet._repeatsRows = true;
    return true;
}

bool Reduce::getRegionCarrySet(Region& region, RegionCarrySet& carrySet) {
    fillTrailingRegionCarrySet(getOperation(), region, getColumnsToFilter().size(), carrySet);
    carrySet._repeatsRows = true;
    return true;
}

bool AllReduce::getRegionCarrySet(Region& region, RegionCarrySet& carrySet) {
    fillTrailingRegionCarrySet(getOperation(), region, getColumnsToFilter().size(), carrySet);
    carrySet._repeatsRows = true;
    return true;
}

Speculation::Speculatability Range::getSpeculatability() {
    int64_t from = 0;
    int64_t to = 0;
    int64_t by = 1;

    const Value step = getStep();
    const bool literalBounds = matchIntegerLiteral(getStart(), from) && matchIntegerLiteral(getEnd(), to);
    const bool literalStep = !step || matchIntegerLiteral(step, by);
    const bool knownList = literalBounds && literalStep && by != 0;

    if (!knownList) {
        return Speculation::NotSpeculatable;
    }

    return speculatableWhen(::db::countRangeSteps(from, to, by) < ::db::RANGE_LENGTH_LIMIT);
}

Speculation::Speculatability ListSlice::getSpeculatability() {
    const Value from = getFrom();
    const Value to = getTo();
    const bool readsIntegerBounds = (!from || holdsOnlyIntegers(from)) && (!to || holdsOnlyIntegers(to));

    return speculatableWhen(holdsOnlyLists(getList()) && readsIntegerBounds);
}

// A key is sorted on in the order <=> gives cells, which raises on an embedding, and a list
// or a map may hold one at any depth. With no field the list is kept as it is.
Speculation::Speculatability SortMulti::getSpeculatability() {
    const Value list = getList();
    const Value fields = getFields();
    const Value limit = getLimit();
    const Value skip = getSkip();

    int64_t skipped = 0;
    const bool skipsALiteralCount = !skip || (matchIntegerLiteral(skip, skipped) && skipped >= 0);
    const bool readsIntegerLimit = !limit || holdsOnlyIntegers(limit);

    ConstantOp fieldsLiteral = fields ? fields.getDefiningOp<ConstantOp>() : ConstantOp {};
    const ArrayAttr names = fieldsLiteral ? dyn_cast<ArrayAttr>(fieldsLiteral.getValue()) : ArrayAttr {};

    if (!skipsALiteralCount || !readsIntegerLimit || !holdsOnlyLists(list)) {
        return Speculation::NotSpeculatable;
    } else if (!fields || (names && names.empty())) {
        return Speculation::Speculatable;
    } else if (!names || !::db::readsHoldOnlyNullOr(list, {StringAttr {}}, {::db::CellTag::MapView})) {
        return Speculation::NotSpeculatable;
    }

    for (const Attribute name : names) {
        const StringAttr field = dyn_cast<StringAttr>(name);
        if (!field) {
            return Speculation::NotSpeculatable;
        }

        const StringRef text = field.getValue();
        const StringAttr key = StringAttr::get(getContext(), text.starts_with("^") ? text.drop_front() : text);
        const StringAttr keyOfEachElement[] = {StringAttr {}, key};

        const bool keyHasAnOrder = ::db::readsHoldOnlyNullOr(list,
                                                             keyOfEachElement,
                                                             {::db::CellTag::Int,
                                                              ::db::CellTag::UInt,
                                                              ::db::CellTag::Double,
                                                              ::db::CellTag::String,
                                                              ::db::CellTag::Bool,
                                                              ::db::CellTag::DateTime,
                                                              ::db::CellTag::Duration,
                                                              ::db::CellTag::Point,
                                                              ::db::CellTag::NodeID,
                                                              ::db::CellTag::EdgeID,
                                                              ::db::CellTag::Path});

        if (!keyHasAnOrder) {
            return Speculation::NotSpeculatable;
        }
    }

    return Speculation::Speculatable;
}

Speculation::Speculatability ListIndex::getSpeculatability() {
    return speculatableWhen(holdsOnlyLists(getLhs()));
}

Speculation::Speculatability StaticMapKey::getSpeculatability() {
    return speculatableWhen(holdsOnlyKeyedValues(getMap()));
}

Speculation::Speculatability DynamicMapKey::getSpeculatability() {
    return speculatableWhen(holdsOnlyKeyedValues(getMap()));
}

Speculation::Speculatability ContainerIndex::getSpeculatability() {
    const Value base = getBase();
    const Value index = getIndex();

    const bool readsAnElement = holdsOnlyLists(base) && holdsOnlyIntegers(index);
    if (readsAnElement) {
        return Speculation::Speculatable;
    }

    const bool readsAKey = holdsOnlyKeyedValues(base) && ::db::holdsOnlyNullOr(index, {::db::CellTag::String});

    return speculatableWhen(readsAKey);
}

double MakeList::getRowCost(const CostModelSettings& costModel) {
    return costModel._containerBuildRowCost;
}

double MakeMap::getRowCost(const CostModelSettings& costModel) {
    return costModel._containerBuildRowCost;
}

double MergeMaps::getRowCost(const CostModelSettings& costModel) {
    return costModel._containerBuildRowCost;
}

double Range::getRowCost(const CostModelSettings& costModel) {
    return costModel._containerBuildRowCost;
}

double ListSlice::getRowCost(const CostModelSettings& costModel) {
    return costModel._containerBuildRowCost;
}
