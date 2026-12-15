#include "StorageTypes.h"

#include <algorithm>

#include "StorageDialect.h"
#include "NullLiteralType.h"

#include "mlir/IR/Builders.h"
#include "mlir/IR/DialectImplementation.h"
#include "llvm/ADT/DenseSet.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/TypeSwitch.h"

using namespace mlir::storage;

#include "StorageEnums.cpp.inc"

mlir::LogicalResult NullableType::verify(llvm::function_ref<mlir::InFlightDiagnostic()> emitError,
                                         mlir::Type valueType) {
    if (mlir::holdsItsOwnNull(valueType)) {
        return emitError() << "a column of entities, paths or tagged cells holds its own null, so it is never nullable";
    }

    return mlir::success();
}

bool mlir::storage::reducesToADouble(AggregateKind kind, Type values) {
    const bool averagesNumbers = kind == AggregateKind::Avg && !isa<DurationType, PointType, AnyType>(values);

    return averagesNumbers
        || kind == AggregateKind::StDev
        || kind == AggregateKind::StDevP;
}

bool mlir::storage::reducesToADouble(GroupAggregateKind kind, Type values) {
    switch (kind) {
        case GroupAggregateKind::Avg:
        case GroupAggregateKind::AvgDistinct:
            return reducesToADouble(AggregateKind::Avg, values);
        break;

        case GroupAggregateKind::StDev:
        case GroupAggregateKind::StDevP:
        case GroupAggregateKind::StDevDistinct:
        case GroupAggregateKind::StDevPDistinct:
            return true;
        break;

        case GroupAggregateKind::Count:
        case GroupAggregateKind::CountDistinct:
        case GroupAggregateKind::CountRows:
        case GroupAggregateKind::Sum:
        case GroupAggregateKind::SumDistinct:
        case GroupAggregateKind::Min:
        case GroupAggregateKind::Max:
        case GroupAggregateKind::First:
            return false;
        break;
    }

    return false;
}

mlir::Type mlir::storage::joinedElementType(Type lhs, Type rhs) {
    MLIRContext* const context = lhs.getContext();

    size_t listDepth = 0;
    Type joined;

    while (!joined) {
        const ListType lhsList = dyn_cast<ListType>(lhs);
        const ListType rhsList = dyn_cast<ListType>(rhs);

        if (lhs == rhs || isa<NoneType>(rhs)) {
            joined = lhs;
        } else if (isa<NoneType>(lhs)) {
            joined = rhs;
        } else if (lhsList && rhsList) {
            lhs = lhsList.getElementType();
            rhs = rhsList.getElementType();
            listDepth++;
        } else {
            joined = AnyType::get(context);
        }
    }

    for (size_t level = 0; level < listDepth; level++) {
        joined = ListType::get(context, joined);
    }

    return joined;
}

bool mlir::storage::namesASchemaID(Type type) {
    return isa<LabelIDType, EdgeTypeIDType, PropertyTypeIDType, ValueTypeType>(type);
}

bool mlir::storage::namesAMap(Type type) {
    return isa<MapType, RecordType>(type);
}

RecordType mlir::storage::recordTypeOf(Type elementType) {
    const NullableType nullable = llvm::dyn_cast_or_null<NullableType>(elementType);
    const Type value = nullable ? nullable.getValueType() : elementType;

    if (const RecordRefType handle = llvm::dyn_cast_or_null<RecordRefType>(value)) {
        return handle.getRecordType();
    }

    return llvm::dyn_cast_or_null<RecordType>(value);
}

void mlir::storage::collectRecordFields(ArrayAttr keys,
                                        TypeRange valueTypes,
                                        llvm::SmallVectorImpl<std::pair<StringAttr, Type>>& fields,
                                        llvm::function_ref<Type(Type)> elementOf) {
    if (!keys) {
        return;
    }

    llvm::SmallDenseSet<llvm::StringRef, 8> seenNames;

    for (const auto [key, valueType] : llvm::zip(keys, valueTypes)) {
        const StringAttr name = llvm::dyn_cast<StringAttr>(key);
        if (!name || !seenNames.insert(name.getValue()).second) {
            continue;
        }

        const Type element = elementOf(valueType);
        fields.emplace_back(name, element ? element : Type(NoneType::get(valueType.getContext())));
    }
}

void RecordType::splitSortedFields(llvm::MutableArrayRef<std::pair<mlir::StringAttr, mlir::Type>> fields,
                                   llvm::SmallVectorImpl<mlir::StringAttr>& fieldNames,
                                   llvm::SmallVectorImpl<mlir::Type>& fieldTypes) {
    std::ranges::stable_sort(fields, [](const auto& lhs, const auto& rhs) {
        return lhs.first.getValue() < rhs.first.getValue();
    });

    fieldNames.reserve(fields.size());
    fieldTypes.reserve(fields.size());

    for (const auto& [name, type] : fields) {
        fieldNames.push_back(name);
        fieldTypes.push_back(type);
    }
}

mlir::Type RecordType::lookup(llvm::StringRef name) const {
    const llvm::ArrayRef<mlir::StringAttr> fieldNames = getFieldNames();
    const auto nameIt = std::ranges::lower_bound(fieldNames, name, {}, &mlir::StringAttr::getValue);

    const bool holdsTheField = nameIt != fieldNames.end() && nameIt->getValue() == name;
    if (!holdsTheField) {
        return {};
    }

    return getFieldTypes()[nameIt - fieldNames.begin()];
}

mlir::LogicalResult RecordType::verify(llvm::function_ref<mlir::InFlightDiagnostic()> emitError,
                                       llvm::ArrayRef<mlir::StringAttr> fieldNames,
                                       llvm::ArrayRef<mlir::Type> fieldTypes) {
    if (fieldNames.size() != fieldTypes.size()) {
        return emitError() << "a record holds one type per field, not " << fieldTypes.size() << " for " << fieldNames.size();
    }

    for (size_t index = 0; index < fieldNames.size(); index++) {
        const bool holdsAField = fieldNames[index] && fieldTypes[index];
        if (!holdsAField) {
            return emitError() << "a record field needs a name and a type";
        } else if (index == 0) {
            continue;
        }

        const llvm::StringRef previous = fieldNames[index - 1].getValue();
        const llvm::StringRef current = fieldNames[index].getValue();

        if (previous >= current) {
            return emitError() << "the fields of a record are sorted and distinct, and '" << current
                               << "' follows '" << previous << "'";
        }
    }

    return mlir::success();
}

mlir::Type RecordType::parse(mlir::AsmParser& parser) {
    const llvm::SMLoc location = parser.getCurrentLocation();
    llvm::SmallVector<std::pair<mlir::StringAttr, mlir::Type>> fields;

    const auto parseField = [&]() -> mlir::ParseResult {
        std::string name;
        mlir::Type type;

        if (parser.parseKeywordOrString(&name) || parser.parseColon() || parser.parseType(type)) {
            return mlir::failure();
        }

        fields.emplace_back(mlir::StringAttr::get(parser.getContext(), name), type);
        return mlir::success();
    };

    if (parser.parseCommaSeparatedList(mlir::AsmParser::Delimiter::LessGreater, parseField)) {
        return {};
    }

    return RecordType::getChecked([&]() { return parser.emitError(location); },
                                  parser.getContext(),
                                  llvm::MutableArrayRef<std::pair<mlir::StringAttr, mlir::Type>> {fields});
}

void RecordType::print(mlir::AsmPrinter& printer) const {
    const llvm::ArrayRef<mlir::StringAttr> fieldNames = getFieldNames();
    const llvm::ArrayRef<mlir::Type> fieldTypes = getFieldTypes();

    printer << "<";

    for (size_t index = 0; index < fieldNames.size(); index++) {
        if (index > 0) {
            printer << ", ";
        }

        printer.printKeywordOrString(fieldNames[index].getValue());
        printer << ": ";
        printer.printType(fieldTypes[index]);
    }

    printer << ">";
}

mlir::LogicalResult RecordRefType::verify(llvm::function_ref<mlir::InFlightDiagnostic()> emitError, mlir::Type record) {
    if (!llvm::isa_and_nonnull<RecordType>(record)) {
        return emitError() << "a record handle names the record type of the table it points into";
    }

    return mlir::success();
}

mlir::LogicalResult ListRefType::verify(llvm::function_ref<mlir::InFlightDiagnostic()> emitError, mlir::Type list) {
    if (!llvm::isa_and_nonnull<ListType>(list)) {
        return emitError() << "a list handle names the list type it lays out to";
    }

    return mlir::success();
}

#define GET_TYPEDEF_CLASSES
#include "StorageTypes.cpp.inc"

void Storage::registerTypes() {
    addTypes<
#define GET_TYPEDEF_LIST
#include "StorageTypes.cpp.inc"
    >();
}

