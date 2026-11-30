#include "StorageAttributes.h"

#include <algorithm>

#include "StorageDialect.h"

#include "mlir/IR/Builders.h"
#include "mlir/IR/DialectImplementation.h"
#include "llvm/ADT/TypeSwitch.h"

using namespace mlir::storage;

#define GET_ATTRDEF_CLASSES
#include "StorageAttributes.cpp.inc"

mlir::LogicalResult ParameterAttr::verify(llvm::function_ref<mlir::InFlightDiagnostic()> emitError,
                                          llvm::StringRef name,
                                          mlir::Type type) {
    if (name.empty()) {
        return emitError() << "a parameter needs a name";
    }

    return mlir::success();
}

void MapAttr::splitSortedEntries(llvm::MutableArrayRef<std::pair<mlir::StringAttr, mlir::Attribute>> entries,
                                 llvm::SmallVectorImpl<mlir::StringAttr>& keys,
                                 llvm::SmallVectorImpl<mlir::Attribute>& values) {
    std::ranges::stable_sort(entries, [](const auto& lhs, const auto& rhs) {
        return lhs.first.getValue() < rhs.first.getValue();
    });

    keys.reserve(entries.size());
    values.reserve(entries.size());

    for (const auto& [key, value] : entries) {
        keys.push_back(key);
        values.push_back(value);
    }
}

mlir::Attribute MapAttr::lookup(mlir::StringAttr key) const {
    const llvm::ArrayRef<mlir::StringAttr> keys = getKeys();
    const llvm::StringRef name = key.getValue();
    const auto keyIt = std::ranges::lower_bound(keys, name, {}, &mlir::StringAttr::getValue);

    const bool holdsTheKey = keyIt != keys.end() && keyIt->getValue() == name;
    if (!holdsTheKey) {
        return {};
    }

    return getValues()[keyIt - keys.begin()];
}

mlir::LogicalResult MapAttr::verify(llvm::function_ref<mlir::InFlightDiagnostic()> emitError,
                                    llvm::ArrayRef<mlir::StringAttr> keys,
                                    llvm::ArrayRef<mlir::Attribute> values) {
    if (keys.size() != values.size()) {
        return emitError() << "a map holds one value per key, not " << values.size() << " for " << keys.size();
    }

    for (size_t index = 0; index < keys.size(); index++) {
        const bool holdsAnEntry = keys[index] && values[index];
        if (!holdsAnEntry) {
            return emitError() << "a map entry needs a key and a value";
        } else if (index == 0) {
            continue;
        }

        const llvm::StringRef previous = keys[index - 1].getValue();
        const llvm::StringRef current = keys[index].getValue();

        if (previous >= current) {
            return emitError() << "the keys of a map are sorted and distinct, and '" << current
                               << "' follows '" << previous << "'";
        }
    }

    return mlir::success();
}

mlir::Attribute MapAttr::parse(mlir::AsmParser& parser, mlir::Type type) {
    const llvm::SMLoc location = parser.getCurrentLocation();
    llvm::SmallVector<std::pair<mlir::StringAttr, mlir::Attribute>> entries;

    const auto parseEntry = [&]() -> mlir::ParseResult {
        std::string key;
        mlir::Attribute value;

        if (parser.parseKeywordOrString(&key) || parser.parseEqual() || parser.parseAttribute(value)) {
            return mlir::failure();
        }

        entries.emplace_back(mlir::StringAttr::get(parser.getContext(), key), value);
        return mlir::success();
    };

    if (parser.parseLess()
        || parser.parseCommaSeparatedList(mlir::AsmParser::Delimiter::Braces, parseEntry)
        || parser.parseGreater()) {
        return {};
    }

    return MapAttr::getChecked([&]() { return parser.emitError(location); },
                               parser.getContext(),
                               llvm::MutableArrayRef<std::pair<mlir::StringAttr, mlir::Attribute>> {entries});
}

void MapAttr::print(mlir::AsmPrinter& printer) const {
    const llvm::ArrayRef<mlir::StringAttr> keys = getKeys();
    const llvm::ArrayRef<mlir::Attribute> values = getValues();

    printer << "<{";

    for (size_t index = 0; index < keys.size(); index++) {
        if (index > 0) {
            printer << ", ";
        }

        printer.printKeywordOrString(keys[index].getValue());
        printer << " = ";
        printer.printAttribute(values[index]);
    }

    printer << "}>";
}

void Storage::registerAttributes() {
    addAttributes<
#define GET_ATTRDEF_LIST
#include "StorageAttributes.cpp.inc"
    >();
}
