#pragma once

#include <stdint.h>

#include <string>
#include <variant>

#include "metadata/PropertyType.h"

namespace mlir {
class TypedAttr;
}

namespace db {

using PropertyLiteral = std::variant<int64_t, uint64_t, double, CustomBool, std::string>;

// The scalar a literal attribute names. False for a literal no property value is compared to
bool readPropertyLiteral(mlir::TypedAttr literal, PropertyLiteral& value);

// The value of type @p stored equal to @p given: a number equals a number of another type by
// value, so 32.0 finds an age of 32. Any other pairing - a negative integer against UInt64,
// 32.5 against Int64, a string against a number - converts to nothing
bool convertPropertyLiteral(ValueType stored, const PropertyLiteral& given, PropertyLiteral& converted);

// The hash the property sketches keep of the stored value @p value
uint64_t hashPropertyLiteral(const PropertyLiteral& value);

}
