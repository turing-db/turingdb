#include "IRPropertyLiteral.h"

#include "mlir/IR/BuiltinAttributeInterfaces.h"
#include "mlir/IR/BuiltinAttributes.h"

#include "NumberOrder.h"
#include "statistics/DistinctValueHash.h"

using namespace db;

namespace {

template <Number Target>
bool convertNumber(const PropertyLiteral& given, PropertyLiteral& converted) {
    Target number {};

    bool converts = false;
    if (const int64_t* integer = std::get_if<int64_t>(&given)) {
        converts = convertNumberExactly(*integer, number);
    } else if (const double* floating = std::get_if<double>(&given)) {
        converts = convertNumberExactly(*floating, number);
    }

    if (converts) {
        converted = number;
    }

    return converts;
}

}

bool db::readPropertyLiteral(mlir::TypedAttr literal, PropertyLiteral& value) {
    const mlir::IntegerAttr integer = mlir::dyn_cast_or_null<mlir::IntegerAttr>(literal);
    const mlir::FloatAttr floating = mlir::dyn_cast_or_null<mlir::FloatAttr>(literal);
    const mlir::StringAttr string = mlir::dyn_cast_or_null<mlir::StringAttr>(literal);
    const bool isBoolLiteral = integer && integer.getType().isSignlessInteger(1);

    if (isBoolLiteral) {
        value = CustomBool(integer.getInt() != 0);
    } else if (integer) {
        value = integer.getInt();
    } else if (floating) {
        value = floating.getValueAsDouble();
    } else if (string) {
        value = std::string(string.getValue());
    } else {
        return false;
    }

    return true;
}

bool db::convertPropertyLiteral(ValueType stored, const PropertyLiteral& given, PropertyLiteral& converted) {
    if (stored == ValueType::Int64) {
        return convertNumber<types::Int64::Primitive>(given, converted);
    } else if (stored == ValueType::UInt64) {
        return convertNumber<types::UInt64::Primitive>(given, converted);
    } else if (stored == ValueType::Double) {
        return convertNumber<types::Double::Primitive>(given, converted);
    } else if (stored == ValueType::Bool && std::holds_alternative<CustomBool>(given)) {
        converted = given;
        return true;
    } else if (stored == ValueType::String && std::holds_alternative<std::string>(given)) {
        converted = given;
        return true;
    }

    return false;
}

uint64_t db::hashPropertyLiteral(const PropertyLiteral& value) {
    if (const int64_t* integer = std::get_if<int64_t>(&value)) {
        return hashDistinctValue<types::Int64>(*integer);
    } else if (const uint64_t* unsignedInteger = std::get_if<uint64_t>(&value)) {
        return hashDistinctValue<types::UInt64>(*unsignedInteger);
    } else if (const double* floating = std::get_if<double>(&value)) {
        return hashDistinctValue<types::Double>(*floating);
    } else if (const CustomBool* boolean = std::get_if<CustomBool>(&value)) {
        return hashDistinctValue<types::Bool>(*boolean);
    }

    return hashDistinctValue<types::String>(std::get<std::string>(value));
}
