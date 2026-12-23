#pragma once

#include "mlir/IR/BuiltinAttributes.h"
#include "mlir/IR/BuiltinTypes.h"
#include "mlir/IR/TypeRange.h"
#include "llvm/ADT/STLFunctionalExtras.h"
#include "llvm/ADT/SmallVector.h"

#include "StorageEnums.h"

#define GET_TYPEDEF_CLASSES
#include "StorageTypes.h.inc"

namespace mlir::storage {

// The element type of a list holding an element of each type. None, which no element
// names, joins to the other side and a list to a list element by element. A number is
// never promoted, since an element is read under its list's type, and any other pair
// joins to !storage.any.
Type joinedElementType(Type lhs, Type rhs);

// Whether @param type is the ID of a label, an edge type or a property type, or a value type:
// what a schema procedure yields
bool namesASchemaID(Type type);

// Whether a value of @param type is a map to whatever reads one: a map, or a record, the map
// whose keys the plan knows
bool namesAMap(Type type);

// The record a value of @param elementType is, nullable or not, or the one its handle names;
// no type where it is neither
RecordType recordTypeOf(Type elementType);

// The fields of the record an op builds out of @param keys over values of @param valueTypes,
// each key under what @param elementOf reads of its value's type. Inference runs ahead of the
// op's verifier, so what the verifier turns away still names a record here: a key that is no
// string or is written twice names no field, and a value naming no element is of no type.
void collectRecordFields(ArrayAttr keys,
                         TypeRange valueTypes,
                         llvm::SmallVectorImpl<std::pair<StringAttr, Type>>& fields,
                         llvm::function_ref<Type(Type)> elementOf);

}
