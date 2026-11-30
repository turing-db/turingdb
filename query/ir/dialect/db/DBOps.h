#pragma once

#include "mlir/Bytecode/BytecodeOpInterface.h"
#include "mlir/IR/BuiltinTypes.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/Dialect.h"
#include "mlir/IR/OpDefinition.h"
#include "mlir/IR/OpImplementation.h"
#include "mlir/Interfaces/SideEffectInterfaces.h"
#include "mlir/Interfaces/InferTypeOpInterface.h"

#include "DBDialect.h"
#include "DBInterfaces.h"
#include "DBTypes.h"
#include "StorageAttributes.h"

#include "IRConstantColumn.h"
#include "IRRaiseEffect.h"

#define GET_OP_CLASSES
#include "DBOps.h.inc"
