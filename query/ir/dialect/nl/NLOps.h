#pragma once

#include "mlir/Bytecode/BytecodeOpInterface.h"
#include "mlir/IR/BuiltinTypes.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/Dialect.h"
#include "mlir/IR/OpDefinition.h"
#include "mlir/IR/OpImplementation.h"
#include "mlir/Interfaces/InferTypeOpInterface.h"
#include "mlir/Interfaces/SideEffectInterfaces.h"

#include "NLDialect.h"
#include "NLTypes.h"
#include "StorageAttributes.h"

#include "IRConstantColumn.h"
#include "IRRaiseEffect.h"
#include "IRRowAlignment.h"
#include "IRViewSource.h"

#include "NLInterfaces.h.inc"

#define GET_OP_CLASSES
#include "NLOps.h.inc"
