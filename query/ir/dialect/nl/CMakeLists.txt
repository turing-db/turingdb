# Set the root tablegen file of all subsequent calls to
# `mlir_tablegen` to be NLDialect.td
set(LLVM_TARGET_DEFINITIONS NLDialect.td)

# Perform codegen from TableGen
#             Generated file     File type          Current dialect  Add needed mlir headers
mlir_tablegen(NLDialect.h.inc    -gen-dialect-decls -dialect nl  EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS} ${IR_COMMON_SOURCE_DIR})
mlir_tablegen(NLDialect.cpp.inc  -gen-dialect-defs  -dialect nl  EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS} ${IR_COMMON_SOURCE_DIR})

set(LLVM_TARGET_DEFINITIONS NLOps.td)
mlir_tablegen(NLOps.h.inc        -gen-op-decls      -dialect nl  EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS} ${STORAGE_DIALECT_SOURCE_DIR} ${IR_COMMON_SOURCE_DIR})
mlir_tablegen(NLOps.cpp.inc      -gen-op-defs       -dialect nl  EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS} ${STORAGE_DIALECT_SOURCE_DIR} ${IR_COMMON_SOURCE_DIR})

set(LLVM_TARGET_DEFINITIONS NLTypes.td)
mlir_tablegen(NLTypes.h.inc      -gen-typedef-decls     -dialect nl --typedefs-dialect nl EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS} ${STORAGE_DIALECT_SOURCE_DIR} ${IR_COMMON_SOURCE_DIR})
mlir_tablegen(NLTypes.cpp.inc    -gen-typedef-defs      -dialect nl --typedefs-dialect nl EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS} ${STORAGE_DIALECT_SOURCE_DIR} ${IR_COMMON_SOURCE_DIR})

set(LLVM_TARGET_DEFINITIONS NLInterfaces.td)
mlir_tablegen(NLInterfaces.h.inc   -gen-op-interface-decls  EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS})
mlir_tablegen(NLInterfaces.cpp.inc -gen-op-interface-defs   EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS})

# Creates CMAKE target with all included .inc files, the lib depends on this
add_public_tablegen_target(NLDialectIncGen)

set_source_files_properties(
  NLAggregateOps.cpp
  NLChunkTypes.cpp
  NLDialect.cpp
  NLExpressionOps.cpp
  NLHopOps.cpp
  NLListOps.cpp
  NLOps.cpp
  NLPathOps.cpp
  NLRowOps.cpp
  NLScanOps.cpp
  NLSourceOps.cpp
  NLTypes.cpp
  NLViewSources.cpp
  NLWriteOps.cpp
  PROPERTIES COMPILE_FLAGS "-Wno-uninitialized -Wno-ambiguous-reversed-operator"
)

# Compiles .cpp files; needs the codegen first, hence the DEPENDS clause
add_mlir_library(turing_db_ir_nldialect_s
  NLAggregateOps.cpp
  NLChunkTypes.cpp
  NLDialect.cpp
  NLExpressionOps.cpp
  NLHopOps.cpp
  NLListOps.cpp
  NLOps.cpp
  NLPathOps.cpp
  NLRowOps.cpp
  NLScanOps.cpp
  NLSourceOps.cpp
  NLTypes.cpp
  NLViewSources.cpp
  NLWriteOps.cpp

  DEPENDS
  NLDialectIncGen
  IRCommonIncGen

  LINK_LIBS PUBLIC
  MLIRIR
  MLIRSupport
  MLIRFuncDialect
  MLIRInferTypeOpInterface
  MLIRBuiltinToLLVMIRTranslation
  turing_db_ir_storagedialect_s
  turing_db_ir_common_s
)

# Ensure we have MLIR and LLVM includes, as well as the headers in current dir
target_include_directories(turing_db_ir_nldialect_s PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}
  ${CMAKE_CURRENT_BINARY_DIR}
  ${STORAGE_DIALECT_BINARY_DIR}
  ${IR_COMMON_SOURCE_DIR}
  ${MLIR_INCLUDE_DIRS}
  ${LLVM_INCLUDE_DIRS}
)
