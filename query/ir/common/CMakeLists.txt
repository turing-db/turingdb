
set(LLVM_TARGET_DEFINITIONS IRViewSource.td)
mlir_tablegen(IRViewSource.h.inc   -gen-op-interface-decls  EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS})
mlir_tablegen(IRViewSource.cpp.inc -gen-op-interface-defs   EXTRA_INCLUDES ${MLIR_INCLUDE_DIRS})
add_public_tablegen_target(IRCommonIncGen)

set(ir_common_sources 
    IRModuleInspector.cpp
    ExplainReport.cpp
    IRConstantColumn.cpp
    IRContext.cpp
    IRRaiseEffect.cpp
    IRListSettings.cpp
    IRRange.cpp
    IRRecordSettings.cpp
    IRRowAlignment.cpp
    IRValueTypes.cpp
    IRViewOwners.cpp
    IRViewSource.cpp
    IRException.cpp
    IRPropertyLiteral.cpp)

add_library(turing_db_ir_common_s STATIC ${ir_common_sources})
add_dependencies(turing_db_ir_common_s IRCommonIncGen)

target_link_libraries(turing_db_ir_common_s
    PRIVATE
        MLIRIR
        MLIRFuncDialect
        MLIRSideEffectInterfaces
        turing_db_ir_storagedialect_s
        turing_db_procedures_s

    PUBLIC
        turing_db_query_common_s)

target_include_directories(turing_db_ir_common_s PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_CURRENT_BINARY_DIR})

target_include_directories(turing_db_ir_common_s PRIVATE 
    ${MLIR_INCLUDE_DIRS}
    ${LLVM_INCLUDE_DIRS})
