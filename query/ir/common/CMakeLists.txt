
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
    IRException.cpp)

add_library(turing_db_ir_common_s STATIC ${ir_common_sources})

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
    ${CMAKE_CURRENT_SOURCE_DIR})

target_include_directories(turing_db_ir_common_s PRIVATE 
    ${MLIR_INCLUDE_DIRS}
    ${LLVM_INCLUDE_DIRS})
