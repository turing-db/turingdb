set(ir_lowering_sources
    DBLowering.cpp
    DBLoweringAggregates.cpp
    DBLoweringBranches.cpp
    DBLoweringChunkConversions.cpp
    DBLoweringChunkTypes.cpp
    DBLoweringDependentJoins.cpp
    DBLoweringExpressions.cpp
    DBLoweringFunctionEmitters.cpp
    DBLoweringFunctions.cpp
    DBLoweringHops.cpp
    DBLoweringJoins.cpp
    DBLoweringLimits.cpp
    DBLoweringLists.cpp
    DBLoweringLoops.cpp
    DBLoweringPaths.cpp
    DBLoweringProperties.cpp
    DBLoweringRowAlignment.cpp
    DBLoweringRowFlow.cpp
    DBLoweringRows.cpp
    DBLoweringScans.cpp
    DBLoweringSources.cpp
    DBLoweringSubqueries.cpp
    DBLoweringWrites.cpp
    DBProbeCondition.cpp)

add_library(turing_db_ir_lowering_s STATIC ${ir_lowering_sources})

target_link_libraries(turing_db_ir_lowering_s
    PUBLIC
        turing_db_ir_dbdialect_s
        turing_db_ir_nldialect_s

    PRIVATE
        turing_db_ir_common_s
        turing_db_storage_s
        turing_db_procedures_s)

target_include_directories(turing_db_ir_lowering_s PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR})

target_include_directories(turing_db_ir_lowering_s PRIVATE
    ${MLIR_INCLUDE_DIRS}
    ${LLVM_INCLUDE_DIRS})
