set(cg_sources
  DBBoundColumns.cpp
  DBClauseItems.cpp
  DBHiddenColumnNames.cpp
  DBPassPipeline.cpp
  DBPassSelection.cpp
  DBProgramGenerator.cpp
  DBProgramGeneratorAggregates.cpp
  DBProgramGeneratorBranches.cpp
  DBProgramGeneratorCase.cpp
  DBProgramGeneratorExplain.cpp
  DBProgramGeneratorExpressions.cpp
  DBProgramGeneratorFunctions.cpp
  DBProgramGeneratorInFlightColumns.cpp
  DBProgramGeneratorLists.cpp
  DBProgramGeneratorMatch.cpp
  DBProgramGeneratorOrderBy.cpp
  DBProgramGeneratorPaths.cpp
  DBProgramGeneratorPatterns.cpp
  DBProgramGeneratorProjection.cpp
  DBProgramGeneratorProperties.cpp
  DBProgramGeneratorScope.cpp
  DBProgramGeneratorSegments.cpp
  DBProgramGeneratorSources.cpp
  DBProgramGeneratorSubqueries.cpp
  DBProgramGeneratorSubqueryExpressions.cpp
  DBProgramGeneratorWrites.cpp
  DBSystemProgramGenerator.cpp
  PlannerReport.cpp
)

add_library(turing_db_ir_codegen_s STATIC ${cg_sources})

target_link_libraries(turing_db_ir_codegen_s
  PRIVATE
  turing_db_ir_dbdialect_s
  turing_db_ir_common_s
  turing_common_s
  turing_db_frontend_cypher_s
  turing_db_ast_s
  turing_db_procedures_s
  turing_db_import_common_s
  turing_db_io_fs_s
  turing_vector_s
  nlohmann_json::nlohmann_json
)

target_include_directories(turing_db_ir_codegen_s PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
