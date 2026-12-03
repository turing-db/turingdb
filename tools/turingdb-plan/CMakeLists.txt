set(turingdb_plan_sources
    TuringDBPlanTool.cpp
    PlanTool.cpp
    PlanOverridesReader.cpp)

add_executable(turingdb-plan ${turingdb_plan_sources})
target_link_libraries(turingdb-plan
    PUBLIC  turing_db_s
            turing_db_storage_s
            turing_db_interpreter_s
            turing_db_ast_s
            turing_db_parser_s
            turing_db_analyzer_s
            turing_db_frontend_cypher_s
            turing_db_ir_codegen_s
            turing_db_ir_lowering_s
            turing_db_ir_dbdialect_s
            turing_db_query_common_s
            argparse
    PRIVATE nlohmann_json)

install(TARGETS turingdb-plan DESTINATION bin)
