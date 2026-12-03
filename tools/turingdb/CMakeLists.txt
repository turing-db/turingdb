
set(turingdb_sources
    TuringDBTool.cpp
    TuringShell.cpp
    ShellTable.cpp
    ShellCompletion.cpp
    LineNoiseHandle.cpp
    ProtectedLineNoiseSink.cpp
    StartCmd.cpp
    StopCmd.cpp
    TuringDBVersion.cpp)

add_executable(turingdb ${turingdb_sources})
set_target_properties(turingdb PROPERTIES ENABLE_EXPORTS TRUE)
target_link_libraries(turingdb PUBLIC
    turing_db_s
    turing_db_parser_s
    turing_db_ast_s
    turing_db_storage_s
    turing_db_server_s
    turing_db_auth_s
    turing_db_memory_s
    turing_db_proto_client_s
    argparse
    nlohmann_json
    linenoise_s
    termcolor)

install(TARGETS turingdb DESTINATION bin)
