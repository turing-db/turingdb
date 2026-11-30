# LOAD PARQUET imports the split-export fixture pair the importer's own tests use, and
# reads the graph it built back through the engine, so the rows come out as text.
add_turing_test(test_query_ir_load_parquet_v3 LoadParquetV3Test.cpp)
target_sources(test_query_ir_load_parquet_v3 PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_parquet_v3 PRIVATE ${IR_TEST_DIR})
target_compile_definitions(test_query_ir_load_parquet_v3
    PRIVATE PARQUET_TEST_DATA_DIR="${CMAKE_SOURCE_DIR}/test/import/parquet")

# LOAD CSV reads a file out of the data directory, which the system manager's config
# names, so the load tests drive the whole engine the way the search tests do.
add_turing_test(test_query_ir_load_csv_source LoadCSVSourceTest.cpp)
target_sources(test_query_ir_load_csv_source PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_csv_source PRIVATE ${IR_TEST_DIR})

# The join cases cross a load with the SimpleGraph fixture, so they need the graph the
# search composition cases do.
add_turing_test(test_query_ir_load_csv_match LoadCSVMatchTest.cpp)
target_sources(test_query_ir_load_csv_match PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_csv_match PRIVATE ${IR_TEST_DIR})

# The import cases run their statements inside a change and submit it, so they need the
# change management the system manager holds.
add_turing_test(test_query_ir_load_csv_write LoadCSVWriteTest.cpp)
target_sources(test_query_ir_load_csv_write PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_csv_write PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_csv_field_component CSVFieldComponentTest.cpp)
target_include_directories(test_query_ir_csv_field_component PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_load_csv_optional_match LoadCSVOptionalMatchTest.cpp)
target_sources(test_query_ir_load_csv_optional_match PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_csv_optional_match PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_load_csv_composition LoadCSVCompositionTest.cpp)
target_sources(test_query_ir_load_csv_composition PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_csv_composition PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_load_jsonl_null_property LoadJsonlNullPropertyTest.cpp)
target_sources(test_query_ir_load_jsonl_null_property PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_jsonl_null_property PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_load_jsonl_edge_endpoint LoadJsonlEdgeEndpointTest.cpp)
target_sources(test_query_ir_load_jsonl_edge_endpoint PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_jsonl_edge_endpoint PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_load_csv_with_where LoadCSVWithWhereTest.cpp)
target_sources(test_query_ir_load_csv_with_where PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_csv_with_where PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_load_jsonl_list LoadJsonlListTest.cpp)
target_sources(test_query_ir_load_jsonl_list PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_jsonl_list PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_load_jsonl_empty_token_name LoadJsonlEmptyTokenNameTest.cpp)
target_sources(test_query_ir_load_jsonl_empty_token_name PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_load_jsonl_empty_token_name PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_import_option_empty_property_name ImportOptionEmptyPropertyNameTest.cpp)
target_sources(test_query_ir_import_option_empty_property_name PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_import_option_empty_property_name PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_token_name_null_byte_message TokenNameNullByteMessageTest.cpp)
target_sources(test_query_ir_token_name_null_byte_message PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_token_name_null_byte_message PRIVATE ${IR_TEST_DIR})
