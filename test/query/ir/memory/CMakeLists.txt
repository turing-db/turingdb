add_call_v3_test(test_query_ir_per_row_value_memory PerRowValueMemoryTest.cpp)
target_sources(test_query_ir_per_row_value_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_property_read_by_name_memory PropertyReadByNameMemoryTest.cpp)
target_sources(test_query_ir_property_read_by_name_memory PRIVATE HeapSamplingSink.cpp)

add_turing_test(test_query_ir_retained_values_across_chunks RetainedValuesAcrossChunksTest.cpp)
target_link_libraries(test_query_ir_retained_values_across_chunks PRIVATE
        turing_db_s
        turing_testenv_s
        turing_db_examples_s
        turing_db_system_s
        turing_db_storage_s
        turing_db_ir_exec_s
        turing_ir_test_rows_s)
target_include_directories(test_query_ir_retained_values_across_chunks PRIVATE ${IR_TEST_DIR})

add_call_v3_test(test_query_ir_cell_copy_memory CellCopyMemoryTest.cpp)
target_sources(test_query_ir_cell_copy_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_buffer_chunk_memory BufferChunkMemoryTest.cpp)
target_sources(test_query_ir_buffer_chunk_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_collect_groups_memory CollectGroupsMemoryTest.cpp)
target_sources(test_query_ir_collect_groups_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_collect_repeated_view_memory CollectRepeatedViewMemoryTest.cpp)
target_sources(test_query_ir_collect_repeated_view_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_collected_cell_list_memory CollectedCellListMemoryTest.cpp)
target_sources(test_query_ir_collected_cell_list_memory PRIVATE HeapSamplingSink.cpp)
