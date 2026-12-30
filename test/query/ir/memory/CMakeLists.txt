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

add_call_v3_test(test_query_ir_collected_lists_per_step_memory CollectedListsPerStepMemoryTest.cpp)
target_sources(test_query_ir_collected_lists_per_step_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_grouped_extreme_memory GroupedExtremeMemoryTest.cpp)
target_sources(test_query_ir_grouped_extreme_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_string_key_memory StringKeyMemoryTest.cpp)
target_sources(test_query_ir_string_key_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_topk_sort_memory TopKSortMemoryTest.cpp)
target_sources(test_query_ir_topk_sort_memory PRIVATE HeapSamplingSink.cpp)

add_call_v3_test(test_query_ir_collect_subquery_memory CollectSubqueryMemoryTest.cpp)
target_sources(test_query_ir_collect_subquery_memory PRIVATE HeapSamplingSink.cpp)

# A row buffer of a loop keeps the list handles of a step out of the run table.
add_turing_test(test_query_ir_list_table_bound ListTableBoundTest.cpp)

# A sort keeps a stored value as it is and copies a built one.
add_turing_test(test_query_ir_sort_kept_views SortKeptViewsTest.cpp)
target_sources(test_query_ir_sort_kept_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# A row buffer keeps a stored value as it is and copies a built one.
add_turing_test(test_query_ir_row_buffer_kept_views RowBufferKeptViewsTest.cpp)
target_sources(test_query_ir_row_buffer_kept_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# The buffer of an OPTIONAL CALL keeps a stored value as it is and copies a built one.
add_turing_test(test_query_ir_optional_call_kept_views OptionalCallKeptViewsTest.cpp)
target_sources(test_query_ir_optional_call_kept_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# A record table keeps a stored value as it is and copies a built one.
add_turing_test(test_query_ir_record_table_kept_views RecordTableKeptViewsTest.cpp)
target_sources(test_query_ir_record_table_kept_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# Every kernel that makes a view of a path's row keeps the rows of a step, after a walk and after a sort.
add_turing_test(test_query_ir_path_row_views PathRowViewsTest.cpp)
target_sources(test_query_ir_path_row_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)
add_ir_tests(test_query_ir_executor_arrays_cache ExecutorArraysCacheTest.cpp)
add_ir_tests(test_query_ir_path_arrays_cache PathArraysCacheTest.cpp)
target_sources(test_query_ir_path_arrays_cache PRIVATE ${CMAKE_SOURCE_DIR}/test/testutils/AllocationCounter.cpp)

# A loop the function body runs once frees what its steps own when it exits.
add_allocation_counting_test(test_query_ir_release_at_loop_exit ReleaseAtLoopExitTest.cpp)
target_sources(test_query_ir_release_at_loop_exit PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# A loop the function body runs once frees the chunks of every buffer its steps own when it exits.
add_turing_test(test_query_ir_step_buffers_release StepBuffersReleaseTest.cpp)
target_sources(test_query_ir_step_buffers_release PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# A loop the function body runs once frees what the aggregates, tables, joins, sorts, optional matches, comprehensions, folds, lazy constants and outputs of its steps hold when it exits.
add_turing_test(test_query_ir_released_value_stores ReleasedValueStoresTest.cpp)
target_sources(test_query_ir_released_value_stores PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)
