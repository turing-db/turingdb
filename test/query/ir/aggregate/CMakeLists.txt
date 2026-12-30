add_ir_tests(test_query_ir_group_aggregate GroupAggregateTest.cpp)

add_ir_tests(test_query_ir_collect CollectTest.cpp)

# A grouping key computed from constants alone, which the lowering has to lay out over
# the rows it stands for before the group assignment reads it.
add_ir_tests(test_query_ir_constant_grouping_key ConstantGroupingKeyTest.cpp)

# The same shape as the reported Cypher queries, end to end on the v3 engine.
add_turing_test(test_query_ir_constant_grouping_key_query ConstantGroupingKeyQueryTest.cpp)
target_sources(test_query_ir_constant_grouping_key_query PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_constant_grouping_key_query PRIVATE ${IR_TEST_DIR})

# The chunked collect tests force the collect fold to span chunk boundaries.
add_ir_tests(test_query_ir_collect_chunked CollectChunkedTest.cpp)

# The collect row-alignment and drain tests run against the shared SimpleGraph fixture.
add_ir_tests(test_query_ir_collect_row_alignment CollectRowAlignmentTest.cpp)

add_ir_tests(test_query_ir_collect_drain CollectDrainTest.cpp)

add_ir_tests(test_query_ir_collect_result_type CollectResultTypeTest.cpp)

add_ir_tests(test_query_ir_collect_aggregate_kind CollectAggregateKindTest.cpp)

add_call_v3_test(test_query_ir_collect_concatenation CollectConcatenationTest.cpp)

# The Cypher-level collect tests drive queries end to end through QueryInterpreterV3.
add_ir_tests(test_query_ir_cypher_collect CypherCollectTest.cpp)

add_ir_tests(test_query_ir_cypher_collect_distinct_entity CypherCollectDistinctEntityTest.cpp)

add_ir_tests(test_query_ir_cypher_collect_element_type CypherCollectElementTypeTest.cpp)

add_ir_tests(test_query_ir_cypher_collect_aggregate CypherCollectAggregateTest.cpp)

add_ir_tests(test_query_ir_cypher_collect_input CypherCollectInputTest.cpp)

add_ir_tests(test_query_ir_count_from_metadata CountFromMetadataTest.cpp)

# The keyless collect drain emits its one group whether or not a row arrived, against the
# shared SimpleGraph fixture and an empty graph.
add_ir_tests(test_query_ir_keyless_collect_empty_input KeylessCollectEmptyInputTest.cpp)

add_turing_test(test_query_ir_list_index_aggregate ListIndexAggregateTest.cpp)
target_include_directories(test_query_ir_list_index_aggregate PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_group_aggregate_arithmetic GroupAggregateArithmeticTest.cpp)
target_include_directories(test_query_ir_group_aggregate_arithmetic PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_group_aggregate_expression GroupAggregateExpressionTest.cpp)
target_include_directories(test_query_ir_group_aggregate_expression PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_distinct CountDistinctTest.cpp)
target_include_directories(test_query_ir_count_distinct PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_nested_aggregate_projection NestedAggregateProjectionTest.cpp)
target_include_directories(test_query_ir_nested_aggregate_projection PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_aggregate_over_constant_alias AggregateOverConstantAliasTest.cpp)
target_include_directories(test_query_ir_aggregate_over_constant_alias PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_with_aggregate WithAggregateTest.cpp)
target_include_directories(test_query_ir_with_aggregate PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_with_collect WithCollectTest.cpp)
target_include_directories(test_query_ir_with_collect PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_cypher_multi_collect CypherMultiCollectTest.cpp)
target_include_directories(test_query_ir_cypher_multi_collect PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_wildcard_input CountWildcardInputTest.cpp)
target_include_directories(test_query_ir_count_wildcard_input PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_distinct_ordering CountDistinctOrderingTest.cpp)
target_include_directories(test_query_ir_count_distinct_ordering PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_distinct_argument CountDistinctArgumentTest.cpp)
target_include_directories(test_query_ir_count_distinct_argument PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_distinct_grouping CountDistinctGroupingTest.cpp)
target_include_directories(test_query_ir_count_distinct_grouping PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_distinct_value CountDistinctValueTest.cpp)
target_include_directories(test_query_ir_count_distinct_value PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_aggregate_over_constant_arithmetic AggregateOverConstantArithmeticTest.cpp)
target_include_directories(test_query_ir_aggregate_over_constant_arithmetic PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_wildcard_empty_input CountWildcardEmptyInputTest.cpp)
target_include_directories(test_query_ir_count_wildcard_empty_input PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_from_metadata_query CountFromMetadataQueryTest.cpp)

add_turing_test(test_query_ir_aggregate_with_return_items AggregateWithReturnItemsTest.cpp)
target_sources(test_query_ir_aggregate_with_return_items PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_aggregate_with_return_items PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_avg_unwind AvgUnwindTest.cpp)
target_sources(test_query_ir_avg_unwind PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_avg_unwind PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_avg_empty AvgEmptyTest.cpp)
target_sources(test_query_ir_avg_empty PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_avg_empty PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_avg_literal AvgLiteralTest.cpp)
target_sources(test_query_ir_avg_literal PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_avg_literal PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_alias CountAliasTest.cpp)
target_sources(test_query_ir_count_alias PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_count_alias PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_list_grouping_key ListGroupingKeyTest.cpp)
target_include_directories(test_query_ir_list_grouping_key PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_min_max_orderable MinMaxOrderableTest.cpp)
target_include_directories(test_query_ir_min_max_orderable PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_min_max_over_lists MinMaxOverListsTest.cpp)
target_include_directories(test_query_ir_min_max_over_lists PRIVATE ${IR_TEST_DIR})

# Reductions over a column that is null on every row, run end to end over SimpleGraph.
add_turing_test(test_query_ir_null_aggregate NullAggregateTest.cpp)
target_include_directories(test_query_ir_null_aggregate PRIVATE ${IR_TEST_DIR})

add_ir_tests(test_query_ir_grouped_distinct_container_count GroupedDistinctContainerCountTest.cpp)

# A node or an edge indexed out of a collected list, run end to end against simpledb.
add_turing_test(test_query_ir_collected_entity_index CollectedEntityIndexTest.cpp)
target_sources(test_query_ir_collected_entity_index PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_collected_entity_index PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_null_column_aggregate_pair NullColumnAggregatePairTest.cpp)
target_include_directories(test_query_ir_null_column_aggregate_pair PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_min_max_over_nullable MinMaxOverNullableTest.cpp)
target_include_directories(test_query_ir_min_max_over_nullable PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_integer_sum_past_null IntegerSumPastNullTest.cpp)
target_include_directories(test_query_ir_integer_sum_past_null PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_tagged_cell_sum TaggedCellSumTest.cpp)
target_include_directories(test_query_ir_tagged_cell_sum PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_keyless_aggregates_over_element_ops KeylessAggregatesOverElementOpsTest.cpp)
target_sources(test_query_ir_keyless_aggregates_over_element_ops PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp ${IR_TEST_DIR}/CallV3Test.cpp)
target_include_directories(test_query_ir_keyless_aggregates_over_element_ops PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_list_comprehension_aggregate_order_by ListComprehensionAggregateOrderByTest.cpp)
target_include_directories(test_query_ir_list_comprehension_aggregate_order_by PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_count_comparison CountComparisonTest.cpp)

add_turing_test(test_query_ir_component_of_grouping_key ComponentOfGroupingKeyTest.cpp)
target_include_directories(test_query_ir_component_of_grouping_key PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_grouping_key_in_container GroupingKeyInContainerTest.cpp)
target_include_directories(test_query_ir_grouping_key_in_container PRIVATE ${IR_TEST_DIR})

# collect() over toString() results.
add_call_v3_test(test_query_ir_collect_computed_string CollectComputedStringTest.cpp)

add_turing_test(test_query_ir_count_distinct_case CountDistinctCaseTest.cpp)

add_turing_test(test_query_ir_standard_deviation StandardDeviationTest.cpp)
target_sources(test_query_ir_standard_deviation PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_standard_deviation PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_percentile PercentileTest.cpp)
target_sources(test_query_ir_percentile PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_percentile PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_aggregate_over_computed_constant AggregateOverComputedConstantTest.cpp)
target_sources(test_query_ir_aggregate_over_computed_constant PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_link_libraries(test_query_ir_aggregate_over_computed_constant PRIVATE
        turing_db_s
        turing_testenv_s
        turing_db_examples_s
        turing_db_system_s
        turing_db_storage_s
        turing_db_ir_exec_s)
target_include_directories(test_query_ir_aggregate_over_computed_constant PRIVATE ${IR_TEST_DIR})

add_call_v3_test(test_query_ir_grouped_count_distinct GroupedCountDistinctTest.cpp)

add_call_v3_test(test_query_ir_constant_key_empty_input ConstantKeyEmptyInputTest.cpp)

# Grouping under constant keys, over OPTIONAL MATCH, WITH chains, CALL bodies and every aggregate.
add_ir_tests(test_query_ir_constant_key_composition ConstantKeyCompositionTest.cpp)

# Grouping under constant keys over the rows a CREATE or a MERGE writes.
add_ir_tests(test_query_ir_constant_key_write ConstantKeyWriteTest.cpp)

# A collect or a percentile beside other aggregates of one projection, in either order.
add_ir_tests(test_query_ir_collect_beside_aggregates CollectBesideAggregatesTest.cpp)

add_turing_test(test_query_ir_limit_past_a_collect LimitPastACollectTest.cpp)

add_turing_test(test_query_ir_duration_sum_average DurationSumAverageTest.cpp)

add_turing_test(test_query_ir_duration_sum_overflow DurationSumOverflowTest.cpp)

add_turing_test(test_query_ir_duration_sum_row_order DurationSumRowOrderTest.cpp)

add_turing_test(test_query_ir_percentile_held_in_a_cell PercentileHeldInACellTest.cpp)

add_turing_test(test_query_ir_group_aggregate_state GroupAggregateStateTest.cpp)

add_turing_test(test_query_ir_group_table GroupTableTest.cpp)
add_turing_test(test_query_ir_serialized_key_in_place SerializedKeyInPlaceTest.cpp)
add_turing_test(test_query_ir_serialized_key_empty_append SerializedKeyEmptyAppendTest.cpp)
add_turing_test(test_query_ir_keyless_aggregate_state KeylessAggregateStateTest.cpp)
add_turing_test(test_query_ir_group_distinct_tally GroupDistinctTallyTest.cpp)

add_turing_test(test_query_ir_count_over_nullable_schema_id CountOverNullableSchemaIDTest.cpp)
target_sources(test_query_ir_count_over_nullable_schema_id PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_count_over_nullable_schema_id PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_nullable_aggregate_kernels NullableAggregateKernelsTest.cpp)
target_include_directories(test_query_ir_nullable_aggregate_kernels PRIVATE ${IR_TEST_DIR})

add_ir_tests(test_query_ir_nullable_string_group_table NullableStringGroupTableTest.cpp)

# A list or map grouping key is grouped by its number among the values it took.
add_turing_test(test_query_ir_group_by_numbered_key GroupByNumberedKeyTest.cpp)

add_turing_test(test_query_ir_group_key_shared_copy GroupKeySharedCopyTest.cpp)

add_turing_test(test_query_ir_group_key_equal_values GroupKeyEqualValuesTest.cpp)

add_turing_test(test_query_ir_collected_groups CollectedGroupsTest.cpp)
add_turing_test(test_query_ir_collect_fold_runs CollectFoldRunsTest.cpp)
add_allocation_counting_test(test_query_ir_collect_list_emit_allocation CollectListEmitAllocationTest.cpp)
add_turing_test(test_query_ir_collect_plain_column CollectPlainColumnTest.cpp)
add_allocation_counting_test(test_query_ir_percentile_scratch PercentileScratchTest.cpp)
add_allocation_counting_test(test_query_ir_numbered_key NumberedKeyTest.cpp)
add_turing_test(test_query_ir_group_key_stored_equal_values GroupKeyStoredEqualValuesTest.cpp)

# A collect of records keeps them in their table and gathers handles: the rows of a collect of maps.
add_call_v3_test(test_query_ir_collect_records CollectRecordsTest.cpp)

# The groups of an aggregation keep a stored key as it is and copy a built one.
add_turing_test(test_query_ir_group_key_kept_views GroupKeyKeptViewsTest.cpp)
target_sources(test_query_ir_group_key_kept_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# A collect keeps a stored value as it is and copies a built one.
add_turing_test(test_query_ir_collect_value_kept_views CollectValueKeptViewsTest.cpp)
target_sources(test_query_ir_collect_value_kept_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# A min, a max or a first keeps a stored value as it is and copies a built one.
add_turing_test(test_query_ir_kept_value_views KeptValueViewsTest.cpp)
target_sources(test_query_ir_kept_value_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# A collect fed a step's rows out of the order of their row tags lists them in tag order once the step ends.
add_turing_test(test_query_ir_collect_tag_merge CollectTagMergeTest.cpp)

# A grouped sink fed a step's rows out of the order of their row tags emits its groups in the order the tags make them in.
add_turing_test(test_query_ir_group_emission_order GroupEmissionOrderTest.cpp)

add_ir_tests(test_query_ir_group_hash_table_find GroupHashTableFindTest.cpp)
add_ir_tests(test_query_ir_group_hash_table_release GroupHashTableReleaseTest.cpp)
