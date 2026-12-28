# The chunked cross product tests force the product to span chunk boundaries.
add_ir_tests(test_query_ir_cross_product_chunked CrossProductChunkedTest.cpp)

# The chunked probe cases join a side whose rows all carry one key, so the matches of a
# probe chunk outgrow it.
add_ir_tests(test_query_ir_hash_join_chunked_probe HashJoinChunkedProbeTest.cpp)

add_turing_test(test_query_ir_cross_product_cut CrossProductCutTest.cpp)
target_include_directories(test_query_ir_cross_product_cut PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_map_property_join MapPropertyJoinTest.cpp)
target_include_directories(test_query_ir_map_property_join PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_cascaded_merge_join CascadedMergeJoinTest.cpp)
target_include_directories(test_query_ir_cascaded_merge_join PRIVATE ${IR_TEST_DIR})

# The chunked hash join cases run hand-written db IR through the lowering at several chunk
# sizes against the shared SimpleGraph.
add_ir_tests(test_query_ir_hash_join_chunked HashJoinChunkedTest.cpp)

# The probe result cases run hand-written nl IR - one program malformed - against the
# shared SimpleGraph.
add_ir_tests(test_query_ir_hash_join_probe_results HashJoinProbeResultsTest.cpp)

# The cost model cases build graphs of their own size and read which form the pipeline
# leaves the cut in, so they need the frontend and the codegen beside the dialects.
add_ir_tests(test_query_ir_hash_join_cost_model HashJoinCostModelTest.cpp)

add_ir_tests(test_query_ir_hash_join_mode HashJoinModeTest.cpp)

# The embedding key cases build their own graph of vectors and hold the join's rows against
# the cross product and filter it replaces.
add_ir_tests(test_query_ir_hash_join_embedding_key HashJoinEmbeddingKeyTest.cpp)

# The key type cases run fuse_hash_join over hand-written db IR, with no graph.
add_ir_tests(test_query_ir_hash_join_key_type HashJoinKeyTypeTest.cpp)

add_turing_test(test_query_ir_hash_join_cross_type_key HashJoinCrossTypeKeyTest.cpp)

# The build index cases group rows by key and walk the buckets directly, with no graph or IR.
add_ir_tests(test_query_ir_hash_join_index NLHashJoinIndexTest.cpp)

# The hash join fusion is checked at both IR levels and run against the shared SimpleGraph,
# so it needs the frontend engine beside the dialects.
add_turing_test(test_query_ir_hash_join HashJoinTest.cpp)

add_turing_test(test_query_ir_hash_join_entity_key HashJoinEntityKeyTest.cpp)

add_turing_test(test_query_ir_hash_join_procedure_key HashJoinProcedureKeyTest.cpp)

add_turing_test(test_query_ir_nested_product_filter NestedProductFilterTest.cpp)

add_turing_test(test_query_ir_predicate_over_kept_rows PredicateOverKeptRowsTest.cpp)

# The projected-key cases check that a cut still fuses when the query returns the property
# it joins on, so they need the frontend engine beside the dialects.
add_turing_test(test_query_ir_hash_join_projected_key HashJoinProjectedKeyTest.cpp)

# The comma-pattern join key tests read the rows of a four-pattern MATCH as text, so they
# need StringRowSink beside the v3 engine.
add_turing_test(test_query_ir_comma_pattern_join_keys CommaPatternJoinKeysTest.cpp)
target_sources(test_query_ir_comma_pattern_join_keys PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_comma_pattern_join_keys PRIVATE ${IR_TEST_DIR})

add_turing_test(test_query_ir_multi_pattern_join MultiPatternJoinTest.cpp)
target_sources(test_query_ir_multi_pattern_join PRIVATE ${IR_TEST_DIR}/StringRowSink.cpp)
target_include_directories(test_query_ir_multi_pattern_join PRIVATE ${IR_TEST_DIR})

# Joins and hops read after writes that delete, detach and rebase edges, in either pattern order.
add_ir_tests(test_query_ir_edge_statistics_after_writes EdgeStatisticsAfterWritesTest.cpp)

# A hash join answers the same whichever side it builds, over null, mixed-type and duplicate keys.
add_ir_tests(test_query_ir_hash_join_build_side HashJoinBuildSideTest.cpp)

# A LIMIT past an aggregate does not cut the product it reads, so it keeps no product from fusing.
add_ir_tests(test_query_ir_hash_join_limit_past_aggregate HashJoinLimitPastAggregateTest.cpp)

# A LIMIT 0 behind a SKIP stops the product before its first pair, as a LIMIT 0 alone does.
add_ir_tests(test_query_ir_hash_join_zero_limit_past_a_skip HashJoinZeroLimitPastASkipTest.cpp)

add_call_v3_test(test_query_ir_place_in_factors_later_constant PlaceInFactorsLaterConstantTest.cpp)

add_turing_test(test_query_ir_filtered_factor_estimate FilteredFactorEstimateTest.cpp)
add_allocation_counting_test(test_query_ir_hash_join_index_reuse NLHashJoinIndexReuseTest.cpp)
add_ir_tests(test_query_ir_limit_behind_filtered_pairs LimitBehindFilteredPairsTest.cpp)

# A pair loop under a LIMIT sizes its steps as a scan does, whatever its body drops.
add_ir_tests(test_query_ir_pair_loop_steps PairLoopStepsTest.cpp)

# The dependent factor and join cases parse hand-written db IR, with no graph.
add_ir_tests(test_query_ir_dependent_join_op DependentJoinOpTest.cpp)
target_sources(test_query_ir_dependent_join_op PRIVATE ${IR_TEST_DIR}/NestedFactorsProgram.cpp)

# A dependent join's condition parses hand-written db IR, with no graph.
add_ir_tests(test_query_ir_dependent_join_condition_op DependentJoinConditionOpTest.cpp)

# A join with a condition runs against the chain and the filter it stands for, on a graph of
# stations, departures and passengers whose windows hold nulls.
add_ir_tests(test_query_ir_dependent_join_condition DependentJoinConditionTest.cpp)

# The nl ops of a dependent join parse hand-written nl IR, with no graph.
add_ir_tests(test_query_ir_dependent_join_nl_ops DependentJoinNLOpsTest.cpp)

# The dependent join's table numbers keys and lays out their runs, with no graph or IR.
add_ir_tests(test_query_ir_dependent_buffer NLDependentBufferTest.cpp)
add_ir_tests(test_query_ir_dependent_buffer_full NLDependentBufferFullTest.cpp)
add_ir_tests(test_query_ir_dependent_buffer_bytes NLDependentBufferBytesTest.cpp)

# The probe's writer pairs the rows of a step with the runs of a table built by hand, with no
# graph or IR.
add_ir_tests(test_query_ir_dependent_probe_writer NLDependentProbeWriterTest.cpp)

# A probe's condition as a program over a table built by hand, with no graph or IR, and as the
# region of an nl.dependent_probe parsed from hand-written nl IR.
add_ir_tests(test_query_ir_dependent_condition NLDependentConditionTest.cpp)
add_ir_tests(test_query_ir_dependent_probe_condition_op DependentProbeConditionOpTest.cpp)
add_ir_tests(test_query_ir_probe_condition_step_comparison ProbeConditionStepComparisonTest.cpp)

# The dependent join cases run hand-written db IR against the shared SimpleGraph, each join
# beside the chain of ops it stands for, at several chunk sizes.
add_ir_tests(test_query_ir_dependent_join DependentJoinTest.cpp)
add_ir_tests(test_query_ir_dependent_join_key_nullability DependentJoinKeyNullabilityTest.cpp)

# The chunked dependent join cases bring keys all new, all seen and mixed, and keys whose
# rows span chunks.
add_ir_tests(test_query_ir_dependent_join_chunked DependentJoinChunkedTest.cpp)
add_ir_tests(test_query_ir_dependent_join_bypass DependentJoinBypassTest.cpp)
target_sources(test_query_ir_dependent_join_bypass PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../memory/HeapSamplingSink.cpp)
target_include_directories(test_query_ir_dependent_join_bypass PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../memory)

# The two paths of a dependent join: the kept path and the chain path, a cap crossed partway
# through a chunk, a limit after the join, and the ops after two joins inside and past the budget.
add_ir_tests(test_query_ir_dependent_join_paths DependentJoinPathsTest.cpp)
add_ir_tests(test_query_ir_dependent_factor_list_handles DependentFactorListHandlesTest.cpp)
target_sources(test_query_ir_dependent_join_paths PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../memory/HeapSamplingSink.cpp)
target_include_directories(test_query_ir_dependent_join_paths PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../memory)

# A hash join's build side keeps a stored value as it is and copies a built one.
add_turing_test(test_query_ir_hash_join_kept_views HashJoinKeptViewsTest.cpp)
target_sources(test_query_ir_hash_join_kept_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)

# A dependent factor's table keeps a stored value as it is and copies a built one.
add_turing_test(test_query_ir_dependent_kept_views DependentKeptViewsTest.cpp)
target_sources(test_query_ir_dependent_kept_views PRIVATE ${IR_TEST_DIR}/KeptViewsTest.cpp)
