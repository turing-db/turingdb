# CALL subqueries whose body is WHEN ... THEN { ... } ELSE { ... }.
add_turing_test(test_query_ir_conditional_subquery ConditionalSubqueryTest.cpp)

# Conditional branches that write, in a CALL and in a standalone WHEN.
add_turing_test(test_query_ir_conditional_subquery_write ConditionalSubqueryWriteTest.cpp)

# A standalone WHEN ... THEN ... ELSE query.
add_turing_test(test_query_ir_conditional_query ConditionalQueryTest.cpp)

# A WHEN computes a predicate or a branch only for the rows that reach it.
add_turing_test(test_query_ir_conditional_lazy_branch ConditionalLazyBranchTest.cpp)

# A WHEN beside OPTIONAL MATCH, CALL and EXISTS.
add_turing_test(test_query_ir_conditional_composition ConditionalCompositionTest.cpp)

# A WHEN branch returning an entity a MERGE wrote.
add_turing_test(test_query_ir_conditional_merge ConditionalMergeTest.cpp)

# WHEN branches returning an entity one created, another merged and another matched.
add_turing_test(test_query_ir_conditional_create_merge ConditionalCreateMergeTest.cpp)

# `{ WHEN ... } UNION { WHEN ... }`, at the top of a query and in a CALL body.
add_turing_test(test_query_ir_conditional_union ConditionalUnionTest.cpp)

# EXISTS { WHEN ... }: the first branch whose predicate holds answers for the row.
add_turing_test(test_query_ir_conditional_exists_body ConditionalExistsBodyTest.cpp)

# COUNT { WHEN ... }: the rows of the branch the predicates pick, 0 when none runs.
add_turing_test(test_query_ir_conditional_count_body ConditionalCountBodyTest.cpp)

# COLLECT { WHEN ... }: the values of the branch the predicates pick, [] when none runs.
add_turing_test(test_query_ir_conditional_collect_body ConditionalCollectBodyTest.cpp)

# An EXISTS, COUNT or COLLECT over a WHEN in every place an expression stands.
add_turing_test(test_query_ir_conditional_subquery_expression ConditionalSubqueryExpressionTest.cpp)

# A WHEN branch walking to the end set fuse_explore_end_set scans ahead of the function.
add_turing_test(test_query_ir_conditional_explore_end_set ConditionalExploreEndSetTest.cpp)

# WHEN bodies decided by list predicates, folds and exists(), and walking to bound end nodes.
add_ir_tests(test_query_ir_conditional_body_composition ConditionalBodyCompositionTest.cpp)

# A WHEN body whose branches carry their rows runs once over every row in flight.
add_turing_test(test_query_ir_conditional_carried_rows ConditionalCarriedRowsTest.cpp)

# A WHEN branch or a CALL body carrying its rows does constant-only work once per row it takes.
add_turing_test(test_query_ir_carried_body_constant_work CarriedBodyConstantWorkTest.cpp)

# A WHEN branch that carries its rows computes nothing when no row takes it.
add_turing_test(test_query_ir_conditional_untaken_branch ConditionalUntakenBranchTest.cpp)

# What a branch of a WHEN does to its rows stays in the branch, in a NEXT segment as in a CALL.
add_turing_test(test_query_ir_conditional_branch_scope ConditionalBranchScopeTest.cpp)

# A WHEN hands its rows on in input order, whichever branch each row took.
add_turing_test(test_query_ir_conditional_row_order ConditionalRowOrderTest.cpp)

# A LIMIT behind a WHEN that carries its rows bounds the loops feeding it.
add_turing_test(test_query_ir_conditional_limit ConditionalLimitTest.cpp)

add_turing_test(test_query_ir_conditional_keeps_input_rows ConditionalKeepsInputRowsTest.cpp)

# A WHEN branch no row takes writes, returns and raises nothing, whatever it computes over constants.
add_turing_test(test_query_ir_carried_branch_untaken_work CarriedBranchUntakenWorkTest.cpp)

# A WHEN hands 70,000 rows on in input order across the 65,536 rows of a chunk.
add_turing_test(test_query_ir_conditional_row_order_across_chunks ConditionalRowOrderAcrossChunksTest.cpp)

# A WHEN branch that writes and returns nothing opens no source when no row takes it.
add_turing_test(test_query_ir_conditional_untaken_writing_branch ConditionalUntakenWritingBranchTest.cpp)

# A LIMIT behind a WHEN that carries its rows bounds the scan feeding it, in a CALL and in an OPTIONAL CALL.
add_turing_test(test_query_ir_conditional_limit_over_scan ConditionalLimitOverScanTest.cpp)

# A WHEN whose later condition holds a subquery takes each row through one branch.
add_turing_test(test_query_ir_conditional_later_subquery_condition ConditionalLaterSubqueryConditionTest.cpp)

add_turing_test(test_query_ir_conditional_ending_next_rows_in_turn ConditionalEndingNextRowsInTurnTest.cpp)

add_turing_test(test_query_ir_conditional_per_row_later_subquery_condition ConditionalPerRowLaterSubqueryConditionTest.cpp)

# A subquery in a branch of a WHEN that keeps its rows takes its rows from the branch row tag.
add_turing_test(test_query_ir_conditional_branch_row_tag ConditionalBranchRowTagTest.cpp)

# The branches of a WHEN feed the sinks after it, which see the rows in the order the WHEN's row buffer drained them.
add_turing_test(test_query_ir_branches_feed_the_sink BranchesFeedTheSinkTest.cpp)
