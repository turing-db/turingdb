#ifndef TURINGDB_PASSES
#define TURINGDB_PASSES

include "mlir/Pass/PassBase.td"

def FuseScanByLabel : Pass<"fuse_scan_by_label"> {
    let summary = "Fold a label test of the nodes a scan makes into the labels the scan reads them by";
    let dependentDialects = ["mlir::db::DB"];
}

def PushDownFilters : Pass<"push_down_filters"> {
    let summary = "Sink a filter whose predicate reads the columns on the rows of one op to just after that op";
    let dependentDialects = ["mlir::db::DB"];
}

def PlaceInFactors : Pass<"place_in_factors"> {
    let summary = "Move a filter or an unwind over a cross product into the factor it reads, crossing first the two factors a nested product's filter relates, and unwind a list reading no row in a factor of its own";
    let dependentDialects = ["mlir::db::DB"];
}

def MergeFilters : Pass<"merge_filters"> {
    let summary = "Merge a filter over the rows another filter keeps into that one, its mask joining the other's, but for each conjunct that may raise on a row the other removes";
    let dependentDialects = ["mlir::db::DB"];
}

def MigrateFilterConjuncts : Pass<"migrate_filter_conjuncts"> {
    let summary = "Move a filter's conjunct past the hops after it where the rows they drop save more than computing it before them, by Hellerstein's predicate migration";
    let dependentDialects = ["mlir::db::DB"];
}

def StageFilterConjuncts : Pass<"stage_filter_conjuncts"> {
    let summary = "Split a filter into a chain, its cheap and selective conjuncts first, where computing a costly one over the rows they keep saves more than the extra filter costs";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseUnwindEquality : Pass<"fuse_unwind_equality"> {
    let summary = "Replace a constant unwind crossed into one equality by that equality's disjunction";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseUnwindRange : Pass<"fuse_unwind_range"> {
    let summary = "Fuse an unwind of a range, or of its reversal or a slice of it, into an unwind_range, which counts the integers out instead of building the list";
    let dependentDialects = ["mlir::db::DB"];
}

def SinkUnwindSource : Pass<"sink_unwind_source"> {
    let summary = "Move the ops computing an unwind's source into a db.unwind_computed, which computes it a few rows at a time";
    let dependentDialects = ["mlir::db::DB"];
}

def UnnestUnwindComprehension : Pass<"unnest_unwind_comprehension"> {
    let summary = "Unwind a list comprehension's source and run its body over the unwound rows, instead of building its lists";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseScanByNodeIDs : Pass<"fuse_scan_by_node_ids"> {
    let summary = "Fuse a node scan and its filter on node IDs, an OR of equalities to an ID and IN tests over a list of IDs, into a const_scan_nodes";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseScanByPropertyValue : Pass<"fuse_scan_by_property_value"> {
    let summary = "Fuse a node scan and its property-equality filter into a scan_nodes_by_property_value";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseScanEdges : Pass<"fuse_scan_edges"> {
    let summary = "Fuse a whole-graph node scan and its directed untyped hop into a scan_edges";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseEdgesByType : Pass<"fuse_edges_by_type"> {
    let summary = "Fuse a directed hop and the edge-type filter over it into a by-type hop";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseScanEdgesByType : Pass<"fuse_scan_edges_by_type"> {
    let summary = "Fuse an edge scan and the edge-type filter over it into a scan_edges_by_type";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseScanOutEdgesByLabel : Pass<"fuse_scan_out_edges_by_label"> {
    let summary = "Fuse a by-label node scan and its directed untyped out-hop into a scan_out_edges_by_label_src";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseScanInEdgesByLabel : Pass<"fuse_scan_in_edges_by_label"> {
    let summary = "Fuse a by-label node scan and its directed untyped in-hop into a scan_in_edges_by_label_tgt";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseScanEdgesByEndpointLabel : Pass<"fuse_scan_edges_by_endpoint_label"> {
    let summary = "Fold a label check on either endpoint of an edge scan into the labels the scan reads that endpoint by";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseEdgesByEndpointLabel : Pass<"fuse_edges_by_endpoint_label"> {
    let summary = "Fuse a directed hop and the label check on the endpoint it reaches into a by-label or by-type-and-label hop";
    let dependentDialects = ["mlir::db::DB"];
}

def RemoveRedundantLabelChecks : Pass<"remove_redundant_label_checks"> {
    let summary = "Remove a label check, in a filter or a hop predicate, over nodes already known to carry every label it asks for";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseEdgeTypePredicates : Pass<"fuse_edge_type_predicates"> {
    let summary = "Combine two edge-type checks over the same column into one";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseLabelPredicates : Pass<"fuse_label_predicates"> {
    let summary = "Combine label checks over the same nodes into one check, across ANDs, ORs, stacked filters and the hops between them";
    let dependentDialects = ["mlir::db::DB"];
}

def NarrowEdgeTypeReads : Pass<"narrow_edge_type_reads"> {
    let summary = "Fold an edge-type check into the by-type read feeding it, narrowing its types";
    let dependentDialects = ["mlir::db::DB"];
}

def ReusePropertyReads : Pass<"reuse_property_reads"> {
    let summary = "Reuse a property already read of the same rows instead of reading it again";
    let dependentDialects = ["mlir::db::DB"];
}

def ReuseLabelAndTypeReads : Pass<"reuse_label_and_type_reads"> {
    let summary = "Reuse the label sets already read of a node column, or the types of an edge column or the ones its scan or hop outputs, instead of reading them again for each test";
    let dependentDialects = ["mlir::db::DB"];
}

def CarryLabelAndTypeReads : Pass<"carry_label_and_type_reads"> {
    let summary = "Hand a label or type test the label sets or types already read of the rows its own come from, carried through the ops and into the regions between, instead of reading them again";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseFetchNodes : Pass<"fuse_fetch_nodes"> {
    let summary = "Replace a whole node scan bound by an equality to a column of IDs with a fetch of those IDs";
    let dependentDialects = ["mlir::db::DB"];
}

def RerootPatternAtEdgeIDs : Pass<"reroot_pattern_at_edge_ids"> {
    let summary = "Walk a pattern out from the edges a filter on the IDs of one of its edges lists, an OR of equalities to an ID and IN tests over a list of IDs, looked up by a const_scan_edges, instead of scanning the pattern and filtering it. A filter on the first edge of a walk seeds the walk at the ends those edges leave, and still tests its rows";
    let dependentDialects = ["mlir::db::DB"];
}

def RerootPatternAtSeed : Pass<"reroot_pattern_at_seed"> {
    let summary = "Walk a pattern out from the nodes an equality binds one of its nodes to, fetched from the bound column, instead of crossing the whole pattern with that column";
    let dependentDialects = ["mlir::db::DB"];
}

def RerootPatternAtCheapestNode : Pass<"reroot_pattern_at_cheapest_node"> {
    let summary = "Walk a pattern out from the node the graph's counts say makes the fewest rows, rather than from the node the query writes first, and cross in the rows a filter joins it to where that filter can run, rather than after the whole pattern";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseHashJoin : Pass<"fuse_hash_join"> {
    let summary = "Fuse a cross product and the equality filter over it into a hash_join";
    let dependentDialects = ["mlir::db::DB"];
}

def CountFromMetadata : Pass<"count_from_metadata"> {
    let summary = "Answer a count over whole node scans from the graph's node counts";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseExploreEndConstraint : Pass<"fuse_explore_end_constraint"> {
    let summary = "Fuse a path exploration and the label filter over its end nodes into an exploration constrained to those ends";
    let dependentDialects = ["mlir::db::DB"];
}

def HoistHopConjuncts : Pass<"hoist_hop_conjuncts"> {
    let summary = "Move each conjunct of a path exploration's hop predicate to the earliest step of its body that binds every node and edge it reads";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseExploreHopLabels : Pass<"fuse_explore_hop_labels"> {
    let summary = "Move the labels the hop region of a path exploration asks of each hop's end node out of the region into hop labels";
    let dependentDialects = ["mlir::db::DB"];
}

def SinkMakePath : Pass<"sink_make_path"> {
    let summary = "Build a named path again after each filter that carries it, over the rows the filter keeps";
    let dependentDialects = ["mlir::db::DB"];
}

def SinkIntoOptionalMatch : Pass<"sink_into_optional_match"> {
    let summary = "Take the size of a list, or nodes(), relationships() or length() of a path, an optional match binds inside its pattern, and pad the result instead";
    let dependentDialects = ["mlir::db::DB"];
}

def FusePathElements : Pass<"fuse_path_elements"> {
    let summary = "Read the nodes, the relationships or the length of a named path over one walk off the walk's handles instead of the path it builds";
    let dependentDialects = ["mlir::db::DB"];
}

def FusePathLength : Pass<"fuse_path_length"> {
    let summary = "Read the size of the list a walk's handles expand to off the handles instead of expanding them";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseExploreEndNodes : Pass<"fuse_explore_end_nodes"> {
    let summary = "Fuse a path exploration and the equality filter binding its end nodes to a carried column into an exploration ending on that column";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseExploreEndFactor : Pass<"fuse_explore_end_factor"> {
    let summary = "Turn the cross-product factor a path exploration's end column is drawn from into the set of ends the walk heads for";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseExploreEndSet : Pass<"fuse_explore_end_set"> {
    let summary = "End a path exploration on the nodes a filter's property or id predicate holds of, on the nodes the hops after the walk lead back to from them, or on the ends of the edges a filter on the IDs of its last edge lists";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseExploreListPredicate : Pass<"fuse_explore_list_predicate"> {
    let summary = "Move a filter's all() or none() over the relationships, nodes or group variables of a path exploration into the exploration's hop predicate";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseExploreDistinctEnds : Pass<"fuse_explore_distinct_ends"> {
    let summary = "Mark a path exploration whose path is unread and whose rows are only ever deduplicated as distinct, so it emits each end once";
    let dependentDialects = ["mlir::db::DB"];
}

def MarkUnreadRowOrder : Pass<"mark_unread_row_order"> {
    let summary = "Mark an OPTIONAL MATCH whose row order no op past it reads, as a count does not, so it hands its rows on in any order";
    let dependentDialects = ["mlir::db::DB"];
}

def MarkDistinctSeeds : Pass<"mark_distinct_seeds"> {
    let summary = "Mark a path exploration whose seeds no two rows share, as a scan of nodes produces them, so it remembers no walk to replay";
    let dependentDialects = ["mlir::db::DB"];
}

def CountPathRows : Pass<"count_path_rows"> {
    let summary = "Count the rows a path was built over, or the handles a walk's list was expanded from, instead of building the path or the list";
}

def CanonicalizeIDEqualities : Pass<"canonicalize_id_equalities"> {
    let summary = "Compare a node or an edge to the entity a value names, entity_id_of(x), rather than its id() to x where a filter tests the comparison, so the passes that look an entity up by its ID match one shape";
    let dependentDialects = ["mlir::db::DB"];
}

def ExpandColumnMembership : Pass<"expand_column_membership"> {
    let summary = "Rewrite a membership test in a list each row builds out of its own columns, x IN [a, b], into the disjunction of its equalities, x = a OR x = b, and its negation into the conjunction of the inequalities, so that no row builds the list";
    let dependentDialects = ["mlir::db::DB"];
}

def CanonicalizeCoalesce : Pass<"canonicalize_coalesce"> {
    let summary = "Drop the arguments of a coalesce no row takes its value out of or no row reaches, and replace a coalesce left with one argument by the value of that argument";
    let dependentDialects = ["mlir::db::DB"];
}

def FoldConstantLayouts : Pass<"fold_constant_layouts"> {
    let summary = "Read a column an op carries, every row of which holds one constant, as that constant laid out over another column of the op holding rows, and compute an op that raises on no value, over constants laid out over one relation, once over the constants, its result laid out over that relation";
    let dependentDialects = ["mlir::db::DB"];
}

def FormDependentFactors : Pass<"form_dependent_factors"> {
    let summary = "Compute once per distinct key what a hop or a walk and the ops after it compute from that key alone, constants and parameters, and raise on no value, as a db.dependent_factor, and join each row to the rows of its key";
    let dependentDialects = ["mlir::db::DB"];
}

def ShareDependentFactors : Pass<"share_dependent_factors"> {
    let summary = "Make the db.dependent_factor ops whose bodies are equal op for op one, which every join of theirs names, placed before the first of its joins in the innermost block holding them all";
    let dependentDialects = ["mlir::db::DB"];
}

def FuseDependentJoinCondition : Pass<"fuse_dependent_join_condition"> {
    let summary = "Move a filter over the pairs of a db.dependent_join into the join's condition, where its test computes from a pair alone and raises on none, so that the join tests a pair before it writes it";
    let dependentDialects = ["mlir::db::DB"];
}

def FoldConstantMapKeys : Pass<"fold_constant_map_keys"> {
    let summary = "Fold a dynamic_map_key whose key column holds one string on every row into the static_map_key of that string, where every row of its map holds a map, a node, an edge or null";
    let dependentDialects = ["mlir::db::DB"];
}

def HoistUnconditionalRegions : Pass<"hoist_unconditional_regions"> {
    let summary = "Compute the region of a CASE or a coalesce that every row reaches before the op, as a column it carries: the first condition of a CASE and the first argument of a coalesce";
    let dependentDialects = ["mlir::db::DB"];
}

def HoistRepeatedRegionInvariantOps : Pass<"hoist_repeated_region_invariant_ops"> {
    let summary = "Compute an op of a region run more than once per row - the body of a list comprehension, a list predicate, a reduce or an allReduce, or the hop region of a walk - that reads only the columns carried in and constants, raises on no value and holds no region of its own, once per row in front of the op holding the region, as a column it carries in";
    let dependentDialects = ["mlir::db::DB"];
}

def RemoveUnobservedBarriers : Pass<"remove_unobserved_barriers"> {
    let summary = "Drop the db.all_rows and db.each_row no read or write of their stream can tell from their absence, and the db.all_rows that takes in a step already held whole";
    let dependentDialects = ["mlir::db::DB"];
}

def TrimUnreadColumns : Pass<"trim_unread_columns"> {
    let summary = "Drop the columns no later op reads from hops, filters, cuts, sorts, products, grouping ops, calls, CASEs, optional matches and the ops over the elements of a list, and the values computed per row that nothing reads";
    let dependentDialects = ["mlir::db::DB"];
}

#endif // TURINGDB_PASSES
