#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "Graph.h"
#include "IRContext.h"
#include "SimpleGraph.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLInterpreter.h"
#include "NLOutputSink.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The 324 pairs of the 18 nodes under LIMIT 3. The output shows the pairs of each step as
// the loop made them, ahead of the cut.
constexpr std::string_view PRODUCT_UNDER_A_LIMIT_PROGRAM = R"mlir(
func.func @main() {
  %limit = nl.limit(3)
  %left = nl.scan_nodes()
  nl.for %a in %left : !nl.iter<!nl.chunk<!storage.node_id>> {
    %right = nl.scan_nodes()
    nl.for %b in %right : !nl.iter<!nl.chunk<!storage.node_id>> {
      %pairs = nl.cross_product{%a} {%b} : {!nl.chunk<!storage.node_id>} {!nl.chunk<!storage.node_id>}
      nl.for %x, %y in %pairs limit %limit : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>> {
        nl.output(%x) : !nl.chunk<!storage.node_id>
        nl.limit_update %limit, %x : !nl.chunk<!storage.node_id>
      }
    }
  }
  func.return
}
)mlir";

// The same pairs, then UNWIND CASE WHEN x.age > 1000 THEN [1] ELSE [] END between them and
// the cut, as lowering emits it. No node is that old, so every list is empty.
constexpr std::string_view PRODUCT_BEHIND_AN_EMPTY_UNWIND_PROGRAM = R"mlir(
func.func @main() {
  %limit = nl.limit(3)
  %thousand = nl.constant(1000 : i64)
  %ageType = nl.get_property_type("age")
  %one = nl.constant([1])
  %none = nl.constant([])
  %left = nl.scan_nodes()
  nl.for %a in %left : !nl.iter<!nl.chunk<!storage.node_id>> {
    %right = nl.scan_nodes()
    nl.for %b in %right : !nl.iter<!nl.chunk<!storage.node_id>> {
      %pairs = nl.cross_product{%a} {%b} : {!nl.chunk<!storage.node_id>} {!nl.chunk<!storage.node_id>}
      nl.for %x, %y in %pairs limit %limit : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>> {
        nl.output(%x) : !nl.chunk<!storage.node_id>
        %items = nl.unwind_computed({%x}) {
        ^bb0(%node: !nl.chunk<!storage.node_id>):
          %age = nl.get_node_properties(%node, %ageType) : !nl.chunk<!storage.nullable<i64>>
          %old = nl.gt %age, %thousand : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
          %oldRows = nl.filter %old, (%old) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.nullable<i1>>
          %oneLists = nl.broadcast_constant %one, %oldRows : (!nl.chunk<!storage.list<i64>>, !nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.list<i64>>
          %young = nl.is_not_true %old : (!nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.bool>
          %youngRows = nl.filter %young, (%young) : (!nl.chunk<!storage.bool>, !nl.chunk<!storage.bool>) -> !nl.chunk<!storage.bool>
          %noneLists = nl.broadcast_constant %none, %youngRows : (!nl.chunk<!storage.list<none>>, !nl.chunk<!storage.bool>) -> !nl.chunk<!storage.list<none>>
          %lists = nl.case_merge({%old}, {%oneLists}, %noneLists) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.list<i64>>, !nl.chunk<!storage.list<none>>) -> !nl.chunk<!storage.nullable<!storage.list<i64>>>
          nl.unwind_yield %lists : !nl.chunk<!storage.nullable<!storage.list<i64>>>
        } : (!nl.chunk<!storage.node_id>) -> !nl.iter<!nl.chunk<!storage.nullable<i64>>, !nl.chunk<!storage.node_id>>
        nl.for %item, %kept in %items limit %limit : !nl.iter<!nl.chunk<!storage.nullable<i64>>, !nl.chunk<!storage.node_id>> {
          nl.limit_update %limit, %kept : !nl.chunk<!storage.node_id>
        }
      }
    }
  }
  func.return
}
)mlir";

// The 18 pairs of nodes of equal name, behind the same empty UNWIND
constexpr std::string_view PROBE_BEHIND_AN_EMPTY_UNWIND_PROGRAM = R"mlir(
func.func @main() {
  %state = nl.hash_join_buffer build_key 1 probe_key 1
  %limit = nl.limit(3)
  %thousand = nl.constant(1000 : i64)
  %ageType = nl.get_property_type("age")
  %nameType = nl.get_property_type("name")
  %one = nl.constant([1])
  %none = nl.constant([])
  %build = nl.scan_nodes()
  nl.for %b in %build : !nl.iter<!nl.chunk<!storage.node_id>> {
    %bname = nl.get_node_properties(%b, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
    nl.hash_join_collect %state, (%b, %bname) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.nullable<!storage.string>>
  }
  %probe = nl.scan_nodes()
  nl.for %p in %probe : !nl.iter<!nl.chunk<!storage.node_id>> {
    %pname = nl.get_node_properties(%p, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
    %joined = nl.hash_join_probe %state, (%p, %pname) : (!nl.chunk<!storage.node_id>, !nl.chunk<!storage.nullable<!storage.string>>) -> !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.node_id>, !nl.chunk<!storage.nullable<!storage.string>>>
    nl.for %x, %xname, %y, %yname in %joined limit %limit : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.node_id>, !nl.chunk<!storage.nullable<!storage.string>>> {
      nl.output(%x) : !nl.chunk<!storage.node_id>
      %items = nl.unwind_computed({%x}) {
      ^bb0(%node: !nl.chunk<!storage.node_id>):
        %age = nl.get_node_properties(%node, %ageType) : !nl.chunk<!storage.nullable<i64>>
        %old = nl.gt %age, %thousand : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
        %oldRows = nl.filter %old, (%old) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.nullable<i1>>
        %oneLists = nl.broadcast_constant %one, %oldRows : (!nl.chunk<!storage.list<i64>>, !nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.list<i64>>
        %young = nl.is_not_true %old : (!nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.bool>
        %youngRows = nl.filter %young, (%young) : (!nl.chunk<!storage.bool>, !nl.chunk<!storage.bool>) -> !nl.chunk<!storage.bool>
        %noneLists = nl.broadcast_constant %none, %youngRows : (!nl.chunk<!storage.list<none>>, !nl.chunk<!storage.bool>) -> !nl.chunk<!storage.list<none>>
        %lists = nl.case_merge({%old}, {%oneLists}, %noneLists) : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<!storage.list<i64>>, !nl.chunk<!storage.list<none>>) -> !nl.chunk<!storage.nullable<!storage.list<i64>>>
        nl.unwind_yield %lists : !nl.chunk<!storage.nullable<!storage.list<i64>>>
      } : (!nl.chunk<!storage.node_id>) -> !nl.iter<!nl.chunk<!storage.nullable<i64>>, !nl.chunk<!storage.node_id>>
      nl.for %item, %kept in %items limit %limit : !nl.iter<!nl.chunk<!storage.nullable<i64>>, !nl.chunk<!storage.node_id>> {
        nl.limit_update %limit, %kept : !nl.chunk<!storage.node_id>
      }
    }
  }
  func.return
}
)mlir";

// Keeps the row count of every chunk it is handed
class StepSizeSink : public NLOutputSink {
public:
    void appendChunks(std::span<const Column* const> chunks, size_t offset, size_t rowCount) override {
        _stepSizes.push_back(rowCount);
    }

    const std::vector<size_t>& stepSizes() const { return _stepSizes; }

private:
    std::vector<size_t> _stepSizes;
};

}

// The pair loop of a cross product or a hash join under a LIMIT asks for what the limit
// still needs, then twice its last request while the body leaves the budget unspent, as a
// scan's loop does. Whatever drops the rows, an empty unwind costs a step per doubling.
class PairLoopStepsTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void runProgram(std::string_view program, NLOutputSink& sink) {
        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program, parserConfig);
        ASSERT_TRUE(module);

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        LocalMemory memory;
        NLInterpreter interpreter(*module, &reader.getView(), &sink, &memory, 65'536);
        interpreter.run();
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(PairLoopStepsTest, productAsksForWhatTheLimitStillNeeds) {
    StepSizeSink sink;
    runProgram(PRODUCT_UNDER_A_LIMIT_PROGRAM, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {3}));
}

TEST_F(PairLoopStepsTest, productDoublesItsRequestWhileAnEmptyUnwindLeavesTheBudgetUnspent) {
    StepSizeSink sink;
    runProgram(PRODUCT_BEHIND_AN_EMPTY_UNWIND_PROGRAM, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {3, 6, 12, 24, 48, 96, 135}));
}

TEST_F(PairLoopStepsTest, probeDoublesItsRequestWhileAnEmptyUnwindLeavesTheBudgetUnspent) {
    StepSizeSink sink;
    runProgram(PROBE_BEHIND_AN_EMPTY_UNWIND_PROGRAM, sink);

    EXPECT_EQ(sink.stepSizes(), (std::vector<size_t> {3, 6, 9}));
}
