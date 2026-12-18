#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "IRContext.h"
#include "IRViewOwners.h"
#include "NLDialect.h"
#include "NLOps.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace nl = mlir::nl;

namespace {

// A stored name, a string built per step and a literal, in one loop, each gathered once
constexpr std::string_view VALUES_OF_A_STEP = R"mlir(
func.func @main() {
  %nameType = nl.get_property_type("name")
  %text = nl.constant("x" : !storage.string)
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %names = nl.get_node_properties(%p, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
    %upper = nl.to_upper %names : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
    %texts = nl.broadcast_constant %text, %p : (!nl.chunk<!storage.string>, !nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.string>
    %tags = nl.row_tags %names : !nl.chunk<!storage.nullable<!storage.string>>
    %gathered:3 = nl.gather %tags, (%names, %upper, %texts) : (!nl.chunk<ui64>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.string>) -> (!nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.string>)
    nl.output(%names, %upper, %texts, %gathered#0, %gathered#1, %gathered#2) : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.string>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.string>
  }
  func.return
}
)mlir";

// The upper-cased names a row buffer of the loop keeps, drained in the loop's step
constexpr std::string_view ROWS_OF_A_BUFFER = R"mlir(
func.func @main() {
  %nameType = nl.get_property_type("name")
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %state = nl.row_buffer
    %names = nl.get_node_properties(%p, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
    %upper = nl.to_upper %names : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
    nl.row_collect %state, (%upper) : !nl.chunk<!storage.nullable<!storage.string>>
    %rows = nl.row_drain(%state) : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>>
    nl.for %kept in %rows : !nl.iter<!nl.chunk<!storage.nullable<!storage.string>>> {
      nl.output(%kept) : !nl.chunk<!storage.nullable<!storage.string>>
    }
  }
  func.return
}
)mlir";

// A string built in a region of an nl.if, which runs at most once per step of its loop
constexpr std::string_view BUILT_IN_AN_IF = R"mlir(
func.func @main() {
  %nameType = nl.get_property_type("name")
  %friends = nl.dependent_buffer keys 1
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %kept = nl.dependent_kept %friends
    nl.if %kept {
      %names = nl.get_node_properties(%p, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
      %upper = nl.to_upper %names : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
      nl.output(%upper) : !nl.chunk<!storage.nullable<!storage.string>>
    }
  }
  func.return
}
)mlir";

// Two bodies called twice each from the loop: one with a stored name both times, one with a
// stored name and with a string built in the loop
constexpr std::string_view ARGUMENTS_OF_TWO_CALLERS = R"mlir(
func.func @main() {
  %nameType = nl.get_property_type("name")
  %state = nl.row_buffer
  %people = nl.scan_nodes_by_label(["Person"])
  %agree = nl.subroutine (%stored: !nl.chunk<!storage.nullable<!storage.string>>) {
    nl.row_collect %state, (%stored) : !nl.chunk<!storage.nullable<!storage.string>>
  }
  %disagree = nl.subroutine (%either: !nl.chunk<!storage.nullable<!storage.string>>) {
    nl.row_collect %state, (%either) : !nl.chunk<!storage.nullable<!storage.string>>
  }
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %names = nl.get_node_properties(%p, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
    %upper = nl.to_upper %names : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
    nl.call %agree(%names) : !nl.chunk<!storage.nullable<!storage.string>>
    nl.call %agree(%names) : !nl.chunk<!storage.nullable<!storage.string>>
    nl.call %disagree(%names) : !nl.chunk<!storage.nullable<!storage.string>>
    nl.call %disagree(%upper) : !nl.chunk<!storage.nullable<!storage.string>>
  }
  func.return
}
)mlir";

// The edges of a loop of a hop, carrying the stored names of their sources
constexpr std::string_view CHUNKS_OF_A_HOP = R"mlir(
func.func @main() {
  %nameType = nl.get_property_type("name")
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %names = nl.get_node_properties(%p, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
    %edges = nl.get_out_edges(%p, {%names}) : !nl.chunk<!storage.nullable<!storage.string>>
    nl.for %source, %edge, %type, %target, %name in %edges : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>, !nl.chunk<!storage.nullable<!storage.string>>> {
      nl.output(%target, %name) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.nullable<!storage.string>>
    }
  }
  func.return
}
)mlir";

// Handles of stored lists and of lists built per step, each joined to itself
constexpr std::string_view HANDLES_OF_A_STEP = R"mlir(
func.func @main() {
  %tagType = nl.get_property_type("tags")
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %stored = nl.get_node_properties(%p, %tagType) : !nl.chunk<!storage.nullable<!storage.list<!storage.string>>>
    %storedRefs = nl.list_refs %stored : <!storage.nullable<!storage.list<!storage.string>>>
    %storedJoin = nl.join_lists %storedRefs, %storedRefs : <!storage.nullable<!storage.list_ref<!storage.list<!storage.string>>>>, <!storage.nullable<!storage.list_ref<!storage.list<!storage.string>>>>
    %built = nl.make_list(%p) : (!nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.list<!storage.node_id>>
    %builtRefs = nl.list_refs %built : <!storage.list<!storage.node_id>>
    %builtJoin = nl.join_lists %builtRefs, %builtRefs : <!storage.list_ref<!storage.list<!storage.node_id>>>, <!storage.list_ref<!storage.list<!storage.node_id>>>
    %storedLists = nl.lay_out_lists %storedJoin : <!storage.nullable<!storage.list_ref<!storage.list<!storage.string>>>>
    %builtLists = nl.lay_out_lists %builtJoin : <!storage.list_ref<!storage.list<!storage.node_id>>>
    nl.output(%storedLists, %builtLists) : !nl.chunk<!storage.nullable<!storage.list<!storage.string>>>, !nl.chunk<!storage.list<!storage.node_id>>
  }
  func.return
}
)mlir";

// A slot of the loop keeping a stored name and a string its fill builds, and a slot of the
// function keeping a string the loop builds
constexpr std::string_view KEPT_BY_LAZY_SLOTS = R"mlir(
func.func @main() {
  %nameType = nl.get_property_type("name")
  %outer, %outerKept = nl.lazy_slot : !nl.chunk<!storage.nullable<!storage.string>>
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %inner, %innerName, %innerUpper = nl.lazy_slot : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>
    %names = nl.get_node_properties(%p, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
    %upper = nl.to_upper %names : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
    nl.lazy_fill %inner, %p : !nl.chunk<!storage.node_id> {
    ^bb0(%row: !nl.chunk<!storage.node_id>):
      %first = nl.row_tags %row : !nl.chunk<!storage.node_id>
      %firstName = nl.gather %first, (%names) : (!nl.chunk<ui64>, !nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
      %firstUpper = nl.to_upper %firstName : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
      nl.lazy_yield %firstName, %firstUpper : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>
    }
    nl.lazy_fill %outer, %p : !nl.chunk<!storage.node_id> {
    ^bb0(%row: !nl.chunk<!storage.node_id>):
      %first = nl.row_tags %row : !nl.chunk<!storage.node_id>
      %firstUpper = nl.gather %first, (%upper) : (!nl.chunk<ui64>, !nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
      nl.lazy_yield %firstUpper : !nl.chunk<!storage.nullable<!storage.string>>
    }
    nl.output(%innerName, %innerUpper, %outerKept) : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>
  }
  func.return
}
)mlir";

// Paths the loop makes, kept by a row buffer of the function and drained after the loop
constexpr std::string_view PATHS_OF_A_BUFFER = R"mlir(
func.func @main() {
  %state = nl.row_buffer
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %path = nl.make_path(%p) : (!nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.path>
    nl.row_collect %state, (%path) : !nl.chunk<!storage.path>
  }
  %rows = nl.row_drain(%state) : !nl.iter<!nl.chunk<!storage.path>>
  nl.for %kept in %rows : !nl.iter<!nl.chunk<!storage.path>> {
    nl.output(%kept) : !nl.chunk<!storage.path>
  }
  func.return
}
)mlir";

constexpr size_t CHAIN_LENGTH = 250000;

class ViewOwnerTest : public TuringTest {
protected:
    void initialize() override {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<nl::NL>();
    }

    void parse(std::string_view program) {
        const mlir::ParserConfig parserConfig(&_context);
        _module = mlir::parseSourceString<mlir::ModuleOp>(program, parserConfig);
        ASSERT_TRUE(_module) << program;

        _function = *_module->getOps<mlir::func::FuncOp>().begin();
        _functionBody = &_function.getBody().front();
    }

    // The columns of the nl.output ops, in program order
    void outputColumns(std::vector<mlir::Value>& columns) {
        _function.walk([&columns](nl::Output output) {
            for (const mlir::Value column : output.getColumns()) {
                columns.push_back(column);
            }
        });
    }

    // The bodies of the nl.for ops, in program order
    void loopBodies(std::vector<mlir::Block*>& bodies) {
        _function.walk<mlir::WalkOrder::PreOrder>([&bodies](nl::For loop) { bodies.push_back(loop.getBody()); });
    }

    IRContext _context;
    mlir::OwningOpRef<mlir::ModuleOp> _module;
    mlir::func::FuncOp _function;
    mlir::Block* _functionBody {nullptr};
};

}

TEST_F(ViewOwnerTest, ownsAStoredValueAndALiteralForTheRunAndABuiltValueForItsStep) {
    parse(VALUES_OF_A_STEP);

    std::vector<mlir::Value> columns;
    outputColumns(columns);
    std::vector<mlir::Block*> bodies;
    loopBodies(bodies);
    ASSERT_EQ(columns.size(), 6u);
    ASSERT_EQ(bodies.size(), 1u);

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(columns[0]), _functionBody);
    EXPECT_EQ(owners.getOwner(columns[1]), bodies[0]);
    EXPECT_EQ(owners.getOwner(columns[2]), _functionBody);

    EXPECT_EQ(owners.getOwner(columns[3]), _functionBody);
    EXPECT_EQ(owners.getOwner(columns[4]), bodies[0]);
    EXPECT_EQ(owners.getOwner(columns[5]), _functionBody);

    EXPECT_TRUE(owners.outlives(columns[0], _functionBody));
    EXPECT_FALSE(owners.outlives(columns[1], _functionBody));
    EXPECT_TRUE(owners.outlives(columns[1], bodies[0]));
}

TEST_F(ViewOwnerTest, ownsAStoredValueForItsStepWhereAWriteCanAnswerIt) {
    parse(VALUES_OF_A_STEP);

    std::vector<mlir::Value> columns;
    outputColumns(columns);
    std::vector<mlir::Block*> bodies;
    loopBodies(bodies);

    IRViewOwners owners(true);
    EXPECT_EQ(owners.getOwner(columns[0]), bodies[0]);
    EXPECT_EQ(owners.getOwner(columns[2]), _functionBody);
}

TEST_F(ViewOwnerTest, ownsTheRowsOfABufferForTheStepOfItsBlock) {
    parse(ROWS_OF_A_BUFFER);

    std::vector<mlir::Value> columns;
    outputColumns(columns);
    std::vector<mlir::Block*> bodies;
    loopBodies(bodies);
    ASSERT_EQ(columns.size(), 1u);
    ASSERT_EQ(bodies.size(), 2u);

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(columns[0]), bodies[0]);
    EXPECT_TRUE(owners.outlives(columns[0], bodies[0]));
    EXPECT_FALSE(owners.outlives(columns[0], _functionBody));
    EXPECT_TRUE(owners.outlives(columns[0], bodies[1]));
}

// A path holds its IDs in its own row, so the drain's rows are owned by the drain's step, not by
// the buffer or the loop that made the paths
TEST_F(ViewOwnerTest, ownsThePathsOfADrainForTheDrainsStep) {
    parse(PATHS_OF_A_BUFFER);

    std::vector<mlir::Value> columns;
    outputColumns(columns);

    std::vector<mlir::Block*> bodies;
    loopBodies(bodies);

    ASSERT_EQ(columns.size(), 1u);
    ASSERT_EQ(bodies.size(), 2u);

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(columns[0]), bodies[1]);
    EXPECT_EQ(owners.getElementsOwner(columns[0]), bodies[1]);
    EXPECT_FALSE(owners.outlives(columns[0], _functionBody));
}

TEST_F(ViewOwnerTest, ownsWhatAnIfBuildsForTheStepOfItsBlock) {
    parse(BUILT_IN_AN_IF);

    std::vector<mlir::Value> columns;
    outputColumns(columns);
    std::vector<mlir::Block*> bodies;
    loopBodies(bodies);
    ASSERT_EQ(columns.size(), 1u);

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(columns[0]), bodies[0]);
    EXPECT_EQ(IRViewOwners::stepBlockOf(columns[0].getParentBlock()), bodies[0]);
}

TEST_F(ViewOwnerTest, ownsAnArgumentWhereEveryCallerOwnsWhatItBinds) {
    parse(ARGUMENTS_OF_TWO_CALLERS);

    std::vector<nl::Subroutine> subroutines;
    _function.walk([&subroutines](nl::Subroutine subroutine) { subroutines.push_back(subroutine); });
    ASSERT_EQ(subroutines.size(), 2u);

    const mlir::Value stored = subroutines[0].getBody()->getArgument(0);
    const mlir::Value either = subroutines[1].getBody()->getArgument(0);

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(stored), _functionBody);
    EXPECT_EQ(owners.getOwner(either), subroutines[1].getBody());
    EXPECT_TRUE(owners.outlives(stored, _functionBody));
    EXPECT_FALSE(owners.outlives(either, _functionBody));
}

TEST_F(ViewOwnerTest, ownsAChunkAHopBuildsForTheStepOfItsLoopAndACarriedOneAsItsColumn) {
    parse(CHUNKS_OF_A_HOP);

    std::vector<mlir::Value> columns;
    outputColumns(columns);
    std::vector<mlir::Block*> bodies;
    loopBodies(bodies);
    ASSERT_EQ(columns.size(), 2u);
    ASSERT_EQ(bodies.size(), 2u);

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(columns[0]), bodies[1]);
    EXPECT_EQ(owners.getOwner(columns[1]), _functionBody);
}

TEST_F(ViewOwnerTest, ownsAHandleForItsStepAndItsElementsWhereItsListsAre) {
    parse(HANDLES_OF_A_STEP);

    std::vector<nl::JoinLists> joins;
    _function.walk([&joins](nl::JoinLists join) { joins.push_back(join); });
    std::vector<mlir::Block*> bodies;
    loopBodies(bodies);
    ASSERT_EQ(joins.size(), 2u);

    const mlir::Value storedJoin = joins[0].getResult();
    const mlir::Value builtJoin = joins[1].getResult();

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(storedJoin), bodies[0]);
    EXPECT_EQ(owners.getElementsOwner(storedJoin), _functionBody);
    EXPECT_EQ(owners.getElementsOwner(joins[0].getLhs()), _functionBody);
    EXPECT_EQ(owners.getOwner(builtJoin), bodies[0]);
    EXPECT_EQ(owners.getElementsOwner(builtJoin), bodies[0]);

    EXPECT_TRUE(owners.elementsOutlive(storedJoin, _functionBody));
    EXPECT_FALSE(owners.elementsOutlive(builtJoin, _functionBody));
}

TEST_F(ViewOwnerTest, ownsWhatASlotKeepsWhereItsFillYieldsItOrForTheSlotsStep) {
    parse(KEPT_BY_LAZY_SLOTS);

    std::vector<mlir::Value> columns;
    outputColumns(columns);
    std::vector<mlir::Block*> bodies;
    loopBodies(bodies);
    std::vector<nl::LazyYield> yields;
    _function.walk([&yields](nl::LazyYield yield) { yields.push_back(yield); });
    ASSERT_EQ(columns.size(), 3u);
    ASSERT_EQ(yields.size(), 2u);

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(columns[0]), _functionBody);
    EXPECT_EQ(owners.getOwner(columns[1]), bodies[0]);
    EXPECT_EQ(owners.getOwner(columns[2]), _functionBody);

    EXPECT_EQ(owners.getOwner(yields[0].getValues()[1]), bodies[0]);
    EXPECT_TRUE(owners.outlives(yields[0].getValues()[1], bodies[0]));
    EXPECT_FALSE(owners.outlives(yields[1].getValues()[0], _functionBody));
}

TEST_F(ViewOwnerTest, followsAChainOfGathersWithoutRecursing) {
    std::string program = R"mlir(
func.func @main() {
  %nameType = nl.get_property_type("name")
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %g0 = nl.get_node_properties(%p, %nameType) : !nl.chunk<!storage.nullable<!storage.string>>
    %tags = nl.row_tags %g0 : !nl.chunk<!storage.nullable<!storage.string>>
)mlir";

    const std::string type = "!nl.chunk<!storage.nullable<!storage.string>>";
    for (size_t link = 1; link <= CHAIN_LENGTH; link++) {
        program += "    %g" + std::to_string(link) + " = nl.gather %tags, (%g" + std::to_string(link - 1) + ") : (!nl.chunk<ui64>, " + type + ") -> " + type + "\n";
    }

    program += "    nl.output(%g" + std::to_string(CHAIN_LENGTH) + ") : " + type + "\n  }\n  func.return\n}\n";
    parse(program);

    std::vector<mlir::Value> columns;
    outputColumns(columns);
    ASSERT_EQ(columns.size(), 1u);

    IRViewOwners owners(false);
    EXPECT_EQ(owners.getOwner(columns[0]), _functionBody);
}
