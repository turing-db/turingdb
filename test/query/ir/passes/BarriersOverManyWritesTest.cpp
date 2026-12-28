#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

namespace {

constexpr size_t OP_COUNT = 100000;
constexpr size_t CLAUSE_COUNT = 20000;

constexpr std::string_view NODES = "!db.column<!storage.node_id>";

// CREATE (n0:Intersection {id: 1}), (n1:Intersection {id: 1}), ... then a second CREATE of an
// edge from n0 to n1 for each of @param count edges, which runs row by row
void writeNodesThenEdges(size_t count, std::string_view beforeEnd, std::string& program) {
    const std::string twoNodes = "(" + std::string(NODES) + ", " + std::string(NODES) + ")";

    program = "func.func @main() {\n  %c = db.constant(1 : i64)\n";
    for (size_t node = 0; node < count; node++) {
        program += "  %n" + std::to_string(node) + " = db.create_node([\"Intersection\"], [\"id\"], {%c}) : (!db.column<i64>) -> "
                 + std::string(NODES) + "\n";
    }

    program += "  %a:2 = db.all_rows(%n0, %n1) : " + twoNodes + " -> " + twoNodes + "\n";
    program += "  %e:2 = db.each_row(%a#0, %a#1) : " + twoNodes + " -> " + twoNodes + "\n";
    for (size_t edge = 0; edge < count; edge++) {
        program += "  %r" + std::to_string(edge) + " = db.create_edge(%e#0, %e#1, \"ROAD\", [], {}) src_all_pending tgt_all_pending : "
                 + twoNodes + " -> !db.column<!storage.edge_id>\n";
    }

    program += beforeEnd;
    program += "  %b:2 = db.all_rows(%e#0, %e#1) : " + twoNodes + " -> " + twoNodes + "\n  return\n}\n";
}

// CREATE (n0:X {id: 1}) CREATE (n1:X {id: 1}) ... with @param count clauses, each closed by the
// barriers that hand its rows to the next
void writeCreateClauses(size_t count, std::string& program) {
    const std::string node = std::string(NODES);

    program = "func.func @main() {\n  %c = db.constant(1 : i64)\n";
    for (size_t clause = 0; clause < count; clause++) {
        const std::string index = std::to_string(clause);

        program += "  %n" + index + " = db.create_node([\"X\"], [\"id\"], {%c})";
        if (clause == 0) {
            program += " : (!db.column<i64>) -> " + node + "\n";
        } else {
            program += " foreach %e" + std::to_string(clause - 1) + " : (!db.column<i64>, " + node + ") -> " + node + "\n";
        }

        program += "  %a" + index + " = db.all_rows(%n" + index + ") : (" + node + ") -> " + node + "\n";
        program += "  %e" + index + " = db.each_row(%a" + index + ") : (" + node + ") -> " + node + "\n";
    }

    program += "  return\n}\n";
}

// MATCH (n) then, row by row, @param count reads of n.age and as many edges created from n to n
void writeReadsAndWrites(size_t count, std::string_view beforeEnd, std::string& program) {
    const std::string node = std::string(NODES);

    program = "func.func @main() {\n  %c = db.constant(1 : i64)\n";
    program += "  %n = db.scan_nodes() : " + node + "\n";
    program += "  %a = db.all_rows(%n) : (" + node + ") -> " + node + "\n";
    program += "  %e = db.each_row(%a) : (" + node + ") -> " + node + "\n";
    for (size_t pair = 0; pair < count; pair++) {
        const std::string index = std::to_string(pair);

        program += "  %p" + index + " = db.get_node_properties(%e, \"age\") : (" + node + ") -> !db.column<!storage.nullable<i64>>\n";
        program += "  %r" + index + " = db.create_edge(%e, %e, \"ROAD\", [], {}) : (" + node + ", " + node + ") -> !db.column<!storage.edge_id>\n";
    }

    program += beforeEnd;
    program += "  %b = db.all_rows(%e) : (" + node + ") -> " + node + "\n  return\n}\n";
}

}

// remove_unobserved_barriers over programs of many writes. The pass keeps a barrier only where
// a read can observe a write or two writes can overwrite each other across it, and creates do
// neither, so a bulk CREATE keeps none. Each program holds 100,000 writes or more.
class BarriersOverManyWritesTest : public ::testing::Test {
protected:
    BarriersOverManyWritesTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    void removeBarriers(const std::string& program, size_t& allRows, size_t& eachRows) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module);

        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createRemoveUnobservedBarriers());
        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));

        allRows = countOps<mlir::db::AllRows>(*module);
        eachRows = countOps<mlir::db::EachRow>(*module);
    }

    db::IRContext _context;
};

TEST_F(BarriersOverManyWritesTest, removesTheBarriersOfACreateOfNodesThenACreateOfEdges) {
    std::string program;
    writeNodesThenEdges(OP_COUNT, "", program);

    size_t allRows = 0;
    size_t eachRows = 0;
    removeBarriers(program, allRows, eachRows);

    EXPECT_EQ(allRows, 0);
    EXPECT_EQ(eachRows, 0);
}

TEST_F(BarriersOverManyWritesTest, removesTheBarriersOfManyCreateClauses) {
    std::string program;
    writeCreateClauses(CLAUSE_COUNT, program);

    size_t allRows = 0;
    size_t eachRows = 0;
    removeBarriers(program, allRows, eachRows);

    EXPECT_EQ(allRows, 0);
    EXPECT_EQ(eachRows, 0);
}

TEST_F(BarriersOverManyWritesTest, removesTheBarriersOfReadsAndWritesThatTouchApart) {
    std::string program;
    writeReadsAndWrites(OP_COUNT, "", program);

    size_t allRows = 0;
    size_t eachRows = 0;
    removeBarriers(program, allRows, eachRows);

    EXPECT_EQ(allRows, 0);
    EXPECT_EQ(eachRows, 0);
}

// The delete after the last edge can overwrite every create ahead of it
TEST_F(BarriersOverManyWritesTest, keepsTheBarriersADeleteAfterTheLastEdgeNeeds) {
    std::string program;
    writeNodesThenEdges(OP_COUNT, "  db.delete_node(%e#0) detach : (" + std::string(NODES) + ") -> ()\n", program);

    size_t allRows = 0;
    size_t eachRows = 0;
    removeBarriers(program, allRows, eachRows);

    EXPECT_EQ(allRows, 1);
    EXPECT_EQ(eachRows, 1);
}

// The scan ahead of the first barrier finds the node created after the last edge
TEST_F(BarriersOverManyWritesTest, keepsTheBarrierBetweenAScanAndTheNodeCreatedAfterTheLastEdge) {
    std::string program;
    writeReadsAndWrites(OP_COUNT, "  %x = db.create_node([\"Intersection\"], [\"id\"], {%c}) foreach %e : (!db.column<i64>, " + std::string(NODES) + ") -> " + std::string(NODES) + "\n", program);

    size_t allRows = 0;
    size_t eachRows = 0;
    removeBarriers(program, allRows, eachRows);

    EXPECT_EQ(allRows, 1);
    EXPECT_EQ(eachRows, 0);
}
