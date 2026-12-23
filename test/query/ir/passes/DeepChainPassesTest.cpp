#include <gtest/gtest.h>

#include <stddef.h>
#include <memory>
#include <string>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

// Chains long enough that a pass recursing once per link overflows the stack
class DeepChainPassesTest : public ::testing::Test {
protected:
    static constexpr size_t CHAIN_LENGTH = 250000;

    DeepChainPassesTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    mlir::OwningOpRef<mlir::ModuleOp> parse(const std::string& programText) {
        return mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
    }

    bool runPass(mlir::ModuleOp module, std::unique_ptr<mlir::Pass> pass) {
        mlir::PassManager passManager(&_context);
        passManager.addPass(std::move(pass));

        return mlir::succeeded(passManager.run(module));
    }

    db::IRContext _context;
};

TEST_F(DeepChainPassesTest, fusesAPropertyScanUnderALongConjunction) {
    std::string program = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %age = db.get_node_properties(%n, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %k = db.constant(32 : i64)
  %m0 = db.eq %age, %k : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
)mlir";

    for (size_t link = 1; link <= CHAIN_LENGTH; link++) {
        const std::string index = std::to_string(link);
        const std::string previous = std::to_string(link - 1);

        program += "  %c" + index + " = db.constant(" + index + " : i64)\n";
        program += "  %ne" + index + " = db.neq %age, %c" + index
                 + " : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n";
        program += "  %m" + index + " = db.and %m" + previous + ", %ne" + index
                 + " : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    }

    program += "  %nf = db.filter(%m" + std::to_string(CHAIN_LENGTH)
             + ", {%n}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n";
    program += "  db.output(%nf) : !db.column<!storage.node_id>\n  return\n}\n";

    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(program);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFuseScanByPropertyValue()));

    EXPECT_EQ(countOps<mlir::db::ScanNodesByPropertyValue>(*module), 1u);
    EXPECT_EQ(countOps<mlir::db::ScanNodes>(*module), 0u);
}

TEST_F(DeepChainPassesTest, dedupsTheEndsOfAnExplorationFilteredByALongDisjunction) {
    std::string program = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %0:3 = db.explore_paths(%n, {}) forward hops 1 to 3 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %age = db.get_node_properties(%0#1, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
)mlir";

    // The walk visits the users of the age newest first, so the equality the chain starts
    // from is written last.
    for (size_t offset = 0; offset <= CHAIN_LENGTH; offset++) {
        const std::string index = std::to_string(CHAIN_LENGTH - offset);

        program += "  %c" + index + " = db.constant(" + index + " : i64)\n";
        program += "  %e" + index + " = db.eq %age, %c" + index
                 + " : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n";
    }

    for (size_t link = 1; link <= CHAIN_LENGTH; link++) {
        const std::string index = std::to_string(link);
        const std::string previous = link == 1 ? "%e0" : "%m" + std::to_string(link - 1);

        program += "  %m" + index + " = db.or " + previous + ", %e" + index
                 + " : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    }

    program += "  %1:2 = db.filter(%m" + std::to_string(CHAIN_LENGTH)
             + ", {%0#0, %0#1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)"
               " -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)\n";
    program += "  %d:2 = db.remove_duplicates(%1#0, %1#1) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>)"
               " -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)\n";
    program += "  db.output(%d#0, %d#1) : !db.column<!storage.node_id>, !db.column<!storage.node_id>\n  return\n}\n";

    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(program);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFuseExploreDistinctEnds()));

    llvm::SmallVector<mlir::db::ExplorePaths> explorations = collect<mlir::db::ExplorePaths>(*module);
    ASSERT_EQ(explorations.size(), 1u);
    EXPECT_TRUE(explorations.front().getDistinct());
}

TEST_F(DeepChainPassesTest, reusesAPropertyReadFromAboveALongChainOfFilters) {
    std::string program = R"mlir(
func.func @main() {
  %f0 = db.scan_nodes() : !db.column<!storage.node_id>
  %age = db.get_node_properties(%f0, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %true = db.constant(true)
)mlir";

    for (size_t link = 1; link <= CHAIN_LENGTH; link++) {
        program += "  %f" + std::to_string(link) + " = db.filter(%true, {%f" + std::to_string(link - 1)
                 + "}) : (!db.column<i1>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n";
    }

    const std::string last = std::to_string(CHAIN_LENGTH);
    program += "  %again = db.get_node_properties(%f" + last
             + ", \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n";
    program += "  db.output(%age, %again) : !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>\n  return\n}\n";

    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(program);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createReusePropertyReads()));

    EXPECT_EQ(countOps<mlir::db::GetNodeProperties>(*module), 1u);
}

TEST_F(DeepChainPassesTest, placesALongStackOfFiltersOverAProduct) {
    std::string program = R"mlir(
func.func @main() {
  %f0:2 = db.cross_product factor {
    %a = db.scan_nodes() : !db.column<!storage.node_id>
    db.yield %a : !db.column<!storage.node_id>
  } factor {
    %b = db.scan_nodes() : !db.column<!storage.node_id>
    db.yield %b : !db.column<!storage.node_id>
  }
)mlir";

    // An odd link relates both factors and stays over the product, an even link reads the
    // left factor alone and moves into it, past every odd link below it
    for (size_t link = 1; link <= CHAIN_LENGTH; link++) {
        const std::string index = std::to_string(link);
        const std::string previous = "%f" + std::to_string(link - 1);
        const std::string right = link % 2 == 1 ? previous + "#1" : previous + "#0";

        program += "  %m" + index + " = db.neq " + previous + "#0, " + right
                 + " : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>\n";
        program += "  %f" + index + ":2 = db.filter(%m" + index + ", {" + previous + "#0, " + previous + "#1})"
                   " : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)"
                   " -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)\n";
    }

    const std::string last = "%f" + std::to_string(CHAIN_LENGTH);
    program += "  db.output(" + last + "#0, " + last + "#1) : !db.column<!storage.node_id>, !db.column<!storage.node_id>\n  return\n}\n";

    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(program);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createPlaceInFactors()));

    size_t filtersInTheFactors = 0;
    for (mlir::db::FilterOp filter : collect<mlir::db::FilterOp>(*module)) {
        if (mlir::isa<mlir::db::CrossProduct>(filter->getParentOp())) {
            filtersInTheFactors++;
        }
    }

    EXPECT_EQ(countOps<mlir::db::FilterOp>(*module), CHAIN_LENGTH);
    EXPECT_EQ(filtersInTheFactors, CHAIN_LENGTH / 2);
}

TEST_F(DeepChainPassesTest, laysAConstantOutPastALongChainOfFilters) {
    std::string program = R"mlir(
func.func @main() {
  %a0 = db.scan_nodes() : !db.column<!storage.node_id>
  %c = db.constant(32 : i64)
  %l0 = db.broadcast_constant(%c, %a0) : (!db.column<i64>, !db.column<!storage.node_id>) -> !db.column<i64>
  %true = db.constant(true)
)mlir";

    for (size_t link = 1; link <= CHAIN_LENGTH; link++) {
        const std::string index = std::to_string(link);
        const std::string previous = std::to_string(link - 1);

        program += "  %a" + index + ", %l" + index + " = db.filter(%true, {%a" + previous + ", %l" + previous + "})"
                   " : (!db.column<i1>, !db.column<!storage.node_id>, !db.column<i64>)"
                   " -> (!db.column<!storage.node_id>, !db.column<i64>)\n";
    }

    const std::string last = std::to_string(CHAIN_LENGTH);
    program += "  %age = db.get_node_properties(%a" + last + ", \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n";
    program += "  %eq = db.eq %age, %l" + last + " : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n";
    program += "  db.output(%eq) : !db.column<!storage.bool>\n  return\n}\n";

    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(program);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFoldConstantLayouts()));

    llvm::SmallVector<mlir::db::EqOp> equalities = collect<mlir::db::EqOp>(*module);
    ASSERT_EQ(equalities.size(), 1u);

    mlir::db::BroadcastConstant layout = equalities.front()->getOperand(1).getDefiningOp<mlir::db::BroadcastConstant>();
    ASSERT_TRUE(layout);
    EXPECT_TRUE(layout.getValue().getDefiningOp<mlir::db::ConstantOp>());
}

TEST_F(DeepChainPassesTest, computesALongChainOverALaidOutConstantOnce) {
    std::string program = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %one = db.constant(1 : i64)
  %true = db.eq %one, %one : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.bool>
  %x0 = db.broadcast_constant(%true, %n) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
)mlir";

    for (size_t link = 1; link <= CHAIN_LENGTH; link++) {
        program += "  %x" + std::to_string(link) + " = db.not %x" + std::to_string(link - 1)
                 + " : (!db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    }

    program += "  db.output(%x" + std::to_string(CHAIN_LENGTH) + ") : !db.column<!storage.bool>\n  return\n}\n";

    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(program);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFoldConstantLayouts()));

    size_t notsOverRows = 0;
    for (mlir::db::NotOp notOp : collect<mlir::db::NotOp>(*module)) {
        if (notOp->getOperand(0).getDefiningOp<mlir::db::BroadcastConstant>()) {
            notsOverRows++;
        }
    }

    EXPECT_EQ(countOps<mlir::db::NotOp>(*module), CHAIN_LENGTH);
    EXPECT_EQ(notsOverRows, 0u);
}

TEST_F(DeepChainPassesTest, formsAFactorOverALongConjunctionAfterAHop) {
    std::string program = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %via = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %from, %e1, %t1, %o = db.get_out_edges(%via, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%o, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %k = db.constant(32 : i64)
  %m0 = db.eq %age, %k : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
)mlir";

    for (size_t link = 1; link <= CHAIN_LENGTH; link++) {
        const std::string index = std::to_string(link);
        const std::string previous = std::to_string(link - 1);

        program += "  %c" + index + " = db.constant(" + index + " : i64)\n";
        program += "  %ne" + index + " = db.neq %age, %c" + index
                 + " : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n";
        program += "  %m" + index + " = db.and %m" + previous + ", %ne" + index
                 + " : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    }

    program += "  %of = db.filter(%m" + std::to_string(CHAIN_LENGTH)
             + ", {%o}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n";
    program += "  db.output(%of) : !db.column<!storage.node_id>\n  return\n}\n";

    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(program);
    ASSERT_TRUE(module);
    const mlir::db::DBPassContext passContext;
    ASSERT_TRUE(runPass(*module, mlir::db::createFormDependentFactors(&passContext)));

    EXPECT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u);
    EXPECT_EQ(countOps<mlir::db::DependentJoin>(*module), 1u);
    EXPECT_EQ(countOps<mlir::db::AndOp>(*module), CHAIN_LENGTH);
}
