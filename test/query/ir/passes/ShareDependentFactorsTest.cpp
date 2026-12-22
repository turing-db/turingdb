#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"
#include "llvm/Support/raw_ostream.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

namespace {

// Two hops of a chain, each formed into a factor reading the name of where it lands. The
// second reads @param secondProperty.
std::string twoFactorProgram(const std::string& secondProperty) {
    return R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %f1 = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e1, %t1, %o1 = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %name = db.get_node_properties(%o1, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    db.yield %k1, %o1, %name : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
  }
  %j1:4 = db.dependent_join(%f1, %m, {%s}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>)
  %f2 = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e1, %t1, %o1 = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %name = db.get_node_properties(%o1, ")mlir" + secondProperty + R"mlir(") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    db.yield %k1, %o1, %name : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
  }
  %j2:4 = db.dependent_join(%f2, %j1#1, {%j1#2}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.string>>)
  db.output(%j2#3, %j2#2) names ["first", "second"] : !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";
}

}

// share_dependent_factors makes one op of the factors whose bodies are equal op for op, so the
// joins naming them share one table
class ShareDependentFactorsTest : public ::testing::Test {
protected:
    ShareDependentFactorsTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    void shareFactors(const std::string& programText, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module);

        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createShareDependentFactors());
        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));
    }

    db::IRContext _context;
};

TEST_F(ShareDependentFactorsTest, makesOneOpOfTwoEqualFactors) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    shareFactors(twoFactorProgram("name"), module);

    llvm::SmallVector<mlir::db::DependentFactor> factors = collect<mlir::db::DependentFactor>(*module);
    ASSERT_EQ(factors.size(), 1u);

    llvm::SmallVector<mlir::db::DependentJoin> joins = collect<mlir::db::DependentJoin>(*module);
    ASSERT_EQ(joins.size(), 2u);
    EXPECT_EQ(joins[0].getFactorOp(), factors.front());
    EXPECT_EQ(joins[1].getFactorOp(), factors.front());
}

TEST_F(ShareDependentFactorsTest, keepsApartFactorsReadingAnotherProperty) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    shareFactors(twoFactorProgram("age"), module);

    EXPECT_EQ(countOps<mlir::db::DependentFactor>(*module), 2u);
}

TEST_F(ShareDependentFactorsTest, placesTheSharedFactorBeforeItsFirstJoin) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    shareFactors(twoFactorProgram("name"), module);

    llvm::SmallVector<mlir::db::DependentJoin> joins = collect<mlir::db::DependentJoin>(*module);
    ASSERT_EQ(joins.size(), 2u);

    mlir::Operation* const factor = joins[0].getFactorOp().getOperation();
    EXPECT_EQ(factor->getNextNode(), joins[0].getOperation());
}

// %b1's body joins %a1, which a join in the left region reads too. Sharing %b1 with %b2 moves
// it to the function's block, above the cross product, so %a1 has to follow it there
TEST_F(ShareDependentFactorsTest, keepsAFactorAboveTheFactorWhoseBodyJoinsIt) {
    const std::string program = R"mlir(
func.func @main() {
  %x:2 = db.cross_product factor {
    %a1 = db.dependent_factor {
    ^bb0(%k: !db.column<!storage.node_id>):
      %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
      db.yield %s, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
    }
    %b1 = db.dependent_factor {
    ^bb0(%k: !db.column<!storage.node_id>):
      %k2, %m = db.dependent_join(%a1, %k, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
      db.yield %k2, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
    }
    %n = db.scan_nodes() : !db.column<!storage.node_id>
    %k1, %m1 = db.dependent_join(%b1, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    %k1b, %m1b = db.dependent_join(%a1, %m1, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    db.yield %m1b : !db.column<!storage.node_id>
  } factor {
    %a2 = db.dependent_factor {
    ^bb0(%k: !db.column<!storage.node_id>):
      %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
      db.yield %s, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
    }
    %b2 = db.dependent_factor {
    ^bb0(%k: !db.column<!storage.node_id>):
      %k2, %m = db.dependent_join(%a2, %k, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
      db.yield %k2, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
    }
    %q = db.scan_nodes() : !db.column<!storage.node_id>
    %kq, %mq = db.dependent_join(%b2, %q, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    db.yield %mq : !db.column<!storage.node_id>
  }
  db.output(%x#0, %x#1) names ["left", "right"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

    mlir::OwningOpRef<mlir::ModuleOp> module;
    shareFactors(program, module);

    EXPECT_EQ(countOps<mlir::db::DependentFactor>(*module), 2u);
}

// %a's one join is in %b's body, so the pass moves %a into that body
TEST_F(ShareDependentFactorsTest, placesAFactorInTheBodyHoldingItsOneJoin) {
    const std::string program = R"mlir(
func.func @main() {
  %a = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    db.yield %s, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %b = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k2, %m = db.dependent_join(%a, %k, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    db.yield %k2, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %k1, %m1 = db.dependent_join(%b, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%k1, %m1) names ["n", "m"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

    mlir::OwningOpRef<mlir::ModuleOp> module;
    shareFactors(program, module);

    llvm::SmallVector<mlir::db::DependentJoin> joins = collect<mlir::db::DependentJoin>(*module);
    ASSERT_EQ(joins.size(), 2u);

    mlir::db::DependentFactor inner = joins[0].getFactorOp();
    EXPECT_TRUE(inner->getParentOfType<mlir::db::DependentFactor>());
}
