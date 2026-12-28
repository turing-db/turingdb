#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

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

// MATCH (p:Person)-->(i)<--(q:Person) RETURN p.name, 100 / (q.age - 30) AS r LIMIT 100. The
// division reads only what the factor computes, and raises on a person aged 30.
constexpr std::string_view LIMITED_DIVISION = R"mlir(
func.func @main() {
  %hundred = db.constant(100 : i64)
  %thirty = db.constant(30 : i64)
  %p, %e1, %t1, %i = db.scan_out_edges_by_label_src(["Person"]) : !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>
  %q, %e2, %t2, %i2, %p2 = db.get_in_edges_by_label(%i, ["Person"], {%p}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%q, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %older = db.sub %age, %thirty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.nullable<i64>>
  %share = db.div %hundred, %older : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
  %name = db.get_node_properties(%p2, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %limited:2 = db.limit(%name, %share) count 100 : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>)
  db.output(%limited#0, %limited#1) names ["p.name", "r"] : !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// The same, with the division in the branch of a CASE over q's age alone:
// CASE WHEN q.age IS NOT NULL THEN 100 / (q.age - 30) END
constexpr std::string_view LIMITED_CASE_DIVISION = R"mlir(
func.func @main() {
  %hundred = db.constant(100 : i64)
  %thirty = db.constant(30 : i64)
  %p, %e1, %t1, %i = db.scan_out_edges_by_label_src(["Person"]) : !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>
  %q, %e2, %t2, %i2, %p2 = db.get_in_edges_by_label(%i, ["Person"], {%p}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%q, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %known = db.is_not_null %age : (!db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %share = db.lazy_case({%age, %known}) {
  ^bb0(%a: !db.column<!storage.nullable<i64>>, %k: !db.column<!storage.bool>):
    db.case_yield %k : !db.column<!storage.bool>
  }, {
  ^bb0(%a: !db.column<!storage.nullable<i64>>, %k: !db.column<!storage.bool>):
    %older = db.sub %a, %thirty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.nullable<i64>>
    %divided = db.div %hundred, %older : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
    db.case_yield %divided : !db.column<!storage.nullable<i64>>
  } : (!db.column<!storage.nullable<i64>>, !db.column<!storage.bool>) -> !db.column<!storage.nullable<i64>>
  %name = db.get_node_properties(%p2, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %limited:2 = db.limit(%name, %share) count 100 : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>)
  db.output(%limited#0, %limited#1) names ["p.name", "r"] : !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

}

// form_dependent_factors keeps out of a factor every op that may raise. A factor computes all
// the rows of each key it is brought, where the chain under a LIMIT stops at its last row, so
// an op that raises inside would raise on rows the query never returns.
class FormDependentFactorsRaisingTest : public ::testing::Test {
protected:
    FormDependentFactorsRaisingTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    void formFactors(std::string_view programText, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module);

        const mlir::db::DBPassContext passContext;
        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createFormDependentFactors(&passContext));
        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    template <typename OpType>
    static size_t countInFactors(mlir::ModuleOp module) {
        size_t count = 0;
        module.walk([&count](OpType op) {
            if (op->template getParentOfType<mlir::db::DependentFactor>()) {
                count++;
            }
        });
        return count;
    }

    db::IRContext _context;
};

TEST_F(FormDependentFactorsRaisingTest, leavesOutsideADivisionOfWhatTheFactorComputes) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(LIMITED_DIVISION, module);

    EXPECT_EQ(countInFactors<mlir::db::DivOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::DivOp>(*module), 1u);
}

TEST_F(FormDependentFactorsRaisingTest, leavesOutsideACaseWhoseBranchDivides) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(LIMITED_CASE_DIVISION, module);

    EXPECT_EQ(countInFactors<mlir::db::DivOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::LazyCase>(*module), 0u);
    EXPECT_EQ(countOps<mlir::db::DivOp>(*module), 1u);
}
