#include <gtest/gtest.h>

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

const char* const typeAliases = R"mlir(
!nodes = !db.column<!storage.node_id>
!edges = !db.column<!storage.edge_id>
!types = !db.column<!storage.edge_type_id>
!bools = !db.column<!storage.bool>
!integers = !db.column<i64>
!ages = !db.column<!storage.nullable<i64>>
!scores = !db.column<!storage.nullable<f64>>
!unresolved = !db.column<none>
!null = !db.column<!storage.nullable<none>>
!nodeLists = !db.column<!storage.list<!storage.node_id>>
!integerLists = !db.column<!storage.list<i64>>
!cellLists = !db.column<!storage.list<!storage.any>>
!unresolvedLists = !db.column<!storage.list<none>>
)mlir";

// MATCH (a)-->(b)-->(c) RETURN c IN [a, b]
const char* const membershipOfAHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !nodes
  %a1, %e, %t, %b = db.get_out_edges(%a, {}) : (!nodes) -> (!nodes, !edges, !types, !nodes)
  %b1, %f, %u, %c, %a2, %e1, %t1 = db.get_out_edges(%b, {%a1, %e, %t}) : (!nodes, !nodes, !edges, !types) -> (!nodes, !edges, !types, !nodes, !nodes, !edges, !types)
  %list = db.make_list(%a2, %b1) : (!nodes, !nodes) -> !nodeLists
  %listed = db.in %c, %list : (!nodes, !nodeLists) -> !bools
  db.output(%listed) names ["listed"] : !bools
  return
}
)mlir";

// MATCH (a)-->(b)-->(c) WHERE NOT c IN [a, b] RETURN c
const char* const negatedMembershipOfAHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !nodes
  %a1, %e, %t, %b = db.get_out_edges(%a, {}) : (!nodes) -> (!nodes, !edges, !types, !nodes)
  %b1, %f, %u, %c, %a2, %e1, %t1 = db.get_out_edges(%b, {%a1, %e, %t}) : (!nodes, !nodes, !edges, !types) -> (!nodes, !edges, !types, !nodes, !nodes, !edges, !types)
  %list = db.make_list(%a2, %b1) : (!nodes, !nodes) -> !nodeLists
  %listed = db.in %c, %list : (!nodes, !nodeLists) -> !bools
  %unlisted = db.not %listed : (!bools) -> !bools
  %kept = db.filter(%unlisted, {%c}) : (!bools, !nodes) -> !nodes
  db.output(%kept) names ["c"] : !nodes
  return
}
)mlir";

// MATCH (a)-->(b)-->(c) RETURN c IN [a, b], [a, b]
const char* const membershipOfAReturnedList = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !nodes
  %a1, %e, %t, %b = db.get_out_edges(%a, {}) : (!nodes) -> (!nodes, !edges, !types, !nodes)
  %b1, %f, %u, %c, %a2, %e1, %t1 = db.get_out_edges(%b, {%a1, %e, %t}) : (!nodes, !nodes, !edges, !types) -> (!nodes, !edges, !types, !nodes, !nodes, !edges, !types)
  %list = db.make_list(%a2, %b1) : (!nodes, !nodes) -> !nodeLists
  %listed = db.in %c, %list : (!nodes, !nodeLists) -> !bools
  db.output(%listed, %list) names ["listed", "list"] : !bools, !nodeLists
  return
}
)mlir";

// MATCH (n) RETURN n.age IN [$p, 2]
const char* const membershipOfAListEveryRowShares = R"mlir(
func.func @main(%p: !integers) {
  %n = db.scan_nodes() : !nodes
  %age = db.get_node_properties(%n, "age") : (!nodes) -> !ages
  %two = db.constant(2 : i64)
  %list = db.make_list(%p, %two) : (!integers, !integers) -> !integerLists
  %listed = db.in %age, %list : (!ages, !integerLists) -> !bools
  db.output(%listed) names ["listed"] : !bools
  return
}
)mlir";

// MATCH (n)-->(m) RETURN n.age IN [m.score, m.age]
const char* const membershipAmongNumbers = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !nodes
  %n1, %e, %t, %m = db.get_out_edges(%n, {}) : (!nodes) -> (!nodes, !edges, !types, !nodes)
  %age = db.get_node_properties(%n1, "age") : (!nodes) -> !ages
  %score = db.get_node_properties(%m, "score") : (!nodes) -> !scores
  %mAge = db.get_node_properties(%m, "age") : (!nodes) -> !ages
  %list = db.make_list(%score, %mAge) : (!scores, !ages) -> !cellLists
  %listed = db.in %age, %list : (!ages, !cellLists) -> !bools
  db.output(%listed) names ["listed"] : !bools
  return
}
)mlir";

// MATCH (n)-->(m) RETURN n IN [m, 1]
const char* const membershipAmongANodeAndAnInteger = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !nodes
  %n1, %e, %t, %m = db.get_out_edges(%n, {}) : (!nodes) -> (!nodes, !edges, !types, !nodes)
  %one = db.constant(1 : i64)
  %list = db.make_list(%m, %one) : (!nodes, !integers) -> !cellLists
  %listed = db.in %n1, %list : (!nodes, !cellLists) -> !bools
  db.output(%listed) names ["listed"] : !bools
  return
}
)mlir";

// MATCH (n)-->(m) RETURN n.age IN [m.age, null]
const char* const membershipAmongTheNullLiteral = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !nodes
  %n1, %e, %t, %m = db.get_out_edges(%n, {}) : (!nodes) -> (!nodes, !edges, !types, !nodes)
  %age = db.get_node_properties(%n1, "age") : (!nodes) -> !ages
  %mAge = db.get_node_properties(%m, "age") : (!nodes) -> !ages
  %null = db.constant("" : !storage.nullable<none>)
  %list = db.make_list(%mAge, %null) : (!ages, !null) -> !cellLists
  %listed = db.in %age, %list : (!ages, !cellLists) -> !bools
  db.output(%listed) names ["listed"] : !bools
  return
}
)mlir";

// MATCH (n)-->(m) RETURN n.age IN [$x, m.age], where lowering resolves the type of $x
const char* const membershipAmongAnUnresolvedType = R"mlir(
func.func @main(%x: !unresolved) {
  %n = db.scan_nodes() : !nodes
  %n1, %e, %t, %m = db.get_out_edges(%n, {}) : (!nodes) -> (!nodes, !edges, !types, !nodes)
  %age = db.get_node_properties(%n1, "age") : (!nodes) -> !ages
  %mAge = db.get_node_properties(%m, "age") : (!nodes) -> !ages
  %list = db.make_list(%x, %mAge) : (!unresolved, !ages) -> !unresolvedLists
  %listed = db.in %age, %list : (!ages, !unresolvedLists) -> !bools
  db.output(%listed) names ["listed"] : !bools
  return
}
)mlir";

}

// x IN [a, b] over a list each row builds is x = a OR x = b, and NOT x IN [a, b] is
// x <> a AND x <> b, where = compares x with each element as IN does
class ExpandColumnMembershipTest : public ::testing::Test {
protected:
    ExpandColumnMembershipTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    mlir::OwningOpRef<mlir::ModuleOp> expand(const char* programText) {
        const std::string text = std::string(typeAliases) + programText;
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(text, mlir::ParserConfig(&_context));
        if (!module) {
            return {};
        }

        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createExpandColumnMembership());

        if (mlir::failed(passManager.run(*module)) || mlir::failed(mlir::verify(*module))) {
            return {};
        }

        return module;
    }

    // Whether @param test compares @param tested with @param listed
    template <typename TestOp>
    static bool compares(mlir::Value test, mlir::Value tested, mlir::Value listed) {
        TestOp comparison = test.getDefiningOp<TestOp>();

        return comparison && comparison.getLhs() == tested && comparison.getRhs() == listed;
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    void expectKept(const char* programText) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = expand(programText);
        ASSERT_TRUE(module);

        EXPECT_EQ(countOps<mlir::db::InOp>(*module), 1u) << print(*module);
        EXPECT_EQ(countOps<mlir::db::MakeList>(*module), 1u) << print(*module);
        EXPECT_EQ(countOps<mlir::db::EqOp>(*module), 0u) << print(*module);
    }

    db::IRContext _context;
};

TEST_F(ExpandColumnMembershipTest, testsEachElementOfTheListAndJoinsTheEqualitiesWithOr) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = expand(membershipOfAHop);
    ASSERT_TRUE(module);

    EXPECT_EQ(countOps<mlir::db::InOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::MakeList>(*module), 0u) << print(*module);

    mlir::db::GetOutEdges secondHop = collect<mlir::db::GetOutEdges>(*module)[1];
    const mlir::Value b = secondHop->getResult(0);
    const mlir::Value c = secondHop->getResult(3);
    const mlir::Value a = secondHop->getResult(4);

    mlir::db::Output output = collect<mlir::db::Output>(*module).front();
    mlir::db::OrOp disjunction = output.getColumns().front().getDefiningOp<mlir::db::OrOp>();
    ASSERT_TRUE(disjunction) << print(*module);
    EXPECT_TRUE(compares<mlir::db::EqOp>(disjunction.getLhs(), c, a)) << print(*module);
    EXPECT_TRUE(compares<mlir::db::EqOp>(disjunction.getRhs(), c, b)) << print(*module);
}

TEST_F(ExpandColumnMembershipTest, testsTheNegationAsTheInequalitiesJoinedWithAnd) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = expand(negatedMembershipOfAHop);
    ASSERT_TRUE(module);

    EXPECT_EQ(countOps<mlir::db::InOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::NotOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::MakeList>(*module), 0u) << print(*module);

    mlir::db::GetOutEdges secondHop = collect<mlir::db::GetOutEdges>(*module)[1];
    const mlir::Value b = secondHop->getResult(0);
    const mlir::Value c = secondHop->getResult(3);
    const mlir::Value a = secondHop->getResult(4);

    mlir::db::FilterOp filter = collect<mlir::db::FilterOp>(*module).front();
    mlir::db::AndOp conjunction = filter.getMask().getDefiningOp<mlir::db::AndOp>();
    ASSERT_TRUE(conjunction) << print(*module);
    EXPECT_TRUE(compares<mlir::db::NeqOp>(conjunction.getLhs(), c, a)) << print(*module);
    EXPECT_TRUE(compares<mlir::db::NeqOp>(conjunction.getRhs(), c, b)) << print(*module);
}

TEST_F(ExpandColumnMembershipTest, keepsTheListAnotherOpReads) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = expand(membershipOfAReturnedList);
    ASSERT_TRUE(module);

    EXPECT_EQ(countOps<mlir::db::InOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::EqOp>(*module), 2u) << print(*module);

    mlir::db::Output output = collect<mlir::db::Output>(*module).front();
    EXPECT_TRUE(output.getColumns()[0].getDefiningOp<mlir::db::OrOp>()) << print(*module);
    EXPECT_TRUE(output.getColumns()[1].getDefiningOp<mlir::db::MakeList>()) << print(*module);
}

TEST_F(ExpandColumnMembershipTest, comparesAnIntegerWithTheDoublesAndIntegersOfTheList) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = expand(membershipAmongNumbers);
    ASSERT_TRUE(module);

    EXPECT_EQ(countOps<mlir::db::InOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::MakeList>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::EqOp>(*module), 2u) << print(*module);
}

// Lowering hashes a list every row shares once and looks each row up in it
TEST_F(ExpandColumnMembershipTest, keepsAListEveryRowShares) {
    expectKept(membershipOfAListEveryRowShares);
}

TEST_F(ExpandColumnMembershipTest, keepsAListOfANodeAndAnInteger) {
    expectKept(membershipAmongANodeAndAnInteger);
}

TEST_F(ExpandColumnMembershipTest, keepsAListHoldingTheNullLiteral) {
    expectKept(membershipAmongTheNullLiteral);
}

TEST_F(ExpandColumnMembershipTest, keepsAListOfAColumnWhoseTypeLoweringResolves) {
    expectKept(membershipAmongAnUnresolvedType);
}
