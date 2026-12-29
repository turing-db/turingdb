#include <gtest/gtest.h>

#include <optional>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OperationSupport.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Interfaces/SideEffectInterfaces.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Transforms/RegionUtils.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "IRContext.h"
#include "IRRaiseEffect.h"
#include "NLDialect.h"
#include "StorageDialect.h"

// An op that may raise reports the raise as a write to the RaiseResource, so that no pass drops
// it unread, merges it or moves it to rows it would not reach. An op that answers its own
// speculatability says it may raise, so it reports the raise through MayRaise, or through the
// ops it holds.
class RaisingOpEffectTest : public ::testing::Test {
protected:
    RaisingOpEffectTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
        _context.getOrLoadDialect<mlir::nl::NL>();
    }

    // Whether the registered op @param name may raise on its own, as the db dialect declares it:
    // through MayRaise, or by answering its own speculatability. An op with a body raises
    // through the ops of its body.
    static bool mayRaise(mlir::RegisteredOperationName name) {
        const bool answersItsSpeculatability = name.hasInterface<mlir::ConditionallySpeculatable>()
                                            && !name.hasTrait<mlir::OpTrait::AlwaysSpeculatableImplTrait>()
                                            && !name.hasTrait<mlir::OpTrait::RecursivelySpeculatableImplTrait>();

        return answersItsSpeculatability || name.hasTrait<mlir::OpTrait::MayRaise>();
    }

    // The last op before the return of a function of @param op, which nothing reads
    void parseOp(std::string_view op, mlir::OwningOpRef<mlir::ModuleOp>& module, mlir::Operation*& tested) {
        std::string program = R"mlir(
func.func @main(%cell: !db.column<!storage.any>, %node: !db.column<!storage.node_id>, %path: !db.column<!storage.path>,
                %integers: !nl.chunk<i64>, %list: !nl.chunk<!storage.list<i64>>,
                %numbers: !db.column<!storage.list<i64>>, %rank: !db.column<!storage.nullable<i64>>) {
  )mlir";

        program += op;
        program += "\n  return\n}\n";

        module = mlir::parseSourceString<mlir::ModuleOp>(program, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module) << op;

        mlir::func::FuncOp main = module->lookupSymbol<mlir::func::FuncOp>("main");
        tested = main.getBody().front().getTerminator()->getPrevNode();
    }

    void expectKeptUnread(std::string_view op) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        mlir::Operation* tested = nullptr;
        parseOp(op, module, tested);
        ASSERT_TRUE(tested);

        EXPECT_FALSE(mlir::isMemoryEffectFree(tested)) << op;
        EXPECT_FALSE(mlir::wouldOpBeTriviallyDead(tested)) << op;
        EXPECT_FALSE(mlir::isPure(tested)) << op;
        EXPECT_TRUE(mlir::getEffectsRecursively(tested).has_value()) << op;
    }

    void expectDroppedUnread(std::string_view op) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        mlir::Operation* tested = nullptr;
        parseOp(op, module, tested);
        ASSERT_TRUE(tested);

        EXPECT_TRUE(mlir::isMemoryEffectFree(tested)) << op;
        EXPECT_TRUE(mlir::wouldOpBeTriviallyDead(tested)) << op;
        EXPECT_TRUE(mlir::isPure(tested)) << op;
        EXPECT_TRUE(mlir::getEffectsRecursively(tested).has_value()) << op;
    }

    db::IRContext _context;
};

TEST_F(RaisingOpEffectTest, everyOpThatMayRaiseReportsTheRaise) {
    for (const mlir::RegisteredOperationName name : _context.getRegisteredOperations()) {
        if (name.getDialectNamespace() != mlir::db::DB::getDialectNamespace() || !mayRaise(name)) {
            continue;
        }

        const bool reportsTheRaise = name.hasTrait<mlir::OpTrait::MayRaise>()
                                  || name.hasTrait<mlir::OpTrait::HasRecursiveMemoryEffects>();
        EXPECT_TRUE(reportsTheRaise) << name.getStringRef().str();
    }
}

// MLIR treats an op that declares no effects as one that may do anything: no pass drops, merges
// or moves it, nor an op whose body holds it. Every op states its effects, or that they are its
// body's.
TEST_F(RaisingOpEffectTest, everyOpDeclaresItsEffects) {
    for (const mlir::RegisteredOperationName name : _context.getRegisteredOperations()) {
        const llvm::StringRef dialect = name.getDialectNamespace();
        const bool ours = dialect == mlir::db::DB::getDialectNamespace() || dialect == mlir::nl::NL::getDialectNamespace();
        if (!ours) {
            continue;
        }

        const bool declaresItsEffects = name.hasInterface<mlir::MemoryEffectOpInterface>()
                                     || name.hasTrait<mlir::OpTrait::HasRecursiveMemoryEffects>();
        EXPECT_TRUE(declaresItsEffects) << name.getStringRef().str();
    }
}

// An op with a body raises where an op of its body raises, so it answers for its effects from
// its body rather than claiming none
TEST_F(RaisingOpEffectTest, everyOpWithABodyReportsTheRaiseOfItsBody) {
    for (const mlir::RegisteredOperationName name : _context.getRegisteredOperations()) {
        const llvm::StringRef dialect = name.getDialectNamespace();
        const bool ours = dialect == mlir::db::DB::getDialectNamespace() || dialect == mlir::nl::NL::getDialectNamespace();
        if (!ours || name.hasTrait<mlir::OpTrait::ZeroRegions>()) {
            continue;
        }

        const bool claimsNoEffect = name.hasTrait<mlir::OpTrait::AlwaysSpeculatableImplTrait>()
                                 && !name.hasTrait<mlir::OpTrait::HasRecursiveMemoryEffects>();
        EXPECT_FALSE(claimsNoEffect) << name.getStringRef().str();
    }
}

// An nl op computes what the db op of its name computes, and raises where that one does
TEST_F(RaisingOpEffectTest, everyNLOpOfARaisingDBOpReportsTheRaise) {
    const std::string_view nlNamespace = mlir::nl::NL::getDialectNamespace();

    for (const mlir::RegisteredOperationName name : _context.getRegisteredOperations()) {
        if (name.getDialectNamespace() != mlir::db::DB::getDialectNamespace() || !mayRaise(name)) {
            continue;
        }

        const std::string nlName = std::string(nlNamespace) + "." + name.stripDialect().str();
        const std::optional<mlir::RegisteredOperationName> nlOp = mlir::RegisteredOperationName::lookup(nlName, &_context);
        if (!nlOp) {
            continue;
        }

        EXPECT_TRUE(nlOp->hasTrait<mlir::OpTrait::MayRaise>()) << nlName;
    }
}

// A cell holding no node is the type error the row raises
TEST_F(RaisingOpEffectTest, keepsACheckedCastOfCellsNothingReads) {
    expectKeptUnread("%n = db.checked_cast %cell : (!db.column<!storage.any>) -> !db.column<!storage.node_id>");
    expectDroppedUnread("%n = db.checked_cast %node : (!db.column<!storage.node_id>) -> !db.column<!storage.node_id>");
}

// A cell holding no path raises
TEST_F(RaisingOpEffectTest, keepsThePathElementsOfCellsNothingReads) {
    expectKeptUnread("%n = db.path_elements(%cell) kind length : (!db.column<!storage.any>) -> !db.column<!storage.nullable<ui64>>");
    expectDroppedUnread("%n = db.path_elements(%path) kind length : (!db.column<!storage.path>) -> !db.column<!storage.nullable<ui64>>");
}

// A zero divisor raises in the loop the division stands in, read or not
TEST_F(RaisingOpEffectTest, keepsAnNLDivisionNothingReads) {
    expectKeptUnread("%q = nl.div %integers, %integers : (!nl.chunk<i64>, !nl.chunk<i64>) -> !nl.chunk<i64>");
    expectDroppedUnread("%e = nl.eq %integers, %integers : (!nl.chunk<i64>, !nl.chunk<i64>) -> !nl.chunk<i1>");
}

// A division by the rank may raise in the body of a comprehension, and a comparison with it may
// not: that comprehension stays free to drop, merge and hoist
TEST_F(RaisingOpEffectTest, keepsAComprehensionWhoseBodyMayRaise) {
    expectKeptUnread(R"mlir(%l = db.list_comprehension(%numbers, {%rank}) {
  ^bb0(%element: !db.column<none>, %tag: !db.column<ui64>, %rankIn: !db.column<!storage.nullable<i64>>):
    %value = db.div %element, %rankIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<none>
    db.comprehension_yield tag %tag, %value : !db.column<none>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<none>>>)mlir");

    expectDroppedUnread(R"mlir(%l = db.list_comprehension(%numbers, {%rank}) {
  ^bb0(%element: !db.column<none>, %tag: !db.column<ui64>, %rankIn: !db.column<!storage.nullable<i64>>):
    %equal = db.eq %element, %rankIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %equal : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<!storage.bool>>>)mlir");
}
