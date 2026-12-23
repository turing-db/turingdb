#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/Interfaces/SideEffectInterfaces.h"
#include "mlir/Parser/Parser.h"
#include "llvm/Support/raw_ostream.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "IRContext.h"
#include "StorageDialect.h"

namespace {

constexpr std::string_view NODES = "!db.column<!storage.node_id>";
constexpr std::string_view AGES = "!db.column<!storage.nullable<i64>>";

// The friends of a node: the node as the hop left it, the friend and the friend's name
constexpr std::string_view FRIENDS_BODY =
    "  ^bb0(%n: !db.column<!storage.node_id>):\n"
    "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
    "    %name = db.get_node_properties(%m, \"name\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>\n"
    "    db.yield %s, %m, %name : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n";

constexpr std::string_view FRIENDS_JOIN =
    "  %k, %m, %name, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>)\n"
    "  db.output(%k, %m, %name, %a) names [\"p\", \"m\", \"name\", \"age\"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>\n";

// MATCH (p) WITH p, p.age AS age RETURN p, 10 / p.age, age: a factor dividing by a property
// that may hold 0, joined by a join nothing reads
constexpr std::string_view DIVIDING_BODY =
    "  ^bb0(%n: !db.column<!storage.node_id>):\n"
    "    %nage = db.get_node_properties(%n, \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
    "    %ten = db.constant(10 : i64)\n"
    "    %q = db.div %ten, %nage : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>\n"
    "    db.yield %n, %q : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>\n";

constexpr std::string_view DIVIDING_JOIN =
    "  %k, %q, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>)\n";

// MATCH (p) WITH p, p.age AS age MATCH (p)-->(m) RETURN p, m, m.name, age, the hop and the
// read of m's name held in a factor of @param body, joined by @param join
void writeProgram(std::string_view body, std::string_view join, std::string& program) {
    program = "func.func @main(%param: !db.column<!storage.string> {storage.name = \"name\"}) {\n"
              "  %f = db.dependent_factor {\n"
              + std::string(body)
              + "  }\n"
                "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
                "  %age = db.get_node_properties(%p, \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
              + std::string(join)
              + "  return\n"
                "}\n";
}

// Factor 0 hops out of its key, and factor i joins factor i - 1 twice: a walk entering a factor
// at each join reaching it enters factor 0 2^depth times
void writeNestedFactors(size_t depth, std::string& program) {
    const std::string nodes(NODES);

    program = "func.func @main() {\n"
              "  %f0 = db.dependent_factor {\n"
              "  ^bb0(%k: " + nodes + "):\n"
              "    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (" + nodes + ") -> (" + nodes + ", !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, " + nodes + ")\n"
              "    db.yield %s, %m : " + nodes + ", " + nodes + "\n"
              "  }\n";

    for (size_t level = 1; level <= depth; level++) {
        const std::string inner = "%f" + std::to_string(level - 1);
        program += "  %f" + std::to_string(level) + " = db.dependent_factor {\n"
                   "  ^bb0(%k: " + nodes + "):\n"
                   "    %k1, %m1 = db.dependent_join(" + inner + ", %k, {}) : (!db.dependent_factor, " + nodes + ") -> (" + nodes + ", " + nodes + ")\n"
                   "    %k2, %m2, %kc = db.dependent_join(" + inner + ", %m1, {%k1}) : (!db.dependent_factor, " + nodes + ", " + nodes + ") -> (" + nodes + ", " + nodes + ", " + nodes + ")\n"
                   "    db.yield %kc, %m2 : " + nodes + ", " + nodes + "\n"
                   "  }\n";
    }

    program += "  %p = db.scan_nodes() : " + nodes + "\n"
               "  %top, %m = db.dependent_join(%f" + std::to_string(depth) + ", %p, {}) : (!db.dependent_factor, " + nodes + ") -> (" + nodes + ", " + nodes + ")\n"
               "  db.output(%top, %m) names [\"p\", \"m\"] : " + nodes + ", " + nodes + "\n"
               "  return\n"
               "}\n";
}

std::string friendsJoinWithResults(std::string_view results) {
    return "  %r:4 = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> ("
           + std::string(results) + ")\n";
}

}

// A db.dependent_factor holds a dataflow over its key, and each db.dependent_join names one,
// returning each input row's key, the factor's rows for that key and the carried columns.
class DependentJoinOpTest : public ::testing::Test {
protected:
    DependentJoinOpTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    bool verifies(std::string_view body, std::string_view join) {
        std::string program;
        writeProgram(body, join, program);

        const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
            _diagnostic = diagnostic.str();
            return mlir::success();
        });

        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                                mlir::ParserConfig(&_context));

        return static_cast<bool>(module);
    }

    void print(std::string_view text, std::string& printed) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(text,
                                                                                                mlir::ParserConfig(&_context));
        ASSERT_TRUE(module) << text;

        mlir::ModuleOp moduleOp = module.get();
        llvm::raw_string_ostream stream(printed);
        moduleOp.print(stream);
    }

    void expectRejected(std::string_view body, std::string_view join, std::string_view message) {
        EXPECT_FALSE(verifies(body, join));
        EXPECT_NE(_diagnostic.find(message), std::string::npos) << _diagnostic;
    }

    static mlir::db::DependentJoin findLastJoin(mlir::ModuleOp module) {
        mlir::db::DependentJoin last;
        module.walk([&last](mlir::db::DependentJoin join) {
            last = join;
        });

        return last;
    }

    db::IRContext _context;
    std::string _diagnostic;
};

TEST_F(DependentJoinOpTest, printsWhatItParses) {
    std::string program;
    writeProgram(FRIENDS_BODY, FRIENDS_JOIN, program);

    std::string printed;
    print(program, printed);

    std::string printedAgain;
    print(printed, printedAgain);

    EXPECT_EQ(printed, printedAgain);
    EXPECT_NE(printed.find("db.dependent_factor {"), std::string::npos) << printed;
    EXPECT_NE(printed.find("db.dependent_join(%"), std::string::npos) << printed;
}

TEST_F(DependentJoinOpTest, acceptsAFactorOverItsKey) {
    EXPECT_TRUE(verifies(FRIENDS_BODY, FRIENDS_JOIN)) << _diagnostic;
}

TEST_F(DependentJoinOpTest, acceptsAFactorReadingAParameterAndAConstant) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %name = db.get_node_properties(%n, \"name\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>\n"
        "    %same = db.eq %name, %param : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>\n"
        "    %kept:2 = db.filter(%same, {%n, %name}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)\n"
        "    db.yield %kept#0, %kept#1 : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n";

    const std::string join =
        "  %k, %name, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>)\n";

    EXPECT_TRUE(verifies(body, join)) << _diagnostic;
}

TEST_F(DependentJoinOpTest, acceptsAFactorYieldingItsKeyAlone) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
        "    db.yield %s : !db.column<!storage.node_id>\n";

    const std::string join =
        "  %k, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)\n";

    EXPECT_TRUE(verifies(body, join)) << _diagnostic;
}

TEST_F(DependentJoinOpTest, acceptsAFactorJoiningAFactorDefinedOutsideIt) {
    const std::string program =
        "func.func @main() {\n"
        "  %a = db.dependent_factor {\n"
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
        "    db.yield %s, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>\n"
        "  }\n"
        "  %b = db.dependent_factor {\n"
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %k, %m = db.dependent_join(%a, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)\n"
        "    db.yield %k, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>\n"
        "  }\n"
        "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
        "  %k, %m = db.dependent_join(%b, %p, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)\n"
        "  db.output(%k, %m) names [\"p\", \"m\"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>\n"
        "  return\n"
        "}\n";

    const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
        _diagnostic = diagnostic.str();
        return mlir::success();
    });

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    EXPECT_TRUE(module) << _diagnostic;
}

TEST_F(DependentJoinOpTest, acceptsAFactorYieldingItsKeyBesideAValueOfIt) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %name = db.get_node_properties(%n, \"name\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>\n"
        "    db.yield %n, %name : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n";

    const std::string join =
        "  %k, %name, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>)\n";

    EXPECT_TRUE(verifies(body, join)) << _diagnostic;
}

TEST_F(DependentJoinOpTest, rejectsAFactorYieldingItsKeyBesideTheRowsOfAHop) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
        "    %name = db.get_node_properties(%m, \"name\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>\n"
        "    db.yield %n, %m, %name : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n";

    expectRejected(body, FRIENDS_JOIN, "column 1 holds other rows than the columns before it");
}

TEST_F(DependentJoinOpTest, rejectsAFactorYieldingTheRowsOfTwoHops) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
        "    %s2, %e2, %t2, %m2 = db.get_in_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
        "    %name = db.get_node_properties(%m2, \"name\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>\n"
        "    db.yield %s, %m, %name : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n";

    expectRejected(body, FRIENDS_JOIN, "column 2 holds other rows than the columns before it");
}

TEST_F(DependentJoinOpTest, rejectsAFactorTakingNoKey) {
    const std::string body =
        "    %n = db.scan_nodes() : !db.column<!storage.node_id>\n"
        "    db.yield %n : !db.column<!storage.node_id>\n";

    expectRejected(body, FRIENDS_JOIN, "takes its key as at least one argument");
}

TEST_F(DependentJoinOpTest, rejectsAFactorNotEndingInAYield) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    db.output(%n) names [\"n\"] : !db.column<!storage.node_id>\n";

    expectRejected(body, FRIENDS_JOIN, "ends in a db.yield");
}

TEST_F(DependentJoinOpTest, rejectsAFactorYieldingFewerColumnsThanItsKey) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>, %o: !db.column<!storage.node_id>):\n"
        "    db.yield %n : !db.column<!storage.node_id>\n";

    expectRejected(body, FRIENDS_JOIN, "leads its yield with its key");
}

TEST_F(DependentJoinOpTest, rejectsAFactorLeadingItsYieldWithAnotherColumn) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
        "    %name = db.get_node_properties(%m, \"name\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>\n"
        "    db.yield %m, %s, %name : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>\n";

    expectRejected(body, FRIENDS_JOIN, "leads its yield with its key");
}

TEST_F(DependentJoinOpTest, rejectsAFactorReadingARowOutsideIt) {
    const std::string program =
        "func.func @main() {\n"
        "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
        "  %f = db.dependent_factor {\n"
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %same = db.eq %n, %p : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>\n"
        "    %kept = db.filter(%same, {%n}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n"
        "    db.yield %kept : !db.column<!storage.node_id>\n"
        "  }\n"
        "  %k = db.dependent_join(%f, %p, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n"
        "  db.output(%k) names [\"p\"] : !db.column<!storage.node_id>\n"
        "  return\n"
        "}\n";

    const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
        _diagnostic = diagnostic.str();
        return mlir::success();
    });

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    EXPECT_FALSE(module);
    EXPECT_NE(_diagnostic.find("reads its key, constants, parameters and factors alone"), std::string::npos) << _diagnostic;
}

TEST_F(DependentJoinOpTest, rejectsAFactorThatWrites) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    db.delete_node(%n) detach : (!db.column<!storage.node_id>) -> ()\n"
        "    db.yield %n : !db.column<!storage.node_id>\n";

    const std::string join =
        "  %k, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)\n";

    expectRejected(body, join, "writes nothing");
}

TEST_F(DependentJoinOpTest, rejectsAFactorWhoseRowsDependOnOtherKeys) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %first = db.limit(%n) count 1 : (!db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n"
        "    db.yield %first : !db.column<!storage.node_id>\n";

    const std::string join =
        "  %k, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)\n";

    expectRejected(body, join, "keeps the rows of each key apart");
}

TEST_F(DependentJoinOpTest, rejectsAFactorCallingAProcedureOverItsKeys) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %size = db.constant(2 : i64)\n"
        "    %tgt, %k = db.call_procedure(\"gnn.neighbourhoodSample\", {%n, %size}, {%n}) yields [\"tgt\"] : (!db.column<!storage.node_id>, !db.column<i64>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)\n"
        "    db.yield %k, %tgt : !db.column<!storage.node_id>, !db.column<!storage.node_id>\n";

    const std::string join =
        "  %k, %m, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)\n";

    expectRejected(body, join, "has no effect but a raise, which db.call_procedure has");
}

TEST_F(DependentJoinOpTest, verifiesItsBodyOpsBeforeReadingThem) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.edge_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
        "    db.yield %m, %s : !db.column<!storage.node_id>, !db.column<!storage.edge_id>\n";

    const std::string join =
        "  %k, %s, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.nullable<i64>>)\n";

    expectRejected(body, join, "result #0 must be");
}

TEST_F(DependentJoinOpTest, rejectsAJoinAheadOfAFactorWithNoBlock) {
    const std::string program =
        "func.func @main() {\n"
        "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
        "  %k = db.dependent_join(%f, %p, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n"
        "  %f = db.dependent_factor {\n"
        "  }\n"
        "  db.output(%k) names [\"p\"] : !db.column<!storage.node_id>\n"
        "  return\n"
        "}\n";

    const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
        _diagnostic = diagnostic.str();
        return mlir::success();
    });

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    EXPECT_FALSE(module);
    EXPECT_NE(_diagnostic.find("'db.dependent_factor' op ends in a db.yield"), std::string::npos) << _diagnostic;
}

TEST_F(DependentJoinOpTest, rejectsAJoinAheadOfAFactorYieldingLessThanItsKey) {
    const std::string program =
        "func.func @main() {\n"
        "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
        "  %k = db.dependent_join(%f, %p, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n"
        "  %f = db.dependent_factor {\n"
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    db.yield\n"
        "  }\n"
        "  db.output(%k) names [\"p\"] : !db.column<!storage.node_id>\n"
        "  return\n"
        "}\n";

    const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
        _diagnostic = diagnostic.str();
        return mlir::success();
    });

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    EXPECT_FALSE(module);
    EXPECT_NE(_diagnostic.find("'db.dependent_factor' op leads its yield with its key, as the body left it"), std::string::npos) << _diagnostic;
}

TEST_F(DependentJoinOpTest, rejectsAJoinNamingNoFactor) {
    const std::string program =
        "func.func @main(%f: !db.dependent_factor) {\n"
        "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
        "  %k = db.dependent_join(%f, %p, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n"
        "  db.output(%k) names [\"p\"] : !db.column<!storage.node_id>\n"
        "  return\n"
        "}\n";

    const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
        _diagnostic = diagnostic.str();
        return mlir::success();
    });

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    EXPECT_FALSE(module);
    EXPECT_NE(_diagnostic.find("names a db.dependent_factor"), std::string::npos) << _diagnostic;
}

TEST_F(DependentJoinOpTest, rejectsAJoinWithAnotherKeyCount) {
    const std::string join =
        "  %k, %k2, %m, %name, %a = db.dependent_join(%f, %p, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>)\n";

    expectRejected(FRIENDS_BODY, join, "one key column per argument of its factor");
}

TEST_F(DependentJoinOpTest, rejectsAJoinWithAKeyOfAnotherType) {
    const std::string join =
        "  %k, %m, %name, %a = db.dependent_join(%f, %age, {%age}) : (!db.dependent_factor, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>)\n";

    expectRejected(FRIENDS_BODY, join, "key column 0 must have the type of its factor's argument");
}

TEST_F(DependentJoinOpTest, rejectsAJoinWithAnotherResultCount) {
    const std::string join =
        "  %k, %m, %a = db.dependent_join(%f, %p, {%age}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)\n";

    expectRejected(FRIENDS_BODY, join, "expects 4 results");
}

TEST_F(DependentJoinOpTest, rejectsAJoinWithAResultOfAnotherType) {
    const std::string results = std::string(NODES) + ", " + std::string(NODES) + ", " + std::string(AGES) + ", " + std::string(AGES);
    const std::string join = friendsJoinWithResults(results);

    expectRejected(FRIENDS_BODY, join, "result 2 must be");
}

TEST_F(DependentJoinOpTest, carriesItsKeyAndItsCarrySetRowForRow) {
    std::string program;
    writeProgram(FRIENDS_BODY, FRIENDS_JOIN, program);

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    ASSERT_TRUE(module);

    mlir::ModuleOp moduleOp = module.get();
    mlir::db::DependentJoin join;
    moduleOp.walk([&join](mlir::db::DependentJoin found) {
        join = found;
    });
    ASSERT_TRUE(join);

    mlir::db::ColumnCarrierOpInterface carrier = mlir::cast<mlir::db::ColumnCarrierOpInterface>(join.getOperation());
    const mlir::ResultRange results = join.getResults();

    EXPECT_EQ(carrier.getRowSource(mlir::cast<mlir::OpResult>(results[0])), join.getKeys()[0]);
    EXPECT_FALSE(carrier.getRowSource(mlir::cast<mlir::OpResult>(results[1])));
    EXPECT_FALSE(carrier.getRowSource(mlir::cast<mlir::OpResult>(results[2])));
    EXPECT_EQ(carrier.getRowSource(mlir::cast<mlir::OpResult>(results[3])), join.getColumnsToCarry()[0]);

    mlir::db::CarrySet carrySet;
    ASSERT_TRUE(carrier.getCarrySet(carrySet));
    EXPECT_EQ(carrySet._operandOffset, 2);
    EXPECT_EQ(carrySet._resultOffset, 3);
    EXPECT_EQ(carrySet._count, 1);

    EXPECT_EQ(join.getKeyResults().size(), 1);
    EXPECT_EQ(join.getFactorResults().size(), 2);
    EXPECT_EQ(join.getCarriedResults().size(), 1);
}

TEST_F(DependentJoinOpTest, mayRaiseWhereItsFactorMay) {
    std::string program;
    writeProgram(DIVIDING_BODY, DIVIDING_JOIN, program);

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    ASSERT_TRUE(module);

    mlir::db::DependentJoin join = findLastJoin(module.get());
    ASSERT_TRUE(join);

    EXPECT_FALSE(mlir::isSpeculatable(join));
    EXPECT_FALSE(mlir::isMemoryEffectFree(join));
    EXPECT_FALSE(mlir::wouldOpBeTriviallyDead(join));
}

TEST_F(DependentJoinOpTest, runsWithoutRaisingWhereItsFactorDoes) {
    std::string program;
    writeProgram(FRIENDS_BODY, FRIENDS_JOIN, program);

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    ASSERT_TRUE(module);

    mlir::db::DependentJoin join = findLastJoin(module.get());
    ASSERT_TRUE(join);

    EXPECT_TRUE(mlir::isSpeculatable(join));
    EXPECT_TRUE(mlir::isMemoryEffectFree(join));
}

TEST_F(DependentJoinOpTest, walksEachNestedFactorOnceToAnswerWhetherItRaises) {
    std::string program;
    writeNestedFactors(40, program);

    const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
        _diagnostic = diagnostic.str();
        return mlir::success();
    });

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    ASSERT_TRUE(module) << _diagnostic;

    mlir::db::DependentJoin join = findLastJoin(module.get());
    ASSERT_TRUE(join);

    EXPECT_TRUE(mlir::isSpeculatable(join));
}

TEST_F(DependentJoinOpTest, findsTheRowsOfADeepYieldedColumnInOneWalk) {
    constexpr size_t DEPTH = 20000;

    std::string body = "  ^bb0(%n: !db.column<!storage.node_id>):\n"
                       "    %a = db.get_node_properties(%n, \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
                       "    %c = db.constant(0 : i64)\n"
                       "    %o0 = db.eq %a, %c : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n";
    for (size_t depth = 1; depth <= DEPTH; depth++) {
        const std::string index = std::to_string(depth);
        body += "    %b" + index + " = db.eq %a, %c : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n";
        body += "    %o" + index + " = db.or %o" + std::to_string(depth - 1) + ", %b" + index
              + " : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    }
    body += "    db.yield %n, %o" + std::to_string(DEPTH) + " : !db.column<!storage.node_id>, !db.column<!storage.bool>\n";

    const std::string join =
        "  %k, %o = db.dependent_join(%f, %p, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.bool>)\n"
        "  db.output(%k, %o) names [\"p\", \"o\"] : !db.column<!storage.node_id>, !db.column<!storage.bool>\n";

    EXPECT_TRUE(verifies(body, join)) << _diagnostic;
}

TEST_F(DependentJoinOpTest, findsWhatItsBodyReadsRunInvariantInOneWalk) {
    constexpr size_t DEPTH = 20000;

    std::string program = "func.func @main() {\n"
                          "  %c = db.constant(true)\n"
                          "  %o0 = db.or %c, %c : (!db.column<i1>, !db.column<i1>) -> !db.column<!storage.bool>\n";
    for (size_t depth = 1; depth <= DEPTH; depth++) {
        program += "  %o" + std::to_string(depth) + " = db.or %o" + std::to_string(depth - 1)
                 + ", %c : (!db.column<!storage.bool>, !db.column<i1>) -> !db.column<!storage.bool>\n";
    }

    program += "  %f = db.dependent_factor {\n"
               "  ^bb0(%n: !db.column<!storage.node_id>):\n"
               "    %x0 = db.and %o0, %o0 : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    for (size_t depth = 1; depth <= DEPTH; depth++) {
        program += "    %x" + std::to_string(depth) + " = db.and %x" + std::to_string(depth - 1) + ", %o" + std::to_string(depth)
                 + " : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    }

    program += "    db.yield %n : !db.column<!storage.node_id>\n"
               "  }\n"
               "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
               "  %k = db.dependent_join(%f, %p, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>\n"
               "  db.output(%k) names [\"p\"] : !db.column<!storage.node_id>\n"
               "  return\n"
               "}\n";

    const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
        _diagnostic = diagnostic.str();
        return mlir::success();
    });

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    EXPECT_TRUE(module) << _diagnostic;
}

TEST_F(DependentJoinOpTest, rejectsAFactorWalkingToEndNodesItsKeysReach) {
    const std::string body =
        "  ^bb0(%n: !db.column<!storage.node_id>):\n"
        "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
        "    %a, %b, %path = db.explore_paths(%n, {}) forward hops 1 to 3 end_nodes %m : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)\n"
        "    db.yield %a, %b : !db.column<!storage.node_id>, !db.column<!storage.node_id>\n";

    const std::string join =
        "  %k, %end = db.dependent_join(%f, %p, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)\n"
        "  db.output(%k, %end) names [\"p\", \"end\"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>\n";

    expectRejected(body, join, "keeps the rows of each key apart, which db.explore_paths does not");
}
