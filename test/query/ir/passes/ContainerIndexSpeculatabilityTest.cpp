#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Interfaces/SideEffectInterfaces.h"
#include "mlir/Parser/Parser.h"

#include "DBOps.h"
#include "HashJoinQueryTest.h"
#include "StringRowSink.h"
#include "TuringException.h"

using namespace db;
using namespace turing::test;

// c[i] with a type-erased index raises on a row holding neither a list read by an integer nor
// a map, a node or an edge read by a string. Where the base and the index hold one of those two
// pairs, nulls aside, it raises on no row, so it is computed once over constants and moved as
// db.list_index and db.dynamic_map_key are.
class ContainerIndexSpeculatabilityTest : public HashJoinQueryTest {
protected:
    bool isSpeculatable(std::string_view ops) {
        std::string program = R"mlir(
!integers = !db.column<i64>
!strings = !db.column<!storage.string>
!lists = !db.column<!storage.list<i64>>
!mixed = !db.column<!storage.list<!storage.any>>
!maps = !db.column<!storage.map>
!nodes = !db.column<!storage.node_id>
!edges = !db.column<!storage.edge_id>
!cells = !db.column<!storage.any>
!unresolved = !db.column<none>

func.func @main(%integer: !integers, %string: !strings, %list: !lists, %map: !maps,
                %node: !nodes, %edge: !edges, %cell: !cells) {
  )mlir";

        program += ops;
        program += "\n  return\n}\n";

        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program, mlir::ParserConfig(&_context));
        EXPECT_TRUE(module) << ops;
        if (!module) {
            return false;
        }

        mlir::Operation* index = nullptr;
        module->walk([&index](mlir::db::ContainerIndex containerIndex) {
            index = containerIndex.getOperation();
        });

        EXPECT_TRUE(index) << ops;

        return index && mlir::isSpeculatable(index);
    }

    bool isSpeculatableOverTheElementAt(std::string_view list, std::string_view position) {
        std::string ops = "%xs = db.constant(";
        ops += list;
        ops += ")\n  %at = db.constant(";
        ops += position;
        ops += R"mlir( : i64)
  %i = db.list_index %xs, %at : (!mixed, !integers) -> !unresolved
  %r = db.container_index %list, %i : (!lists, !unresolved) -> !unresolved
)mlir";

        return isSpeculatable(ops);
    }

    void findIndexAndLoop(std::string_view query, std::string& program, size_t& index, size_t& loop) {
        nlProgram(query, program);

        index = program.find("nl.container_index");
        loop = program.find("nl.for");
    }

    void expectComputedOnce(std::string_view query) {
        std::string program;
        size_t index = 0;
        size_t loop = 0;
        findIndexAndLoop(query, program, index, loop);

        ASSERT_NE(index, std::string::npos) << program;
        ASSERT_NE(loop, std::string::npos) << program;
        EXPECT_LT(index, loop) << program;
    }

    void expectComputedPerRow(std::string_view query) {
        std::string program;
        size_t index = 0;
        size_t loop = 0;
        findIndexAndLoop(query, program, index, loop);

        ASSERT_NE(index, std::string::npos) << program;
        ASSERT_NE(loop, std::string::npos) << program;
        EXPECT_GT(index, loop) << program;
    }

    void expectRaises(std::string_view query, std::string_view message) {
        try {
            StringRowSink sink;
            runQuery(query, sink);
        } catch (const TuringException& error) {
            const std::string raised = error.what();
            EXPECT_TRUE(contains(raised, message)) << "query: " << query << "\nerror: " << raised;
            return;
        }

        ADD_FAILURE() << "query raised nothing: " << query;
    }
};

TEST_F(ContainerIndexSpeculatabilityTest, readsAListByAnInteger) {
    EXPECT_TRUE(isSpeculatable("%r = db.container_index %list, %integer : (!lists, !integers) -> !unresolved"));

    EXPECT_TRUE(isSpeculatable(R"mlir(
  %rows = db.unwind_const([[1 : i64], unit, ["a" : !storage.string]]) : !cells
  %r = db.container_index %rows, %integer : (!cells, !integers) -> !unresolved
)mlir"));
}

TEST_F(ContainerIndexSpeculatabilityTest, readsAMapANodeOrAnEdgeByAString) {
    EXPECT_TRUE(isSpeculatable("%r = db.container_index %map, %string : (!maps, !strings) -> !unresolved"));
    EXPECT_TRUE(isSpeculatable("%r = db.container_index %node, %string : (!nodes, !strings) -> !unresolved"));
    EXPECT_TRUE(isSpeculatable("%r = db.container_index %edge, %string : (!edges, !strings) -> !unresolved"));

    EXPECT_TRUE(isSpeculatable(R"mlir(
  %rows = db.unwind_const([#storage.map<{a = 1 : i64}>, unit]) : !cells
  %keys = db.unwind_const(["a" : !storage.string, unit]) : !cells
  %r = db.container_index %rows, %keys : (!cells, !cells) -> !unresolved
)mlir"));
}

TEST_F(ContainerIndexSpeculatabilityTest, raisesOnAListReadByAKeyOrAMapReadByAPosition) {
    EXPECT_FALSE(isSpeculatable("%r = db.container_index %list, %string : (!lists, !strings) -> !unresolved"));
    EXPECT_FALSE(isSpeculatable("%r = db.container_index %map, %integer : (!maps, !integers) -> !unresolved"));
    EXPECT_FALSE(isSpeculatable("%r = db.container_index %node, %integer : (!nodes, !integers) -> !unresolved"));

    EXPECT_FALSE(isSpeculatable(R"mlir(
  %rows = db.unwind_const([[1 : i64], #storage.map<{a = 1 : i64}>]) : !cells
  %r = db.container_index %rows, %integer : (!cells, !integers) -> !unresolved
)mlir"));

    EXPECT_FALSE(isSpeculatable(R"mlir(
  %rows = db.unwind_const([[1 : i64], #storage.map<{a = 1 : i64}>]) : !cells
  %r = db.container_index %rows, %string : (!cells, !strings) -> !unresolved
)mlir"));
}

TEST_F(ContainerIndexSpeculatabilityTest, raisesOnACell) {
    EXPECT_FALSE(isSpeculatable("%r = db.container_index %list, %cell : (!lists, !cells) -> !unresolved"));
    EXPECT_FALSE(isSpeculatable("%r = db.container_index %map, %cell : (!maps, !cells) -> !unresolved"));
    EXPECT_FALSE(isSpeculatable("%r = db.container_index %cell, %integer : (!cells, !integers) -> !unresolved"));
    EXPECT_FALSE(isSpeculatable("%r = db.container_index %cell, %string : (!cells, !strings) -> !unresolved"));
}

// [1, 'a'][0] and [1, 'a'][-2] hold the integer 1, [1, 'a'][1] and [1, 'a'][-1] the string 'a',
// and a position past either end null
TEST_F(ContainerIndexSpeculatabilityTest, readsAnIndexHeldAtALiteralPositionOfAList) {
    EXPECT_TRUE(isSpeculatableOverTheElementAt("[1, \"a\" : !storage.string]", "0"));
    EXPECT_FALSE(isSpeculatableOverTheElementAt("[1, \"a\" : !storage.string]", "1"));
    EXPECT_FALSE(isSpeculatableOverTheElementAt("[1, \"a\" : !storage.string]", "-1"));
    EXPECT_TRUE(isSpeculatableOverTheElementAt("[1, \"a\" : !storage.string]", "-2"));
    EXPECT_TRUE(isSpeculatableOverTheElementAt("[1, \"a\" : !storage.string]", "2"));
    EXPECT_TRUE(isSpeculatableOverTheElementAt("[1, \"a\" : !storage.string]", "-3"));
    EXPECT_FALSE(isSpeculatableOverTheElementAt("[\"a\" : !storage.string, 1]", "0"));

    EXPECT_FALSE(isSpeculatable(R"mlir(
  %xs = db.constant([1, "a" : !storage.string])
  %i = db.list_index %xs, %integer : (!mixed, !integers) -> !unresolved
  %r = db.container_index %list, %i : (!lists, !unresolved) -> !unresolved
)mlir"));
}

TEST_F(ContainerIndexSpeculatabilityTest, readsAnIndexHeldAtALiteralPositionOfAMadeList) {
    EXPECT_TRUE(isSpeculatable(R"mlir(
  %xs = db.make_list(%integer, %string) : (!integers, !strings) -> !mixed
  %at = db.constant(0 : i64)
  %i = db.list_index %xs, %at : (!mixed, !integers) -> !unresolved
  %r = db.container_index %list, %i : (!lists, !unresolved) -> !unresolved
)mlir"));

    EXPECT_FALSE(isSpeculatable(R"mlir(
  %xs = db.make_list(%integer, %string) : (!integers, !strings) -> !mixed
  %at = db.constant(1 : i64)
  %i = db.list_index %xs, %at : (!mixed, !integers) -> !unresolved
  %r = db.container_index %list, %i : (!lists, !unresolved) -> !unresolved
)mlir"));
}

TEST_F(ContainerIndexSpeculatabilityTest, computesAPositionHeldByAListOnce) {
    const std::string_view query = "UNWIND [1, 2, 3] AS r RETURN r, [10, 20, 30][[1, 'a'][0]]";

    expectComputedOnce(query);
    expectRows(query, {{"1", "20"}, {"2", "20"}, {"3", "20"}});
}

TEST_F(ContainerIndexSpeculatabilityTest, computesAPositionPastTheEndOfAListOnce) {
    const std::string_view query = "UNWIND [1, 2] AS r RETURN r, [10, 20, 30][[1, 'a'][2]]";

    expectComputedOnce(query);
    expectRows(query, {{"1", "null"}, {"2", "null"}});
}

TEST_F(ContainerIndexSpeculatabilityTest, computesAKeyHeldByAListOnce) {
    const std::string_view query = "UNWIND [1, 2] AS r RETURN r, {a: 5}[['a', 0][0]]";

    expectComputedOnce(query);
    expectRows(query, {{"1", "5"}, {"2", "5"}});
}

TEST_F(ContainerIndexSpeculatabilityTest, computesTheHeadOrTheLastOfAListOnce) {
    const std::string_view headQuery = "UNWIND [1, 2] AS r RETURN r, [10, 20, 30][head([1, 'a'])]";

    expectComputedOnce(headQuery);
    expectRows(headQuery, {{"1", "20"}, {"2", "20"}});

    const std::string_view lastQuery = "UNWIND [1, 2] AS r RETURN r, [10, 20, 30][last(['a', 2])]";

    expectComputedOnce(lastQuery);
    expectRows(lastQuery, {{"1", "30"}, {"2", "30"}});
}

TEST_F(ContainerIndexSpeculatabilityTest, joinsOnAKeyHeldByAMap) {
    const std::string_view query = "UNWIND [{a: 'Remy'}, {a: 'Luc'}] AS m WITH m, {k: 'a'} AS c "
                                   "MATCH (p:Person {name: m[c.k]}) RETURN p.name";

    std::string program;
    dbProgram(query, program);
    EXPECT_TRUE(contains(program, "db.hash_join")) << program;
    EXPECT_FALSE(contains(program, "db.cross_product")) << program;

    expectJoinedRows(query, {{"Luc"}, {"Remy"}});
}

TEST_F(ContainerIndexSpeculatabilityTest, keepsAKeyReadOffAListPerRow) {
    const std::string_view query = "UNWIND [] AS r RETURN r, [10, 20, 30][['a', 1][0]]";

    expectComputedPerRow(query);
    expectRows(query, {});
    expectRaises("UNWIND [1] AS r RETURN r, [10, 20, 30][['a', 1][0]]",
                 "A list index expression must be an integer, not 'String'");
}

TEST_F(ContainerIndexSpeculatabilityTest, keepsAPositionReadOffAMapPerRow) {
    const std::string_view query = "UNWIND [] AS r RETURN r, {a: 5}[[0, 'a'][0]]";

    expectComputedPerRow(query);
    expectRows(query, {});
    expectRaises("UNWIND [1] AS r RETURN r, {a: 5}[[0, 'a'][0]]",
                 "A map is indexed by a string key, not by 'Integer'");
}

TEST_F(ContainerIndexSpeculatabilityTest, keepsAnIndexReadOffTheHeadOrTheLastPerRow) {
    const std::string_view headQuery = "UNWIND [] AS r RETURN r, [10, 20, 30][head(['a', 1])]";

    expectComputedPerRow(headQuery);
    expectRows(headQuery, {});
    expectRaises("UNWIND [1] AS r RETURN r, [10, 20, 30][head(['a', 1])]",
                 "A list index expression must be an integer, not 'String'");

    const std::string_view lastQuery = "UNWIND [] AS r RETURN r, [10, 20, 30][last([1, 'a'])]";

    expectComputedPerRow(lastQuery);
    expectRows(lastQuery, {});
    expectRaises("UNWIND [1] AS r RETURN r, [10, 20, 30][last([1, 'a'])]",
                 "A list index expression must be an integer, not 'String'");
}

// Sorted on k, the first map is {k: 1, v: 'a'}, though the list it sorts starts with
// {k: 2, v: 1}
TEST_F(ContainerIndexSpeculatabilityTest, keepsAnIndexReadAtAPositionOfASortedListPerRow) {
    const std::string_view query = "UNWIND [] AS r "
                                   "RETURN r, [10, 20, 30][coll.sortMulti([{k: 2, v: 1}, {k: 1, v: 'a'}], ['^k'])[0].v]";

    expectComputedPerRow(query);
    expectRows(query, {});
    expectRaises("UNWIND [1] AS r "
                 "RETURN r, [10, 20, 30][coll.sortMulti([{k: 2, v: 1}, {k: 1, v: 'a'}], ['^k'])[0].v]",
                 "A list index expression must be an integer, not 'String'");
}
