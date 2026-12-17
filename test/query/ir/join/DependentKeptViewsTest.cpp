#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "NLDependentBuffer.h"
#include "NLExecutor.h"
#include "NLProgram.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view STRING = "!db.column<!storage.nullable<!storage.string>>";

// MATCH (n), (:Person) MATCH (n)-->(m) RETURN n, m and @param yielded of m.name %name and its
// upper case %upper, computed once per n by a dependent factor: each n comes 8 times in a row
std::string joinOfNames(std::string_view yielded, size_t yieldedCount) {
    const std::string string(STRING);
    const std::string nodes = "!db.column<!storage.node_id>";

    std::string yieldedTypes = nodes + ", " + nodes;
    for (size_t column = 0; column < yieldedCount; column++) {
        yieldedTypes += ", " + string;
    }

    std::string joined = "%k, %m";
    std::string names = "\"n\", \"m\"";
    for (size_t column = 0; column < yieldedCount; column++) {
        joined += ", %joined" + std::to_string(column);
        names += ", \"joined" + std::to_string(column) + "\"";
    }

    return "func.func @main() {\n"
           "  %f = db.dependent_factor {\n"
           "  ^bb0(%key: " + nodes + "):\n"
           "    %s, %e, %t, %m = db.get_out_edges(%key, {}) : (" + nodes + ") -> (" + nodes + ", !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, " + nodes + ")\n"
           "    %name = db.get_node_properties(%m, \"name\") : (" + nodes + ") -> " + string + "\n"
           "    %upper = db.to_upper(%name) : (" + string + ") -> " + string + "\n"
           "    db.yield %s, %m, " + std::string(yielded) + " : " + yieldedTypes + "\n"
           "  }\n"
           "  %np:2 = db.cross_product factor {\n"
           "    %n = db.scan_nodes() : " + nodes + "\n"
           "    db.yield %n : " + nodes + "\n"
           "  } factor {\n"
           "    %person = db.scan_nodes_by_label([\"Person\"]) : " + nodes + "\n"
           "    db.yield %person : " + nodes + "\n"
           "  }\n"
           "  " + joined + ", %person1 = db.dependent_join(%f, %np#0, {%np#1}) : (!db.dependent_factor, " + nodes + ", " + nodes + ") -> (" + yieldedTypes + ", " + nodes + ")\n"
           "  db.output(" + joined + ") names [" + names + "] : " + yieldedTypes + "\n"
           "  return\n"
           "}\n";
}

size_t dependentValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLDependentResetData*>(resetData)->getBuffer()->values().getValueCount();
}

}

// A dependent factor's table keeps a column as it is where the bytes its views point at outlive
// the table, and copies it into its store otherwise
class DependentKeptViewsTest : public KeptViewsTest {
protected:
    void expectTheProgramRowsOfOneStep(const std::string& program, size_t& count) {
        Rows expected;
        size_t expectedCount = 0;
        runDBProgram(program, 65536, &NLExecutor::runDependentReset, &dependentValueCount, expected, expectedCount);
        ASSERT_FALSE(expected.empty()) << program;

        for (const size_t chunkSize : {size_t {2}, size_t {7}}) {
            Rows rows;
            runDBProgram(program, chunkSize, &NLExecutor::runDependentReset, &dependentValueCount, rows, count);
            EXPECT_EQ(rows, expected) << program << "\nat chunk size " << chunkSize;
        }
    }
};

TEST_F(DependentKeptViewsTest, copiesNoStoredName) {
    size_t count = 1;
    expectTheProgramRowsOfOneStep(joinOfNames("%name", 1), count);

    EXPECT_EQ(count, 0u);
}

TEST_F(DependentKeptViewsTest, copiesEachBuiltName) {
    size_t count = 0;
    expectTheProgramRowsOfOneStep(joinOfNames("%upper", 1), count);

    EXPECT_GT(count, 0u);
}

TEST_F(DependentKeptViewsTest, copiesOnlyTheBuiltColumn) {
    size_t builtCount = 0;
    expectTheProgramRowsOfOneStep(joinOfNames("%upper", 1), builtCount);

    size_t count = 0;
    expectTheProgramRowsOfOneStep(joinOfNames("%upper, %name", 2), count);

    EXPECT_EQ(count, builtCount);
}
