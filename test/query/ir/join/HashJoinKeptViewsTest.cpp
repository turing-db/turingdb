#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "NLExecutor.h"
#include "NLProgram.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view STORED_NAMES = "MATCH (a:Person), (b:Person) WHERE a.name = b.name RETURN a.name, b.name";

constexpr std::string_view STRING = "!nl.chunk<!storage.nullable<!storage.string>>";

// A hash join of the people on their names, the build side collecting @param buildColumns of
// a step's names %name and their upper case %upper, and the probe keying on @param probeKey
std::string joinOfNames(std::string_view buildColumns, size_t buildColumnCount, std::string_view probeKey) {
    const std::string string(STRING);

    std::string buildTypes = string;
    std::string probeTypes = string;
    std::string probeArguments = "%probeKey";
    for (size_t column = 0; column < buildColumnCount; column++) {
        probeTypes += ", " + string;
        probeArguments += ", %build" + std::to_string(column);
    }
    for (size_t column = 1; column < buildColumnCount; column++) {
        buildTypes += ", " + string;
    }

    return "func.func @main() {\n"
           "  %state = nl.hash_join_buffer build_key 0 probe_key 0\n"
           "  %nameType = nl.get_property_type(\"name\")\n"
           "  %builders = nl.scan_nodes_by_label([\"Person\"])\n"
           "  nl.for %b in %builders : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
           "    %name = nl.get_node_properties(%b, %nameType) : " + string + "\n"
           "    %upper = nl.to_upper %name : (" + string + ") -> " + string + "\n"
           "    nl.hash_join_collect %state, (" + std::string(buildColumns) + ") : " + buildTypes + "\n"
           "  }\n"
           "  %probes = nl.scan_nodes_by_label([\"Person\"])\n"
           "  nl.for %p in %probes : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
           "    %name = nl.get_node_properties(%p, %nameType) : " + string + "\n"
           "    %upper = nl.to_upper %name : (" + string + ") -> " + string + "\n"
           "    %pairs = nl.hash_join_probe %state, (" + std::string(probeKey) + ") : (" + string + ") -> !nl.iter<" + probeTypes + ">\n"
           "    nl.for " + probeArguments + " in %pairs : !nl.iter<" + probeTypes + "> {\n"
           "      nl.output(" + probeArguments + ") : " + probeTypes + "\n"
           "    }\n"
           "  }\n"
           "  return\n"
           "}\n";
}

size_t hashJoinValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLHashJoinResetData*>(resetData)->getState()->values().getValueCount();
}

}

// A hash join's build side keeps a column as it is where the bytes its views point at outlive the
// join's buffer, and copies it into its store otherwise
class HashJoinKeptViewsTest : public KeptViewsTest {
protected:
    void expectTheProgramRowsOfOneStep(const std::string& program, size_t& count) {
        Rows expected;
        size_t expectedCount = 0;
        runProgram(program, 65536, &NLExecutor::runHashJoinReset, &hashJoinValueCount, expected, expectedCount);
        ASSERT_EQ(expected.size(), 8u) << program;

        for (const size_t chunkSize : {size_t {2}, size_t {7}}) {
            Rows rows;
            runProgram(program, chunkSize, &NLExecutor::runHashJoinReset, &hashJoinValueCount, rows, count);
            EXPECT_EQ(rows, expected) << program << "\nat chunk size " << chunkSize;
        }
    }
};

TEST_F(HashJoinKeptViewsTest, keepsTheRowsOfStoredNames) {
    expectTheRowsOfOneStep(STORED_NAMES);
}

TEST_F(HashJoinKeptViewsTest, copiesNoStoredName) {
    size_t count = 1;
    storedValueCount(STORED_NAMES, &NLExecutor::runHashJoinReset, &hashJoinValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(HashJoinKeptViewsTest, keepsTheRowsOfBuiltNames) {
    size_t count = 0;
    expectTheProgramRowsOfOneStep(joinOfNames("%upper", 1, "%upper"), count);

    EXPECT_GT(count, 0u);
}

TEST_F(HashJoinKeptViewsTest, copiesOnlyTheBuiltColumn) {
    size_t builtCount = 0;
    expectTheProgramRowsOfOneStep(joinOfNames("%upper", 1, "%upper"), builtCount);

    size_t count = 0;
    expectTheProgramRowsOfOneStep(joinOfNames("%upper, %name", 2, "%upper"), count);

    EXPECT_EQ(count, builtCount);
}
