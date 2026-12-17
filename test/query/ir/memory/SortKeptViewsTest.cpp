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

constexpr std::string_view STORED_NAMES = "MATCH (n:Person) RETURN n.name AS name ORDER BY name";
constexpr std::string_view BUILT_NAMES = "MATCH (n:Person) RETURN toUpper(n.name) AS name ORDER BY name";
constexpr std::string_view STORED_OR_BUILT_NAMES = "MATCH (n:Person) "
                                                   "RETURN CASE WHEN n.isFrench THEN n.name ELSE toUpper(n.name) END AS name "
                                                   "ORDER BY name";

// The sort of each CALL keeps the names one run of its body built, read after the body's scan
// has run its later steps
constexpr std::string_view NAMES_OF_EACH_CALL = "UNWIND [1, 2] AS k "
                                                "CALL (k) { MATCH (n:Person) RETURN toUpper(n.name) AS name ORDER BY name } "
                                                "RETURN k, name";

constexpr std::string_view STRING = "!nl.chunk<!storage.nullable<!storage.string>>";

// A sort, with @param bound after its keys, of the people's names appended by two loops: the
// first appends @param first of a step's names %name and their upper case %upper, the second
// @param second
std::string sortOfTwoAppends(std::string_view first, std::string_view second, std::string_view bound) {
    const std::string string(STRING);

    const std::string_view appendedColumns[] = {first, second};

    std::string appends;
    for (size_t loop = 0; loop < 2; loop++) {
        const std::string people = "%people" + std::to_string(loop);
        const std::string appended(appendedColumns[loop]);

        appends += "  " + people + " = nl.scan_nodes_by_label([\"Person\"])\n"
                   "  nl.for %p in " + people + " : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
                   "    %name = nl.get_node_properties(%p, %nameType) : " + string + "\n"
                   "    %upper = nl.to_upper %name : (" + string + ") -> " + string + "\n"
                   "    nl.sort_collect %state, (" + appended + ") : " + string + "\n"
                   "  }\n";
    }

    return "func.func @main() {\n"
           "  %state = nl.sort_buffer keys [0] ascending [true]" + std::string(bound) + "\n"
           "  %nameType = nl.get_property_type(\"name\")\n"
           + appends +
           "  %sorted = nl.sort(%state) : !nl.iter<" + string + ">\n"
           "  nl.for %row in %sorted : !nl.iter<" + string + "> {\n"
           "    nl.output(%row) : " + string + "\n"
           "  }\n"
           "  return\n"
           "}\n";
}

size_t sortValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLSortResetData*>(resetData)->getState()->values().getValueCount();
}

}

// A sort keeps a column as it is where the bytes its views point at outlive the sort's block, and
// copies it into its store otherwise
class SortKeptViewsTest : public KeptViewsTest {
protected:
    void expectTheProgramRowsOfOneStep(const std::string& program, size_t& count) {
        Rows expected;
        size_t expectedCount = 0;
        runProgram(program, 65536, &NLExecutor::runSortReset, &sortValueCount, expected, expectedCount);
        ASSERT_FALSE(expected.empty()) << program;

        for (const size_t chunkSize : {size_t {2}, size_t {7}}) {
            Rows rows;
            runProgram(program, chunkSize, &NLExecutor::runSortReset, &sortValueCount, rows, count);
            EXPECT_EQ(rows, expected) << program << "\nat chunk size " << chunkSize;
        }
    }
};

TEST_F(SortKeptViewsTest, keepsTheRowsOfAStoredName) {
    expectTheRowsOfOneStep(STORED_NAMES);
}

TEST_F(SortKeptViewsTest, keepsTheRowsOfABuiltName) {
    expectTheRowsOfOneStep(BUILT_NAMES);
}

TEST_F(SortKeptViewsTest, keepsTheRowsOfANameStoredOrBuilt) {
    expectTheRowsOfOneStep(STORED_OR_BUILT_NAMES);
}

TEST_F(SortKeptViewsTest, keepsTheRowsOfEachRunOfItsBlock) {
    expectTheRowsOfOneStep(NAMES_OF_EACH_CALL);
}

TEST_F(SortKeptViewsTest, copiesNoStoredName) {
    size_t count = 1;
    storedValueCount(STORED_NAMES, &NLExecutor::runSortReset, &sortValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(SortKeptViewsTest, copiesEachBuiltName) {
    size_t count = 0;
    storedValueCount(BUILT_NAMES, &NLExecutor::runSortReset, &sortValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(SortKeptViewsTest, copiesTheNamesACaseMayBuild) {
    size_t count = 0;
    storedValueCount(STORED_OR_BUILT_NAMES, &NLExecutor::runSortReset, &sortValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(SortKeptViewsTest, copiesOnlyTheAppendThatBuildsItsNames) {
    size_t builtCount = 0;
    expectTheProgramRowsOfOneStep(sortOfTwoAppends("%upper", "%upper", ""), builtCount);

    size_t count = 0;
    expectTheProgramRowsOfOneStep(sortOfTwoAppends("%name", "%upper", ""), count);

    EXPECT_GT(count, 0u);
    EXPECT_EQ(2 * count, builtCount);
}

TEST_F(SortKeptViewsTest, keepsTheRowsOfABoundedSortOfTwoAppends) {
    size_t count = 0;
    expectTheProgramRowsOfOneStep(sortOfTwoAppends("%name", "%upper", " limit 5"), count);
}
