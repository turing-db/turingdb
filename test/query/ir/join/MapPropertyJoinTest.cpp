#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "Graph.h"
#include "QueryConfig.h"
#include "SimpleGraph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "TuringDB.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitHash.h"

#include "IRTestRows.h"
#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

class MapPropertyJoinTest : public TuringTest {
protected:
    void initialize() override {
        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");
        _interpreter = std::make_unique<QueryInterpreterV3>(&_env->getSystemManager(), &_env->getMem(), &_env->getCompilerContext());

        SystemAccessor system = _env->getSystemManager().accessUnique();
        Graph* graph = system.createGraph(_graphName);
        SimpleGraph::createSimpleGraph(graph);
    }

    void openChange(ChangeID& changeID) {
        SystemAccessor system = _env->getSystemManager().accessUnique();
        const auto res = system.newChange(_graphName);
        ASSERT_TRUE(res);

        changeID = res.value()->id();
    }

    void submit(const ChangeID& changeID) {
        const QueryState submitState(_graphName,
                                     &_env->getMem(),
                                     &_env->getCompilerContext(),
                                     &_queryConfig,
                                     nullptr,
                                     CommitHash::head(),
                                     changeID);
        const QueryStatus status = _env->getDB().query("CHANGE SUBMIT", submitState);
        ASSERT_TRUE(status.isOk()) << "CHANGE SUBMIT failed";
    }

    void write(std::string_view query) {
        ChangeID changeID;
        openChange(changeID);

        RowSink sink;
        QueryStatus status;
        _interpreter->execute(status,
                              query,
                              _graphName,
                              CommitHash::head(),
                              changeID,
                              &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        submit(changeID);
    }

    void expectRows(std::string_view query, const Rows& expected) {
        expectRowsIn(ChangeID::head(), query, expected);
    }

    void expectRowsIn(const ChangeID& changeID, std::string_view query, const Rows& expected) {
        RowSink sink;
        QueryStatus status;
        _interpreter->execute(status,
                              query,
                              _graphName,
                              CommitHash::head(),
                              changeID,
                              &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        Rows actual;
        sink.sortedRows(actual);

        Rows sortedExpected = expected;
        std::sort(sortedExpected.begin(), sortedExpected.end());

        std::string actualText;
        describeRows(actual, actualText);

        EXPECT_EQ(actual, sortedExpected) << "query: " << query << "\ngot:\n" << actualText;
    }

    void createMaps(std::string_view label, size_t count, std::string_view tag, std::string_view attributes) {
        std::string query = "UNWIND range(1, " + std::to_string(count) + ") AS i CREATE (:" + std::string(label) + " {tag: '" + std::string(tag) + "'";
        if (!attributes.empty()) {
            query += ", attrs: " + std::string(attributes);
        }
        query += "})";

        write(query);
    }

    void explainProgram(std::string_view query, std::string& program) {
        const std::string explained = "EXPLAIN (db) " + std::string(query);

        RowSink sink;
        QueryStatus status;
        _interpreter->execute(status,
                              explained,
                              _graphName,
                              CommitHash::head(),
                              ChangeID::head(),
                              &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << explained << "\nerror: " << status.getError();

        program.clear();
        for (const Row& row : sink.rows()) {
            if (row.front() == "db") {
                program = row.back();
            }
        }
        ASSERT_FALSE(program.empty()) << "query: " << explained;
    }

    void expectHashJoin(std::string_view query, bool expected) {
        std::string program;
        ASSERT_NO_FATAL_FAILURE(explainProgram(query, program));

        const bool joined = program.find("db.hash_join") != std::string::npos;
        const bool product = program.find("db.cross_product") != std::string::npos;
        EXPECT_EQ(joined, expected) << "query: " << query << "\n" << program;
        EXPECT_EQ(product, !expected) << "query: " << query << "\n" << program;
    }

    void expectTagPairs(std::string_view label,
                        size_t perClass,
                        const std::vector<std::pair<std::string, std::string>>& pairs,
                        bool hashJoin) {
        const std::string query = "MATCH (a:" + std::string(label) + "), (b:" + std::string(label) + ") WHERE a.attrs = b.attrs RETURN a.tag, b.tag, count(*)";
        expectHashJoin(query, hashJoin);

        const std::string count = std::to_string(perClass * perClass);

        Rows expected;
        for (const auto& [left, right] : pairs) {
            expected.push_back({left, right, count});
        }

        expectRows(query, expected);
    }

    void createNumberMaps(size_t perClass) {
        createMaps("Numbers", perClass, "int1", "{x: 1}");
        createMaps("Numbers", perClass, "double1", "{x: 1.0}");
        createMaps("Numbers", perClass, "int2", "{x: 2}");
        createMaps("Numbers", perClass, "double2.5", "{x: 2.5}");
    }

    void expectNumberMapPairs(size_t perClass, bool hashJoin) {
        expectTagPairs("Numbers",
                       perClass,
                       {{"int1", "int1"},
                        {"int1", "double1"},
                        {"double1", "int1"},
                        {"double1", "double1"},
                        {"int2", "int2"},
                        {"double2.5", "double2.5"}},
                       hashJoin);
    }

    void createZeroMaps(size_t perClass) {
        createMaps("Zeros", perClass, "positive", "{x: 0.0}");
        createMaps("Zeros", perClass, "negative", "{x: 0.0 * -1.0}");
        createMaps("Zeros", perClass, "int", "{x: 0}");
        createMaps("Zeros", perClass, "one", "{x: 1.0}");
        createMaps("Zeros", perClass, "listNegative", "{x: [0.0 * -1.0]}");
        createMaps("Zeros", perClass, "listInt", "{x: [0]}");
    }

    void expectZeroMapPairs(size_t perClass, bool hashJoin) {
        expectTagPairs("Zeros",
                       perClass,
                       {{"positive", "positive"},
                        {"positive", "negative"},
                        {"positive", "int"},
                        {"negative", "positive"},
                        {"negative", "negative"},
                        {"negative", "int"},
                        {"int", "positive"},
                        {"int", "negative"},
                        {"int", "int"},
                        {"one", "one"},
                        {"listNegative", "listNegative"},
                        {"listNegative", "listInt"},
                        {"listInt", "listNegative"},
                        {"listInt", "listInt"}},
                       hashJoin);
    }

    void expectNegativeZeroStored() {
        expectRows("MATCH (n:Zeros) WHERE n.tag = 'negative' RETURN DISTINCT toString(n.attrs.x)", {{"-0.0"}});
    }

    void createWideIntegerMaps(size_t perClass) {
        createMaps("WideIntegers", perClass, "even", "{x: 9007199254740992}");
        createMaps("WideIntegers", perClass, "odd", "{x: 9007199254740993}");
        createMaps("WideIntegers", perClass, "evenDouble", "{x: 9007199254740992.0}");
        createMaps("WideIntegers", perClass, "small", "{x: 1}");
    }

    void expectWideIntegerMapPairs(size_t perClass, bool hashJoin) {
        expectTagPairs("WideIntegers",
                       perClass,
                       {{"even", "even"},
                        {"even", "evenDouble"},
                        {"evenDouble", "even"},
                        {"evenDouble", "evenDouble"},
                        {"odd", "odd"},
                        {"small", "small"}},
                       hashJoin);
    }

    void createNaNMaps(size_t perClass) {
        createMaps("NaNs", perClass, "nan", "{x: toFloat('NaN')}");
        createMaps("NaNs", perClass, "sqrtNan", "{x: sqrt(-1.0)}");
        createMaps("NaNs", perClass, "one", "{x: 1.0}");
        createMaps("NaNs", perClass, "nested", "{x: [toFloat('NaN')]}");
    }

    void expectNaNStored(size_t perClass) {
        const std::string count = std::to_string(2 * perClass);
        expectRows("MATCH (n:NaNs) WHERE n.tag IN ['nan', 'sqrtNan'] AND n.attrs.x <> n.attrs.x RETURN count(*)", {{count}});
        expectRows("MATCH (n:NaNs) WHERE n.tag = 'nested' AND n.attrs.x[0] <> n.attrs.x[0] RETURN count(*)", {{std::to_string(perClass)}});
    }

    void expectNaNMapPairs(size_t perClass, bool hashJoin) {
        expectTagPairs("NaNs", perClass, {{"one", "one"}}, hashJoin);
    }

    void createNestedMaps(size_t perClass) {
        createMaps("Nested", perClass, "base", "{x: [1, {y: 1, z: [1.0, 2]}]}");
        createMaps("Nested", perClass, "widened", "{x: [1.0, {y: 1.0, z: [1, 2.0]}]}");
        createMaps("Nested", perClass, "innerList", "{x: [1, {y: 1, z: [1.0, 3]}]}");
        createMaps("Nested", perClass, "innerMap", "{x: [1, {y: 2, z: [1.0, 2]}]}");
    }

    void expectNestedMapPairs(size_t perClass, bool hashJoin) {
        expectTagPairs("Nested",
                       perClass,
                       {{"base", "base"},
                        {"base", "widened"},
                        {"widened", "base"},
                        {"widened", "widened"},
                        {"innerList", "innerList"},
                        {"innerMap", "innerMap"}},
                       hashJoin);
    }

    void createPartlyAbsentMaps(size_t perClass) {
        createMaps("Partial", perClass, "one", "{x: 1}");
        createMaps("Partial", perClass, "two", "{x: 2}");
        createMaps("Partial", 2 * perClass, "absent", "");
    }

    void expectPartlyAbsentMapPairs(size_t perClass, bool hashJoin) {
        expectTagPairs("Partial", perClass, {{"one", "one"}, {"two", "two"}}, hashJoin);
    }

    void createMapsHoldingANull(size_t perClass) {
        createMaps("NullElements", perClass, "one", "{x: 1}");
        createMaps("NullElements", perClass, "nullValue", "{x: null, y: 1}");
        createMaps("NullElements", perClass, "nullInList", "{x: [null]}");
        createMaps("NullElements", perClass, "nullInMap", "{x: {y: null}}");
    }

    void expectMapsHoldingANullPairs(size_t perClass, bool hashJoin) {
        expectTagPairs("NullElements", perClass, {{"one", "one"}}, hashJoin);
    }

    const std::string _graphName = "simpledb";
    std::unique_ptr<TuringTestEnv> _env;
    std::unique_ptr<QueryInterpreterV3> _interpreter;
    QueryConfig _queryConfig;
};

// 400 nodes give 160000 pairs, past the size where the planner turns the filtered product
// into a hash join; 40 give 1600, which it leaves as a filter.
TEST_F(MapPropertyJoinTest, joinsManyNodesOnEqualMapProperties) {
    write("UNWIND range(1, 400) AS i CREATE (:Tagged {name: 'a', attrs: {x: i % 2}})");
    expectRows("MATCH (a:Tagged), (b:Tagged) WHERE a.attrs = b.attrs RETURN count(*)", {{"80000"}});
}

TEST_F(MapPropertyJoinTest, joinsFewNodesOnEqualMapProperties) {
    write("UNWIND range(1, 40) AS i CREATE (:Tagged {name: 'a', attrs: {x: i % 2}})");
    expectRows("MATCH (a:Tagged), (b:Tagged) WHERE a.attrs = b.attrs RETURN count(*)", {{"800"}});
}

TEST_F(MapPropertyJoinTest, hashJoinsAnIntMapValueToTheEqualDouble) {
    createNumberMaps(100);
    expectNumberMapPairs(100, true);
}

TEST_F(MapPropertyJoinTest, filtersAnIntMapValueToTheEqualDouble) {
    createNumberMaps(10);
    expectNumberMapPairs(10, false);
}

TEST_F(MapPropertyJoinTest, hashJoinsSignedZerosInAMap) {
    createZeroMaps(100);
    expectNegativeZeroStored();
    expectZeroMapPairs(100, true);
}

TEST_F(MapPropertyJoinTest, filtersSignedZerosInAMap) {
    createZeroMaps(10);
    expectNegativeZeroStored();
    expectZeroMapPairs(10, false);
}

TEST_F(MapPropertyJoinTest, hashJoinsNestedListsAndMapsInAMap) {
    createNestedMaps(100);
    expectNestedMapPairs(100, true);
}

TEST_F(MapPropertyJoinTest, filtersNestedListsAndMapsInAMap) {
    createNestedMaps(10);
    expectNestedMapPairs(10, false);
}

TEST_F(MapPropertyJoinTest, hashJoinsNodesWithoutTheMapToNothing) {
    createPartlyAbsentMaps(100);
    expectPartlyAbsentMapPairs(100, true);
}

TEST_F(MapPropertyJoinTest, filtersNodesWithoutTheMapToNothing) {
    createPartlyAbsentMaps(10);
    expectPartlyAbsentMapPairs(10, false);
}

TEST_F(MapPropertyJoinTest, hashJoinsIntegersPastDoublePrecisionInAMap) {
    createWideIntegerMaps(100);
    expectWideIntegerMapPairs(100, true);
}

TEST_F(MapPropertyJoinTest, filtersIntegersPastDoublePrecisionInAMap) {
    createWideIntegerMaps(10);
    expectWideIntegerMapPairs(10, false);
}

TEST_F(MapPropertyJoinTest, hashJoinsNaNMapsToNothing) {
    createNaNMaps(100);
    expectNaNStored(100);
    expectNaNMapPairs(100, true);
}

TEST_F(MapPropertyJoinTest, filtersNaNMapsToNothing) {
    createNaNMaps(10);
    expectNaNStored(10);
    expectNaNMapPairs(10, false);
}

TEST_F(MapPropertyJoinTest, hashJoinsMapsHoldingANullToNothing) {
    createMapsHoldingANull(100);
    expectMapsHoldingANullPairs(100, true);
}

TEST_F(MapPropertyJoinTest, filtersMapsHoldingANullToNothing) {
    createMapsHoldingANull(10);
    expectMapsHoldingANullPairs(10, false);
}
