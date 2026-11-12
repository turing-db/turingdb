#include <gtest/gtest.h>

#include <stddef.h>

#include <iterator>
#include <memory>
#include <regex>
#include <string>
#include <string_view>
#include <vector>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "Graph.h"
#include "SimpleGraph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitHash.h"

#include "StringRowSink.h"
#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

class WidenedFoldSideOpsTest : public TuringTest {
public:
    void initialize() override {
        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");
        SystemManager& systemManager = _env->getSystemManager();

        SystemAccessor system = systemManager.accessUnique();
        Graph* graph = system.createGraph(_graphName);
        SimpleGraph::createSimpleGraph(graph);

        _interpreter = std::make_unique<QueryInterpreterV3>(&systemManager, &_env->getMem(), &_env->getCompilerContext());
    }

protected:
    void execute(std::string_view query, StringRowSink& sink) {
        QueryStatus status;
        _interpreter->execute(status,
                              query,
                              _graphName,
                              CommitHash::head(),
                              ChangeID::head(),
                              &sink);

        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
    }

    void loweredDump(std::string_view query, std::string& dump) {
        const std::string explained = "EXPLAIN (nl) " + std::string(query);

        StringRowSink sink;
        ASSERT_NO_FATAL_FAILURE(execute(explained, sink));

        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == "nl") {
                dump = row.back();
            }
        }

        ASSERT_FALSE(dump.empty()) << "query: " << query;
    }

    static size_t countOf(const std::string& dump, std::string_view needle) {
        size_t count = 0;
        size_t position = dump.find(needle);
        while (position != std::string::npos) {
            count++;
            position = dump.find(needle, position + needle.size());
        }

        return count;
    }

    static void expectEveryValueRead(const std::string& dump) {
        const std::regex definition(R"((%[A-Za-z0-9_]+)(?::[0-9]+)? = )");

        for (std::sregex_iterator definitionMatch(dump.begin(), dump.end(), definition); definitionMatch != std::sregex_iterator(); ++definitionMatch) {
            const std::string name = (*definitionMatch)[1].str();
            const std::regex occurrence(name + R"((?![A-Za-z0-9_]))");

            const size_t occurrences = static_cast<size_t>(std::distance(std::sregex_iterator(dump.begin(), dump.end(), occurrence),
                                                                         std::sregex_iterator()));
            EXPECT_GE(occurrences, 2u) << "value " << name << " is never read\n" << dump;
        }
    }

    static void expectOnce(const std::string& dump, std::string_view op) {
        EXPECT_EQ(countOf(dump, op), 1u) << op << "\n" << dump;
    }

    void expectRows(std::string_view query, const std::vector<StringRowSink::Row>& expected) {
        StringRowSink sink;
        ASSERT_NO_FATAL_FAILURE(execute(query, sink));

        std::vector<StringRowSink::Row> rows;
        sink.sortedRows(rows);
        EXPECT_EQ(rows, expected) << "query: " << query;
    }

    const std::string _graphName = "simpledb";
    std::unique_ptr<TuringTestEnv> _env;
    std::unique_ptr<QueryInterpreterV3> _interpreter;
};

TEST_F(WidenedFoldSideOpsTest, hoistsAConstantOfAReduceOnce) {
    const std::string_view query = "RETURN reduce(acc = 'a', x IN [1] | 5)";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    expectOnce(dump, "nl.constant(5 : i64)");
    expectEveryValueRead(dump);

    expectRows(query, {{"5"}});
}

TEST_F(WidenedFoldSideOpsTest, evaluatesTheCurrentDatetimeOfAReduceOnce) {
    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump("RETURN reduce(acc = 0, x IN [1] | datetime())", dump));
    expectOnce(dump, "nl.current_datetime()");
    expectEveryValueRead(dump);
}

TEST_F(WidenedFoldSideOpsTest, hoistsAConstantOfAnAllReduceOnce) {
    const std::string_view query = "RETURN allReduce(s = 'a', x IN [1] | 5, s IS NOT NULL)";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    expectOnce(dump, "nl.constant(5 : i64)");

    expectRows(query, {{"true"}});
}

TEST_F(WidenedFoldSideOpsTest, hoistsAConstantOfAReducePerRowOnce) {
    const std::string_view query = "MATCH (n:Person) RETURN n.name, reduce(acc = 0, x IN [1, 2] | acc + 0.5)";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    expectOnce(dump, "nl.constant(5.000000e-01 : f64)");
    expectEveryValueRead(dump);

    expectRows(query,
               {
                   {"Adam", "1"},
                   {"Cyrus", "1"},
                   {"Doruk", "1"},
                   {"Luc", "1"},
                   {"Martina", "1"},
                   {"Maxime", "1"},
                   {"Remy", "1"},
                   {"Suhas", "1"},
               });
}

TEST_F(WidenedFoldSideOpsTest, hoistsAChainOfOpsOfAReduceOnce) {
    const std::string_view query = "RETURN reduce(acc = 0, x IN [1] | acc + 0.5 + size([9]))";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    expectOnce(dump, "nl.size");
    expectOnce(dump, "nl.constant([9])");
    expectEveryValueRead(dump);

    expectRows(query, {{"1.5"}});
}

TEST_F(WidenedFoldSideOpsTest, convertsTheInitialValueOnlyForTheLastOfTwoWideningRounds) {
    const std::string_view query = "RETURN reduce(acc = 0, x IN [1, 2] | coalesce(acc + x, x) + 0.5)";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    EXPECT_EQ(countOf(dump, "nl.to_float"), 0u) << dump;
    expectOnce(dump, "nl.constant(5.000000e-01 : f64)");
    expectEveryValueRead(dump);

    expectRows(query, {{"4"}});
}

TEST_F(WidenedFoldSideOpsTest, hoistsTheConstantsOfAReduceNestedInAWideningOneOnce) {
    const std::string_view query = "RETURN reduce(acc = 'a', x IN [1] | reduce(b = 0, y IN [2] | b + 7))";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    expectOnce(dump, "nl.constant(7 : i64)");
    expectOnce(dump, "nl.constant([2])");
    expectOnce(dump, "nl.constant(0 : i64)");
    expectEveryValueRead(dump);

    expectRows(query, {{"7"}});
}

TEST_F(WidenedFoldSideOpsTest, convertsTheInitialValueOnlyForTheLastOfTwoWideningRoundsPerRow) {
    const std::string_view query = "MATCH (n:Person) RETURN n.name, reduce(acc = 0, x IN [1, 2] | coalesce(acc + x, x) + 0.5)";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    EXPECT_EQ(countOf(dump, "nl.to_float"), 0u) << dump;
    expectOnce(dump, "nl.constant(5.000000e-01 : f64)");
    expectEveryValueRead(dump);

    expectRows(query,
               {
                   {"Adam", "4"},
                   {"Cyrus", "4"},
                   {"Doruk", "4"},
                   {"Luc", "4"},
                   {"Martina", "4"},
                   {"Maxime", "4"},
                   {"Remy", "4"},
                   {"Suhas", "4"},
               });
}

TEST_F(WidenedFoldSideOpsTest, convertsTheInitialValueOnlyForTheLastOfTwoWideningRoundsOfAnAllReduce) {
    const std::string_view query = "RETURN allReduce(s = 0, x IN [1, 2] | coalesce(s + x, x) + 0.5, s IS NOT NULL)";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    EXPECT_EQ(countOf(dump, "nl.to_float"), 0u) << dump;
    expectOnce(dump, "nl.constant(5.000000e-01 : f64)");

    expectRows(query, {{"true"}});
}

TEST_F(WidenedFoldSideOpsTest, hoistsTheConstantsOfAComprehensionInAWideningReduceOnce) {
    const std::string_view query = "RETURN reduce(acc = 'a', x IN [1] | size([y IN [2] | y + 7]))";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    expectOnce(dump, "nl.constant(7 : i64)");
    expectOnce(dump, "nl.constant([2])");
    expectEveryValueRead(dump);

    expectRows(query, {{"1"}});
}

TEST_F(WidenedFoldSideOpsTest, keepsThePropertyTypeTheRetryReads) {
    const std::string_view query = "MATCH (n:Person) RETURN n.name, reduce(acc = 'a', x IN [1] | n.age + 3)";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    expectOnce(dump, "nl.get_property_type(\"age\")");
    expectOnce(dump, "nl.constant(3 : i64)");
    expectEveryValueRead(dump);

    expectRows(query,
               {
                   {"Adam", "35"},
                   {"Cyrus", "null"},
                   {"Doruk", "null"},
                   {"Luc", "null"},
                   {"Martina", "null"},
                   {"Maxime", "null"},
                   {"Remy", "35"},
                   {"Suhas", "null"},
               });
}

TEST_F(WidenedFoldSideOpsTest, leavesAReduceThatDoesNotWidenUnchanged) {
    const std::string_view query = "RETURN reduce(acc = 0, x IN [1, 2] | acc + 5)";

    std::string dump;
    ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
    expectOnce(dump, "nl.constant(5 : i64)");
    expectEveryValueRead(dump);

    expectRows(query, {{"10"}});
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
