#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>

#include "Graph.h"
#include "ID.h"
#include "JobSystem.h"
#include "writers/GraphWriter.h"

#include "HashJoinQueryTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view SHARED_INPUTS = "MATCH (r:Reaction)-[:INPUT]->(a:Complex), (r)-[:INPUT]->(b:Complex), "
                                           "(s:Reaction)-[:INPUT]->(a), (s)-[:INPUT]->(b) "
                                           "WHERE r <> s AND a <> b RETURN count(*)";

size_t lastHopOf(std::string_view program) {
    const size_t outHop = program.rfind("db.get_out_edges");
    const size_t inHop = program.rfind("db.get_in_edges");

    if (outHop == std::string_view::npos) {
        return inHop;
    } else if (inHop == std::string_view::npos) {
        return outHop;
    } else {
        return std::max(outHop, inHop);
    }
}

}

// turing-bench query 213. push_down_filters puts r <> s and a <> b between a hop and the check
// of its type, and the walk cost then priced the hop as walking every edge type: the reroot
// started from the wrong node.
class HopTypeCheckBehindAFilterTest : public HashJoinQueryTest {
protected:
    // Reaction i has an INPUT edge to Complex (i * (2k + 1) + k) % complexes for each k below
    // inputsPerReaction. OTHER edges join complex i to the next complexes, and reaction i to the
    // next reactions.
    void addReactions(size_t reactions,
                      size_t complexes,
                      size_t inputsPerReaction,
                      size_t otherEdgesPerComplex,
                      size_t otherEdgesPerReaction) {
        JobSystem jobSystem;
        jobSystem.init();

        GraphWriter writer(_graph.get(), &jobSystem);

        std::vector<NodeID> reactionNodes;
        for (size_t index = 0; index < reactions; index++) {
            reactionNodes.push_back(writer.addNode({"Reaction"}));
        }

        std::vector<NodeID> complexNodes;
        for (size_t index = 0; index < complexes; index++) {
            complexNodes.push_back(writer.addNode({"Complex"}));
        }

        for (size_t input = 0; input < inputsPerReaction; input++) {
            for (size_t reaction = 0; reaction < reactions; reaction++) {
                const size_t complex = (reaction * (2 * input + 1) + input) % complexes;
                writer.addEdge("INPUT", reactionNodes[reaction], complexNodes[complex]);
            }
        }

        for (size_t step = 1; step <= otherEdgesPerComplex; step++) {
            for (size_t complex = 0; complex < complexes; complex++) {
                writer.addEdge("OTHER", complexNodes[complex], complexNodes[(complex + step) % complexes]);
            }
        }

        for (size_t step = 1; step <= otherEdgesPerReaction; step++) {
            for (size_t reaction = 0; reaction < reactions; reaction++) {
                writer.addEdge("OTHER", reactionNodes[reaction], reactionNodes[(reaction + step) % reactions]);
            }
        }

        ASSERT_TRUE(writer.submit());
    }
};

// Started from the 400 reactions, the walk took 18.3 ms; from the 50 complexes, 13.9 ms
TEST_F(HopTypeCheckBehindAFilterTest, startsFromTheComplexes) {
    addReactions(400, 50, 3, 20, 5);

    std::string program;
    dbProgram(SHARED_INPUTS, program);

    EXPECT_TRUE(contains(program, "db.scan_nodes_by_label([\"Complex\"])")) << program;
    EXPECT_FALSE(contains(program, "db.scan_nodes_by_label([\"Reaction\"])")) << program;

    expectCount(SHARED_INPUTS, 18048);
}

TEST_F(HopTypeCheckBehindAFilterTest, comparesTheComplexesBeforeTheLastHop) {
    addReactions(200, 50, 2, 0, 10);

    std::string program;
    dbProgram(SHARED_INPUTS, program);

    EXPECT_LT(program.rfind("db.neq"), lastHopOf(program)) << program;

    expectCount(SHARED_INPUTS, 1264);
}
