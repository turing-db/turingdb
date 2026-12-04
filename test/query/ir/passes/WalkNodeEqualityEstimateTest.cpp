#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string_view>
#include <vector>

#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/OwningOpRef.h"

#include "Graph.h"
#include "ID.h"
#include "JobSystem.h"
#include "writers/GraphWriter.h"

#include "DBOps.h"
#include "HashJoinQueryTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t REACTION_COUNT = 200;
constexpr size_t COMPLEX_COUNT = 50;

}

// Two neighbours of one node through edges of one type are the same node once per neighbour
// that node has: a <> b between two inputs of a reaction keeps half the rows when each has 2.
// The estimate read it as two of the 50 complexes, which keeps 49 rows in 50.
class WalkNodeEqualityEstimateTest : public HashJoinQueryTest {
protected:
    // Reaction i has an INPUT edge to complex (i * (2k + 1) + k) % 50 for each k below
    // inputsPerReaction, and complex j has x = j
    void addReactions(size_t inputsPerReaction) {
        JobSystem jobSystem;
        jobSystem.init();

        GraphWriter writer(_graph.get(), &jobSystem);

        std::vector<NodeID> complexNodes;
        for (size_t complex = 0; complex < COMPLEX_COUNT; complex++) {
            const NodeID node = writer.addNode({"Complex"});
            writer.addNodeProperty<types::Int64>(node, "x", static_cast<int64_t>(complex));
            complexNodes.push_back(node);
        }

        _inputs.assign(REACTION_COUNT, {});
        for (size_t reaction = 0; reaction < REACTION_COUNT; reaction++) {
            const NodeID node = writer.addNode({"Reaction"});
            for (size_t input = 0; input < inputsPerReaction; input++) {
                const size_t complex = (reaction * (2 * input + 1) + input) % COMPLEX_COUNT;
                writer.addEdge("INPUT", node, complexNodes[complex]);
                _inputs[reaction].push_back(complex);
            }
        }

        ASSERT_TRUE(writer.submit());
    }

    // Every read of x is over the rows a filter kept
    void expectXReadOverFilteredRows(std::string_view query) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        dbModule(query, module);

        size_t reads = 0;
        size_t readsOverFilteredRows = 0;
        module->walk([&reads, &readsOverFilteredRows](mlir::db::GetNodeProperties read) {
            if (read.getProperty() != "x") {
                return;
            }

            reads++;
            if (read.getInputNodes().getDefiningOp<mlir::db::FilterOp>()) {
                readsOverFilteredRows++;
            }
        });

        std::string program;
        render(module.get(), program);

        EXPECT_GT(reads, 0u) << query << "\n" << program;
        EXPECT_EQ(readsOverFilteredRows, reads) << query << "\n" << program;
    }

    std::vector<std::vector<size_t>> _inputs;
};

TEST_F(WalkNodeEqualityEstimateTest, comparesTwoInputsOfAReactionBeforeReadingThem) {
    addReactions(2);

    const std::string_view query = "MATCH (r:Reaction)-[:INPUT]->(a:Complex), (r)-[:INPUT]->(b:Complex) "
                                   "WHERE a.x < b.x AND a <> b RETURN count(*)";
    expectXReadOverFilteredRows(query);

    size_t pairs = 0;
    for (const std::vector<size_t>& inputs : _inputs) {
        for (const size_t a : inputs) {
            for (const size_t b : inputs) {
                pairs += a < b ? 1 : 0;
            }
        }
    }

    expectCount(query, pairs);
}

// a is b once in 8 inputs and never the reaction, so it is in the list on 1 row in 8
TEST_F(WalkNodeEqualityEstimateTest, testsMembershipAmongTheInputsOfAReactionBeforeReadingThem) {
    addReactions(8);

    const std::string_view query = "MATCH (r:Reaction)-[:INPUT]->(a:Complex), (r)-[:INPUT]->(b:Complex) "
                                   "WHERE a.x <= b.x AND a IN [b, r] RETURN count(*)";
    expectXReadOverFilteredRows(query);

    size_t pairs = 0;
    for (const std::vector<size_t>& inputs : _inputs) {
        for (const size_t a : inputs) {
            for (const size_t b : inputs) {
                pairs += a == b ? 1 : 0;
            }
        }
    }

    expectCount(query, pairs);
}
