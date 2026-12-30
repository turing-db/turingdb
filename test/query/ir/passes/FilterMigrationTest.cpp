#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/OwningOpRef.h"

#include "Graph.h"
#include "ID.h"
#include "JobSystem.h"
#include "writers/GraphWriter.h"

#include "DBOps.h"
#include "DBPassUtils.h"
#include "HashJoinQueryTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t EVENT_COUNT = 1000;
constexpr size_t SUCCESSOR_COUNT = 3;
constexpr size_t TRIGGER_PERIOD = 4;
constexpr size_t TRIGGER_OFFSET = 5;

}

// A conjunct that keeps most rows and costs more than the hop after it runs after that hop when
// the hop and the filters on its rows keep fewer rows than they read
class FilterMigrationTest : public HashJoinQueryTest {
protected:
    // Event i, with x = i, precedes events i + 1 to i + 3, and every fourth one triggers the
    // event 5 after it
    void addEvents() {
        JobSystem jobSystem;
        jobSystem.init();

        GraphWriter writer(_graph.get(), &jobSystem);

        std::vector<NodeID> events;
        for (size_t event = 0; event < EVENT_COUNT; event++) {
            const NodeID node = writer.addNode({"Event"});
            writer.addNodeProperty<types::Int64>(node, "x", static_cast<int64_t>(event));
            events.push_back(node);
        }

        for (size_t event = 0; event < EVENT_COUNT; event++) {
            for (size_t step = 1; step <= SUCCESSOR_COUNT; step++) {
                writer.addEdge("PRECEDES", events[event], events[(event + step) % EVENT_COUNT]);
            }

            if (event % TRIGGER_PERIOD == 0) {
                writer.addEdge("TRIGGERS", events[event], events[(event + TRIGGER_OFFSET) % EVENT_COUNT]);
            }
        }

        ASSERT_TRUE(writer.submit());
    }

    static size_t successor(size_t event, size_t step) {
        return (event + step) % EVENT_COUNT;
    }

    // The paths from an event of x 3, 7, 11, 15 or 19 through a successor to the event that
    // successor triggers
    static size_t countSeededTriggers() {
        size_t triggered = 0;
        for (const size_t seed : {3, 7, 11, 15, 19}) {
            for (size_t step = 1; step <= SUCCESSOR_COUNT; step++) {
                triggered += successor(seed, step) % TRIGGER_PERIOD == 0 ? 1 : 0;
            }
        }

        return triggered;
    }

    // The cycles a -> b -> c, a -> e -> c through events e that are none of a, b and c
    static size_t countCyclesAroundAnotherEvent() {
        size_t cycles = 0;
        for (size_t a = 0; a < EVENT_COUNT; a++) {
            for (size_t first = 1; first <= SUCCESSOR_COUNT; first++) {
                const size_t b = successor(a, first);
                for (size_t second = 1; second <= SUCCESSOR_COUNT; second++) {
                    const size_t c = successor(b, second);
                    for (size_t other = 1; other <= SUCCESSOR_COUNT; other++) {
                        const size_t e = successor(a, other);
                        for (size_t last = 1; last <= SUCCESSOR_COUNT; last++) {
                            const bool closes = successor(e, last) == c;
                            const bool distinct = e != a && e != b && e != c;
                            cycles += closes && distinct ? 1 : 0;
                        }
                    }
                }
            }
        }

        return cycles;
    }

    // How many ops of kind @tparam Op the program of @param query holds, and how many of them
    // run after the last hop of their block
    template <typename Op>
    void countOpsAfterEveryHop(std::string_view query, size_t& ops, size_t& opsAfterEveryHop, std::string& program) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        dbModule(query, module);

        module->walk([&ops, &opsAfterEveryHop](Op op) {
            ops++;

            const bool hopAfter = llvm::any_of(*op->getBlock(), [&op](mlir::Operation& other) {
                return mlir::db::isEdgeHop(&other) && op->isBeforeInBlock(&other);
            });

            if (!hopAfter) {
                opsAfterEveryHop++;
            }
        });

        render(module.get(), program);
    }

    template <typename Op>
    void expectAfterEveryHop(std::string_view query) {
        size_t ops = 0;
        size_t opsAfterEveryHop = 0;
        std::string program;
        countOpsAfterEveryHop<Op>(query, ops, opsAfterEveryHop, program);

        EXPECT_GT(ops, 0u) << query << "\n" << program;
        EXPECT_EQ(opsAfterEveryHop, ops) << query << "\n" << program;
    }

    template <typename Op>
    void expectBeforeTheLastHop(std::string_view query) {
        size_t ops = 0;
        size_t opsAfterEveryHop = 0;
        std::string program;
        countOpsAfterEveryHop<Op>(query, ops, opsAfterEveryHop, program);

        EXPECT_GT(ops, 0u) << query << "\n" << program;
        EXPECT_EQ(opsAfterEveryHop, 0u) << query << "\n" << program;
    }
};

// e is b once in 3 rows, and the hop from e meets c on 3 rows in 1000
TEST_F(FilterMigrationTest, testsAMembershipAfterTheHopClosingACycle) {
    addEvents();

    const std::string_view query = "MATCH p = (a:Event)-[:PRECEDES]->(b:Event)-[:PRECEDES]->(c:Event), "
                                   "(a)-[:PRECEDES]->(e:Event)-[:PRECEDES]->(c) "
                                   "WHERE NOT e IN nodes(p) RETURN count(*)";
    expectAfterEveryHop<mlir::db::InOp>(query);
    expectCount(query, countCyclesAroundAnotherEvent());
}

// NOT e IN [a, b, c] runs as e <> a AND e <> b AND e <> c, which build no list and cost less
// than the hop closing the cycle
TEST_F(FilterMigrationTest, testsTheInequalitiesOfAMembershipBeforeTheHopClosingACycle) {
    addEvents();

    const std::string_view query = "MATCH (a:Event)-[:PRECEDES]->(b:Event)-[:PRECEDES]->(c:Event), "
                                   "(a)-[:PRECEDES]->(e:Event)-[:PRECEDES]->(c) "
                                   "WHERE NOT e IN [a, b, c] RETURN count(*)";
    expectBeforeTheLastHop<mlir::db::NeqOp>(query);
    expectCount(query, countCyclesAroundAnotherEvent());
}

// One event in 4 triggers another, so both conjuncts run after the hop over TRIGGERS
TEST_F(FilterMigrationTest, testsTwoConjunctsAfterASparseHop) {
    addEvents();

    const std::string_view query = "MATCH (a:Event)-[:PRECEDES]->(b:Event)-[:TRIGGERS]->(t:Event) "
                                   "WHERE a.x IN [3, 7, 11, 15, 19] AND a <> b AND NOT b IN [a] RETURN count(*)";
    expectAfterEveryHop<mlir::db::NeqOp>(query);
    expectCount(query, countSeededTriggers());
}

// A list predicate runs its body once per element of its list, which the row costs count, so
// it moves as any other conjunct
TEST_F(FilterMigrationTest, testsAListPredicateAfterASparseHop) {
    addEvents();

    const std::string_view query = "MATCH (a:Event)-[:PRECEDES]->(b:Event) WHERE a.x IN [3, 7, 11, 15, 19] "
                                   "WITH a, b WHERE none(x IN [a] WHERE x = b) "
                                   "MATCH (b)-[:TRIGGERS]->(t:Event) RETURN count(*)";
    expectAfterEveryHop<mlir::db::ListPredicate>(query);
    expectCount(query, countSeededTriggers());
}

// b.x / a.x raises where a.x is 0, so the test removing those rows stays before it, though the
// hop and the equality keep 3 rows in 200
TEST_F(FilterMigrationTest, keepsAConjunctBeforeADivisionItGuards) {
    addEvents();

    const std::string_view query = "MATCH (a:Event)-[:PRECEDES]->(b:Event) "
                                   "WHERE NOT a.x IN [0] AND b.x / a.x = 2 RETURN count(*)";

    size_t doubled = 0;
    for (size_t a = 1; a < EVENT_COUNT; a++) {
        for (size_t step = 1; step <= SUCCESSOR_COUNT; step++) {
            doubled += successor(a, step) / a == 2 ? 1 : 0;
        }
    }

    expectCount(query, doubled);
}
