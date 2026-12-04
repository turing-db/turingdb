#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/OwningOpRef.h"

#include "DBOps.h"
#include "HashJoinQueryTest.h"

using namespace db;
using namespace turing::test;

// A membership test compares the value with each element of the list. Priced as one test
// whatever the length, an IN over 20 ages keeping half the 8 people ran before a <> keeping 7
// of them, and read the age of every person.
class MembershipRowCostTest : public HashJoinQueryTest {
protected:
    // Every read of @param property is over the rows a filter kept
    void expectReadOverFilteredRows(std::string_view query, std::string_view property) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        dbModule(query, module);

        size_t reads = 0;
        size_t readsOverFilteredRows = 0;
        module->walk([&property, &reads, &readsOverFilteredRows](mlir::db::GetNodeProperties read) {
            if (read.getProperty() != llvm::StringRef(property)) {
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
};

TEST_F(MembershipRowCostTest, testsALongListAfterAnInequality) {
    const std::string_view query = "MATCH (n:Person) WHERE n.name <> 'Remy' "
                                   "AND n.age IN [20, 21, 22, 23, 24, 25, 26, 27, 28, 29, "
                                   "30, 31, 32, 33, 34, 35, 36, 37, 38, 39] RETURN count(n)";
    expectReadOverFilteredRows(query, "age");
    expectCount(query, 1);
}
