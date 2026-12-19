#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"
#include "llvm/Support/raw_ostream.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

namespace {

constexpr const char* NODE_COLUMN = "!db.column<!storage.node_id>";
constexpr const char* VALUE_COLUMN = "!db.column<!storage.nullable<i64>>";

// A hop from a station carrying @param columnCount properties of the row, then a filter on
// the node it reaches that carries them on: the filter reads the key's side alone, so it goes
// into the factor with one carried column per property
void writeCarryingProgram(size_t columnCount, std::string& program) {
    std::string reads;
    std::string carried;
    std::string carriedTypes;
    std::string hopResults;
    std::string filterOperands;
    std::string outputOperands;
    std::string outputNames;
    std::string outputTypes;

    for (size_t column = 0; column < columnCount; column++) {
        const std::string index = std::to_string(column);
        reads += "  %p" + index + " = db.get_node_properties(%o, \"p" + index + "\") : (" + NODE_COLUMN + ") -> " + VALUE_COLUMN + "\n";
        carried += ", %p" + index;
        carriedTypes += std::string(", ") + VALUE_COLUMN;
        hopResults += ", %q" + index;
        filterOperands += ", %q" + index;
        outputOperands += ", %kept#" + std::to_string(column + 1);
        outputNames += ", \"p" + index + "\"";
        outputTypes += std::string(", ") + VALUE_COLUMN;
    }

    program = "func.func @main() {\n";
    program += "  %two = db.constant(2 : i64)\n";
    program += "  %n = db.scan_nodes() : " + std::string(NODE_COLUMN) + "\n";
    program += "  %o, %e0, %t0, %station = db.get_out_edges(%n, {}) : (" + std::string(NODE_COLUMN) + ") -> (" + NODE_COLUMN + ", !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, " + NODE_COLUMN + ")\n";
    program += reads;
    program += "  %from, %edge, %type, %first" + hopResults + " = db.get_out_edges_by_type_and_label(%station, [\"WED\"], [\"MODE\"], {" + carried.substr(2) + "}) : (" + NODE_COLUMN + carriedTypes + ") -> (" + NODE_COLUMN + ", !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, " + NODE_COLUMN + carriedTypes + ")\n";
    program += "  %start = db.get_node_properties(%first, \"start\") : (" + std::string(NODE_COLUMN) + ") -> " + VALUE_COLUMN + "\n";
    program += "  %opens = db.gt %start, %two : (" + std::string(VALUE_COLUMN) + ", !db.column<i64>) -> !db.column<!storage.bool>\n";
    program += "  %kept:" + std::to_string(columnCount + 1) + " = db.filter(%opens, {%first" + filterOperands + "}) : (!db.column<!storage.bool>, " + NODE_COLUMN + carriedTypes + ") -> (" + NODE_COLUMN + carriedTypes + ")\n";
    program += "  db.output(%kept#0" + outputOperands + ") names [\"first\"" + outputNames + "] : " + NODE_COLUMN + outputTypes + "\n";
    program += "  return\n";
    program += "}\n";
}

}

// form_dependent_factors over a chain that carries more columns than the pass's tables hold
// before they grow: a table that grows while an op's results are filed moves the entries the
// filing reads
class FormDependentFactorsManyColumnsTest : public ::testing::Test {
protected:
    FormDependentFactorsManyColumnsTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    void formFactors(const std::string& programText, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module);

        const mlir::db::DBPassContext passContext;
        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createFormDependentFactors(&passContext));
        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    template <typename OpType>
    static size_t countInFactors(mlir::ModuleOp module) {
        size_t count = 0;
        module.walk([&count](OpType op) {
            if (op->template getParentOfType<mlir::db::DependentFactor>()) {
                count++;
            }
        });
        return count;
    }

    db::IRContext _context;
};

TEST_F(FormDependentFactorsManyColumnsTest, carriesSixtyColumnsPastTheFactor) {
    constexpr size_t COLUMN_COUNT = 60;

    std::string program;
    writeCarryingProgram(COLUMN_COUNT, program);

    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(program, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::FilterOp>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetNodeProperties>(*module), 1u) << print(*module);

    size_t outputColumns = 0;
    module->walk([&outputColumns](mlir::db::Output output) {
        outputColumns = output->getNumOperands();
    });
    EXPECT_EQ(outputColumns, COLUMN_COUNT + 1);
}
