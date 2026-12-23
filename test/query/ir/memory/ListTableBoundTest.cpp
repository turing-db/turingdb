#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "llvm/Support/raw_ostream.h"

#include "DBDialect.h"
#include "DBLowering.h"
#include "DBProgramGenerator.h"
#include "IRContext.h"
#include "IRListSettings.h"
#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLExecutor.h"
#include "NLOps.h"
#include "NLProgram.h"
#include "NLTranslator.h"
#include "StorageDialect.h"

#include "CypherAST.h"
#include "CypherAnalyzer.h"
#include "CypherParser.h"

#include "Graph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t SMALL_COUNT = 1000;
constexpr size_t LARGE_COUNT = 200000;
constexpr size_t SORTED_COUNT = 100;

// Each branch of the WHEN joins two lists by handle, and its row buffer sits in the loop over
// the unwound rows
std::string whenOfJoins(size_t count) {
    return "UNWIND range(1, " + std::to_string(count) + ") AS i RETURN i "
           "NEXT WHEN i % 2 = 0 THEN UNWIND [0, 1] AS k RETURN [i] + [k] AS l ELSE RETURN [0] + [i] AS l";
}

}

// A sort of the function body keeps each row's join of a constant list and a list of its own
std::string sortOfJoins(size_t count) {
    return "UNWIND range(1, " + std::to_string(count) + ") AS i "
           "WITH i, [1, 2] + [i] AS l ORDER BY i DESC RETURN l";
}

// A row buffer emptied at each step of its loop keeps the list handles of the step in storage
// emptied with it, so the run table holds no slot however many rows the loop runs
class ListTableBoundTest : public WriteQueryTest {
protected:
    void terminate() override {
        IRListSettings::setJoinsEveryList(_joinedEveryList);
    }

    void run(std::string_view query, size_t chunkSize, bool joinsEveryList, Rows& rows, size_t& runTableSlots) {
        size_t copiedCells = 0;
        run(query, chunkSize, joinsEveryList, rows, runTableSlots, copiedCells);
    }

    void run(std::string_view query,
             size_t chunkSize,
             bool joinsEveryList,
             Rows& rows,
             size_t& runTableSlots,
             size_t& copiedCells) {
        IRListSettings::setJoinsEveryList(joinsEveryList);

        SystemAccessor system = _env->getSystemManager().accessUnique();
        const ProcedureManager* procedures = system.getProcedures();
        Graph* graph = system.getGraph(_graphName);

        const FrozenCommitTx transaction = graph->openTransaction();
        const GraphView view = transaction.viewGraph();

        CypherAST ast(procedures, query);

        CypherParser parser(&ast);
        parser.parse(query);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::db::DB>();
        context.getOrLoadDialect<mlir::nl::NL>();

        mlir::OpBuilder builder(&context);
        mlir::OwningOpRef<mlir::ModuleOp> dbModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = dbModule.get();

        DBProgramGenerator generator(&module);
        generator.generate(&ast);

        const mlir::func::FuncOp dbFunction = module.lookupSymbol<mlir::func::FuncOp>("main");
        mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(builder.getUnknownLoc());

        DBLowering lowering(&context, &view, procedures);
        mlir::func::FuncOp nlFunction = lowering.lower(dbFunction, *nlModule);

        if (joinsEveryList) {
            expectJoins(nlFunction);
        }

        NLProgram program;
        program.setChunkSize(chunkSize);

        LocalMemory memory;
        NLTranslator translator(&program, &memory, &view);
        translator.translate(nlFunction);

        RowSink sink;
        NLExecutor executor(&view, &program, &sink);
        executor.run();

        rows = sink.rows();
        std::ranges::sort(rows);
        runTableSlots = program.getListTable()->getSlotCount();
        copiedCells = program.getListTable()->getCopiedCellCount();
    }

    // The row buffer of a WHEN sits in the loop, and the sort of a function body outside it
    static void expectJoins(mlir::func::FuncOp function) {
        bool bufferPlaced = true;
        bool joinsLists = false;
        function.walk([&](mlir::Operation* op) {
            if (mlir::isa<mlir::nl::RowBuffer>(op)) {
                bufferPlaced = bufferPlaced && op->getParentOfType<mlir::nl::For>();
            } else if (mlir::isa<mlir::nl::SortBuffer>(op)) {
                bufferPlaced = bufferPlaced && !op->getParentOfType<mlir::nl::For>();
            } else if (mlir::isa<mlir::nl::JoinLists>(op)) {
                joinsLists = true;
            }
        });

        std::string plan;
        llvm::raw_string_ostream planStream(plan);
        function.print(planStream);

        EXPECT_TRUE(bufferPlaced) << plan;
        EXPECT_TRUE(joinsLists) << plan;
    }

    void expectNoRunTableSlot(size_t count, size_t chunkSize) {
        SCOPED_TRACE(count);
        SCOPED_TRACE(chunkSize);

        const std::string query = whenOfJoins(count);

        Rows joined;
        size_t joinedSlots = 0;
        run(query, chunkSize, true, joined, joinedSlots);

        Rows laidOut;
        size_t laidOutSlots = 0;
        run(query, chunkSize, false, laidOut, laidOutSlots);

        EXPECT_EQ(joined.size(), 3 * count / 2);
        EXPECT_EQ(joined, laidOut);
        EXPECT_EQ(joinedSlots, 0u);
    }

    const bool _joinedEveryList = IRListSettings::joinsEveryList();
};

TEST_F(ListTableBoundTest, keepsNoSlotInTheRunTableForAThousandRows) {
    for (const size_t chunkSize : {size_t {2}, size_t {7}, size_t {65536}}) {
        expectNoRunTableSlot(SMALL_COUNT, chunkSize);
    }
}

TEST_F(ListTableBoundTest, keepsNoSlotInTheRunTableForTwoHundredThousandRows) {
    for (const size_t chunkSize : {size_t {7}, size_t {65536}}) {
        expectNoRunTableSlot(LARGE_COUNT, chunkSize);
    }
}

// The constant list lives for the run, so the run table copies the slots naming it and none of
// its elements
TEST_F(ListTableBoundTest, copiesNoElementOfAListLivingForTheRun) {
    for (const size_t chunkSize : {size_t {2}, size_t {7}, size_t {65536}}) {
        SCOPED_TRACE(chunkSize);

        const std::string query = sortOfJoins(SORTED_COUNT);

        Rows joined;
        size_t joinedSlots = 0;
        size_t copiedCells = 0;
        run(query, chunkSize, true, joined, joinedSlots, copiedCells);

        Rows laidOut;
        size_t laidOutSlots = 0;
        run(query, chunkSize, false, laidOut, laidOutSlots);

        EXPECT_EQ(joined, laidOut);
        EXPECT_EQ(joinedSlots, 3 * SORTED_COUNT);
        EXPECT_EQ(copiedCells, SORTED_COUNT);
    }
}
