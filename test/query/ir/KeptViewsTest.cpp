#include "KeptViewsTest.h"

#include <algorithm>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Parser/Parser.h"

#include "DBDialect.h"
#include "DBLowering.h"
#include "DBProgramGenerator.h"
#include "IRContext.h"
#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "NLTranslator.h"
#include "QueryInterpreterV3.h"
#include "StorageDialect.h"

#include "CypherAST.h"
#include "CypherAnalyzer.h"
#include "CypherParser.h"

#include "Graph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "iterators/ChunkConfig.h"
#include "versioning/CommitBuilder.h"
#include "versioning/CommitHash.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

using namespace db;
using namespace turing::test;

void KeptViewsTest::runExecutor(NLExecutor& executor) {
    executor.run();
}

void KeptViewsTest::expectTheRowsOfOneStep(std::string_view query) {
    Rows expected;
    sortedRowsAt(query, ChunkConfig::CHUNK_SIZE, expected);
    ASSERT_FALSE(expected.empty()) << query;

    for (const size_t chunkSize : {size_t {2}, size_t {7}}) {
        Rows rows;
        sortedRowsAt(query, chunkSize, rows);
        EXPECT_EQ(rows, expected) << query << " at chunk size " << chunkSize;
    }
}

void KeptViewsTest::storedValueCount(std::string_view query,
                                     NLHandlerFunction reset,
                                     ValueCountFunction valueCount,
                                     size_t& count) {
    SystemAccessor system = _env->getSystemManager().accessUnique();
    Graph* graph = system.getGraph(_graphName);

    const FrozenCommitTx transaction = graph->openTransaction();
    const GraphView view = transaction.viewGraph();

    runQueryProgram(query, view, system.getProcedures(), nullptr, nullptr, reset, valueCount, count);
}

void KeptViewsTest::storedValueCount(std::string_view query,
                                     const ChangeID& changeID,
                                     NLHandlerFunction reset,
                                     ValueCountFunction valueCount,
                                     size_t& count) {
    SystemAccessor system = _env->getSystemManager().accessUnique();

    ChangeResult<Transaction> transaction = system.openTransaction(_graphName, CommitHash::head(), changeID);
    ASSERT_TRUE(transaction.has_value());
    ASSERT_TRUE(transaction->writingPendingCommit());

    CommitBuilder* commitBuilder = transaction->get<PendingCommitWriteTx>().commitBuilder();
    CommitWriteBuffer* writeBuffer = &commitBuilder->writeBuffer();

    GraphView view = transaction->viewGraph();
    view.setChangeDeletions(&writeBuffer->deletedNodes(), &writeBuffer->deletedEdges());

    runQueryProgram(query, view, system.getProcedures(), writeBuffer, &commitBuilder->metadata(), reset, valueCount, count);
}

void KeptViewsTest::runQueryProgram(std::string_view query,
                                    const GraphView& view,
                                    const ProcedureManager* procedures,
                                    CommitWriteBuffer* writeBuffer,
                                    MetadataBuilder* metadataBuilder,
                                    NLHandlerFunction reset,
                                    ValueCountFunction valueCount,
                                    size_t& count) {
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

    const mlir::db::DBPassContext passContext {._hasPendingWrites = writeBuffer != nullptr};
    DBProgramGenerator generator(&module, nullptr, passContext);
    generator.generate(&ast);

    const mlir::func::FuncOp dbFunction = module.lookupSymbol<mlir::func::FuncOp>("main");
    mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(builder.getUnknownLoc());

    DBLowering lowering(&context, &view, procedures);
    const mlir::func::FuncOp nlFunction = lowering.lower(dbFunction, *nlModule);

    Rows rows;
    executeFunction(nlFunction, view, writeBuffer, metadataBuilder, 2, reset, valueCount, rows, count);
}

void KeptViewsTest::runProgram(std::string_view programText,
                               size_t chunkSize,
                               NLHandlerFunction reset,
                               ValueCountFunction valueCount,
                               Rows& rows,
                               size_t& count) {
    runText(programText, false, chunkSize, reset, valueCount, rows, count);
}

void KeptViewsTest::runDBProgram(std::string_view programText,
                                 size_t chunkSize,
                                 NLHandlerFunction reset,
                                 ValueCountFunction valueCount,
                                 Rows& rows,
                                 size_t& count) {
    runText(programText, true, chunkSize, reset, valueCount, rows, count);
}

void KeptViewsTest::runText(std::string_view programText,
                            bool lowers,
                            size_t chunkSize,
                            NLHandlerFunction reset,
                            ValueCountFunction valueCount,
                            Rows& rows,
                            size_t& count) {
    SystemAccessor system = _env->getSystemManager().accessUnique();
    Graph* graph = system.getGraph(_graphName);

    const FrozenCommitTx transaction = graph->openTransaction();
    const GraphView view = transaction.viewGraph();

    IRContext context;
    context.getOrLoadDialect<mlir::func::FuncDialect>();
    context.getOrLoadDialect<mlir::storage::Storage>();
    context.getOrLoadDialect<mlir::db::DB>();
    context.getOrLoadDialect<mlir::nl::NL>();

    const mlir::ParserConfig parserConfig(&context);
    mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, parserConfig);
    ASSERT_TRUE(module) << programText;

    const mlir::func::FuncOp function = module->lookupSymbol<mlir::func::FuncOp>("main");
    if (!lowers) {
        executeFunction(function, view, nullptr, nullptr, chunkSize, reset, valueCount, rows, count);
        return;
    }

    mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(mlir::UnknownLoc::get(&context));
    DBLowering lowering(&context, &view);
    const mlir::func::FuncOp nlFunction = lowering.lower(function, *nlModule);

    executeFunction(nlFunction, view, nullptr, nullptr, chunkSize, reset, valueCount, rows, count);
}

void KeptViewsTest::executeFunction(mlir::func::FuncOp function,
                                    const GraphView& view,
                                    CommitWriteBuffer* writeBuffer,
                                    MetadataBuilder* metadataBuilder,
                                    size_t chunkSize,
                                    NLHandlerFunction reset,
                                    ValueCountFunction valueCount,
                                    Rows& rows,
                                    size_t& count) {
    NLProgram program;
    program.setChunkSize(chunkSize);
    program.setTranslatedWithWriteBuffer(writeBuffer != nullptr);

    LocalMemory memory;
    NLTranslator translator(&program, &memory, &view, metadataBuilder);
    translator.translate(function);

    NLDependentJoinSettings keepingEveryChunk;
    keepingEveryChunk._minHitRate = 0.0;

    RowSink sink;
    NLExecutor executor(&view, &program, &sink, writeBuffer, nullptr, metadataBuilder);
    executor.getContext().setDependentJoinSettings(keepingEveryChunk);
    runExecutor(executor);

    sink.sortedRows(rows);

    for (const NLFunctionDescriptor& stmt : program.getStmts()->stmts()) {
        if (stmt.getFunction() == reset) {
            count = valueCount(stmt.getData());
            return;
        }
    }

    FAIL() << "the program has no such buffer at function scope";
}

void KeptViewsTest::sortedRowsAt(std::string_view query, size_t chunkSize, Rows& rows) {
    _interpreter->setChunkSize(chunkSize);
    RowSink sink;
    const QueryStatus status = runQuery(query, &sink);
    _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);

    ASSERT_TRUE(status.isOk()) << query;
    rows = sink.rows();
    std::ranges::sort(rows);
}
