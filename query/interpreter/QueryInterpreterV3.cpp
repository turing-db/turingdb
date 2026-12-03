#include "QueryInterpreterV3.h"

#include <optional>
#include <sstream>

#include "mlir/IR/Builders.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"

#include "CompilerContext.h"
#include "DBDialectInterpreter.h"
#include "DBProgramGenerator.h"
#include "ExplainReport.h"
#include "NLSystemContext.h"
#include "iterators/ChunkConfig.h"

#include "CypherAST.h"
#include "CypherASTDumper.h"
#include "CypherAnalyzer.h"
#include "CypherParser.h"

#include "LocalMemory.h"
#include "ProcedureContext.h"
#include "SystemManager.h"
#include "TuringConfig.h"
#include "SystemAccessor.h"
#include "versioning/CommitBuilder.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"
#include "CompilerException.h"
#include "FatalException.h"
#include "TuringException.h"
#include "TuringTime.h"

using namespace db;

namespace {

QueryStatus::Status toQueryStatus(ChangeErrorType type) {
    switch (type) {
        case ChangeErrorType::GRAPH_NOT_FOUND:
        case ChangeErrorType::GRAPH_NOT_LOADED:
            return QueryStatus::Status::GRAPH_NOT_FOUND;
        break;
        case ChangeErrorType::CHANGE_NOT_FOUND:
            return QueryStatus::Status::CHANGE_NOT_FOUND;
        break;
        case ChangeErrorType::COMMIT_NOT_LOADED:
            return QueryStatus::Status::COMMIT_NOT_LOADED;
        break;
        default:
            return QueryStatus::Status::COMMIT_NOT_FOUND;
        break;
    }
}

}

QueryInterpreterV3::QueryInterpreterV3(SystemManager* sysMan, LocalMemory* mem, CompilerContext* compilerContext)
    : _sysMan(sysMan),
    _mem(mem),
    _compilerContext(compilerContext)
{
}

QueryInterpreterV3::~QueryInterpreterV3() {
}

void QueryInterpreterV3::execute(QueryStatus& status,
                                 std::string_view query,
                                 std::string_view graphName,
                                 CommitHash hash,
                                 ChangeID changeID,
                                 NLOutputSink* sink) {
    execute(status, query, graphName, hash, changeID, sink, nullptr);
}

void QueryInterpreterV3::execute(QueryStatus& status,
                                 std::string_view query,
                                 std::string_view graphName,
                                 CommitHash hash,
                                 ChangeID changeID,
                                 NLOutputSink* sink,
                                 const ParameterMap* parameters) {
    const TimePoint start = Clock::now();
    executeImpl(status, query, graphName, hash, changeID, sink, parameters);
    const TimePoint end = Clock::now();

    status.setTotalTime(end - start);
}

void QueryInterpreterV3::executeImpl(QueryStatus& status,
                                     std::string_view query,
                                     std::string_view graphName,
                                     CommitHash hash,
                                     ChangeID changeID,
                                     NLOutputSink* sink,
                                     const ParameterMap* parameters) {
    SystemAccessor system = _sysMan->accessShared();

    auto txRes = system.openTransaction(graphName, hash, changeID);
    if (!txRes) {
        const ChangeError& error = txRes.error();
        status.setStatus(toQueryStatus(error.getType()));
        status.setMessage(error.fmtMessage());
        return;
    }

    GraphView view = txRes->viewGraph();

    CommitWriteBuffer* writeBuffer = nullptr;
    MetadataBuilder* metadataBuilder = nullptr;
    CommitBuilder* commitBuilder = nullptr;
    if (txRes->writingPendingCommit()) {
        commitBuilder = txRes->get<PendingCommitWriteTx>().commitBuilder();
        writeBuffer = &commitBuilder->writeBuffer();
        metadataBuilder = &commitBuilder->metadata();

        view.setChangeDeletions(&writeBuffer->deletedNodes(), &writeBuffer->deletedEdges());
    }

    // Filled for every query, since which statement this one is only becomes known
    // once it is parsed. An ordinary query never reads it.
    NLSystemContext systemContext;
    systemContext.setSystemManager(_sysMan);
    systemContext.setAccessor(&system);
    systemContext.setTransaction(&txRes.value());
    systemContext.setCommitBuilder(commitBuilder);
    systemContext.setGraphName(graphName);

    CypherAST ast(system.getProcedures(), query);
    CypherParser parser(&ast);
    try {
        parser.parse(query);
    } catch (const CompilerException& e) {
        status.setStatus(QueryStatus::Status::PARSE_ERROR);
        status.setMessage(e.what());
        return;
    } catch (const std::exception& e) {
        status.setStatus(QueryStatus::Status::PARSE_ERROR);
        status.setMessage(std::string("Unexpected exception: ") + e.what());
        return;
    } catch (...) {
        status.setStatus(QueryStatus::Status::PARSE_ERROR);
        status.setMessage("Unknown exception occurred");
        return;
    }

    CypherAnalyzer analyzer(&ast, view, parameters);
    try {
        analyzer.analyze();
    } catch (const CompilerException& e) {
        status.setStatus(QueryStatus::Status::ANALYZE_ERROR);
        status.setMessage(e.what());
        return;
    } catch (const std::exception& e) {
        status.setStatus(QueryStatus::Status::ANALYZE_ERROR);
        status.setMessage(std::string("Unexpected exception: ") + e.what());
        return;
    } catch (...) {
        status.setStatus(QueryStatus::Status::ANALYZE_ERROR);
        status.setMessage("Unknown exception occurred");
        return;
    }

    std::optional<ExplainReport> explainReport;
    const ExplainRequest* const explainRequest = ast.getExplainRequest();
    if (explainRequest) {
        explainReport.emplace(explainRequest);

        if (explainRequest->isRequested(ExplainStage::AST)) {
            std::ostringstream tree;
            CypherASTDumper dumper(&ast);
            dumper.dump(tree);

            explainReport->addText(ExplainRequest::getStageName(ExplainStage::AST), tree.str());
        }
    }

    ExplainReport* const explain = explainRequest ? &explainReport.value() : nullptr;

    _compilerContext->prepareForQuery();
    mlir::MLIRContext* const context = _compilerContext->getContext();

    mlir::OpBuilder builder(context);
    mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
    mlir::ModuleOp module = owningModule.get();

    const bool hasPendingWrites = writeBuffer
                                  && (writeBuffer->containsCreates()
                                      || writeBuffer->containsDeletes()
                                      || writeBuffer->containsUpdates());

    const CardinalityEstimation estimation(view);
    const mlir::db::DBPassContext passContext {._estimation = &estimation, ._hasPendingWrites = hasPendingWrites};

    DBProgramGenerator generator(&module, explain, passContext);
    generator.setPassPipeline(_compilerContext->getPassPipeline());
    try {
        generator.generate(&ast);
    } catch (const CompilerException& e) {
        _compilerContext->handleCompileError();
        status.setStatus(QueryStatus::Status::PLAN_ERROR);
        status.setMessage(e.what());
        return;
    } catch (const FatalException& e) {
        _compilerContext->handleCompileError();
        status.setStatus(QueryStatus::Status::PLAN_ERROR);
        status.setMessage(std::string("Unexpected exception: ") + e.what());
        return;
    } catch (const TuringException& e) {
        // The generator rejects unsupported constructs with a plain TuringException:
        // those are deliberate user-input rejections, not internal errors
        _compilerContext->handleCompileError();
        status.setStatus(QueryStatus::Status::PLAN_ERROR);
        status.setMessage(e.what());
        return;
    } catch (const std::exception& e) {
        _compilerContext->handleCompileError();
        status.setStatus(QueryStatus::Status::PLAN_ERROR);
        status.setMessage(std::string("Unexpected exception: ") + e.what());
        return;
    } catch (...) {
        _compilerContext->handleCompileError();
        status.setStatus(QueryStatus::Status::PLAN_ERROR);
        status.setMessage("Unknown exception occurred");
        return;
    }

    ProcedureContext procedureContext;
    procedureContext.setGraph(system.getGraph(graphName));
    procedureContext.setGraphView(&view);
    procedureContext.setTransaction(&txRes.value());
    procedureContext.setProcedures(system.getProcedures());
    procedureContext.setChunkSize(_chunkSize);
    procedureContext.setListBuffer(&_mem->listBuffer());
    procedureContext.setStringBuffer(&_mem->stringBuffer());
    procedureContext.setDataDir(&_sysMan->getConfig()->getDataDir());

    DBDialectInterpreter interpreter(module,
                                     &view,
                                     sink,
                                     _mem,
                                     _chunkSize,
                                     writeBuffer,
                                     metadataBuilder,
                                     &procedureContext,
                                     &systemContext,
                                     parameters);
    try {
        if (explain) {
            interpreter.explain(*explain);
            reportExplain(*explain, context, &view, _mem, sink);
        } else {
            interpreter.run();
        }
    } catch (const CompilerException& e) {
        status.setStatus(QueryStatus::Status::EXEC_ERROR);
        status.setMessage(e.what());
        return;
    } catch (const FatalException& e) {
        status.setStatus(QueryStatus::Status::EXEC_ERROR);
        status.setMessage(std::string("Unexpected exception: ") + e.what());
        return;
    } catch (const TuringException& e) {
        // What a loop reads outside the graph rejects malformed input with a plain
        // TuringException - a CSV record whose fields do not match the file's, say:
        // those are deliberate user-input rejections, not internal errors
        status.setStatus(QueryStatus::Status::EXEC_ERROR);
        status.setMessage(e.what());
        return;
    } catch (const std::exception& e) {
        status.setStatus(QueryStatus::Status::EXEC_ERROR);
        status.setMessage(std::string("Unexpected exception: ") + e.what());
        return;
    } catch (...) {
        status.setStatus(QueryStatus::Status::EXEC_ERROR);
        status.setMessage("Unknown exception occurred");
        return;
    }
}

void QueryInterpreterV3::reportExplain(const ExplainReport& report,
                                       mlir::MLIRContext* context,
                                       const GraphView* view,
                                       LocalMemory* memory,
                                       NLOutputSink* sink) {
    mlir::OpBuilder builder(context);
    mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
    mlir::ModuleOp module = owningModule.get();

    DBProgramGenerator generator(&module);
    generator.generateExplainResult(report);

    DBDialectInterpreter interpreter(module, view, sink, memory);
    interpreter.run();
}
