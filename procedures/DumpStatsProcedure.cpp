#include "DumpStatsProcedure.h"

#include "ProcedureContext.h"
#include "ProcedureException.h"
#include "ProcedureNamespace.h"
#include "ProcedureState.h"
#include "ProcUtils.h"
#include "Procedure.h"
#include "TypedProcedure.h"
#include "buffers/StringBuffer.h"
#include "statistics/StatisticsWriter.h"

#include "DataDir.h"
#include "Path.h"

using namespace db;

namespace {

struct Data : public TypedProcedureData<DumpStatsProcedure> {};

}

void DumpStatsProcedure::registerProcedure(ProcedureNamespace* procedureNamespace) {
    Procedure* procedure = createTypedProcedure<Data>("dump_stats");
    procedure->addConstantArgument("path", ProcedureType::STRING_VIEW);
    procedureNamespace->addProcedure(procedure);
}

void DumpStatsProcedure::execute(ProcedureState* procedure) {
    if (procedure->getStep() != ProcedureState::Step::EXECUTE) {
        return;
    }

    Data& data = procedure->data<Data>();
    const ProcedureContext* context = procedure->getContext();

    const std::string_view path = ProcUtils::constArg<types::String::Primitive>(data.getInputColumn(0),
                                                                              "db.dump_stats: the path must be a constant string");

    const fs::Path* dataDir = context->getDataDir();
    if (!dataDir) {
        throw ProcedureException("db.dump_stats: writing a file needs a data directory, which this session has not opened");
    }

    fs::Path resolved;
    fs::DataDir::resolve(resolved, *dataDir, path);

    StatisticsWriter::write(*context->getGraphView(), resolved);

    auto* pathColumn = data.getReturnColumn<0>();
    if (pathColumn) {
        StringBuffer* stringBuffer = context->getStringBuffer();
        pathColumn->clear();
        pathColumn->push_back(stringBuffer->insert(path));
    }

    procedure->finish();
}
