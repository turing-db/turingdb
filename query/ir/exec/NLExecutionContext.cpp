#include "NLExecutionContext.h"

#include "SystemAccessor.h"
#include "SystemManager.h"
#include "TuringConfig.h"
#include "VectorDatabase.h"

#include "iterators/PartDirectory.h"
#include "versioning/CommitWriteBuffer.h"
#include "versioning/PendingAdjacency.h"

#include "NLPendingEdges.h"
#include "NLSystemContext.h"
#include "NLWrittenValues.h"

using namespace db;

NLExecutionContext::NLExecutionContext(const GraphView* view,
                                       NLOutputSink* sink,
                                       size_t chunkSize,
                                       CommitWriteBuffer* writeBuffer,
                                       const NLSystemContext* system,
                                       MetadataBuilder* metadataBuilder)
    : _view(view),
    _sink(sink),
    _chunkSize(chunkSize),
    _writeBuffer(writeBuffer),
    _system(system),
    _metadataBuilder(metadataBuilder),
    _writtenValues(std::make_unique<NLWrittenValues>()),
    _pendingEdges(std::make_unique<NLPendingEdgeIndex>()),
    _pendingAdjacency(std::make_unique<PendingAdjacency>())
{
}

NLExecutionContext::~NLExecutionContext() {
}

const PartDirectory* NLExecutionContext::getPartDirectory() {
    if (!_partDirectory) {
        _partDirectory = std::make_unique<PartDirectory>(*_view);
    }

    return _partDirectory.get();
}

vec::VectorDatabase* NLExecutionContext::getVectorDatabase() const {
    SystemAccessor* const accessor = _system ? _system->getAccessor() : nullptr;

    return accessor ? accessor->getVectorDatabase() : nullptr;
}

const fs::Path* NLExecutionContext::getDataDir() const {
    const SystemManager* const manager = _system ? _system->getSystemManager() : nullptr;
    if (!manager) {
        return nullptr;
    }

    return &manager->getConfig()->getDataDir();
}
