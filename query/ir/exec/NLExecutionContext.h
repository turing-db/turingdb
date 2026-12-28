#pragma once

#include <stddef.h>

#include <memory>

namespace fs {
class Path;
}

namespace vec {
class VectorDatabase;
}

namespace db {

class CommitWriteBuffer;
class GraphView;
class MetadataBuilder;
class NLOutputSink;
class NLPendingEdgeIndex;
class NLSystemContext;
class NLWrittenValues;
class PartDirectory;
class PendingAdjacency;

// When a dependent join keeps the rows its factor makes. A chunk fewer of whose rows than
// _minHitRate bring a key an earlier row brought, in it or an earlier chunk, keeps none, and runs
// the factor's body over its own rows. A chunk whose rows, keys or values would take the table past
// _maxTableBytes keeps none either, and from then on only a chunk whose keys the table holds is kept.
// Tests set both to force either path.
struct NLDependentJoinSettings {
    double _minHitRate {0.1};
    size_t _maxTableBytes {size_t {1} << 30};
};

// What every handler of a running NLProgram reads the world through: the graph it runs
// against, where its rows go, and the change it writes into.
class NLExecutionContext {
public:
    NLExecutionContext(const GraphView* view,
                       NLOutputSink* sink,
                       size_t chunkSize,
                       CommitWriteBuffer* writeBuffer = nullptr,
                       const NLSystemContext* system = nullptr,
                       MetadataBuilder* metadataBuilder = nullptr);
    ~NLExecutionContext();

    const GraphView* getView() const { return _view; }
    NLOutputSink* getSink() const { return _sink; }
    size_t getChunkSize() const { return _chunkSize; }
    CommitWriteBuffer* getWriteBuffer() const { return _writeBuffer; }

    MetadataBuilder* getMetadataBuilder() const { return _metadataBuilder; }

    // The server-level facilities the system commands reach for. Every query the server
    // runs carries one, ordinary reads included; it is null only for a caller that hands
    // the interpreter none, as the IR tests do.
    const NLSystemContext* getSystem() const { return _system; }

    // The vector indexes a search reads, borrowed from the session's accessor. They are
    // the one store outside the graph an ordinary query reaches, so - unlike the rest of
    // the system context - a dataflow loop reads them; null when the session opened no
    // accessor, which the search reports as a user-facing error.
    vec::VectorDatabase* getVectorDatabase() const;

    // The directory a file the query names is resolved against - the one place outside
    // the graph a dataflow loop reads from. Null for a session that opened no system
    // manager, which the load reports as a user-facing error.
    const fs::Path* getDataDir() const;

    // What the change has written so far, as a read later in the same program sees it
    NLWrittenValues& getWrittenValues() const { return *_writtenValues; }

    // The edges of that, under the node each hangs off, so every hop of a program indexes
    // the write buffer once between them
    NLPendingEdgeIndex& getPendingEdges() const { return *_pendingEdges; }

    // The same edges in the shape a traversal reads a data part in, so a walk nested in
    // another loop indexes the write buffer once for the program rather than once per chunk
    PendingAdjacency& getPendingAdjacency() const { return *_pendingAdjacency; }

    // The data parts of the view, built on the first request, so the walks of a program look
    // nodes up in one directory rather than one per chunk
    const PartDirectory* getPartDirectory();

    const NLDependentJoinSettings& getDependentJoinSettings() const { return _dependentJoinSettings; }
    void setDependentJoinSettings(const NLDependentJoinSettings& settings) { _dependentJoinSettings = settings; }

private:
    const GraphView* _view {nullptr};
    NLOutputSink* _sink {nullptr};
    size_t _chunkSize {0};
    CommitWriteBuffer* _writeBuffer {nullptr};
    const NLSystemContext* _system {nullptr};
    MetadataBuilder* _metadataBuilder {nullptr};
    std::unique_ptr<NLWrittenValues> _writtenValues;
    std::unique_ptr<NLPendingEdgeIndex> _pendingEdges;
    std::unique_ptr<PendingAdjacency> _pendingAdjacency;
    std::unique_ptr<PartDirectory> _partDirectory;
    NLDependentJoinSettings _dependentJoinSettings;
};

}
