#pragma once

#include <stddef.h>
#include <memory>

namespace mlir {
class MLIRContext;
}

namespace db {

class DBPassPipeline;
class IRContext;

class CompilerContext {
public:
    CompilerContext();
    ~CompilerContext();

    void prepareForQuery();
    void handleCompileError();

    mlir::MLIRContext* getContext();
    DBPassPipeline* getPassPipeline() { return _passPipeline.get(); }

private:
    std::unique_ptr<IRContext> _context;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    size_t _preparedQueries {0};
    bool _needsRebuild {false};
};

}
