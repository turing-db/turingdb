#pragma once

#include <stddef.h>
#include <memory>
#include <string_view>
#include <vector>

#include "mlir/IR/BuiltinOps.h"
#include "mlir/Pass/PassManager.h"

#include "DBPasses.h"

namespace mlir::db {
class DBPlannerInstrumentation;
}

namespace db {

class DBPassSelection;

class DBPassPipeline {
public:
    explicit DBPassPipeline(mlir::MLIRContext* context);
    ~DBPassPipeline();

    void run(mlir::ModuleOp module,
             const mlir::db::DBPassContext& passContext,
             const DBPassSelection& selection);

    const mlir::db::DBPassContext& getPassContext() const { return _passContext; }

    static size_t getPassCount();
    static void fillPassNames(std::vector<std::string_view>& passNames);
    static std::unique_ptr<mlir::Pass> createPass(size_t passIndex, const mlir::db::DBPassContext* passContext);

private:
    mlir::db::DBPassContext _passContext;
    mlir::PassManager _passManager;
    mlir::db::DBPlannerInstrumentation* _instrumentation {nullptr};

    void runPassManager(mlir::PassManager& passManager,
                        mlir::db::DBPlannerInstrumentation* instrumentation,
                        mlir::ModuleOp module,
                        const mlir::db::DBPassContext& passContext);
};

}
