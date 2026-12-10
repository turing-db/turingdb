#include "IRContext.h"

using namespace db;

IRContext::IRContext()
    : mlir::MLIRContext(mlir::MLIRContext::Threading::DISABLED)
{
}

IRContext::~IRContext() {
}
