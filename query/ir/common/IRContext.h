#pragma once

#include "mlir/IR/MLIRContext.h"

namespace db {

class IRContext : public mlir::MLIRContext {
public:
    IRContext();
    ~IRContext();
};

}
