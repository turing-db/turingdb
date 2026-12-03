#pragma once

#include <stddef.h>
#include <chrono>
#include <string_view>

namespace mlir {
class Operation;
}

namespace db {

struct PlannerPass {
    size_t _position {0};
    std::string_view _name;
    mlir::Operation* _module {nullptr};
};

class PlannerObserver {
public:
    virtual ~PlannerObserver();

    virtual void onPassStarted(const PlannerPass& pass);
    virtual void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter);
};

}
