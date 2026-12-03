#pragma once

#include <stddef.h>
#include <chrono>
#include <span>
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

enum class PlannerRemarkKind {
    Passed,
    Missed,
    Failed,
    Analysis,
};

struct PlannerRemarkArg {
    std::string_view _key;
    std::string_view _value;
};

// What a pass decided about one op, and why. _op is the op as it was printed when the pass
// decided, before any rewrite of it.
struct PlannerRemark {
    PlannerRemarkKind _kind {PlannerRemarkKind::Passed};
    std::string_view _name;
    std::string_view _op;
    std::span<const PlannerRemarkArg> _args;
};

class PlannerObserver {
public:
    virtual ~PlannerObserver();

    virtual void onPassStarted(const PlannerPass& pass);
    virtual void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter);
    virtual void onRemark(const PlannerPass& pass, const PlannerRemark& remark);
};

}
