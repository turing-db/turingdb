#pragma once

#include <stddef.h>
#include <stdint.h>
#include <chrono>
#include <ostream>
#include <string>
#include <string_view>
#include <vector>

#include "PlannerObserver.h"

namespace mlir {
class Operation;
}

namespace mlir::db {
struct DBPassContext;
}

namespace db {

class PlannerReport : public PlannerObserver {
public:
    // A new field may be added at any time; a change to the meaning of a field raises it.
    static constexpr int64_t SCHEMA_VERSION = 1;

    PlannerReport();
    ~PlannerReport() override;

    void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) override;

    void recordSettings(const mlir::db::DBPassContext& context);
    void recordDBModule(mlir::Operation* module);
    void recordNLModule(mlir::Operation* module);

    void write(std::ostream& out) const;

private:
    struct ReportedPass {
        size_t _position {0};
        std::string _name;
        std::chrono::nanoseconds _duration {0};
        bool _changedTheIR {false};
        std::string _ir;
    };

    std::vector<ReportedPass> _passes;
    std::string _dbIR;
    std::string _nlIR;
    bool _hasEstimation {false};
    bool _forcesHashJoin {false};
    bool _usesHashJoin {true};
    bool _hasPendingWrites {false};
};

}
