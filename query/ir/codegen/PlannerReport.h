#pragma once

#include <stddef.h>
#include <stdint.h>
#include <chrono>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <vector>

#include "DBPassSelection.h"
#include "DBPasses.h"
#include "PlannerObserver.h"

namespace db {

class CardinalityOverrides;
class GraphMetadata;

class PlannerReport : public PlannerObserver {
public:
    // A new field may be added at any time; a change to the meaning of a field raises it.
    static constexpr int64_t SCHEMA_VERSION = 1;

    PlannerReport();
    ~PlannerReport() override;

    void onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) override;

    void recordSettings(const mlir::db::DBPassContext& context);
    void recordPassSelection(const DBPassSelection& selection);
    void recordOverrides(const CardinalityOverrides& overrides, const GraphMetadata& metadata);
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

    struct ReportedNodeOverride {
        std::vector<std::string> _labels;
        size_t _count {0};
    };

    struct ReportedEdgeOverride {
        std::vector<std::string> _source;
        std::optional<std::string> _edgeType;
        std::vector<std::string> _target;
        size_t _count {0};
    };

    struct ReportedDegree {
        std::optional<std::vector<std::string>> _edgeTypes;
        bool _isOut {true};

        auto operator<=>(const ReportedDegree& other) const = default;
    };

    struct ReportedDegreeProductOverride {
        std::vector<std::string> _labels;
        ReportedDegree _first;
        ReportedDegree _second;
        size_t _count {0};
    };

    std::vector<ReportedPass> _passes;
    std::string _dbIR;
    std::string _nlIR;
    bool _hasEstimation {false};
    bool _hasPendingWrites {false};
    mlir::db::PlannerSettings _plannerSettings;
    DBPassSelection _passSelection;
    std::vector<ReportedNodeOverride> _nodeOverrides;
    std::vector<ReportedEdgeOverride> _edgeOverrides;
    std::vector<ReportedDegreeProductOverride> _degreeProductOverrides;
};

}
