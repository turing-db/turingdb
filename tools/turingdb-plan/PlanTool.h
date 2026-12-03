#pragma once

#include <stddef.h>
#include <string_view>

#include "versioning/CommitData.h"

#include "CardinalityOverrides.h"
#include "CompilerContext.h"
#include "DBPassSelection.h"
#include "DBPasses.h"

#include "Path.h"

namespace db {

class PlannerReport;

// Plans a query against the schema and the statistics of a file CALL db.dump_stats wrote,
// with no graph loaded. The file fills a commit that holds no datapart.
class PlanTool {
public:
    explicit PlanTool(const fs::Path& statisticsPath);
    ~PlanTool();

    void setHashJoinMode(mlir::db::HashJoinMode mode);
    void setCostSetting(std::string_view name, double value);
    void disablePosition(size_t position);
    void setBisectLimit(size_t limit);
    void loadOverrides(const fs::Path& path);

    void plan(std::string_view query, PlannerReport& report);

private:
    CommitData _commit;
    CardinalityOverrides _overrides;
    mlir::db::PlannerSettings _settings;
    DBPassSelection _passSelection;
    CompilerContext _compilerContext;
};

}
