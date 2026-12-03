#include "PlanTool.h"

#include <math.h>
#include <stdint.h>

#include <span>
#include <variant>

#include <spdlog/fmt/fmt.h>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/OwningOpRef.h"

#include "statistics/StatisticsLoader.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"
#include "CypherAST.h"
#include "CypherAnalyzer.h"
#include "CypherParser.h"
#include "DBLowering.h"
#include "DBPlannerSettingNames.h"
#include "DBProgramGenerator.h"
#include "PlannerReport.h"

#include "PlanOverridesReader.h"

#include "TuringException.h"

using namespace db;

namespace {

using DoubleCostMember = double mlir::db::CostModelSettings::*;
using CountCostMember = size_t mlir::db::CostModelSettings::*;

void setCostField(const mlir::db::CostModelField& field, double value, mlir::db::CostModelSettings& costModel) {
    const DoubleCostMember* doubleMember = std::get_if<DoubleCostMember>(&field._member);
    if (doubleMember) {
        const bool isPositive = isfinite(value) && value > 0;
        if (!isPositive) {
            throw TuringException(fmt::format("The cost setting '{}' takes a finite positive number, not {}", field._name, value));
        }

        costModel.*(*doubleMember) = value;
        return;
    }

    const bool isCount = value >= 0 && value < static_cast<double>(SIZE_MAX) && floor(value) == value;
    if (!isCount) {
        throw TuringException(fmt::format("The cost setting '{}' takes a non-negative integer, not {}", field._name, value));
    }

    const CountCostMember countMember = std::get<CountCostMember>(field._member);
    costModel.*countMember = static_cast<size_t>(value);
}

}

PlanTool::PlanTool(const fs::Path& statisticsPath)
    : _commit(CommitHash::head())
{
    StatisticsLoader::load(statisticsPath, _commit.metadata(), _commit.statistics());
}

PlanTool::~PlanTool() {
}

void PlanTool::setHashJoinMode(mlir::db::HashJoinMode mode) {
    _settings._hashJoinMode = mode;
}

void PlanTool::setCostSetting(std::string_view name, double value) {
    const std::span<const mlir::db::CostModelField> fields = mlir::db::PlannerSettingNames::getCostModelFields();
    for (const mlir::db::CostModelField& field : fields) {
        if (field._name == name) {
            setCostField(field, value, _settings._costModel);
            return;
        }
    }

    throw TuringException(fmt::format("There is no cost setting '{}'", name));
}

void PlanTool::disablePosition(size_t position) {
    _passSelection.disablePosition(position);
}

void PlanTool::setBisectLimit(size_t limit) {
    _passSelection.setBisectLimit(limit);
}

void PlanTool::loadOverrides(const fs::Path& path) {
    CardinalityOverrides overrides;
    PlanOverridesReader::read(path, _commit.metadata(), overrides);

    _overrides = overrides;
}

void PlanTool::plan(std::string_view query, PlannerReport& report) {
    const GraphView view(&_commit);
    const CardinalityEstimation estimation(view, _overrides);

    CypherAST ast(nullptr, query);
    CypherParser parser(&ast);
    parser.parse(query);

    CypherAnalyzer analyzer(&ast, view);
    analyzer.analyze();

    _compilerContext.prepareForQuery();
    mlir::MLIRContext* const context = _compilerContext.getContext();

    mlir::OpBuilder builder(context);
    mlir::OwningOpRef<mlir::ModuleOp> dbModule = mlir::ModuleOp::create(builder.getUnknownLoc());
    mlir::ModuleOp module = dbModule.get();

    const mlir::db::DBPassContext passContext {
        ._estimation = &estimation,
        ._observer = &report,
        ._settings = _settings,
    };
    report.recordSettings(passContext);
    report.recordPassSelection(_passSelection);
    report.recordOverrides(_overrides, view.metadata());

    DBProgramGenerator generator(&module, nullptr, passContext);
    generator.setPassPipeline(_compilerContext.getPassPipeline());
    generator.setPassSelection(_passSelection);
    try {
        generator.generate(&ast);
    } catch (...) {
        _compilerContext.handleCompileError();
        throw;
    }
    report.recordDBModule(module);

    const mlir::func::FuncOp dbFunction = module.lookupSymbol<mlir::func::FuncOp>("main");
    mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(builder.getUnknownLoc());
    DBLowering lowering(context, &view);
    lowering.lower(dbFunction, *nlModule);
    report.recordNLModule(*nlModule);
}
