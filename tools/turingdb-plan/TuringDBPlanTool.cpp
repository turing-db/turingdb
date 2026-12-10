#include <stdlib.h>

#include <charconv>
#include <exception>
#include <system_error>
#include <fstream>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

#include <argparse.hpp>

#include "DBPlannerSettingNames.h"
#include "PlannerReport.h"

#include "PlanTool.h"

#include "Path.h"
#include "TuringException.h"

using namespace db;

namespace {

// Splits a NAME=VALUE cost setting and applies it to the tool.
void applyCostSetting(std::string_view setting, PlanTool& tool) {
    const size_t separator = setting.find('=');
    if (separator == std::string_view::npos) {
        throw TuringException("A cost setting is written NAME=VALUE, not '" + std::string(setting) + "'");
    }

    const std::string_view name = setting.substr(0, separator);
    const std::string_view value = setting.substr(separator + 1);
    const char* const valueEnd = value.data() + value.size();

    double number = 0;
    const std::from_chars_result parsed = std::from_chars(value.data(), valueEnd, number);
    const bool isNumber = parsed.ec == std::errc {} && parsed.ptr == valueEnd;
    if (!isNumber) {
        throw TuringException("The cost setting '" + std::string(name) + "' takes a number, not '" + std::string(value) + "'");
    }

    tool.setCostSetting(name, number);
}

// Applies every option the command line gave to the tool.
void configureTool(const argparse::ArgumentParser& parser, PlanTool& tool) {
    if (parser.is_used("--overrides")) {
        tool.loadOverrides(fs::Path(parser.get<std::string>("--overrides")));
    }

    const std::string hashJoinName = parser.get<std::string>("--hash-join");
    mlir::db::HashJoinMode hashJoinMode = mlir::db::HashJoinMode::COST_BASED;
    if (!mlir::db::PlannerSettingNames::findHashJoinMode(hashJoinName, hashJoinMode)) {
        throw TuringException("The hash join mode is cost_based, always or never, not '" + hashJoinName + "'");
    }
    tool.setHashJoinMode(hashJoinMode);

    for (const size_t position : parser.get<std::vector<size_t>>("--disable-pass")) {
        tool.disablePosition(position);
    }

    if (parser.is_used("--bisect-limit")) {
        tool.setBisectLimit(parser.get<size_t>("--bisect-limit"));
    }

    for (const std::string& setting : parser.get<std::vector<std::string>>("--cost")) {
        applyCostSetting(setting, tool);
    }
}

}

int main(int argc, const char** argv) {
    argparse::ArgumentParser parser("turingdb-plan", "1.0", argparse::default_arguments::help);
    parser.add_description("Plans a Cypher query against a statistics file written by CALL db.dump_stats, "
                           "with no graph loaded, and writes the planner's report as JSON.");

    parser.add_argument("query")
        .help("The Cypher query to plan");

    parser.add_argument("--statistics")
        .metavar("FILE")
        .help("The statistics file to plan against")
        .required();

    parser.add_argument("--overrides")
        .metavar("FILE")
        .help("A JSON file of node counts, edge counts and degree products the planner reads in place of the statistics");

    parser.add_argument("--hash-join")
        .metavar("MODE")
        .help("cost_based, always or never")
        .default_value(std::string("cost_based"));

    parser.add_argument("--disable-pass")
        .metavar("POSITION")
        .help("Skip the pass at this position of the pipeline (repeatable)")
        .append()
        .default_value(std::vector<size_t> {})
        .scan<'u', size_t>();

    parser.add_argument("--bisect-limit")
        .metavar("N")
        .help("Run only the passes at positions 0 to N-1")
        .scan<'u', size_t>();

    parser.add_argument("--cost")
        .metavar("NAME=VALUE")
        .help("Set one field of the cost model (repeatable)")
        .append()
        .default_value(std::vector<std::string> {});

    parser.add_argument("--output")
        .metavar("FILE")
        .help("Write the report to FILE instead of the standard output");

    try {
        parser.parse_args(argc, argv);
    } catch (const std::exception& e) {
        std::cerr << e.what() << "\n";
        std::cerr << parser;
        return EXIT_FAILURE;
    }

    try {
        PlanTool tool(fs::Path(parser.get<std::string>("--statistics")));
        configureTool(parser, tool);

        PlannerReport report;
        tool.plan(parser.get<std::string>("query"), report);

        if (parser.is_used("--output")) {
            const std::string outputPath = parser.get<std::string>("--output");
            std::ofstream output(outputPath);
            if (!output) {
                std::cerr << "Cannot write the report to '" << outputPath << "'\n";
                return EXIT_FAILURE;
            }
            report.write(output);
        } else {
            report.write(std::cout);
        }
    } catch (const std::exception& e) {
        std::cerr << e.what() << "\n";
        return EXIT_FAILURE;
    }

    return EXIT_SUCCESS;
}
