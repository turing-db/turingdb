#include <stdlib.h>
#include <argparse.hpp>
#include <spdlog/spdlog.h>
#include <string>
#include <unordered_set>

#include "StartCmd.h"
#include "StopCmd.h"
#include "TuringDBVersion.h"

#include "FatalException.h"
#include "TuringException.h"

using namespace db;

int main(int argc, const char** argv) {
    const std::unordered_set<std::string_view> subcommands = {
        "start",
        "stop",
    };

    const std::unordered_set<std::string_view> passthrough = {
        "-h",
        "--help",
        "-v",
        "--version",
        "--json",
    };

    std::vector<const char*> args(argv, argv + argc);

    // If no explicit subcommand or root option was given, fallback to "start"
    const bool skipInject = argc >= 2 && passthrough.contains(argv[1]);

    if (!skipInject && (argc < 2 || !subcommands.contains(argv[1]))) {
        args.insert(args.begin() + 1, "start");
    }

    argparse::ArgumentParser rootParser("turingdb", "1.0", argparse::default_arguments::help);

    std::unique_ptr<StartCmd> startCmd = StartCmd::create();
    std::unique_ptr<StopCmd> stopCmd = StopCmd::create();

    rootParser.add_argument("-v", "--version")
        .default_value(false)
        .help("prints version information and exits")
        .implicit_value(true)
        .nargs(0);

    rootParser.add_argument("--json")
        .default_value(false)
        .help("with --version, prints the version information as JSON")
        .implicit_value(true)
        .nargs(0);

    rootParser.add_subparser(startCmd->getArgParser());
    rootParser.add_subparser(stopCmd->getArgParser());

    std::stringstream ss;
    ss << "\nBy default 'start' is trigged. Options:\n" << startCmd->getArgParser();
    rootParser.add_description("TuringDB - Graph Database Server");
    rootParser.add_epilog(ss.str());

    try {
        rootParser.parse_args(args.size(), args.data());

        const bool versionAsked = rootParser.get<bool>("--version");
        const bool jsonAsked = rootParser.get<bool>("--json");

        if (versionAsked && jsonAsked) {
            TuringDBVersion::printJson(std::cout);
            return EXIT_SUCCESS;
        } else if (versionAsked) {
            TuringDBVersion::printText(std::cout);
            return EXIT_SUCCESS;
        } else if (jsonAsked) {
            throw TuringException("--json is only valid with --version");
        } else if (rootParser.is_subcommand_used("start")) {
            return startCmd->execute();
        } else if (rootParser.is_subcommand_used("stop")) {
            return stopCmd->execute();
        } else {
            // Should never happen since at least 'start' is present
            throw FatalException("No subcommand given.");
        }
    } catch (const std::exception& err) {
        std::cerr << err.what() << std::endl;
        std::cerr << rootParser;
        return EXIT_FAILURE;
    }

    return EXIT_FAILURE;
}
