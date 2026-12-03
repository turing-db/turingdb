#include "TuringDBVersion.h"

#include <ostream>

#include <nlohmann/json.hpp>

#include "BuildInfo.h"
#include "DateTimeFmt.h"
#include "dump/DumpConfig.h"

using namespace db;

void TuringDBVersion::printText(std::ostream& out) {
    out << "TuringDB - " << HEAD_COMMIT_STRING << " - " << formatUnixTime(BUILD_TIMESTAMP) << "\n\n";
}

void TuringDBVersion::printJson(std::ostream& out) {
    const nlohmann::json version = {
        {"commit", HEAD_COMMIT_STRING},
        {"dump_window", {
            {"oldest", DumpConfig::UP_TO_DATE_VERSION},
            {"newest", DumpConfig::VERSION},
        }},
    };

    out << version.dump() << '\n';
}
