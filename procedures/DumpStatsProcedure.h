#pragma once

#include <array>
#include <string_view>
#include <tuple>

#include "columns/ColumnVector.h"
#include "metadata/PropertyType.h"

namespace db {

class ProcedureState;
class ProcedureNamespace;

struct DumpStatsProcedure {
    static void execute(ProcedureState* procedure);
    static void registerProcedure(ProcedureNamespace* procedureNamespace);

    using Returns = std::tuple<
        ColumnVector<types::String::Primitive>
    >;

    static constexpr size_t numReturns = std::tuple_size_v<Returns>;
    using ReturnNames = std::array<std::string_view, numReturns>;
    static constexpr ReturnNames _returnNames {
        "path",
    };
};

}
