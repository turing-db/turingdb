#include "NestedFactorsProgram.h"

using namespace turing::test;

void turing::test::writeNestedFactorsProgram(size_t depth, std::string& program) {
    const std::string nodes = "!db.column<!storage.node_id>";

    program = "func.func @main() {\n"
              "  %f0 = db.dependent_factor {\n"
              "  ^bb0(%k: " + nodes + "):\n"
              "    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (" + nodes + ") -> (" + nodes + ", !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, " + nodes + ")\n"
              "    db.yield %s, %m : " + nodes + ", " + nodes + "\n"
              "  }\n";

    for (size_t level = 1; level <= depth; level++) {
        const std::string inner = "%f" + std::to_string(level - 1);
        program += "  %f" + std::to_string(level) + " = db.dependent_factor {\n"
                   "  ^bb0(%k: " + nodes + "):\n"
                   "    %k1, %m1 = db.dependent_join(" + inner + ", %k, {}) : (!db.dependent_factor, " + nodes + ") -> (" + nodes + ", " + nodes + ")\n"
                   "    %k2, %m2, %kc = db.dependent_join(" + inner + ", %m1, {%k1}) : (!db.dependent_factor, " + nodes + ", " + nodes + ") -> (" + nodes + ", " + nodes + ", " + nodes + ")\n"
                   "    db.yield %kc, %m2 : " + nodes + ", " + nodes + "\n"
                   "  }\n";
    }

    program += "  %p = db.scan_nodes() : " + nodes + "\n"
               "  %top, %m = db.dependent_join(%f" + std::to_string(depth) + ", %p, {}) : (!db.dependent_factor, " + nodes + ") -> (" + nodes + ", " + nodes + ")\n"
               "  db.output(%top, %m) names [\"p\", \"m\"] : " + nodes + ", " + nodes + "\n"
               "  return\n"
               "}\n";
}
