#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "Graph.h"
#include "IRContext.h"
#include "SimpleGraph.h"
#include "iterators/ChunkConfig.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "DBDialect.h"
#include "DBLowering.h"
#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLInterpreter.h"
#include "StorageDialect.h"

#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// MATCH (n)-->(m) RETURN n, m, m.name
const char* const hopChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%m, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%s, %m, %name) names ["n", "m", "name"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

const char* const hopJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %name = db.get_node_properties(%m, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    db.yield %s, %m, %name : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %k, %m, %name = db.dependent_join(%f, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)
  db.output(%k, %m, %name) names ["n", "m", "name"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// MATCH (n)-->(m)<--(o) RETURN n, m, o: the second hop runs from m, which many rows share
const char* const sharedTargetChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %o, %e2, %t2, %m2, %s2 = db.get_in_edges(%m, {%s}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%s2, %m2, %o) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

const char* const sharedTargetJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %o, %e2, %t2, %m2 = db.get_in_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    db.yield %m2, %o : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %m2, %o, %s2 = db.dependent_join(%f, %m, {%s}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%s2, %m2, %o) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (n)-->(m) WHERE m.isFrench RETURN n, n.name, m
const char* const filterChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %nname = db.get_node_properties(%n, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %s, %e, %t, %m, %nname2 = db.get_out_edges(%n, {%nname}) : (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)
  %french = db.get_node_properties(%m, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %kept:3 = db.filter(%french, {%s, %nname2, %m}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>)
  db.output(%kept#0, %kept#1, %kept#2) names ["n", "name", "m"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>
  return
}
)mlir";

const char* const filterJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %french = db.get_node_properties(%m, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
    %kept:2 = db.filter(%french, {%s, %m}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    db.yield %kept#0, %kept#1 : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %nname = db.get_node_properties(%n, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %k, %m, %nname2 = db.dependent_join(%f, %n, {%nname}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)
  db.output(%k, %nname2, %m) names ["n", "name", "m"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (n)-->(m) WITH n, m, n.name AS x MATCH (m)-->(o) WHERE o.name <> x RETURN n, m, o: the
// second hop's key is m with x, and its factor drops the rows the two keys together reject
const char* const twoColumnKeyChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %x = db.get_node_properties(%s, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %m2, %e2, %t2, %o, %s2, %x2 = db.get_out_edges(%m, {%s, %x}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)
  %oname = db.get_node_properties(%o, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %other = db.neq %oname, %x2 : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.string>>) -> !db.column<!storage.bool>
  %kept:3 = db.filter(%other, {%s2, %m2, %o}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%kept#0, %kept#1, %kept#2) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

const char* const twoColumnKeyJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%km: !db.column<!storage.node_id>, %kx: !db.column<!storage.nullable<!storage.string>>):
    %m2, %e2, %t2, %o, %x2 = db.get_out_edges(%km, {%kx}) : (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)
    %oname = db.get_node_properties(%o, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    %other = db.neq %oname, %x2 : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.string>>) -> !db.column<!storage.bool>
    %kept:3 = db.filter(%other, {%m2, %x2, %o}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>)
    db.yield %kept#0, %kept#1, %kept#2 : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %x = db.get_node_properties(%s, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %m2, %x2, %o, %s2 = db.dependent_join(%f, %m, %x, {%s}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%s2, %m2, %o) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (n)-->(m)-->(o) RETURN n, m, o: both hops walk the out-edges of a node, so one
// factor serves the two joins
const char* const twoHopsChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %m2, %e2, %t2, %o, %s2 = db.get_out_edges(%m, {%s}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%s2, %m2, %o) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

const char* const twoHopsJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    db.yield %s, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %m = db.dependent_join(%f, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %m2, %o, %s2 = db.dependent_join(%f, %m, {%s}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%s2, %m2, %o) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (n) WHERE n.isFrench RETURN n, n.name: a factor that keeps or drops its key alone
const char* const semiJoinChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %name = db.get_node_properties(%n, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %french = db.get_node_properties(%n, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %kept:2 = db.filter(%french, {%n, %name}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)
  db.output(%kept#0, %kept#1) names ["n", "name"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

const char* const semiJoinJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %french = db.get_node_properties(%k, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
    %kept = db.filter(%french, {%k}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
    db.yield %kept : !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %name = db.get_node_properties(%n, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %k, %name2 = db.dependent_join(%f, %n, {%name}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>)
  db.output(%k, %name2) names ["n", "name"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// MATCH (n)-->(m) RETURN n, m LIMIT 5
const char* const limitChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ls, %lm = db.limit(%s, %m) count 5 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%ls, %lm) names ["n", "m"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

const char* const limitJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    db.yield %s, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %k, %m = db.dependent_join(%f, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %lk, %lm = db.limit(%k, %m) count 5 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%lk, %lm) names ["n", "m"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (n)-->(m)-->(o) RETURN n, m, o
const char* const twoHopChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %t2, %o, %n2 = db.get_out_edges(%m, {%s}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%n2, %s2, %o) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// The second hop in a factor whose body joins its key to the first hop's factor
const char* const nestedJoin = R"mlir(
func.func @main() {
  %a = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %s, %e, %t, %m = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    db.yield %s, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %b = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k2, %m = db.dependent_join(%a, %k, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    %s, %e, %t, %o, %k3 = db.get_out_edges(%m, {%k2}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
    db.yield %k3, %s, %o : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %k, %m, %o = db.dependent_join(%b, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%k, %m, %o) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// nestedJoin with the factor the body joins defined in that body
const char* const nestedFactor = R"mlir(
func.func @main() {
  %b = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %a = db.dependent_factor {
    ^bb0(%ka: !db.column<!storage.node_id>):
      %s, %e, %t, %m = db.get_out_edges(%ka, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
      db.yield %s, %m : !db.column<!storage.node_id>, !db.column<!storage.node_id>
    }
    %k2, %m = db.dependent_join(%a, %k, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    %s, %e, %t, %o, %k3 = db.get_out_edges(%m, {%k2}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
    db.yield %k3, %s, %o : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %k, %m, %o = db.dependent_join(%b, %n, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%k, %m, %o) names ["n", "m", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (n) RETURN n, 41 + 1: a key that is a constant, laid out over the rows reaching the join
const char* const constantKeyChain = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %c = db.constant(41 : i64)
  %one = db.constant(1 : i64)
  %sum = db.add %c, %one : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
  db.output(%n, %c, %sum) names ["n", "c", "sum"] : !db.column<!storage.node_id>, !db.column<i64>, !db.column<i64>
  return
}
)mlir";

const char* const constantKeyJoin = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<i64>):
    %one = db.constant(1 : i64)
    %sum = db.add %k, %one : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
    db.yield %k, %sum : !db.column<i64>, !db.column<i64>
  }
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %c = db.constant(41 : i64)
  %k, %sum, %n2 = db.dependent_join(%f, %c, {%n}) : (!db.dependent_factor, !db.column<i64>, !db.column<!storage.node_id>) -> (!db.column<i64>, !db.column<i64>, !db.column<!storage.node_id>)
  db.output(%n2, %k, %sum) names ["n", "c", "sum"] : !db.column<!storage.node_id>, !db.column<i64>, !db.column<i64>
  return
}
)mlir";

}

// db.dependent_join against the chain of ops it stands for. Each join is written beside the
// program without it, and the two must return the same rows in the same order: the input
// rows in theirs, and for each, the factor's rows in the order the factor made them.
class DependentJoinTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void runProgram(const char* programText, size_t chunkSize, RowSink& sink) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();

        IRContext context;
        context.getOrLoadDialect<mlir::func::FuncDialect>();
        context.getOrLoadDialect<mlir::storage::Storage>();
        context.getOrLoadDialect<mlir::db::DB>();
        context.getOrLoadDialect<mlir::nl::NL>();

        const mlir::ParserConfig parserConfig(&context);
        mlir::OwningOpRef<mlir::ModuleOp> dbModule = mlir::parseSourceString<mlir::ModuleOp>(programText, parserConfig);
        ASSERT_TRUE(dbModule);

        const mlir::func::FuncOp dbFunction = dbModule->lookupSymbol<mlir::func::FuncOp>("main");
        ASSERT_TRUE(dbFunction);

        mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(mlir::UnknownLoc::get(&context));
        DBLowering lowering(&context, &view);
        lowering.lower(dbFunction, *nlModule);

        LocalMemory memory;
        NLInterpreter interpreter(*nlModule, &view, &sink, &memory, chunkSize);
        interpreter.run();
    }

    // At one row per chunk the chain hands its rows on input row by input row, the order the
    // join keeps at any size. A larger chunk lets a hop of the chain hand on the edges of a
    // data part for every row of the chunk before the next part's, so there the two hold the
    // same rows, not in the same order.
    void expectSameRows(const char* chain, const char* join) {
        for (const size_t chunkSize : _chunkSizes) {
            RowSink chainSink;
            runProgram(chain, chunkSize, chainSink);

            RowSink joinSink;
            runProgram(join, chunkSize, joinSink);

            EXPECT_FALSE(chainSink.rows().empty()) << "at chunk size " << chunkSize;
            if (chunkSize == 1) {
                EXPECT_EQ(joinSink.rows(), chainSink.rows()) << "at chunk size " << chunkSize;
            } else {
                EXPECT_EQ(sorted(joinSink.rows()), sorted(chainSink.rows())) << "at chunk size " << chunkSize;
            }
        }
    }

    static Rows sorted(const Rows& rows) {
        Rows sortedRows = rows;
        std::ranges::sort(sortedRows);
        return sortedRows;
    }

    const std::vector<size_t> _chunkSizes {1, 7, ChunkConfig::CHUNK_SIZE};

    std::unique_ptr<Graph> _graph;
};

TEST_F(DependentJoinTest, joinsEachNodeToItsOutEdges) {
    expectSameRows(hopChain, hopJoin);
}

TEST_F(DependentJoinTest, joinsRowsSharingAKeyToOneRunOfRows) {
    expectSameRows(sharedTargetChain, sharedTargetJoin);
}

TEST_F(DependentJoinTest, dropsTheRowsTheFactorFilters) {
    expectSameRows(filterChain, filterJoin);
}

TEST_F(DependentJoinTest, keysOnTwoColumns) {
    expectSameRows(twoColumnKeyChain, twoColumnKeyJoin);
}

TEST_F(DependentJoinTest, sharesOneFactorBetweenTwoJoins) {
    expectSameRows(twoHopsChain, twoHopsJoin);
}

TEST_F(DependentJoinTest, keepsTheRowsOfAKeyTheFactorKeeps) {
    expectSameRows(semiJoinChain, semiJoinJoin);
}

TEST_F(DependentJoinTest, stopsAtALimit) {
    expectSameRows(limitChain, limitJoin);
}

TEST_F(DependentJoinTest, laysOutAConstantKey) {
    expectSameRows(constantKeyChain, constantKeyJoin);
}

TEST_F(DependentJoinTest, joinsAFactorInsideTheBodyOfAnother) {
    expectSameRows(twoHopChain, nestedJoin);
}

TEST_F(DependentJoinTest, joinsAFactorDefinedInTheBodyOfAnother) {
    expectSameRows(twoHopChain, nestedFactor);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
