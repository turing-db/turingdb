#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"
#include "llvm/Support/raw_ostream.h"

#include "Graph.h"
#include "IRContext.h"
#include "JobSystem.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

#include "DBDialect.h"
#include "DBLowering.h"
#include "LocalMemory.h"
#include "NLDialect.h"
#include "NLExecutionContext.h"
#include "NLInterpreter.h"
#include "StorageDialect.h"

#include "HeapSamplingSink.h"
#include "IRTestRows.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t STATION_COUNT = 2000;
constexpr size_t DEPARTURE_COUNT = 100;
constexpr size_t DAY_COUNT = 10;
constexpr size_t MEGABYTE = 1024 * 1024;

// MATCH (s:Station)-->(d) RETURN s, d.minute, each station joined to its departures
constexpr std::string_view DEPARTURES_CHAIN = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %s1, %e, %t, %d = db.get_out_edges(%s, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %minute = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %LIMIT_CHAIN%
  return
}
)mlir";

constexpr std::string_view DEPARTURES_JOIN = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %minute = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %k1, %minute : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  }
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %s1, %minute = db.dependent_join(%f, %s, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  %LIMIT_JOIN%
  return
}
)mlir";

// MATCH (s:Station), (:Day) MATCH (s)-->(d) RETURN s, d.minute: each station comes 10 times in a
// row, once per day
constexpr std::string_view DAILY_DEPARTURES_JOIN = R"mlir(
func.func @main() {
  %f = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %minute = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %k1, %minute : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  }
  %sd:2 = db.cross_product factor {
    %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
    db.yield %s : !db.column<!storage.node_id>
  } factor {
    %day = db.scan_nodes_by_label(["Day"]) : !db.column<!storage.node_id>
    db.yield %day : !db.column<!storage.node_id>
  }
  %s1, %minute, %day1 = db.dependent_join(%f, %sd#0, {%sd#1}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>)
  db.output(%s1, %minute) names ["s", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

constexpr std::string_view OUTPUT = R"mlir(db.output(%s1, %minute) names ["s", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)mlir";

constexpr std::string_view COLLECTED_OUTPUT = R"mlir(%gs, %minutes = db.collect(%s1, %minute) keys 1 : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.list<!storage.nullable<i64>>>)
  db.output(%gs, %minutes) names ["s", "minutes"] : !db.column<!storage.node_id>, !db.column<!storage.list<!storage.nullable<i64>>>)mlir";

constexpr std::string_view LIMITED_OUTPUT = R"mlir(%ls, %lm = db.limit(%s1, %minute) count 150 : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%ls, %lm) names ["s", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)mlir";

// MATCH (s:Station)-->(d) RETURN s, d, d.minute + d.minute + ..., through a join with each
// station's departures, then a join with each departure's minute, carrying the station
constexpr std::string_view TWO_JOINS_CHAIN = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %st, %e, %t, %d = db.get_out_edges(%s, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %m = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %a0 = db.add %m, %m : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
%ADDS%
%END%
  return
}
)mlir";

constexpr std::string_view TWO_JOINS = R"mlir(
func.func @main() {
  %departures = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    db.yield %k1, %d : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %minutes = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %minute = db.get_node_properties(%k, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %k, %minute : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  }
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %s1, %d0 = db.dependent_join(%departures, %s, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %d, %m, %st = db.dependent_join(%minutes, %d0, {%s1}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>)
  %a0 = db.add %m, %m : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
%ADDS%
%END%
  return
}
)mlir";

// MATCH p = (s:Station)-->(d) RETURN s, relationships(p), d.minute + d.minute + ..., the walk's
// handle carried through a join with each departure's minute
constexpr std::string_view WALK_CHAIN = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %st, %d, %p = db.explore_paths(%s, {}) forward hops 1 to 1 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %m = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %a0 = db.add %m, %m : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
%ADDS%
  %edges = db.expand_path(%p, %st) kind edges : (!db.column<!storage.path_ref>, !db.column<!storage.node_id>) -> !db.column<!storage.list<!storage.edge_id>>
  db.output(%st, %edges, %LAST%) names ["s", "edges", "total"] : !db.column<!storage.node_id>, !db.column<!storage.list<!storage.edge_id>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

constexpr std::string_view WALK_JOIN = R"mlir(
func.func @main() {
  %minutes = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %minute = db.get_node_properties(%k, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %k, %minute : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  }
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %ws, %wd, %wp = db.explore_paths(%s, {}) forward hops 1 to 1 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %d, %m, %st, %p = db.dependent_join(%minutes, %wd, {%ws, %wp}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %a0 = db.add %m, %m : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
%ADDS%
  %edges = db.expand_path(%p, %st) kind edges : (!db.column<!storage.path_ref>, !db.column<!storage.node_id>) -> !db.column<!storage.list<!storage.edge_id>>
  db.output(%st, %edges, %LAST%) names ["s", "edges", "total"] : !db.column<!storage.node_id>, !db.column<!storage.list<!storage.edge_id>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// MATCH p = (s:Station)-->(d), (:Depot) RETURN s, relationships(p), d.minute: the walk and the
// join with each departure's minute inside a factor of a product, whose yield its driver lowers
constexpr std::string_view WALK_IN_A_FACTOR_CHAIN = R"mlir(
func.func @main() {
  %r:4 = db.cross_product factor {
    %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
    %st, %d, %p = db.explore_paths(%s, {}) forward hops 1 to 1 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
    %m = db.get_node_properties(%d, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %edges = db.expand_path(%p, %st) kind edges : (!db.column<!storage.path_ref>, !db.column<!storage.node_id>) -> !db.column<!storage.list<!storage.edge_id>>
    db.yield %st, %edges, %m : !db.column<!storage.node_id>, !db.column<!storage.list<!storage.edge_id>>, !db.column<!storage.nullable<i64>>
  } factor {
    %depot = db.scan_nodes_by_label(["Depot"]) : !db.column<!storage.node_id>
    db.yield %depot : !db.column<!storage.node_id>
  }
  db.output(%r#0, %r#1, %r#2) names ["s", "edges", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.list<!storage.edge_id>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

constexpr std::string_view WALK_IN_A_FACTOR_JOIN = R"mlir(
func.func @main() {
  %minutes = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %minute = db.get_node_properties(%k, "minute") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.yield %k, %minute : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  }
  %r:4 = db.cross_product factor {
    %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
    %ws, %wd, %wp = db.explore_paths(%s, {}) forward hops 1 to 1 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
    %d, %m, %st, %p = db.dependent_join(%minutes, %wd, {%ws, %wp}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
    %edges = db.expand_path(%p, %st) kind edges : (!db.column<!storage.path_ref>, !db.column<!storage.node_id>) -> !db.column<!storage.list<!storage.edge_id>>
    db.yield %st, %edges, %m : !db.column<!storage.node_id>, !db.column<!storage.list<!storage.edge_id>>, !db.column<!storage.nullable<i64>>
  } factor {
    %depot = db.scan_nodes_by_label(["Depot"]) : !db.column<!storage.node_id>
    db.yield %depot : !db.column<!storage.node_id>
  }
  db.output(%r#0, %r#1, %r#2) names ["s", "edges", "minute"] : !db.column<!storage.node_id>, !db.column<!storage.list<!storage.edge_id>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// MATCH (s:Station) WITH s LIMIT 20 MATCH (s)-->(d1), (s)-->(d2) RETURN s, d1, d2: two joins
// with one factor, each station's departures
constexpr std::string_view SHARED_FACTOR_CHAIN = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %ls = db.limit(%s) count 20 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>)
  %sa, %e1, %t1, %d1 = db.get_out_edges(%ls, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %sb, %e2, %t2, %d2, %first = db.get_out_edges(%sa, {%d1}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sb, %first, %d2) names ["s", "first", "second"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

constexpr std::string_view SHARED_FACTOR_JOIN = R"mlir(
func.func @main() {
  %departures = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    db.yield %k1, %d : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %ls = db.limit(%s) count 20 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>)
  %sa, %d1 = db.dependent_join(%departures, %ls, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %sb, %d2, %first = db.dependent_join(%departures, %sa, {%d1}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sb, %first, %d2) names ["s", "first", "second"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// RETURN 21, 21 + 21: one row, bound by no loop, joined on a constant key
constexpr std::string_view CONSTANT_KEY_CHAIN = R"mlir(
func.func @main() {
  %c = db.constant(21 : i64)
  %twice = db.add %c, %c : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
  db.output(%c, %twice) names ["k", "twice"] : !db.column<i64>, !db.column<i64>
  return
}
)mlir";

constexpr std::string_view CONSTANT_KEY_JOIN = R"mlir(
func.func @main() {
  %doubles = db.dependent_factor {
  ^bb0(%k: !db.column<i64>):
    %twice = db.add %k, %k : (!db.column<i64>, !db.column<i64>) -> !db.column<i64>
    db.yield %k, %twice : !db.column<i64>, !db.column<i64>
  }
  %c = db.constant(21 : i64)
  %k1, %twice = db.dependent_join(%doubles, %c, {}) : (!db.dependent_factor, !db.column<i64>) -> (!db.column<i64>, !db.column<i64>)
  db.output(%k1, %twice) names ["k", "twice"] : !db.column<i64>, !db.column<i64>
  return
}
)mlir";

// MATCH (s:Station) WITH s LIMIT 20 MATCH (s)-->(d1) WITH s, d1 ORDER BY d1 MATCH (s)-->(d2)
// RETURN s, d1, d2: two joins with one factor, the second after the sort has drained
constexpr std::string_view SEQUENCE_OF_JOINS_CHAIN = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %ls = db.limit(%s) count 20 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>)
  %sa, %e1, %t1, %d1 = db.get_out_edges(%ls, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ss, %sd = db.sort(%sa, %d1) keys [1] ascending [true] : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %sb, %e2, %t2, %d2, %first = db.get_out_edges(%ss, {%sd}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sb, %first, %d2) names ["s", "first", "second"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

constexpr std::string_view SEQUENCE_OF_JOINS = R"mlir(
func.func @main() {
  %departures = db.dependent_factor {
  ^bb0(%k: !db.column<!storage.node_id>):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    db.yield %k1, %d : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %s = db.scan_nodes_by_label(["Station"]) : !db.column<!storage.node_id>
  %ls = db.limit(%s) count 20 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>)
  %sa, %d1 = db.dependent_join(%departures, %ls, {}) : (!db.dependent_factor, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %ss, %sd = db.sort(%sa, %d1) keys [1] ascending [true] : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %sb, %d2, %first = db.dependent_join(%departures, %ss, {%sd}) : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sb, %first, %d2) names ["s", "first", "second"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

constexpr std::string_view OUTPUT_TOTAL = R"mlir(  db.output(%st, %d, %LAST%) names ["s", "d", "total"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)mlir";

// ORDER BY d, a pipeline breaker each path feeds
constexpr std::string_view SORTED_OUTPUT_TOTAL = R"mlir(  %ss, %sd, %stotal = db.sort(%st, %d, %LAST%) keys [1] ascending [true] : (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%ss, %sd, %stotal) names ["s", "d", "total"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)mlir";

void replaceAll(std::string& text, std::string_view from, std::string_view to) {
    for (size_t at = text.find(from); at != std::string::npos; at = text.find(from, at + to.size())) {
        text.replace(at, from.size(), to);
    }
}

// The program with @param addCount additions after the minute, each adding the minute to the
// one before, then @param end
void withAdditions(std::string_view program, size_t addCount, std::string_view end, std::string& text) {
    std::string additions;
    for (size_t addIndex = 1; addIndex < addCount; addIndex++) {
        additions += "  %a" + std::to_string(addIndex) + " = db.add %a" + std::to_string(addIndex - 1)
                   + ", %m : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>\n";
    }

    text = program;
    replaceAll(text, "%ADDS%", additions);
    replaceAll(text, "%END%", end);
    replaceAll(text, "%LAST%", "%a" + std::to_string(addCount - 1));
}

size_t countOccurrences(std::string_view text, std::string_view word) {
    size_t count = 0;
    for (size_t at = text.find(word); at != std::string::npos; at = text.find(word, at + word.size())) {
        count++;
    }

    return count;
}

}

// A dependent join runs each chunk on one of two paths: the kept path pairs the chunk's rows
// with the rows its table keeps, and the chain path runs the factor's body over the chunk's own
// rows and keeps nothing. The ops after the join, up to the next pipeline breaker, are lowered
// once, in a tail both paths call. Each of 2,000 stations has its own 100 departures, so no key
// repeats. 10 days repeat each station they are paired with. One depot pairs with every row.
class DependentJoinPathsTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();

        JobSystem jobSystem;
        jobSystem.init();

        GraphWriter writer(_graph.get(), &jobSystem);
        for (size_t station = 0; station < STATION_COUNT; station++) {
            const NodeID stationID = writer.addNode({"Station"});
            for (size_t departure = 0; departure < DEPARTURE_COUNT; departure++) {
                const NodeID departureID = writer.addNode({"Departure"});
                writer.addNodeProperty<types::Int64>(departureID, "minute", static_cast<int64_t>(departure));
                writer.addEdge("DEPARTS", stationID, departureID);
            }
        }

        for (size_t day = 0; day < DAY_COUNT; day++) {
            writer.addNode({"Day"});
        }

        writer.addNode({"Depot"});

        writer.submit();
    }

    void lower(std::string_view programText, std::string* printed, NLOutputSink* sink, size_t chunkSize, const NLDependentJoinSettings& settings) {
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
        ASSERT_TRUE(dbModule) << programText;

        const mlir::func::FuncOp dbFunction = dbModule->lookupSymbol<mlir::func::FuncOp>("main");
        ASSERT_TRUE(dbFunction);

        mlir::OwningOpRef<mlir::ModuleOp> nlModule = mlir::ModuleOp::create(mlir::UnknownLoc::get(&context));
        DBLowering lowering(&context, &view);
        lowering.lower(dbFunction, *nlModule);

        if (printed) {
            llvm::raw_string_ostream stream(*printed);
            nlModule->print(stream);
        }

        if (sink) {
            LocalMemory memory;
            NLInterpreter interpreter(*nlModule, &view, sink, &memory, chunkSize);
            interpreter.setDependentJoinSettings(settings);
            interpreter.run();
        }
    }

    void run(std::string_view programText, size_t chunkSize, const NLDependentJoinSettings& settings, NLOutputSink& sink) {
        lower(programText, nullptr, &sink, chunkSize, settings);
    }

    void print(std::string_view programText, std::string& printed) {
        lower(programText, &printed, nullptr, 0, NLDependentJoinSettings());
    }

    static void departures(std::string_view program, std::string_view end, std::string& text) {
        text = program;
        replaceAll(text, "%LIMIT_CHAIN%", end);
        replaceAll(text, "%LIMIT_JOIN%", end);
    }

    static NLDependentJoinSettings keepingEveryRow() {
        NLDependentJoinSettings settings;
        settings._minHitRate = 0.0;
        return settings;
    }

    static NLDependentJoinSettings keepingNoRow() {
        NLDependentJoinSettings settings;
        settings._minHitRate = 2.0;
        return settings;
    }

    // A table of 400,000 bytes: a chunk of 7 stations brings 700 rows, and one of 65,536 brings
    // every station's 200,000, so the cap is crossed partway through the body of a chunk
    static NLDependentJoinSettings cappedMidChunk() {
        NLDependentJoinSettings settings;
        settings._minHitRate = 0.0;
        settings._maxTableBytes = 400000;
        return settings;
    }

    void expectRowsOfTheChain(std::string_view chain, std::string_view join) {
        for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
            RowSink chainSink;
            run(chain, chunkSize, NLDependentJoinSettings(), chainSink);
            ASSERT_FALSE(chainSink.rows().empty());

            for (const NLDependentJoinSettings& settings : {NLDependentJoinSettings(), keepingEveryRow(), keepingNoRow(), cappedMidChunk()}) {
                RowSink joinSink;
                run(join, chunkSize, settings, joinSink);

                EXPECT_EQ(joinSink.rows(), chainSink.rows()) << "at chunk size " << chunkSize
                                                             << ", minimum hit rate " << settings._minHitRate
                                                             << ", cap " << settings._maxTableBytes;
            }
        }
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(DependentJoinPathsTest, returnsTheRowsOfTheChainInItsOrder) {
    std::string chain;
    std::string join;
    departures(DEPARTURES_CHAIN, OUTPUT, chain);
    departures(DEPARTURES_JOIN, OUTPUT, join);

    expectRowsOfTheChain(chain, join);
}

// A collect in the tail makes the stations' groups, and lists each station's minutes, in the
// order of the chain on both paths
TEST_F(DependentJoinPathsTest, collectsTheRowsOfTheChainInItsOrder) {
    std::string chain;
    std::string join;
    departures(DEPARTURES_CHAIN, COLLECTED_OUTPUT, chain);
    departures(DEPARTURES_JOIN, COLLECTED_OUTPUT, join);

    expectRowsOfTheChain(chain, join);
}

// One chunk brings all 2,000 stations. Kept, the table holds their 200,000 departures. On the
// chain path the rows go straight to the output and no table holds them.
TEST_F(DependentJoinPathsTest, holdsNoTableForAChunkOfKeysThatDoNotRepeat) {
    std::string join;
    departures(DEPARTURES_JOIN, OUTPUT, join);

    HeapSamplingSink keptSink;
    run(join, 65536, keepingEveryRow(), keptSink);

    HeapSamplingSink chainSink;
    run(join, 65536, NLDependentJoinSettings(), chainSink);

    EXPECT_EQ(keptSink.getRowCount(), STATION_COUNT * DEPARTURE_COUNT);
    EXPECT_EQ(chainSink.getRowCount(), STATION_COUNT * DEPARTURE_COUNT);
    EXPECT_LT(chainSink.getGrowthSinceStart(), MEGABYTE) << "grew by " << chainSink.getGrowthSinceStart();

    // mallinfo2 counts nothing under the sanitizers' allocator, where the kept table reads as 0
    const bool samplesTheHeap = keptSink.getGrowthSinceStart() > 0;
    if (samplesTheHeap) {
        EXPECT_GT(keptSink.getGrowthSinceStart(), 3 * MEGABYTE) << "grew by " << keptSink.getGrowthSinceStart();
    }
}

TEST_F(DependentJoinPathsTest, budgetsALimitAfterTheJoinOnBothPaths) {
    std::string chain;
    std::string join;
    departures(DEPARTURES_CHAIN, LIMITED_OUTPUT, chain);
    departures(DEPARTURES_JOIN, LIMITED_OUTPUT, join);

    expectRowsOfTheChain(chain, join);

    RowSink sink;
    run(join, 7, NLDependentJoinSettings(), sink);
    EXPECT_EQ(sink.rows().size(), 150);

    // The LIMIT sizes the steps of the chain's loop and ends it: the chain takes the LIMIT's
    // counter as an argument, and its loop is bounded by that argument
    std::string printed;
    print(join, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.get_out_edges"), 2) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.row_tags"), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, " limit %arg"), 1) << printed;
}

// The first join's rows feed a sort, the second's a LIMIT. Both call the one chain of their
// factor: the second passes the LIMIT's counter, the first a counter no query spends.
TEST_F(DependentJoinPathsTest, passesTheChainTheCounterOfEachJoin) {
    const std::string_view output = R"mlir(db.output(%sb, %first, %d2) names ["s", "first", "second"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)mlir";
    const std::string_view limitedOutput = R"mlir(%l1, %l2, %l3 = db.limit(%sb, %first, %d2) count 150 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%l1, %l2, %l3) names ["s", "first", "second"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)mlir";

    std::string chain(SEQUENCE_OF_JOINS_CHAIN);
    std::string join(SEQUENCE_OF_JOINS);
    replaceAll(chain, output, limitedOutput);
    replaceAll(join, output, limitedOutput);

    expectRowsOfTheChain(chain, join);

    RowSink sink;
    run(join, 7, NLDependentJoinSettings(), sink);
    EXPECT_EQ(sink.rows().size(), 150);

    std::string printed;
    print(join, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.get_out_edges"), 2) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.row_tags"), 2) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.limit(18446744073709551615) whole_steps"), 1) << printed;
}

// Two joins before the output give four paths. The 10 additions after the second join are
// lowered once, in the tail of the second join, which the tail of the first holds. Each join
// has its tail and the subroutine its factor's chain hands its rows to, and each factor its
// body and its chain: 8 subroutines. Each join calls the body, the chain and, from the probe
// and from the rows of the chain, its tail, and each chain calls what it is handed: 10 calls.
TEST_F(DependentJoinPathsTest, lowersTheOpsAfterTwoJoinsOnce) {
    std::string chain;
    std::string join;
    withAdditions(TWO_JOINS_CHAIN, 10, OUTPUT_TOTAL, chain);
    withAdditions(TWO_JOINS, 10, OUTPUT_TOTAL, join);

    expectRowsOfTheChain(chain, join);

    std::string printed;
    print(join, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.add "), 10) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.output("), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "= nl.subroutine "), 8) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.call "), 10) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.row_buffer"), 0) << printed;
}

// The program grows with the ops after the joins, not with their paths: 80 additions are
// lowered once and no row buffer ends the paths
TEST_F(DependentJoinPathsTest, lowersManyOpsAfterTwoJoinsWithoutARowBuffer) {
    std::string chain;
    std::string join;
    withAdditions(TWO_JOINS_CHAIN, 80, OUTPUT_TOTAL, chain);
    withAdditions(TWO_JOINS, 80, OUTPUT_TOTAL, join);

    expectRowsOfTheChain(chain, join);

    std::string printed;
    print(join, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.row_buffer"), 0) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.output("), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.add "), 80) << printed;
}

// A walk's handle holds for the step that made it. The tail takes it as an argument, so the
// ops reading it after the join run in the step of either path.
TEST_F(DependentJoinPathsTest, handsAWalkHandleToTheTail) {
    std::string chain;
    std::string join;
    withAdditions(WALK_CHAIN, 130, "", chain);
    withAdditions(WALK_JOIN, 130, "", join);

    expectRowsOfTheChain(chain, join);

    std::string printed;
    print(join, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.row_buffer"), 0) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.dependent_enter"), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.add "), 130) << printed;
}

// No row buffer can keep a walk's handle. A product lowers the yield of its factor itself, so
// the rows of a join in the factor would cross a row buffer to reach it: the join runs its
// chain alone, as a hop would.
TEST_F(DependentJoinPathsTest, runsTheChainAloneWhereAWalkHandleWouldCrossARowBuffer) {
    expectRowsOfTheChain(WALK_IN_A_FACTOR_CHAIN, WALK_IN_A_FACTOR_JOIN);

    std::string printed;
    print(WALK_IN_A_FACTOR_JOIN, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.row_buffer"), 0) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.dependent_enter"), 0) << printed;
}

// The tail feeds the one sort after the second join once, and the sort drains once
TEST_F(DependentJoinPathsTest, feedsTheOneSortAfterTwoJoinsFromTheTail) {
    std::string chain;
    std::string join;
    withAdditions(TWO_JOINS_CHAIN, 10, SORTED_OUTPUT_TOTAL, chain);
    withAdditions(TWO_JOINS, 10, SORTED_OUTPUT_TOTAL, join);

    expectRowsOfTheChain(chain, join);

    std::string printed;
    print(join, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.sort_collect"), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.sort("), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.row_buffer"), 0) << printed;
}

// Two joins name one factor, the second after a sort has drained the rows of the first. Its
// body over the keys new to its table is lowered once, in a subroutine each join calls, and
// files its rows through one collect. Its chain, the body over a chunk's own rows, is lowered
// once too: two hops in all, not four. The chain carries the tag of the rows it is given and
// hands its rows to the subroutine each join passes it. The second join's fetches the column
// that join carries; the first join carries none.
TEST_F(DependentJoinPathsTest, lowersTheBodyAndTheChainOfAFactorOnceForItsJoins) {
    expectRowsOfTheChain(SEQUENCE_OF_JOINS_CHAIN, SEQUENCE_OF_JOINS);

    std::string printed;
    print(SEQUENCE_OF_JOINS, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.dependent_buffer"), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.dependent_enter"), 2) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.dependent_collect"), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.get_out_edges"), 2) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.row_tags"), 2) << printed;
    EXPECT_EQ(countOccurrences(printed, "= nl.gather "), 1) << printed;
}

// The second join sits in the tail of the first, which runs inside the chain's loop. A
// subroutine holds one set of columns and loops, so the second join cannot call the chain the
// first is running: it lowers a chain of its own. The body is still lowered once: three hops.
TEST_F(DependentJoinPathsTest, lowersAChainOfItsOwnForAJoinInTheTailOfAJoinOfItsFactor) {
    expectRowsOfTheChain(SHARED_FACTOR_CHAIN, SHARED_FACTOR_JOIN);

    std::string printed;
    print(SHARED_FACTOR_JOIN, printed);
    EXPECT_EQ(countOccurrences(printed, "nl.dependent_buffer"), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.dependent_collect"), 1) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.get_out_edges"), 3) << printed;
    EXPECT_EQ(countOccurrences(printed, "nl.row_tags"), 1) << printed;
}

// A join no loop holds sits in the function's block, and the body it calls is defined ahead
// of it there
TEST_F(DependentJoinPathsTest, lowersTheBodyOfAFactorAheadOfAJoinNoLoopHolds) {
    expectRowsOfTheChain(CONSTANT_KEY_CHAIN, CONSTANT_KEY_JOIN);
}

// A chunk of 65,536 rows brings about 6,554 stations, each 10 times, none seen before. The table
// runs the body once a station where the chain runs it once a row, so it keeps the chunk.
TEST_F(DependentJoinPathsTest, keepsAChunkWhoseKeysRepeatWithinIt) {
    HeapSamplingSink sink;
    run(DAILY_DEPARTURES_JOIN, 65536, NLDependentJoinSettings(), sink);

    EXPECT_EQ(sink.getRowCount(), STATION_COUNT * DAY_COUNT * DEPARTURE_COUNT);

    const bool samplesTheHeap = sink.getGrowthSinceStart() > 0;
    if (samplesTheHeap) {
        EXPECT_GT(sink.getGrowthSinceStart(), 3 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart();
    }
}
