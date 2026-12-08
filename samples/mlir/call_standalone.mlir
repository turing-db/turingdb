// CALL db.labels() YIELD id, label RETURN id, label

func.func @main() {
  %0:2 = db.call_procedure("db.labels", {}, {}) yields ["id", "label"] : () -> (!db.column<!storage.label_id>, !db.column<!storage.string>)
  db.output(%0#0, %0#1) names ["id", "label"] : !db.column<!storage.label_id>, !db.column<!storage.string>
  return
}
