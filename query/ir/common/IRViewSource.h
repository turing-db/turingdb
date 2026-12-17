#pragma once

#include <stddef.h>

#include "mlir/IR/OpDefinition.h"
#include "mlir/IR/Value.h"
#include "llvm/ADT/ArrayRef.h"
#include "llvm/ADT/SmallVector.h"

namespace mlir::OpTrait {

// An op whose regions run at most once per step of the block holding it, so what they build
// lives as long as what that block builds
template <typename ConcreteType>
class RunsInParentStep : public TraitBase<ConcreteType, RunsInParentStep> {};

}

namespace db {

// What holds the bytes the views of a column point at, as the op making the column says
class ViewSource {
public:
    enum class Kind {
        // The op's own step, or for a chunk of an iterator or an argument of a region, a step
        // of the block taking it
        Itself,
        // The graph or the program: held for the whole run
        Program,
        // A read of the graph, which holds the value for the run unless a write of the
        // program's change answers it into a store emptied each time the op runs
        GraphRead,
        // Where the views of these values point
        Operands,
        // Where the views of these lists point: the elements of handles naming them
        ListsOf,
        // A buffer, emptied at each step of its block; with passesThrough, a column it kept as
        // it is points where the views appended to it point
        Buffer,
        // An argument bound by these values at each call: where they point, or the body
        Callers,
    };

    ViewSource();
    ~ViewSource();

    void setItself();
    void setProgram();
    void setGraphRead();
    void setOperands();
    void setListsOf(mlir::Value lists);
    void setBuffer(mlir::Operation* buffer, bool passesThrough);
    void setCallers();
    void addValue(mlir::Value value);

    Kind getKind() const { return _kind; }
    llvm::ArrayRef<mlir::Value> getValues() const { return _values; }
    mlir::Operation* getBuffer() const { return _buffer; }
    bool passesThrough() const { return _passesThrough; }

private:
    Kind _kind {Kind::Itself};
    llvm::SmallVector<mlir::Value, 4> _values;
    mlir::Operation* _buffer {nullptr};
    bool _passesThrough {false};
};

}

#include "IRViewSource.h.inc"
