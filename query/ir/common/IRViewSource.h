#pragma once

#include <stddef.h>

#include "mlir/IR/OpDefinition.h"
#include "mlir/IR/Value.h"
#include "llvm/ADT/ArrayRef.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/SmallVector.h"

namespace mlir::OpTrait {

// An op whose regions run at most once per step of the block holding it, so what they build
// lives as long as what that block builds
template <typename ConcreteType>
class RunsInParentStep : public TraitBase<ConcreteType, RunsInParentStep> {};

}

namespace db {

// The calls that run each body of a function, gathered by one walk of the function the first
// time a body is asked about. It is kept by IR objects for one translation, which erases no op.
class ViewSourceCallSites {
public:
    ViewSourceCallSites();
    ~ViewSourceCallSites();

    ViewSourceCallSites(const ViewSourceCallSites&) = delete;
    ViewSourceCallSites& operator=(const ViewSourceCallSites&) = delete;

    bool isFilledFor(mlir::Operation* function) const { return _function == function; }
    bool knowsCalls() const { return _knowsCalls; }

    void clear();
    void addCall(mlir::Operation* body, mlir::Operation* call);

    // Ends the walk of @param function; @param knowsCalls is false where a handle goes anywhere
    // but a call
    void markFilled(mlir::Operation* function, bool knowsCalls);

    llvm::ArrayRef<mlir::Operation*> getCalls(mlir::Operation* body) const;

    // The walks of a function made to fill these call sites, which tests count
    void countWalk() { _walkCount++; }
    size_t getWalkCount() const { return _walkCount; }

private:
    llvm::DenseMap<mlir::Operation*, llvm::SmallVector<mlir::Operation*, 2>> _calls;
    mlir::Operation* _function {nullptr};
    bool _knowsCalls {false};
    size_t _walkCount {0};
};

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

    void setCallSites(ViewSourceCallSites* callSites) { _callSites = callSites; }
    ViewSourceCallSites* getCallSites() const { return _callSites; }

    Kind getKind() const { return _kind; }
    llvm::ArrayRef<mlir::Value> getValues() const { return _values; }
    mlir::Operation* getBuffer() const { return _buffer; }
    bool passesThrough() const { return _passesThrough; }

private:
    Kind _kind {Kind::Itself};
    llvm::SmallVector<mlir::Value, 4> _values;
    mlir::Operation* _buffer {nullptr};
    bool _passesThrough {false};
    ViewSourceCallSites* _callSites {nullptr};
};

}

#include "IRViewSource.h.inc"
