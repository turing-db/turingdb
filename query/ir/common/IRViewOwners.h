#pragma once

#include "mlir/IR/Value.h"
#include "llvm/ADT/ArrayRef.h"
#include "llvm/ADT/DenseMap.h"

namespace mlir {
class Block;
}

namespace db {

class ViewSource;

// Which block's step the bytes a column of views points at outlive. The owner of a column is a
// step block: the bytes stay where they are until that block runs again. A buffer emptied at each
// step of its block keeps a view as it is when the view's owner is that block or one around it.
// A null owner outlives no buffer.
class IRViewOwners {
public:
    explicit IRViewOwners(bool translatedWithWriteBuffer);
    ~IRViewOwners();

    IRViewOwners(const IRViewOwners&) = delete;
    IRViewOwners& operator=(const IRViewOwners&) = delete;

    // The block whose step an op of @param block runs in: a region of an op whose regions run
    // at most once per step of its own block runs in that block's step, and a region the op
    // runs once per step of another block, in that block's
    static mlir::Block* stepBlockOf(mlir::Block* block);

    // Whether @param owner is the step block of @param block or a block around it
    static bool encloses(mlir::Block* owner, mlir::Block* block);

    mlir::Block* getOwner(mlir::Value column);

    // For a column of list handles, the owner of the elements of the lists they name
    mlir::Block* getElementsOwner(mlir::Value handles);

    // Whether a buffer emptied at each step of @param bufferBlock keeps @param column as it is
    bool outlives(mlir::Value column, mlir::Block* bufferBlock);
    bool elementsOutlive(mlir::Value handles, mlir::Block* bufferBlock);

private:
    bool _translatedWithWriteBuffer {false};
    llvm::DenseMap<mlir::Value, mlir::Block*> _owners;
    llvm::DenseMap<mlir::Value, mlir::Block*> _elementsOwners;

    mlir::Block* resolve(mlir::Value column, bool elements);
    llvm::DenseMap<mlir::Value, mlir::Block*>& ownersOf(bool elements);
    static llvm::ArrayRef<mlir::Value> readValues(const ViewSource& source);
    mlir::Block* meetOfValues(const ViewSource& source, bool elements, mlir::Block* whenNone);
    mlir::Block* ownerFromSource(mlir::Value value, const ViewSource& source, bool valuesElements);
};

}
