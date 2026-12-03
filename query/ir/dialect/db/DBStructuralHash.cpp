#include "DBStructuralHash.h"

#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/SmallVector.h"
#include "llvm/Support/SHA1.h"
#include "mlir/IR/Operation.h"

using namespace mlir::db;

namespace {

template <typename T>
void addToHash(llvm::SHA1& hasher, const T& data) {
    hasher.update(llvm::ArrayRef<uint8_t>(reinterpret_cast<const uint8_t*>(&data), sizeof(T)));
}

template <typename T>
size_t numberOf(llvm::DenseMap<T, size_t>& numbers, T key) {
    const size_t next = numbers.size();
    return numbers.try_emplace(key, next).first->second;
}

}

DBStructuralHash::DBStructuralHash() {
}

DBStructuralHash::~DBStructuralHash() {
}

void DBStructuralHash::compute(Operation* topOp) {
    llvm::SHA1 hasher;
    llvm::DenseMap<Value, size_t> valueNumbers;
    llvm::DenseMap<Block*, size_t> blockNumbers;

    llvm::SmallVector<Operation*> worklist {topOp};
    while (!worklist.empty()) {
        Operation* op = worklist.pop_back_val();

        addToHash(hasher, op->getName().getAsOpaquePointer());
        addToHash(hasher, op->getRawDictionaryAttrs().getAsOpaquePointer());
        addToHash(hasher, static_cast<size_t>(op->hashProperties()));

        addToHash(hasher, op->getNumOperands());
        for (Value operand : op->getOperands()) {
            addToHash(hasher, numberOf(valueNumbers, operand));
        }

        addToHash(hasher, op->getNumResults());
        for (Value result : op->getResults()) {
            addToHash(hasher, numberOf(valueNumbers, result));
            addToHash(hasher, result.getType().getAsOpaquePointer());
        }

        addToHash(hasher, op->getNumSuccessors());
        for (Block* successor : op->getSuccessors()) {
            addToHash(hasher, numberOf(blockNumbers, successor));
        }

        addToHash(hasher, op->getNumRegions());
        for (Region& region : op->getRegions()) {
            addToHash(hasher, region.getBlocks().size());

            for (Block& block : region) {
                addToHash(hasher, numberOf(blockNumbers, &block));
                addToHash(hasher, block.getNumArguments());

                for (BlockArgument argument : block.getArguments()) {
                    addToHash(hasher, numberOf(valueNumbers, Value(argument)));
                    addToHash(hasher, argument.getType().getAsOpaquePointer());
                }

                addToHash(hasher, block.getOperations().size());
            }
        }

        for (Region& region : llvm::reverse(op->getRegions())) {
            for (Block& block : llvm::reverse(region)) {
                for (Operation& nested : llvm::reverse(block)) {
                    worklist.push_back(&nested);
                }
            }
        }
    }

    _hash = hasher.result();
}

bool DBStructuralHash::operator==(const DBStructuralHash& other) const {
    return _hash == other._hash;
}
