#pragma once

#include <stdint.h>
#include <array>

namespace mlir {
class Operation;
}

namespace mlir::db {

// A hash of what the printed form of an operation shows, as LLVM's StructuralHash. Values
// and blocks are numbered in walk order, so an op rebuilt at another address hashes alike.
class DBStructuralHash {
public:
    DBStructuralHash();
    ~DBStructuralHash();

    void compute(Operation* topOp);

    bool operator==(const DBStructuralHash& other) const;

private:
    std::array<uint8_t, 20> _hash {};
};

}
