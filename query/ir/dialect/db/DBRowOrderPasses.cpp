#include "DBPasses.h"

#include "mlir/IR/Builders.h"
#include "mlir/IR/Operation.h"

#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"

#include "DBOps.h"
#include "DBRowCone.h"

namespace mlir::db {

#define GEN_PASS_DEF_MARKUNREADROWORDER
#include "DBPasses.h.inc"

namespace {

// Whether a value past @param op depends on the order of the rows it hands on. An op computing
// each row from the row alone, or declaring that it hands the order on, passes the question to
// its own users; one declaring that it reads the order, or declaring nothing, settles it.
bool readsRowOrderPast(Operation* op) {
    llvm::SmallPtrSet<Operation*, 16> visited;
    llvm::SmallVector<Operation*> forwarding {op};

    while (!forwarding.empty()) {
        Operation* const producer = forwarding.pop_back_val();

        for (Operation* const user : producer->getUsers()) {
            if (!visited.insert(user).second) {
                continue;
            }

            RowOrderOpInterface rowOrder = dyn_cast<RowOrderOpInterface>(user);
            const bool rowWise = computesFromTheRow(user);

            if (rowWise) {
                forwarding.push_back(user);
            } else if (!rowOrder || rowOrder.readsRowOrder()) {
                return true;
            } else if (rowOrder.forwardsRowOrder()) {
                forwarding.push_back(user);
            }
        }
    }

    return false;
}

struct MarkUnreadRowOrder : public impl::MarkUnreadRowOrderBase<MarkUnreadRowOrder> {
    void runOnOperation() override {
        OpBuilder builder(&getContext());

        getOperation()->walk([&](OptionalMatch optionalMatch) {
            if (!readsRowOrderPast(optionalMatch)) {
                optionalMatch.setAnyOrderAttr(builder.getUnitAttr());
            }
        });
    }
};

}

}
