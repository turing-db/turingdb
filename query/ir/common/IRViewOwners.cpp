#include "IRViewOwners.h"

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Block.h"
#include "mlir/IR/Operation.h"
#include "llvm/ADT/DenseSet.h"
#include "llvm/ADT/SmallVector.h"

#include "IRViewSource.h"

using namespace db;

namespace {

// A column whose owner is asked for, and whether of its views or of the elements its list
// handles name
struct OwnerQuery {
    mlir::Value _value;
    bool _elements {false};
};

// The body of the function holding @param value, which owns what lives for the whole run
mlir::Block* functionBodyOf(mlir::Value value) {
    mlir::Operation* const parent = value.getParentBlock()->getParentOp();
    mlir::func::FuncOp function = mlir::dyn_cast<mlir::func::FuncOp>(parent);
    if (!function) {
        function = parent->getParentOfType<mlir::func::FuncOp>();
    }

    return function ? &function.getBody().front() : nullptr;
}

// The deeper of two owners, null where no chain of blocks holds both
mlir::Block* meet(mlir::Block* first, mlir::Block* second) {
    if (IRViewOwners::encloses(first, second)) {
        return second;
    } else if (IRViewOwners::encloses(second, first)) {
        return first;
    }

    return nullptr;
}

void collectSource(mlir::Value value, bool elements, ViewSource& source) {
    mlir::Operation* sourceOp = value.getDefiningOp();

    if (const mlir::BlockArgument argument = mlir::dyn_cast<mlir::BlockArgument>(value)) {
        sourceOp = argument.getOwner()->getParentOp();
        if (mlir::isa<mlir::func::FuncOp>(sourceOp)) {
            source.setProgram();
            return;
        }
    }

    ViewSourceOpInterface sourceInterface = mlir::dyn_cast<ViewSourceOpInterface>(sourceOp);
    if (!sourceInterface) {
        source.setItself();
    } else if (elements) {
        sourceInterface.getElementsViewSource(value, source);
    } else {
        sourceInterface.getViewSource(value, source);
    }
}

}

IRViewOwners::IRViewOwners(bool translatedWithWriteBuffer)
    : _translatedWithWriteBuffer(translatedWithWriteBuffer)
{
}

IRViewOwners::~IRViewOwners() {
}

mlir::Block* IRViewOwners::stepBlockOf(mlir::Block* block) {
    while (mlir::Operation* const parent = block->getParentOp()) {
        ViewSourceOpInterface parentSource = mlir::dyn_cast<ViewSourceOpInterface>(parent);
        mlir::Block* const regionStepBlock = parentSource ? parentSource.getRegionStepBlock(*block->getParent()) : nullptr;

        if (parent->hasTrait<mlir::OpTrait::RunsInParentStep>()) {
            block = parent->getBlock();
        } else if (regionStepBlock) {
            block = regionStepBlock;
        } else {
            return block;
        }
    }

    return block;
}

bool IRViewOwners::encloses(mlir::Block* owner, mlir::Block* block) {
    if (!owner || !block) {
        return false;
    }

    mlir::Block* const stepBlock = stepBlockOf(block);
    if (owner == stepBlock) {
        return true;
    }

    mlir::Operation* const parent = stepBlock->getParentOp();

    return parent && owner->findAncestorOpInBlock(*parent) != nullptr;
}

mlir::Block* IRViewOwners::getOwner(mlir::Value column) {
    return resolve(column, false);
}

mlir::Block* IRViewOwners::getElementsOwner(mlir::Value handles) {
    return resolve(handles, true);
}

bool IRViewOwners::outlives(mlir::Value column, mlir::Block* bufferBlock) {
    return encloses(getOwner(column), bufferBlock);
}

bool IRViewOwners::elementsOutlive(mlir::Value handles, mlir::Block* bufferBlock) {
    return encloses(getElementsOwner(handles), bufferBlock);
}

mlir::Block* IRViewOwners::resolve(mlir::Value column, bool elements) {
    if (const auto known = ownersOf(elements).find(column); known != ownersOf(elements).end()) {
        return known->second;
    }

    llvm::SmallVector<OwnerQuery> worklist {OwnerQuery {column, elements}};
    llvm::DenseSet<mlir::Value> expanded[2];
    ViewSource source;

    while (!worklist.empty()) {
        const OwnerQuery query = worklist.back();
        if (ownersOf(query._elements).contains(query._value)) {
            worklist.pop_back();
            continue;
        }

        collectSource(query._value, query._elements, source);
        const bool valuesElements = query._elements && source.getKind() != ViewSource::Kind::ListsOf;

        bool waits = false;
        if (!expanded[query._elements].contains(query._value)) {
            for (const mlir::Value value : readValues(source)) {
                const bool known = ownersOf(valuesElements).contains(value);
                if (!known && !expanded[valuesElements].contains(value)) {
                    worklist.push_back(OwnerQuery {value, valuesElements});
                    waits = true;
                }
            }
        }

        if (waits) {
            expanded[query._elements].insert(query._value);
            continue;
        }

        mlir::Block* const owner = ownerFromSource(query._value, source, valuesElements);
        expanded[query._elements].erase(query._value);
        ownersOf(query._elements)[query._value] = owner;
        worklist.pop_back();
    }

    return ownersOf(elements).lookup(column);
}

llvm::DenseMap<mlir::Value, mlir::Block*>& IRViewOwners::ownersOf(bool elements) {
    return elements ? _elementsOwners : _owners;
}

llvm::ArrayRef<mlir::Value> IRViewOwners::readValues(const ViewSource& source) {
    const bool readsNone = source.getKind() == ViewSource::Kind::Buffer && !source.passesThrough();

    return readsNone ? llvm::ArrayRef<mlir::Value>() : source.getValues();
}

mlir::Block* IRViewOwners::meetOfValues(const ViewSource& source, bool elements, mlir::Block* whenNone) {
    const llvm::ArrayRef<mlir::Value> values = readValues(source);
    if (values.empty()) {
        return whenNone;
    }

    const llvm::DenseMap<mlir::Value, mlir::Block*>& owners = ownersOf(elements);
    mlir::Block* met = owners.lookup(values.front());
    for (const mlir::Value value : values.drop_front()) {
        met = meet(met, owners.lookup(value));
    }

    return met;
}

mlir::Block* IRViewOwners::ownerFromSource(mlir::Value value, const ViewSource& source, bool valuesElements) {
    mlir::Block* const itself = stepBlockOf(value.getParentBlock());

    switch (source.getKind()) {
        case ViewSource::Kind::Itself:
            return itself;
        break;
        case ViewSource::Kind::Program:
            return functionBodyOf(value);
        break;
        case ViewSource::Kind::GraphRead:
            return _translatedWithWriteBuffer ? itself : functionBodyOf(value);
        break;
        case ViewSource::Kind::Operands:
        case ViewSource::Kind::ListsOf:
            return meetOfValues(source, valuesElements, functionBodyOf(value));
        break;
        case ViewSource::Kind::Buffer: {
            mlir::Block* const bufferBlock = stepBlockOf(source.getBuffer()->getBlock());
            mlir::Block* const appended = meetOfValues(source, valuesElements, nullptr);
            return encloses(appended, bufferBlock) ? appended : bufferBlock;
        }
        break;
        case ViewSource::Kind::Callers: {
            mlir::Block* const bound = meetOfValues(source, valuesElements, nullptr);
            return encloses(bound, itself) ? bound : itself;
        }
        break;
    }

    return itself;
}
