#include "IRViewOwners.h"

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Block.h"
#include "mlir/IR/Operation.h"
#include "llvm/ADT/DenseSet.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallVector.h"

#include "StorageTypes.h"

#include "IRViewSource.h"

using namespace db;

namespace {

// A column whose owner is asked for, and whether of its views or of the elements its list
// handles name
struct OwnerQuery {
    mlir::Value _value;
    bool _elements {false};
};

// The deeper of two owners, null where no chain of blocks holds both
mlir::Block* meet(mlir::Block* first, mlir::Block* second) {
    if (IRViewOwners::encloses(first, second)) {
        return second;
    } else if (IRViewOwners::encloses(second, first)) {
        return first;
    }

    return nullptr;
}

// A path holds its nodes and edges in its own row, which its column writes again at each step of
// the column's block: a view of the path points at its column, whatever the column was made from
bool holdsItsBytesInItsRow(mlir::Value column) {
    bool holds = false;
    column.getType().walkImmediateSubElements([](mlir::Attribute) {}, [&holds](mlir::Type element) {
        holds = holds || mlir::isa<mlir::storage::PathType>(element);
    });

    return holds;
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

mlir::Block* IRViewOwners::functionBodyOf(mlir::Block* block) {
    mlir::Operation* const parent = block->getParentOp();
    mlir::func::FuncOp function = mlir::dyn_cast<mlir::func::FuncOp>(parent);
    if (!function) {
        function = parent->getParentOfType<mlir::func::FuncOp>();
    }

    return function ? &function.getBody().front() : nullptr;
}

void IRViewOwners::getStepInterval(mlir::Block* block, size_t& begin, size_t& end) {
    mlir::Block* const stepBlock = stepBlockOf(block);
    if (_intervals.empty()) {
        numberBlocks(functionBodyOf(stepBlock));
    }

    const std::pair<size_t, size_t> interval = _intervals.lookup(stepBlock);
    begin = interval.first;
    end = interval.second;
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

mlir::Operation* IRViewOwners::drainOf(mlir::Value state) {
    const auto users = state.getUsers();
    const auto drain = llvm::find_if(users, [](mlir::Operation* user) { return mlir::isa<ViewSourceOpInterface>(user); });

    return drain == users.end() ? nullptr : *drain;
}

bool IRViewOwners::keepsAppendedViews(mlir::Operation* drain, size_t chunk) {
    ViewSource source;
    mlir::cast<ViewSourceOpInterface>(drain).getChunkViewSource(chunk, source);

    if (source.getKind() != ViewSource::Kind::Buffer || !source.passesThrough()) {
        return false;
    }

    mlir::Block* const bufferBlock = source.getBuffer()->getBlock();

    return llvm::all_of(source.getValues(), [this, bufferBlock](mlir::Value value) { return outlives(value, bufferBlock); });
}

mlir::Block* IRViewOwners::resolve(mlir::Value column, bool elements) {
    if (const auto known = ownersOf(elements).find(column); known != ownersOf(elements).end()) {
        return known->second;
    }

    llvm::SmallVector<OwnerQuery> worklist {OwnerQuery {column, elements}};
    llvm::DenseSet<mlir::Value> expanded[2];
    ViewSource source;
    source.setCallSites(&_callSites);

    while (!worklist.empty()) {
        const OwnerQuery query = worklist.back();
        if (ownersOf(query._elements).contains(query._value)) {
            worklist.pop_back();
            continue;
        }

        mlir::Value column = query._value;
        if (holdsItsBytesInItsRow(column)) {
            ownersOf(query._elements)[column] = stepBlockOf(column.getParentBlock());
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

void IRViewOwners::numberBlocks(mlir::Block* functionBody) {
    size_t number = 0;
    llvm::SmallVector<std::pair<mlir::Block*, bool>> pending {{functionBody, false}};

    while (!pending.empty()) {
        const auto [block, leaves] = pending.pop_back_val();

        if (leaves) {
            _intervals[block].second = number;
            number++;
        } else {
            _intervals[block] = std::pair<size_t, size_t> {number, number};
            number++;

            pending.emplace_back(block, true);
            for (mlir::Operation& op : *block) {
                for (mlir::Region& region : op.getRegions()) {
                    for (mlir::Block& nested : region) {
                        pending.emplace_back(&nested, false);
                    }
                }
            }
        }
    }
}

mlir::Block* IRViewOwners::ownerFromSource(mlir::Value value, const ViewSource& source, bool valuesElements) {
    mlir::Block* const itself = stepBlockOf(value.getParentBlock());

    switch (source.getKind()) {
        case ViewSource::Kind::Itself:
            return itself;
        break;
        case ViewSource::Kind::Program:
            return functionBodyOf(value.getParentBlock());
        break;
        case ViewSource::Kind::GraphRead:
            return _translatedWithWriteBuffer ? itself : functionBodyOf(value.getParentBlock());
        break;
        case ViewSource::Kind::Operands:
        case ViewSource::Kind::ListsOf:
            return meetOfValues(source, valuesElements, functionBodyOf(value.getParentBlock()));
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
