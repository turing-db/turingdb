#include "NLChunkTypes.h"

#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallVector.h"

#include "NullLiteralType.h"

using namespace mlir;
using namespace mlir::nl;

namespace storage = mlir::storage;

namespace {

Type getEdgeTypeIDChunkType(MLIRContext* context) {
    return ChunkType::get(context, storage::EdgeTypeIDType::get(context));
}

bool isReadAsCellChunk(Type chunkType) {
    return isReadAsCells(cast<ChunkType>(chunkType).getElementType());
}

}

Type mlir::nl::getNodeIDChunkType(MLIRContext* context) {
    return ChunkType::get(context, storage::NodeIDType::get(context));
}

Type mlir::nl::valueElementOf(Type chunkType) {
    const Type element = llvm::cast<ChunkType>(chunkType).getElementType();
    const auto nullable = llvm::dyn_cast<storage::NullableType>(element);

    return nullable ? nullable.getValueType() : element;
}

bool mlir::nl::holdsIntegers(Type chunkType) {
    return valueElementOf(chunkType).isSignlessInteger(64);
}

bool mlir::nl::holdsBooleans(Type chunkType) {
    const Type element = valueElementOf(chunkType);

    return llvm::isa<storage::BoolType>(element) || element.isInteger(1);
}

bool mlir::nl::holdsCells(Type chunkType) {
    return llvm::isa<storage::AnyType>(llvm::cast<ChunkType>(chunkType).getElementType());
}

Type mlir::nl::getEdgeIDChunkType(MLIRContext* context) {
    return ChunkType::get(context, storage::EdgeIDType::get(context));
}

bool mlir::nl::holdsAMapPerRow(Type chunkType) {
    const auto chunk = dyn_cast<ChunkType>(chunkType);
    if (!chunk) {
        return false;
    }

    const auto nullable = dyn_cast<storage::NullableType>(chunk.getElementType());
    const Type read = nullable ? nullable.getValueType() : chunk.getElementType();

    return isa<storage::MapType, storage::RecordType, storage::AnyType>(read);
}

bool mlir::nl::holdsRecords(Type chunkType) {
    const auto chunk = dyn_cast<ChunkType>(chunkType);

    return chunk && isa<storage::RecordType>(valueElementOf(chunkType));
}

bool mlir::nl::holdsRecordHandles(Type chunkType) {
    const auto chunk = dyn_cast<ChunkType>(chunkType);

    return chunk && isa<storage::RecordRefType>(valueElementOf(chunkType));
}

bool mlir::nl::namesRecordsByHandle(Type chunkType) {
    const auto chunk = dyn_cast<ChunkType>(chunkType);
    if (!chunk) {
        return false;
    }

    Type element = chunk.getElementType();
    while (true) {
        const auto nullable = dyn_cast<storage::NullableType>(element);
        const Type value = nullable ? nullable.getValueType() : element;
        const auto list = dyn_cast<storage::ListType>(value);

        if (!list) {
            return isa<storage::RecordRefType>(value);
        }

        element = list.getElementType();
    }
}

bool mlir::nl::holdsListHandles(Type chunkType) {
    const auto chunk = dyn_cast<ChunkType>(chunkType);

    return chunk && isa<storage::ListRefType>(valueElementOf(chunkType));
}

bool mlir::nl::namesListsByHandle(Type chunkType) {
    const auto chunk = dyn_cast<ChunkType>(chunkType);
    if (!chunk) {
        return false;
    }

    Type element = chunk.getElementType();
    while (true) {
        const auto nullable = dyn_cast<storage::NullableType>(element);
        const Type value = nullable ? nullable.getValueType() : element;
        const auto list = dyn_cast<storage::ListType>(value);

        if (!list) {
            return isa<storage::ListRefType>(value);
        }

        element = list.getElementType();
    }
}

Type mlir::nl::laidOutHandleElement(Type element) {
    const auto nullable = dyn_cast<storage::NullableType>(element);
    const Type value = nullable ? nullable.getValueType() : element;

    const auto handle = dyn_cast<storage::ListRefType>(value);
    if (!handle) {
        return element;
    }

    const Type list = handle.getListType();
    return nullable ? Type(storage::NullableType::get(element.getContext(), list)) : list;
}

Type mlir::nl::recordChunkType(MLIRContext* context, ArrayAttr keys, ValueRange values, bool byHandle) {
    llvm::SmallVector<std::pair<StringAttr, Type>, 8> fields;
    storage::collectRecordFields(keys, values.getTypes(), fields, [byHandle](Type valueType) {
        const auto chunk = dyn_cast<ChunkType>(valueType);
        if (!chunk) {
            return Type();
        }

        return byHandle ? chunk.getElementType() : laidOutHandleElement(chunk.getElementType());
    });

    const Type record = storage::RecordType::get(context, llvm::MutableArrayRef<std::pair<StringAttr, Type>> {fields});

    return ChunkType::get(context, byHandle ? Type(storage::RecordRefType::get(context, record)) : record);
}

Type mlir::nl::getEdgeIteratorType(MLIRContext* context, TypeRange carriedChunkTypes) {
    const Type sources = getNodeIDChunkType(context);
    const Type edgeIDs = getEdgeIDChunkType(context);
    const Type edgeTypeIDs = getEdgeTypeIDChunkType(context);
    const Type targets = getNodeIDChunkType(context);

    // The four fixed edge chunks, then the carry set comes back with the same
    // chunk types, mirroring db.get_out_edges' filtered_columns.
    llvm::SmallVector<Type> chunkTypes {sources, edgeIDs, edgeTypeIDs, targets};
    chunkTypes.append(carriedChunkTypes.begin(), carriedChunkTypes.end());

    return IteratorType::get(context, chunkTypes);
}

LogicalResult mlir::nl::verifyReadAsCells(Operation* op, TypeRange chunkTypes) {
    if (!llvm::all_of(chunkTypes, isReadAsCellChunk)) {
        return op->emitOpError("reads a cell per row out of a chunk of entities, paths, lists, maps, tagged cells "
                               "or nullable values, never out of a plain value chunk");
    }

    return success();
}

LogicalResult mlir::nl::verifyReadAsCellsOrListHandles(Operation* op, TypeRange chunkTypes) {
    llvm::SmallVector<Type, 8> readAsCells;
    for (const Type chunkType : chunkTypes) {
        if (!holdsListHandles(chunkType)) {
            readAsCells.push_back(chunkType);
        }
    }

    return verifyReadAsCells(op, readAsCells);
}

LogicalResult mlir::nl::verifyReadsNoListHandle(Operation* op, TypeRange chunkTypes) {
    if (llvm::any_of(chunkTypes, namesListsByHandle)) {
        return op->emitOpError("reads a value out of a chunk of list handles, which is laid out first by nl.lay_out_lists");
    }

    return success();
}

LogicalResult mlir::nl::verifyCellWrites(Operation* op, Type writtenChunkType, TypeRange chunkTypes) {
    if (!isa<storage::AnyType>(valueElementOf(writtenChunkType))) {
        return success();
    }

    return verifyReadAsCells(op, chunkTypes);
}
