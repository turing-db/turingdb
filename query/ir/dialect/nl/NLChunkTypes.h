#pragma once

#include "mlir/IR/BuiltinAttributes.h"
#include "mlir/IR/ValueRange.h"

#include "NLTypes.h"

namespace mlir::nl {

Type getNodeIDChunkType(MLIRContext* context);

Type valueElementOf(Type chunkType);

Type getEdgeIDChunkType(MLIRContext* context);

// Whether a key read can be answered over this chunk: a chunk of maps or of records, or one of
// tagged cells, which a read of a nested container hands back and whose row says what it holds
bool holdsAMapPerRow(Type chunkType);

// Whether a chunk holds, nullable or not, records built as maps, and whether it holds handles
// of records kept in their table
bool holdsRecords(Type chunkType);
bool holdsRecordHandles(Type chunkType);

// Whether a chunk holds record handles, or lists of them at any depth, nullable or not: what
// is built into maps where it is read as a value
bool namesRecordsByHandle(Type chunkType);

// Whether a chunk holds list handles, nullable or not, and whether it holds them or lists of
// them at any depth: what is laid out where it is read as a value
bool holdsListHandles(Type chunkType);
bool namesListsByHandle(Type chunkType);

// @param element with a list handle, nullable or not, replaced by the list it names
Type laidOutHandleElement(Type element);

// The chunk of the record a make_map or a keep_records of @param keys over @param values
// names, each key under the element type of its chunk, or the chunk of its handles. A map
// holds a list a handle names laid out. A key written twice names its first chunk, which
// leaves the op's verifier to turn the keys away.
Type recordChunkType(MLIRContext* context, ArrayAttr keys, ValueRange values, bool byHandle);

// What a chunk holds, nullable or not, among the kinds the condition of an nl.dependent_probe
// reads: signed 64-bit integers, booleans, or tagged cells
bool holdsIntegers(Type chunkType);
bool holdsBooleans(Type chunkType);
bool holdsCells(Type chunkType);

// Out- and in-edge fetches expose the same row of chunks - source node IDs,
// edge IDs, edge type IDs and target node IDs - followed by one filtered chunk
// per carried column, so a loop body written for one direction works unchanged
// for the other.
Type getEdgeIteratorType(MLIRContext* context, TypeRange carriedChunkTypes);

LogicalResult verifyReadAsCells(Operation* op, TypeRange chunkTypes);

// verifyReadAsCells for an op that lays out the list a handle names as it reads it
LogicalResult verifyReadAsCellsOrListHandles(Operation* op, TypeRange chunkTypes);

// Rejects a chunk of list handles, or of lists of them, among the chunks an op reads values of
LogicalResult verifyReadsNoListHandle(Operation* op, TypeRange chunkTypes);

LogicalResult verifyCellWrites(Operation* op, Type writtenChunkType, TypeRange chunkTypes);

}
