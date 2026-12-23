#ifndef STORAGE_TYPES
#define STORAGE_TYPES

include "mlir/IR/AttrTypeBase.td"

include "StorageDialect.td"
include "StorageEnums.td"
include "StorageAttributes.td"

class StorageType<string name, string typeMnemonic, list<Trait> traits = []>
    : TypeDef<Storage, name, traits> {
  let mnemonic = typeMnemonic;
}

def NodeID : StorageType<"NodeID", "node_id"> {
    let summary = "A node identifier";
    let description = "The element type of a chunk holding node IDs";
}

def EdgeID : StorageType<"EdgeID", "edge_id"> {
    let summary = "An edge identifier";
    let description = "The element type of a chunk holding edge IDs";
}

def EdgeTypeID : StorageType<"EdgeTypeID", "edge_type_id"> {
    let summary = "An edge type identifier";
    let description = "The element type of a chunk holding edge type IDs";
}

def String : StorageType<"String", "string"> {
    let summary = "A string property value";
    let description = [{
        The element type a string property's nullable value chunk wraps. Strings
        have no MLIR builtin type, so the dialect names one; the characters live
        in storage (a string_view per row), this is only the IR placeholder.
    }];
}

def Bool : StorageType<"Bool", "bool"> {
    let summary = "TuringDB Boolean type";
}

def LabelSetID : StorageType<"LabelSetID", "labelset_id"> {
    let summary = "A label-set identifier";
    let description = "The element type of a chunk holding label set IDs";
}

def LabelID : StorageType<"LabelID", "label_id"> {
    let summary = "A single label identifier";
    let description = [{
        The element type of a chunk holding label IDs - one label, where
        !storage.labelset_id names a whole set. A CALL of a procedure yielding a
        LABEL_ID column (db.labels' `id`) produces such a chunk.
    }];
}

def PropertyTypeID : StorageType<"PropertyTypeID", "property_type_id"> {
    let summary = "A property type identifier";
    let description = [{
        The element type of a chunk holding property type IDs - the schema handle
        an !nl.property_type resolves a name to, here as a column value rather
        than a resolved handle. A CALL of a procedure yielding a PROPERTY_TYPE_ID
        column (db.propertyTypes' `id`) produces such a chunk.
    }];
}

def ValueType : StorageType<"ValueType", "value_type"> {
    let summary = "The kind of a property value";
    let description = [{
        The element type of a chunk holding value-type codes - storage's
        ValueType enum (String, Int64, Double, ...), the *kind* of a value rather
        than a value of that kind. A CALL of a procedure yielding a VALUE_TYPE
        column (db.propertyTypes' `valueType`) produces such a chunk.
    }];
}

def Embedding : StorageType<"Embedding", "embedding"> {
    let summary = "An embedding property value";
    let description = [{
        The element type an embedding property's nullable value chunk wraps. The
        vector (a span of floats per row) lives in storage; the dimension is part
        of the schema, not spelled here, so this is a plain placeholder type.
    }];
}

def ChangeID : StorageType<"ChangeID", "change_id"> {
    let summary = "A change identifier";
    let description = [{
        The element type of a chunk holding change IDs - storage's ChangeID. It
        wraps a 64-bit value but is not an integer: it is rendered in hexadecimal
        and only ever compared for identity, so a plain i64 would print the wrong
        thing. Produced by db.change / nl.change, which report the changes an
        operation created, submitted, deleted or listed.
    }];
}

def DateTime : StorageType<"DateTime", "datetime"> {
    let summary = "A datetime property value";
    let description = [{
        The element type of a chunk holding one instant per row - storage's
        ColumnVector<DateTime>. It wraps a 64-bit count of microseconds since the Unix
        epoch.
    }];
}

def Duration : StorageType<"Duration", "duration"> {
    let summary = "A duration property value";
    let description = [{
        The element type of a chunk holding one length of time per row - storage's
        ColumnVector<Duration>. It wraps a signed 64-bit count of microseconds.
    }];
}

def Point : StorageType<"Point", "point"> {
    let summary = "A point property value";
    let description = [{
        The element type of a chunk holding one location per row - storage's
        ColumnVector<Point>. It holds x, y and z and the coordinate reference system
        they are given in.
    }];
}

def Nullable : StorageType<"Nullable", "nullable"> {
    let summary = "A nullable property value";
    let description = [{
        The element type of a property value chunk: a value of the wrapped type
        that may be absent, mirroring storage's ColumnOptVector. The wrapped type
        is the concrete primitive the property resolved to during lowering (f64,
        i64, ...), so a property chunk is fully typed before execution. Missing
        values are null; no row is dropped. A node, an edge, a path or a tagged
        cell is never wrapped: its column holds its own null, the invalid ID, the
        null path or the Null-tagged cell.
    }];
    let parameters = (ins "::mlir::Type":$valueType);
    let assemblyFormat = "`<` $valueType `>`";
    let genVerifyDecl = 1;
}

def Any : StorageType<"Any", "any"> {
    let summary = "A value of any type, tagged per cell";
    let description = [{
        The element type of a chunk whose rows share no single type - storage's
        ColumnVector<CellView>. Each cell carries its own type tag beside its
        value. Produced where Cypher answers a value whose type is known only per row:
        an element of a heterogeneous list, an UNWIND of one, a value read out of a map,
        a reduce accumulator whose updates change type.
    }];
}

def Path : StorageType<"Path", "path"> {
    let summary = "A graph path value";
    let description = [{
        The element type of a chunk holding one path per row - storage's
        ColumnVector<GraphPath>. Each cell holds the nodes and the edges the path runs
        through, in order, so a path reads back as nodes and relationships told apart at
        output. A path with no node is null. Produced by db.make_path and
        db.shortest_path.
    }];
}

def PathRef : StorageType<"PathRef", "path_ref"> {
    let summary = "A path handle";
    let description = [{
        The element type of a chunk holding one path per row - storage's
        ColumnVector<PathRef>. Each cell is a handle into the query-scoped PathTrie,
        which stores every enumerated path as a chain of parent pointers, so a row
        copies in O(1) whatever the path's length and a prefix shared by many paths is
        stored once. Produced by db.explore_paths; expanded into a list of edge or node
        IDs by db.expand_path where a list is consumed, and at output.
    }];
}

def List : StorageType<"List", "list"> {
    let summary = "A list value";
    let description = [{
        The element type of a chunk holding one list per row - storage's
        ColumnVector<ListView>, per docs/lists.md. Each cell is a ListView: a span
        over the list's elements in the query-scoped ListBuffer, so a row copies in
        O(1) regardless of list length. The wrapped type is the type every element is
        read under: `!storage.any` where the elements share none, as in a stored list,
        and `none` where no element names one, as in `[]`, or where lowering resolves it,
        as for a db.list_comprehension. It is produced by a collect
        and drained element-by-element by an unwind, and by a CALL of a procedure
        yielding a LIST return value.
    }];
    let parameters = (ins "::mlir::Type":$elementType);
    let assemblyFormat = "`<` $elementType `>`";
}

def Map : StorageType<"Map", "map"> {
    let summary = "A Map Value";
    let description = [{
        The element type of a chunk holding one map per row - storage's ColumnVector<Map>.
        Each cell is a MapView: a span over contiguous MapEntityViews forming one map.
        }];
}

def Record : StorageType<"Record", "record"> {
    let summary = "A map whose keys the query spells";
    let description = [{
        The element type of a chunk holding one map per row, where the query spells the
        keys and the values under one key share a type - what `{arrival: t, path: p}`
        builds:

          !storage.record<arrival: i64, path: !storage.list<!storage.node_id>>

        The fields are sorted by name and no name repeats, as the keys of a stored map
        are, so one set of fields is one type in whatever order the query wrote them. A
        name that is not a bare identifier is quoted. A record is a map to whatever reads
        it: the type adds which keys every row holds and the type of each one's values.
    }];

    let parameters = (ins ArrayRefParameter<"::mlir::StringAttr">:$fieldNames,
                          ArrayRefParameter<"::mlir::Type">:$fieldTypes);

    let skipDefaultBuilders = 1;

    let builders = [
        TypeBuilder<(ins "::llvm::MutableArrayRef<std::pair<::mlir::StringAttr, ::mlir::Type>>":$fields), [{
            ::llvm::SmallVector<::mlir::StringAttr> fieldNames;
            ::llvm::SmallVector<::mlir::Type> fieldTypes;
            splitSortedFields(fields, fieldNames, fieldTypes);

            return $_get($_ctxt, fieldNames, fieldTypes);
        }]>
    ];

    let extraClassDeclaration = [{
        size_t size() const { return getFieldNames().size(); }

        // The type of the values under @param name, or no type for a key the record lacks
        ::mlir::Type lookup(::llvm::StringRef name) const;

        static void splitSortedFields(::llvm::MutableArrayRef<std::pair<::mlir::StringAttr, ::mlir::Type>> fields,
                                      ::llvm::SmallVectorImpl<::mlir::StringAttr>& fieldNames,
                                      ::llvm::SmallVectorImpl<::mlir::Type>& fieldTypes);
    }];

    let hasCustomAssemblyFormat = 1;
    let genVerifyDecl = 1;
}

def RecordRef : StorageType<"RecordRef", "record_ref"> {
    let summary = "A row of the record table a query keeps records of one type in";
    let description = [{
        The element type of a chunk holding one handle per row, each naming a row of the
        table the program keeps the records of this type in:

          !storage.record_ref<!storage.record<arrival: i64, path: !storage.list<!storage.node_id>>>

        A record that outlives its step - one a collect gathers - is written once into
        that table, a column per field, and what moves from then on is its 8-byte handle.
        A field is read through the handle, and a map is built from the row where the
        record is read as a map.
    }];

    let parameters = (ins "::mlir::Type":$record);
    let assemblyFormat = "`<` $record `>`";
    let genVerifyDecl = 1;

    let extraClassDeclaration = [{
        RecordType getRecordType() const { return ::llvm::cast<RecordType>(getRecord()); }
    }];
}

def ListRef : StorageType<"ListRef", "list_ref"> {
    let summary = "A list named by handle";
    let description = [{
        The element type of a chunk holding one handle per row, each naming a list:

          !storage.list_ref<!storage.list<!storage.node_id>>

        A handle names a flat list where it is, or the join of the lists two handles name,
        so joining two lists copies no element. A handle an op writes lives for the step, as
        a list an op builds does. A buffer that keeps one past its step owns it in the
        program's list table. An op reading the elements reads the list laid out.
    }];

    let parameters = (ins "::mlir::Type":$list);
    let assemblyFormat = "`<` $list `>`";
    let genVerifyDecl = 1;

    let extraClassDeclaration = [{
        ListType getListType() const { return ::llvm::cast<ListType>(getList()); }
    }];
}

// One string array per entity of a MERGE pattern: the label set of each chain node,
// or the property names of each node and each hop. Both db.merge and nl.merge carry
// these lists, so the constraint lives beside the types the two dialects share.
def StrArrayArrayAttr : TypedArrayAttrBase<StrArrayAttr, "array of string arrays">;

// A parameter standing in a label list carries the label type: what it binds is checked
// against that type when the program runs, and nothing else may be written there
def LabelParameterAttr : Attr<
    And<[ParameterAttr.predicate,
         CPred<"::llvm::isa<::mlir::storage::LabelIDType>(::llvm::cast<::mlir::storage::ParameterAttr>($_self).getType())">]>,
    "parameter of label type">;

def LabelRef : AnyAttrOf<[StrAttr, LabelParameterAttr], "label name or parameter of label type">;
def LabelRefArrayAttr : TypedArrayAttrBase<LabelRef, "array of label names or parameters">;
def LabelRefArrayArrayAttr : TypedArrayAttrBase<LabelRefArrayAttr, "array of label conjunctions">;

// The edge type sibling: a parameter in an edge type list carries the edge type id type
def EdgeTypeParameterAttr : Attr<
    And<[ParameterAttr.predicate,
         CPred<"::llvm::isa<::mlir::storage::EdgeTypeIDType>(::llvm::cast<::mlir::storage::ParameterAttr>($_self).getType())">]>,
    "parameter typed edge_type_id">;

def EdgeTypeRef : AnyAttrOf<[StrAttr, EdgeTypeParameterAttr], "edge type name or parameter typed edge_type_id">;
def EdgeTypeRefArrayAttr : TypedArrayAttrBase<EdgeTypeRef, "array of edge type names or parameters">;
def EdgeTypeRefArrayArrayAttr : TypedArrayAttrBase<EdgeTypeRefArrayAttr, "array of edge type disjunctions">;

#endif // STORAGE_TYPES
