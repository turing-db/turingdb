#ifndef STORAGE_ATTRIBUTES
#define STORAGE_ATTRIBUTES

include "mlir/IR/AttrTypeBase.td"
include "mlir/IR/BuiltinAttributeInterfaces.td"

include "StorageDialect.td"

def ParameterAttr : AttrDef<Storage, "Parameter", [TypedAttrInterface]> {
    let mnemonic = "parameter";

    let summary = "A query parameter, bound by name when the program is translated";

    let parameters = (ins StringRefParameter<"name">:$name, AttributeSelfTypeParameter<"">:$type);

    let assemblyFormat = "`<` $name `>`";
    let genVerifyDecl = 1;
}

def MapAttr : AttrDef<Storage, "Map"> {
    let mnemonic = "map";

    let summary = "A constant map: string keys, the empty one included, sorted, each over a literal";

    let parameters = (ins ArrayRefParameter<"mlir::StringAttr">:$keys, ArrayRefParameter<"mlir::Attribute">:$values);

    let skipDefaultBuilders = 1;

    let builders = [
        AttrBuilder<(ins "llvm::MutableArrayRef<std::pair<mlir::StringAttr, mlir::Attribute>>":$entries), [{
            llvm::SmallVector<mlir::StringAttr> keys;
            llvm::SmallVector<mlir::Attribute> values;
            splitSortedEntries(entries, keys, values);

            return $_get($_ctxt, keys, values);
        }]>
    ];

    let extraClassDeclaration = [{
        size_t size() const { return getKeys().size(); }
        bool empty() const { return getKeys().empty(); }
        mlir::Attribute lookup(mlir::StringAttr key) const;

        static void splitSortedEntries(llvm::MutableArrayRef<std::pair<mlir::StringAttr, mlir::Attribute>> entries,
                                       llvm::SmallVectorImpl<mlir::StringAttr>& keys,
                                       llvm::SmallVectorImpl<mlir::Attribute>& values);
    }];

    let hasCustomAssemblyFormat = 1;
    let genVerifyDecl = 1;
}

#endif // STORAGE_ATTRIBUTES
