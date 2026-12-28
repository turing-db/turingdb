#ifndef TURINGDB_DIALECT
#define TURINGDB_DIALECT

include "mlir/IR/OpBase.td"
include "mlir/Interfaces/SideEffectInterfaces.td"

def DB : Dialect {
    let name = "db";
    let summary = "TuringDB dialect";
    let cppNamespace = "::mlir::db";

    // Removes the need to define custom printers for our custom types
    let useDefaultTypePrinterParser = 1;

    // Declare other functions: mlir::turing::db::f()
    let extraClassDeclaration = [{
        void registerTypes(); // Makes MLIR aware of our custom types
    }];

}

def ConstantThroughOperands : NativeOpTrait<"ConstantThroughOperands">;
def ConstantResult : NativeOpTrait<"ConstantResult">;
def ReadsGraph : NativeOpTrait<"ReadsGraph">;
def WritesGraph : NativeOpTrait<"WritesGraph">;

// In place of NoMemoryEffect on an op that may raise on some values: MLIR counts a
// NoMemoryEffect op nothing reads as dead, and its error would go with it
def MayRaise : TraitList<[MemoryEffectsOpInterface, NativeOpTrait<"MayRaise">]>;

// Base, from which all TuringDB dialects are derived.
//
// Pure on an op here says it reads the graph and writes nothing - not that it keeps the
// row count. db.limit and db.sort change the number of rows and carry Pure, and so are
// db.cross_product and db.optional_match wherever their regions are, so a canonicalizer
// added to the pass pipeline has to be told to leave them alone.
class TuringOp<string mnemonic, list<Trait> traits = []>
    : Op<DB, mnemonic, traits>;

class UnaryOp<string mnemonic, list<Trait> traits = []>
    : TuringOp<mnemonic, traits>;

// Arithmetic over two columns: constant when both operands are.
class BinaryOp<string mnemonic, list<Trait> traits = []>
    : TuringOp<mnemonic, !listconcat(traits, [ConstantThroughOperands])>;

#endif //TURINGDB_DIALECT
