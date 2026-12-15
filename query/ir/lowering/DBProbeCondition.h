#pragma once

#include <stddef.h>

#include "mlir/IR/Block.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/Types.h"
#include "mlir/IR/Value.h"
#include "llvm/ADT/ArrayRef.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/SmallVector.h"

#include "DBOps.h"

namespace db {

// The condition of a db.dependent_join read as the program the join's probe can run over the
// rows of a key before it writes a pair: comparisons of an integer column of the table with
// another, or with an integer or a cell of the row, joined by AND, OR, NOT and CASE. A CASE
// answers as a selection between its branches computed for every pair, which is what it
// answers where no op of the condition raises.
class DBProbeCondition {
public:
    DBProbeCondition();
    ~DBProbeCondition();

    // Reads the condition of @param join, whose probe holds the table's columns as @param
    // tableTypes and the row's condition columns as @param rowTypes. False where the
    // condition is no such program.
    bool match(mlir::db::DependentJoin join, llvm::ArrayRef<mlir::Type> tableTypes, llvm::ArrayRef<mlir::Type> rowTypes);

    // Writes the program into @param body, the condition's block of an nl.dependent_probe,
    // which takes the table's columns then the row's, and ends it in the nl.yield of its answer
    void emit(mlir::OpBuilder& builder, mlir::Block* body) const;

private:
    enum class StepKind {
        Equal,
        NotEqual,
        Greater,
        Less,
        GreaterOrEqual,
        LessOrEqual,
        And,
        Or,
        Not,
        Select,
    };

    enum class OperandKind {
        TableColumn,
        RowColumn,
        Step,
        Unknown,
    };

    struct Operand {
        OperandKind _kind {OperandKind::Unknown};
        size_t _index {0};
    };

    // A comparison, AND and OR read _first and _second, NOT _first. A selection answers
    // _second where _first is true and _third elsewhere, null where _third is unknown.
    struct Step {
        StepKind _kind {StepKind::And};
        Operand _first;
        Operand _second;
        Operand _third;
    };

    llvm::ArrayRef<mlir::Type> _tableTypes;
    llvm::ArrayRef<mlir::Type> _rowTypes;
    llvm::DenseMap<mlir::Value, Operand> _operands;
    llvm::SmallVector<Step, 8> _steps;
    Operand _result;

    bool matchBlock(mlir::Block& block);
    bool matchComparison(mlir::Operation* comparison, StepKind kind);
    bool matchConnective(mlir::Operation* connective, StepKind kind);
    bool matchCase(mlir::db::LazyCase lazyCase);

    // The operand @param value is read as; false where the program holds no such value
    bool operandOf(mlir::Value value, Operand& operand) const;

    // The same for a value read as an answer: a step, or a boolean column
    bool answerOf(mlir::Value value, Operand& operand) const;

    mlir::Type typeOf(const Operand& operand) const;
    void addStep(const Step& step, mlir::Value result);
};

}
