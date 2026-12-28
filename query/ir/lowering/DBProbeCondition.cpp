#include "DBProbeCondition.h"

#include "mlir/IR/Location.h"
#include "llvm/Support/Casting.h"

#include "NLChunkTypes.h"
#include "NLOps.h"
#include "StorageTypes.h"

#include "BioAssert.h"

using namespace db;

namespace nl = mlir::nl;
namespace storage = mlir::storage;

DBProbeCondition::DBProbeCondition() {
}

DBProbeCondition::~DBProbeCondition() {
}

bool DBProbeCondition::match(mlir::db::DependentJoin join, llvm::ArrayRef<mlir::Type> tableTypes, llvm::ArrayRef<mlir::Type> rowTypes) {
    mlir::db::Yield yield = join.getConditionYield();
    if (!yield) {
        return false;
    }

    _tableTypes = tableTypes;
    _rowTypes = rowTypes;

    mlir::Block& body = join.getCondition().front();
    for (const mlir::BlockArgument argument : body.getArguments()) {
        const size_t number = argument.getArgNumber();
        const bool ofTheTable = number < tableTypes.size();

        _operands[argument] = ofTheTable ? Operand {OperandKind::TableColumn, number}
                                         : Operand {OperandKind::RowColumn, number - tableTypes.size()};
    }

    return matchBlock(body) && answerOf(yield.getColumns().front(), _result);
}

bool DBProbeCondition::matchBlock(mlir::Block& block) {
    for (mlir::Operation& operation : block.without_terminator()) {
        bool matched = false;

        if (mlir::isa<mlir::db::EqOp>(operation)) {
            matched = matchComparison(&operation, StepKind::Equal);
        } else if (mlir::isa<mlir::db::NeqOp>(operation)) {
            matched = matchComparison(&operation, StepKind::NotEqual);
        } else if (mlir::isa<mlir::db::GtOp>(operation)) {
            matched = matchComparison(&operation, StepKind::Greater);
        } else if (mlir::isa<mlir::db::LtOp>(operation)) {
            matched = matchComparison(&operation, StepKind::Less);
        } else if (mlir::isa<mlir::db::GteOp>(operation)) {
            matched = matchComparison(&operation, StepKind::GreaterOrEqual);
        } else if (mlir::isa<mlir::db::LteOp>(operation)) {
            matched = matchComparison(&operation, StepKind::LessOrEqual);
        } else if (mlir::isa<mlir::db::AndOp>(operation)) {
            matched = matchConnective(&operation, StepKind::And);
        } else if (mlir::isa<mlir::db::OrOp>(operation)) {
            matched = matchConnective(&operation, StepKind::Or);
        } else if (mlir::isa<mlir::db::NotOp>(operation)) {
            matched = matchConnective(&operation, StepKind::Not);
        } else if (mlir::db::LazyCase lazyCase = mlir::dyn_cast<mlir::db::LazyCase>(operation)) {
            matched = matchCase(lazyCase);
        }

        if (!matched) {
            return false;
        }
    }

    return true;
}

bool DBProbeCondition::matchComparison(mlir::Operation* comparison, StepKind kind) {
    Step step;
    step._kind = kind;

    if (!operandOf(comparison->getOperand(0), step._first) || !operandOf(comparison->getOperand(1), step._second)) {
        return false;
    }

    const auto readsANumber = [this](const Operand& operand) {
        const bool isAColumn = operand._kind == OperandKind::TableColumn || operand._kind == OperandKind::RowColumn;
        if (!isAColumn) {
            return false;
        } else if (operand._kind == OperandKind::TableColumn) {
            return nl::holdsIntegers(typeOf(operand));
        }

        const mlir::Type type = typeOf(operand);

        return nl::holdsIntegers(type) || nl::holdsCells(type);
    };

    const bool readsTheTable = step._first._kind == OperandKind::TableColumn || step._second._kind == OperandKind::TableColumn;
    if (!readsTheTable || !readsANumber(step._first) || !readsANumber(step._second)) {
        return false;
    }

    addStep(step, comparison->getResult(0));

    return true;
}

bool DBProbeCondition::matchConnective(mlir::Operation* connective, StepKind kind) {
    Step step;
    step._kind = kind;

    if (!answerOf(connective->getOperand(0), step._first)) {
        return false;
    }

    if (kind != StepKind::Not && !answerOf(connective->getOperand(1), step._second)) {
        return false;
    }

    addStep(step, connective->getResult(0));

    return true;
}

bool DBProbeCondition::matchCase(mlir::db::LazyCase lazyCase) {
    const mlir::OperandRange carried = lazyCase.getColumnsToFilter();
    llvm::SmallVector<Operand, 4> answers;

    for (mlir::Region& branch : lazyCase.getBranches()) {
        mlir::Block& block = branch.front();
        mlir::db::CaseYield yield = mlir::dyn_cast<mlir::db::CaseYield>(block.getTerminator());

        const bool takesTheCarriedColumnsAlone = block.getNumArguments() == carried.size();
        if (!yield || !yield.getForwarded().empty() || !takesTheCarriedColumnsAlone) {
            return false;
        }

        for (const auto [argument, column] : llvm::zip_equal(block.getArguments(), carried)) {
            Operand operand;
            if (!operandOf(column, operand)) {
                return false;
            }

            _operands[argument] = operand;
        }

        Operand answer;
        if (!matchBlock(block) || !answerOf(yield.getValue(), answer)) {
            return false;
        }

        answers.push_back(answer);
    }

    // A branch that is a column, not a step, is written into the selection as it is, so it
    // must hold what the selection answers: nullable booleans
    const auto selectsANullableAnswer = [this](const Operand& operand) {
        if (operand._kind == OperandKind::Step) {
            return true;
        }

        const mlir::Type element = mlir::cast<nl::ChunkType>(typeOf(operand)).getElementType();

        return mlir::isa<storage::NullableType>(element);
    };

    const size_t branchCount = answers.size();
    const bool hasElse = branchCount % 2 == 1;

    Operand otherwise;
    if (hasElse) {
        otherwise = answers.back();
        if (!selectsANullableAnswer(otherwise)) {
            return false;
        }
    }

    for (size_t pair = branchCount / 2; pair-- > 0;) {
        Step step;
        step._kind = StepKind::Select;
        step._first = answers[2 * pair];
        step._second = answers[2 * pair + 1];
        step._third = otherwise;

        if (!selectsANullableAnswer(step._second)) {
            return false;
        }

        _steps.push_back(step);
        otherwise = Operand {OperandKind::Step, _steps.size() - 1};
    }

    if (otherwise._kind != OperandKind::Step) {
        return false;
    }

    _operands[lazyCase.getResult()] = otherwise;

    return true;
}

bool DBProbeCondition::operandOf(mlir::Value value, Operand& operand) const {
    const auto found = _operands.find(value);
    if (found == _operands.end()) {
        return false;
    }

    operand = found->second;

    return true;
}

bool DBProbeCondition::answerOf(mlir::Value value, Operand& operand) const {
    if (!operandOf(value, operand)) {
        return false;
    }

    return operand._kind == OperandKind::Step || nl::holdsBooleans(typeOf(operand));
}

mlir::Type DBProbeCondition::typeOf(const Operand& operand) const {
    bioassert(operand._kind == OperandKind::TableColumn || operand._kind == OperandKind::RowColumn, "A step of a condition has the type its probe gives it");

    return operand._kind == OperandKind::TableColumn ? _tableTypes[operand._index] : _rowTypes[operand._index];
}

void DBProbeCondition::addStep(const Step& step, mlir::Value result) {
    _steps.push_back(step);
    _operands[result] = Operand {OperandKind::Step, _steps.size() - 1};
}

void DBProbeCondition::emit(mlir::OpBuilder& builder, mlir::Block* body) const {
    mlir::MLIRContext* const context = builder.getContext();
    const mlir::Location loc = builder.getUnknownLoc();
    const mlir::Type answerType = nl::ChunkType::get(context, storage::NullableType::get(context, builder.getI1Type()));
    const size_t tableCount = _tableTypes.size();

    llvm::SmallVector<mlir::Value, 8> answers;
    const auto valueOf = [body, tableCount, &answers](const Operand& operand) {
        switch (operand._kind) {
            case OperandKind::TableColumn:
                return mlir::Value(body->getArgument(static_cast<unsigned>(operand._index)));
            break;
            case OperandKind::RowColumn:
                return mlir::Value(body->getArgument(static_cast<unsigned>(tableCount + operand._index)));
            break;
            case OperandKind::Step:
                return answers[operand._index];
            break;
            case OperandKind::Unknown:
                return mlir::Value();
            break;
        }

        return mlir::Value();
    };

    builder.setInsertionPointToEnd(body);

    for (const Step& step : _steps) {
        const mlir::Value first = valueOf(step._first);
        const mlir::Value second = valueOf(step._second);

        switch (step._kind) {
            case StepKind::Equal:
                answers.push_back(builder.create<nl::Eq>(loc, answerType, first, second).getResult());
            break;
            case StepKind::NotEqual:
                answers.push_back(builder.create<nl::Neq>(loc, answerType, first, second).getResult());
            break;
            case StepKind::Greater:
                answers.push_back(builder.create<nl::Gt>(loc, answerType, first, second).getResult());
            break;
            case StepKind::Less:
                answers.push_back(builder.create<nl::Lt>(loc, answerType, first, second).getResult());
            break;
            case StepKind::GreaterOrEqual:
                answers.push_back(builder.create<nl::Gte>(loc, answerType, first, second).getResult());
            break;
            case StepKind::LessOrEqual:
                answers.push_back(builder.create<nl::Lte>(loc, answerType, first, second).getResult());
            break;
            case StepKind::And:
                answers.push_back(builder.create<nl::And>(loc, answerType, first, second).getResult());
            break;
            case StepKind::Or:
                answers.push_back(builder.create<nl::Or>(loc, answerType, first, second).getResult());
            break;
            case StepKind::Not:
                answers.push_back(builder.create<nl::Not>(loc, answerType, first).getResult());
            break;
            case StepKind::Select:
                answers.push_back(builder.create<nl::Case>(loc, answerType, mlir::ValueRange {first}, mlir::ValueRange {second}, valueOf(step._third)).getResult());
            break;
        }
    }

    builder.create<nl::Yield>(loc, mlir::ValueRange {valueOf(_result)});
}
