#pragma once

#include <span>
#include <string_view>
#include <vector>

#include "metadata/PropertyType.h"

#include "SchemaNameRef.h"

namespace db {

class CypherAST;
class Expr;
class LabelExpr;
class SymbolChain;

struct EntityPropertyConstraint {
    std::string_view _propTypeName;
    ValueType _valueType {ValueType::Invalid};
    Expr* _expr {nullptr};
};

class PatternData {
public:
    using ExprConstraints = std::vector<EntityPropertyConstraint>;

    const ExprConstraints& exprConstraints() const { return _exprConstraints; }

    const ExprConstraints& getCreatedProperties() const { return _createdProperties; }
    ExprConstraints& getCreatedProperties() { return _createdProperties; }

    void addExprConstraint(std::string_view typeName, ValueType valueType, Expr* expr);

protected:
    PatternData();
    virtual ~PatternData();

    ExprConstraints _exprConstraints;
    ExprConstraints _createdProperties;
};

class NodePatternData : public PatternData {
public:
    friend CypherAST;

    static NodePatternData* create(CypherAST* ast);

    std::span<const LabelRef> labelConstraints() const { return _labelConstraints; }

    // What the node's label expression asks beyond the labels it must carry
    std::span<const LabelExpr* const> labelExprConstraints() const { return _labelExprConstraints; }

    void addLabelConstraints(const SymbolChain* labels);

    void addLabelExpr(const LabelExpr* labelExpr);

private:
    std::vector<LabelRef> _labelConstraints;
    std::vector<const LabelExpr*> _labelExprConstraints;

    NodePatternData();
    ~NodePatternData() override;
};

class EdgePatternData : public PatternData {
public:
    friend CypherAST;

    static EdgePatternData* create(CypherAST* ast);

    std::span<const EdgeTypeRef> edgeTypeConstraints() const { return _edgeTypeConstraints; }

    // What the edge's type expression asks beyond the types it may have
    std::span<const LabelExpr* const> edgeTypeExprConstraints() const { return _edgeTypeExprConstraints; }

    void addEdgeTypeConstraints(const SymbolChain* edgeTypes);

    void addEdgeTypeExpr(const LabelExpr* typeExpr);

private:
    std::vector<EdgeTypeRef> _edgeTypeConstraints;
    std::vector<const LabelExpr*> _edgeTypeExprConstraints;

    EdgePatternData();
    ~EdgePatternData() override;
};

}
