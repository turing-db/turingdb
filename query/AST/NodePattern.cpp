#include "NodePattern.h"

#include <algorithm>

#include "CypherAST.h"
#include "Literal.h"
#include "expr/SymbolExpr.h"
#include "expr/LiteralExpr.h"
#include "expr/ParameterExpr.h"
#include "expr/EntityTypeExpr.h"
#include "expr/MapProjectionExpr.h"

using namespace db;

NodePattern::NodePattern()
{
}

NodePattern::~NodePattern() {
}

NodePattern* NodePattern::create(CypherAST* ast) {
    NodePattern* pattern = new NodePattern();
    ast->addEntityPattern(pattern);
    return pattern;
}

NodePattern* NodePattern::fromExpr(CypherAST* ast, Expr* expr) {
    if (expr == nullptr) {
        return nullptr;
    }

    if (const SymbolExpr* symbolExpr = dynamic_cast<SymbolExpr*>(expr)) {
        NodePattern* pattern = NodePattern::create(ast);
        pattern->setSymbol(symbolExpr->getSymbol());
        return pattern;
    } else if (LiteralExpr* literalExpr = dynamic_cast<LiteralExpr*>(expr)) {
        if (dynamic_cast<MapLiteral*>(literalExpr->getLiteral())) {
            NodePattern* pattern = NodePattern::create(ast);
            pattern->setProperties(literalExpr);
            return pattern;
        }
    } else if (ParameterExpr* parameterExpr = dynamic_cast<ParameterExpr*>(expr)) {
        NodePattern* pattern = NodePattern::create(ast);
        pattern->setProperties(parameterExpr);
        return pattern;
    } else if (const MapProjectionExpr* projection = dynamic_cast<MapProjectionExpr*>(expr)) {
        Expr* properties = createProperties(ast, projection->getItems());
        if (!properties) {
            return nullptr;
        }

        const SymbolExpr* base = projection->getBase();

        NodePattern* pattern = NodePattern::create(ast);
        pattern->setSymbol(base->getSymbol());
        pattern->setProperties(properties);
        return pattern;
    } else if (const EntityTypeExpr* nodeLabelExpr = dynamic_cast<EntityTypeExpr*>(expr)) {
        if (nodeLabelExpr->getOperand()) {
            return nullptr;
        }

        NodePattern* pattern = NodePattern::create(ast);
        pattern->setSymbol(nodeLabelExpr->getSymbol());
        pattern->setLabelExpr(nodeLabelExpr->getLabelExpr());
        return pattern;
    }

    return nullptr;
}

Expr* NodePattern::createProperties(CypherAST* ast, const MapProjectionExpr::Items& items) {
    const bool literalItems = std::ranges::all_of(items, [](const MapProjectionExpr::Item& item) {
        return item._kind == MapProjectionExpr::ItemKind::Literal;
    });

    if (!literalItems) {
        return nullptr;
    }

    MapLiteral* properties = MapLiteral::create(ast);
    for (const MapProjectionExpr::Item& item : items) {
        properties->addEntry(item._key, item._value);
    }

    return LiteralExpr::create(ast, properties);
}
