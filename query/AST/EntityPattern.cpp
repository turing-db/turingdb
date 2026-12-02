#include "EntityPattern.h"

#include "Literal.h"
#include "expr/LiteralExpr.h"
#include "expr/ParameterExpr.h"

using namespace db;

EntityPattern::EntityPattern()
{
}

EntityPattern::~EntityPattern() {
}

MapLiteral* EntityPattern::getPropertiesMap() const {
    if (!_properties || _properties->getKind() != Expr::Kind::LITERAL) {
        return nullptr;
    }

    Literal* literal = static_cast<LiteralExpr*>(_properties)->getLiteral();
    if (literal->getKind() != Literal::Kind::MAP) {
        return nullptr;
    }

    return static_cast<MapLiteral*>(literal);
}

ParameterExpr* EntityPattern::getPropertiesParameter() const {
    if (!_properties || _properties->getKind() != Expr::Kind::PARAMETER) {
        return nullptr;
    }

    return static_cast<ParameterExpr*>(_properties);
}
