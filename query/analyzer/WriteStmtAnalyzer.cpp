#include "WriteStmtAnalyzer.h"

#include <string>

#include <spdlog/fmt/bundled/format.h>

#include "AnalyzeException.h"
#include "CypherAST.h"
#include "DiagnosticsManager.h"
#include "Overloaded.h"

#include "metadata/TokenName.h"

#include "Literal.h"
#include "EdgePattern.h"
#include "ExprAnalyzer.h"
#include "LabelExpr.h"
#include "NodePattern.h"
#include "ParameterValue.h"
#include "Pattern.h"
#include "PatternElement.h"
#include "Symbol.h"
#include "SymbolChain.h"
#include "decl/DeclContext.h"
#include "decl/EvaluatedType.h"
#include "decl/ParameterDecl.h"
#include "decl/PatternData.h"
#include "decl/VarDecl.h"
#include "expr/Expr.h"
#include "expr/ExprChain.h"
#include "expr/LiteralExpr.h"
#include "expr/ParameterExpr.h"
#include "expr/PropertyExpr.h"
#include "expr/SymbolExpr.h"
#include "stmt/DeleteStmt.h"
#include "stmt/SetItem.h"
#include "stmt/Stmt.h"
#include "stmt/CreateStmt.h"
#include "stmt/MergeStmt.h"
#include "stmt/SetStmt.h"
#include "stmt/RemoveStmt.h"

using namespace db;

WriteStmtAnalyzer::WriteStmtAnalyzer(CypherAST* ast, GraphView graphView)
    : _ast(ast),
    _graphView(graphView),
    _graphMetadata(_graphView.metadata())
{
}

WriteStmtAnalyzer::~WriteStmtAnalyzer() {
}

void WriteStmtAnalyzer::analyze(const Stmt* stmt) {
    switch (stmt->getKind()) {
        case Stmt::Kind::CREATE:
            analyze(static_cast<const CreateStmt*>(stmt));
            break;

        case Stmt::Kind::MERGE:
            analyze(static_cast<const MergeStmt*>(stmt));
            break;

        case Stmt::Kind::SET:
            analyze(static_cast<const SetStmt*>(stmt));
            break;

        case Stmt::Kind::REMOVE:
            analyze(static_cast<const RemoveStmt*>(stmt));
            break;

        case Stmt::Kind::DELETE:
            analyze(static_cast<const DeleteStmt*>(stmt));
            break;

        default:
            throwError(fmt::format("Unsupported write statement type: {}",
                                   (uint64_t)stmt->getKind()),
                       stmt);
            break;
    }
}

void WriteStmtAnalyzer::analyze(const CreateStmt* createStmt) {
    if (const Pattern* pattern = createStmt->getPattern()) {
        throwOnEntityWhere(pattern, "CREATE");
        throwOnUndirectedEdge(pattern);
        analyze(pattern);
    }
}

void WriteStmtAnalyzer::analyze(const MergeStmt* mergeStmt) {
    const Pattern* pattern = mergeStmt->getPattern();

    throwOnEntityWhere(pattern, "MERGE");
    throwOnPropertiesParameter(pattern, "MERGE");
    analyze(pattern);
    throwOnNullProperty(pattern);

    for (const SetStmt* actions : {mergeStmt->getOnCreate(), mergeStmt->getOnMatch()}) {
        if (!actions) {
            continue;
        }

        for (SetItem* item : actions->getItems()) {
            analyze(item);
        }
    }
}

void WriteStmtAnalyzer::analyze(const SetStmt* setStmt) {
    for (SetItem* item : setStmt->getItems()) {
        analyze(item);
    }
}

void WriteStmtAnalyzer::analyze(const RemoveStmt* removeStmt) {
    constexpr bool ALLOW_CREATES = false;

    for (PropertyExpr* property : removeStmt->getProperties()) {
        _exprAnalyzer->analyzePropertyExpr(property, ALLOW_CREATES, ValueType::Invalid);
        _exprAnalyzer->throwIfReadsPartOfAProperty(property);
    }
}

void WriteStmtAnalyzer::analyze(const DeleteStmt* deleteStmt) {
    const ExprChain* exprs = deleteStmt->getExpressions();
    for (Expr* expr : *exprs) {
        _exprAnalyzer->analyzeRootExpr(expr);

        if (expr->isAggregate()) {
            throwError("Invalid use of aggregate expression in this context", deleteStmt);
        }
    }
}

void WriteStmtAnalyzer::analyze(const Pattern* pattern) {
    for (PatternElement* element : pattern->elements()) {
        analyze(element);
    }
}

void WriteStmtAnalyzer::throwOnEntityWhere(const Pattern* pattern, std::string_view clause) const {
    for (const PatternElement* element : pattern->elements()) {
        for (const EntityPattern* entity : element->getEntities()) {
            if (entity->getWhere()) {
                throwError(fmt::format("WHERE is not allowed in a {} pattern", clause), entity);
            }
        }
    }
}

void WriteStmtAnalyzer::throwOnPropertiesParameter(const Pattern* pattern, std::string_view clause) const {
    for (const PatternElement* element : pattern->elements()) {
        for (const EntityPattern* entity : element->getEntities()) {
            if (entity->getPropertiesParameter()) {
                throwError(fmt::format("Parameter maps cannot be used in `{}` patterns (use a literal map instead, e.g. `{{id: $props.id}}`)",
                                       clause),
                           entity);
            }
        }
    }
}

void WriteStmtAnalyzer::throwOnNullProperty(const Pattern* pattern) const {
    for (const PatternElement* element : pattern->elements()) {
        for (const EntityPattern* entity : element->getEntities()) {
            const MapLiteral* properties = entity->getPropertiesMap();
            if (!properties) {
                continue;
            }

            for (const auto& [propertyName, expr] : properties->getHeldEntries()) {
                if (expr->getType() == EvaluatedType::Null) {
                    throwError(fmt::format("MERGE cannot match on property '{}', which is null",
                                           propertyName->getName()),
                               expr);
                }
            }
        }
    }
}

void WriteStmtAnalyzer::throwOnUndirectedEdge(const Pattern* pattern) const {
    for (const PatternElement* element : pattern->elements()) {
        for (const EntityPattern* entity : element->getEntities()) {
            const EdgePattern* edge = dynamic_cast<const EdgePattern*>(entity);
            if (edge && edge->getDirection() == EdgePattern::Direction::Undirected) {
                throwError("Only directed relationships are supported in CREATE", entity);
            }
        }
    }
}

void WriteStmtAnalyzer::analyze(PatternElement* element) {
    const auto& entities = element->getEntities();

    for (EntityPattern* entity : entities) {
        if (NodePattern* node = dynamic_cast<NodePattern*>(entity)) {
            analyze(node);
        } else if (EdgePattern* edge = dynamic_cast<EdgePattern*>(entity)) {
            analyze(edge);
        } else {
            throwError(fmt::format("Unsupported pattern entity type"), entity);
        }
    }

    analyzeNamedPath(element);
}

void WriteStmtAnalyzer::analyzeNamedPath(PatternElement* element) {
    Symbol* symbol = element->getPathSymbol();
    if (!symbol) {
        return;
    }

    const std::string_view name = symbol->getName();

    if (_ctxt->getDecl(name)) {
        throwError(fmt::format("Variable '{}' is already bound: a named path takes a name of its own", name),
                   element);
    }

    VarDecl* decl = _ctxt->getOrCreateNamedVariable(_ast, EvaluatedType::GraphPath, name);
    element->setPathDecl(decl);
}

void WriteStmtAnalyzer::analyze(NodePattern* nodePattern) {
    if (nodePattern->getWhere()) {
        throwError("WHERE cannot be used in a write pattern", nodePattern);
    }

    VarDecl* decl = nullptr;

    if (Symbol* symbol = nodePattern->getSymbol()) {
        decl = _ctxt->getDecl(symbol->getName());
        if (decl) {
            if (holdsAnEntityPerRow(decl->getType())) {
                decl = _ctxt->getOrCreateEntityPatternVariable(_ast, EvaluatedType::NodePattern, symbol->getName());
            }

            // Node already defined. It is either created in the query, or an input to the write query
            if (decl->getType() != EvaluatedType::NodePattern) {
                throwError(fmt::format("Type mismatch. Expected NodePattern but is {} instead ",
                                       EvaluatedTypeName::value(decl->getType())),
                           nodePattern);
            }

            // Already existing vars cannot have constraints
            const bool constrains = nodePattern->getData() != nullptr
                                 || nodePattern->getLabelExpr() != nullptr
                                 || nodePattern->getProperties() != nullptr;
            if (constrains) {
                throwError("Variable already defined", nodePattern);
            }

            nodePattern->setDecl(decl);
            return;
        }
        decl = _ctxt->getOrCreateNamedVariable(_ast, EvaluatedType::NodePattern, symbol->getName());
    } else {
        decl = _ctxt->createUnnamedVariable(_ast, EvaluatedType::NodePattern);
    }

    _toBeCreated.insert(decl);

    NodePatternData* data = NodePatternData::create(_ast);

    nodePattern->setDecl(decl);
    nodePattern->setData(data);

    const LabelExpr* labelExpr = nodePattern->getLabelExpr();
    if (labelExpr == nullptr) {
        throwError("Node pattern must have at least one label", nodePattern);
    }

    if (labelExpr->getKind() != LabelExpr::Kind::LABELS) {
        throwError("Labels in a write pattern can only be joined by ':' or '&'", nodePattern);
    }

    throwIfInvalidTokenNames(labelExpr);
    data->addLabelConstraints(labelExpr->getLabels());

    if (ParameterExpr* parameter = nodePattern->getPropertiesParameter()) {
        analyzeCreatedPropertiesParameter(parameter, "CREATE (", ")", data);
    }

    const MapLiteral* properties = nodePattern->getPropertiesMap();
    if (properties) {
        analyzePropertyValues(properties, nodePattern);

        const PropertyTypeMap& propTypeMap = _graphMetadata.propTypes();

        for (const auto& [propName, expr] : properties->getHeldEntries()) {
            const std::string_view propertyName = propName->getName();
            throwIfInvalidTokenName(propertyName, propName);

            const EvaluatedType exprType = expr->getType();
            if (exprType == EvaluatedType::Null) {
                continue;
            }

            const EvaluatedType writtenType = expr->getCommonType();

            const std::optional<PropertyType> propType = propTypeMap.get(propertyName);
            if (propType) {
                // Property type already exists. A value whose type is only known per row
                // is checked against it as each row is written
                const bool checksTheTypePerRow = writtenType == EvaluatedType::Any;
                if (!checksTheTypePerRow && !ExprAnalyzer::propTypeCompatible(propType->_valueType, writtenType)) {
                    throwError(fmt::format("Cannot evaluate node property: types '{}' and '{}' are incompatible",
                                           ValueTypeName::value(propType->_valueType),
                                           EvaluatedTypeName::value(writtenType)),
                               nodePattern);
                }
                data->addExprConstraint(propertyName, propType->_valueType, expr);
            } else {
                // Property type needs to be created
                const ValueType valueType = evaluatedToValueType(writtenType);
                if (writtenType == EvaluatedType::Any) {
                    data->addExprConstraint(propertyName, valueType, expr);
                    _exprAnalyzer->addCellCreatedProperty(propertyName);
                    continue;
                } else if (valueType == ValueType::Invalid) {
                    throwError(fmt::format("Cannot evaluate node property: unsupported type '{}'", EvaluatedTypeName::value(exprType)),
                               expr);
                }
                data->addExprConstraint(propertyName, valueType, expr);
                _exprAnalyzer->addToBeCreatedType(propertyName, valueType, expr);
            }
        }
    }
}

void WriteStmtAnalyzer::analyze(EdgePattern* edgePattern) {
    if (edgePattern->getWhere()) {
        throwError("WHERE cannot be used in a write pattern", edgePattern);
    }

    VarDecl* decl = nullptr;

    if (Symbol* symbol = edgePattern->getSymbol()) {
        decl = _ctxt->getDecl(symbol->getName());
        if (decl) {
            throwError("Edges cannot be inputs to write queries", edgePattern);
        }

        decl = _ctxt->getOrCreateNamedVariable(_ast, EvaluatedType::EdgePattern, symbol->getName());
    } else {
        decl = _ctxt->createUnnamedVariable(_ast, EvaluatedType::EdgePattern);
    }

    EdgePatternData* data = EdgePatternData::create(_ast);

    edgePattern->setDecl(decl);
    edgePattern->setData(data);

    if (edgePattern->getQuantifiedPath()) {
        throwError("Variable length relationships cannot be used in a write pattern", edgePattern);
    }

    const LabelExpr* typeExpr = edgePattern->getLabelExpr();
    if (typeExpr == nullptr) {
        throwError("Edge pattern must have at least one edge type", edgePattern);
    }

    if (!typeExpr->namesOneLabel()) {
        throwError("An edge in a write pattern takes exactly one edge type, with no '|', '&', ':' or '!'", edgePattern);
    }

    throwIfInvalidTokenNames(typeExpr);
    data->addEdgeTypeConstraints(typeExpr->getLabels());

    if (ParameterExpr* parameter = edgePattern->getPropertiesParameter()) {
        analyzeCreatedPropertiesParameter(parameter, "CREATE [", "]", data);
    }

    const MapLiteral* properties = edgePattern->getPropertiesMap();
    if (properties) {
        analyzePropertyValues(properties, edgePattern);

        const PropertyTypeMap& propTypeMap = _graphMetadata.propTypes();

        for (const auto& [propName, expr] : properties->getHeldEntries()) {
            const std::string_view propertyName = propName->getName();
            throwIfInvalidTokenName(propertyName, propName);

            const EvaluatedType exprType = expr->getType();
            if (exprType == EvaluatedType::Null) {
                continue;
            }

            const EvaluatedType writtenType = expr->getCommonType();

            const std::optional<PropertyType> propType = propTypeMap.get(propertyName);
            if (propType) {
                // Property type already exists. A value whose type is only known per row
                // is checked against it as each row is written
                const bool checksTheTypePerRow = writtenType == EvaluatedType::Any;
                if (!checksTheTypePerRow && !ExprAnalyzer::propTypeCompatible(propType->_valueType, writtenType)) {
                    throwError(fmt::format("Cannot evaluate edge property: types '{}' and '{}' are incompatible",
                                           ValueTypeName::value(propType->_valueType),
                                           EvaluatedTypeName::value(writtenType)),
                               edgePattern);
                }
                data->addExprConstraint(propertyName, propType->_valueType, expr);
            } else {
                // Property type needs to be created
                const ValueType valueType = evaluatedToValueType(writtenType);
                if (writtenType == EvaluatedType::Any) {
                    data->addExprConstraint(propertyName, valueType, expr);
                    _exprAnalyzer->addCellCreatedProperty(propertyName);
                    continue;
                } else if (valueType == ValueType::Invalid) {
                    throwError(fmt::format("Cannot evaluate edge property: unsupported type '{}'", EvaluatedTypeName::value(exprType)),
                               expr);
                }
                data->addExprConstraint(propertyName, valueType, expr);
                _exprAnalyzer->addToBeCreatedType(propertyName, valueType, expr);
            }
        }
    }
}

void WriteStmtAnalyzer::analyzeCreatedPropertiesParameter(ParameterExpr* parameter,
                                                          std::string_view syntaxBefore,
                                                          std::string_view syntaxAfter,
                                                          PatternData* data) {
    _exprAnalyzer->analyzeRootExpr(parameter);
    analyzeWrittenMap(parameter, syntaxBefore, syntaxAfter, data->getCreatedProperties());
}

void WriteStmtAnalyzer::analyzePropertyValues(const MapLiteral* properties, const EntityPattern* pattern) {
    for (const auto& [propName, expr] : *properties) {
        _exprAnalyzer->analyzeRootExpr(expr);

        if (expr->isAggregate()) {
            throwError("Invalid use of aggregate expression in this context", pattern);
        }
    }
}

void WriteStmtAnalyzer::analyze(SetItem* item) {
    const auto visitor = Overloaded {
        // PropertyExprAssign case, e.g;
        // MATCH (n) SET n.age = 10
        // MATCH (n), (m) SET n.age = m.age
        [this, item](const SetItem::PropertyExprAssign& v) {
            PropertyExpr* lhs = v._propTypeExpr;
            Expr* rhs = v._propValueExpr;

            _exprAnalyzer->analyzeRootExpr(rhs);
            const EvaluatedType rhsType = rhs->getType();

            // writing null cannot create a new property
            const bool writesNull = rhsType == EvaluatedType::Null;
            const bool allowCreates = !writesNull;

            const ValueType valType = evaluatedToValueType(rhs->getCommonType());
            const ValueType lhsEvaluatedVt =
                _exprAnalyzer->analyzePropertyExpr(lhs, allowCreates, valType);

            _exprAnalyzer->throwIfReadsPartOfAProperty(lhs);

            const std::string_view propertyName = lhs->getPropName();
            throwIfInvalidTokenName(propertyName, lhs);

            if (rhs->isAggregate()) {
                throwError("Invalid use of aggregate expression in this context", item);
            }

            // A value whose type is only known per row is checked against the property's
            // type as each row is written, and types a property that has none
            const bool writesAValueTypedPerRow = rhsType == EvaluatedType::Any;
            const bool createsTheProperty = writesAValueTypedPerRow && lhsEvaluatedVt == ValueType::Invalid;

            if (createsTheProperty) {
                _exprAnalyzer->addCellCreatedProperty(propertyName);
            }

            if (writesNull || writesAValueTypedPerRow) {
                return;
            }

            if (!ExprAnalyzer::propTypeCompatible(lhsEvaluatedVt, rhsType)) {
                throwError(fmt::format("Cannot evaluate property: types '{}' and '{}' are incompatible",
                                       ValueTypeName::value(lhsEvaluatedVt),
                                       EvaluatedTypeName::value(rhsType)),
                           item);
            }
        },

        // EntityPropertiesAssign case, e.g;
        // MATCH (n) SET n = {name: 'Remy', age: 32}
        [this, item](SetItem::EntityPropertiesAssign& v) {
            analyzePropertiesAssign(v, item);
        },

        // SymbolEntityTypes case
        [this, item](const SetItem::SymbolEntityTypes& v) {
            throwError("SET cannot update entity types yet", item);
        }};

    std::visit(visitor, item->item());
}

void WriteStmtAnalyzer::analyzePropertiesAssign(SetItem::EntityPropertiesAssign& assign, const SetItem* item) {
    SymbolExpr* entity = assign._entity;
    Expr* value = assign._value;

    _exprAnalyzer->analyzeExpr(entity);

    const Symbol* entitySymbol = entity->getSymbol();
    const std::string_view entityName = entitySymbol->getName();
    const std::string_view assignOperator = assign._replaces ? "=" : "+=";
    const EvaluatedType entityType = entity->getType();
    const bool setsAnEntity = entityType == EvaluatedType::NodePattern || entityType == EvaluatedType::EdgePattern;

    if (!setsAnEntity) {
        throwError(fmt::format("SET {} {} ... takes a node or a relationship, not '{}'",
                               entityName,
                               assignOperator,
                               EvaluatedTypeName::value(entityType)),
                   entity);
    }

    _exprAnalyzer->analyzeRootExpr(value);

    if (value->isAggregate()) {
        throwError("Invalid use of aggregate expression in this context", item);
    }

    const std::string syntaxBefore = fmt::format("SET {} {} ", entityName, assignOperator);
    analyzeWrittenMap(value, syntaxBefore, "", assign._createdProperties);
}

void WriteStmtAnalyzer::analyzeWrittenMap(Expr* value,
                                          std::string_view syntaxBefore,
                                          std::string_view syntaxAfter,
                                          std::vector<EntityPropertyConstraint>& created) {
    const EvaluatedType valueType = value->getType();

    if (valueType == EvaluatedType::Map && value->getKind() == Expr::Kind::PARAMETER) {
        analyzeMapParameterProperties(static_cast<ParameterExpr*>(value), created);
    } else if (valueType == EvaluatedType::Map) {
        analyzeMapLiteralProperties(value, created);
    } else if (valueType == EvaluatedType::Any || valueType == EvaluatedType::Null) {
        return;
    } else if (valueType == EvaluatedType::NodePattern || valueType == EvaluatedType::EdgePattern) {
        throwError(fmt::format("{}<node or relationship>{} is not supported yet", syntaxBefore, syntaxAfter), value);
    } else {
        throwError(fmt::format("{}...{} takes a map, not '{}'",
                               syntaxBefore,
                               syntaxAfter,
                               EvaluatedTypeName::value(valueType)),
                   value);
    }
}

void WriteStmtAnalyzer::analyzeMapLiteralProperties(const Expr* value, std::vector<EntityPropertyConstraint>& created) {
    if (value->getKind() != Expr::Kind::LITERAL) {
        return;
    }

    const LiteralExpr* literalExpr = static_cast<const LiteralExpr*>(value);
    const Literal* literal = literalExpr->getLiteral();
    if (literal->getKind() != Literal::Kind::MAP) {
        return;
    }

    for (const auto& [key, expr] : static_cast<const MapLiteral*>(literal)->getHeldEntries()) {
        const std::string_view propertyName = key->getName();
        const EvaluatedType exprType = expr->getType();

        throwIfInvalidTokenName(propertyName, key);

        if (exprType == EvaluatedType::Null) {
            continue;
        }

        const ValueType propertyType = _exprAnalyzer->resolvePropertyType(propertyName);
        const EvaluatedType writtenType = expr->getCommonType();

        if (propertyType != ValueType::Invalid) {
            const bool writesAnotherType = exprType != EvaluatedType::Any
                                        && !ExprAnalyzer::propTypeCompatible(propertyType, writtenType);
            if (writesAnotherType) {
                throwIncompatibleProperty(propertyType, writtenType, expr);
            }

            continue;
        }

        const ValueType createdType = evaluatedToValueType(writtenType);
        const bool hasNoType = createdType == ValueType::Invalid;
        const bool isTypedPerRow = hasNoType && exprType == EvaluatedType::Any;

        if (isTypedPerRow) {
            _exprAnalyzer->addCellCreatedProperty(propertyName);
            continue;
        } else if (hasNoType) {
            throwError(fmt::format("Cannot evaluate property: unsupported type '{}'", EvaluatedTypeName::value(exprType)),
                       expr);
        }

        createProperty(propertyName, createdType, expr, created);
    }
}

// The entries of a map parameter are known at analysis, so each is checked against the
// property it writes as a map literal's entries are
void WriteStmtAnalyzer::analyzeMapParameterProperties(ParameterExpr* expr, std::vector<EntityPropertyConstraint>& created) {
    const ParameterValue& map = expr->getDecl()->getValue();

    for (const auto& [propertyName, entry] : map.getMap()) {
        throwIfInvalidTokenName(propertyName, expr);

        if (entry.isNull()) {
            continue;
        }

        const ValueType propertyType = _exprAnalyzer->resolvePropertyType(propertyName);
        if (propertyType == ValueType::Invalid) {
            createProperty(propertyName, entry.getType(), expr, created);
        } else if (!ExprAnalyzer::propTypeCompatible(propertyType, ParameterDecl::evaluatedTypeOf(entry))) {
            throwIncompatibleProperty(propertyType, ParameterDecl::evaluatedTypeOf(entry), expr);
        }
    }
}

void WriteStmtAnalyzer::throwIncompatibleProperty(ValueType propertyType, EvaluatedType writtenType, const Expr* expr) const {
    throwError(fmt::format("Cannot evaluate property: types '{}' and '{}' are incompatible",
                           ValueTypeName::value(propertyType),
                           EvaluatedTypeName::value(writtenType)),
               expr);
}

void WriteStmtAnalyzer::createProperty(std::string_view propertyName, ValueType createdType, Expr* expr, std::vector<EntityPropertyConstraint>& created) {
    _exprAnalyzer->addToBeCreatedType(propertyName, createdType, expr);
    created.push_back({propertyName, createdType, expr});
}

void WriteStmtAnalyzer::throwIfInvalidTokenName(std::string_view name, const void* obj) const {
    if (TokenName::isValid(name)) {
        return;
    }

    std::string message;
    TokenName::getInvalidMessage(name, message);

    throwError(message, obj);
}

void WriteStmtAnalyzer::throwIfInvalidTokenNames(const LabelExpr* labelExpr) const {
    for (const Symbol* label : *labelExpr->getLabels()) {
        throwIfInvalidTokenName(label->getName(), label);
    }
}

void WriteStmtAnalyzer::throwError(std::string_view msg, const void* obj) const {
    std::string errorStr;
    _ast->getDiagnosticsManager()->createErrorString(msg, obj, errorStr);
    throw AnalyzeException(std::move(errorStr));
}

db::ValueType WriteStmtAnalyzer::evaluatedToValueType(EvaluatedType type) {
    switch (type) {
        case EvaluatedType::Bool:
            return ValueType::Bool;
        case EvaluatedType::Char:
        case EvaluatedType::String:
            return ValueType::String;
        case EvaluatedType::Double:
            return ValueType::Double;
        case EvaluatedType::Integer:
            return ValueType::Int64;
        case EvaluatedType::Embedding:
            return ValueType::Embedding;
        case EvaluatedType::List:
            return ValueType::List;
        case EvaluatedType::DateTime:
            return ValueType::DateTime;
        case EvaluatedType::Duration:
            return ValueType::Duration;
        case EvaluatedType::Point:
            return ValueType::Point;
        case EvaluatedType::Map:
            return ValueType::Map;
        case EvaluatedType::Null:
        case EvaluatedType::NodePattern:
        case EvaluatedType::EdgePattern:
        case EvaluatedType::StringTable:
        case EvaluatedType::Invalid:
        case EvaluatedType::Wildcard:
        case EvaluatedType::NormalForm:
        case EvaluatedType::GraphPath:
        case EvaluatedType::Tuple:
        case EvaluatedType::ValueType:
        case EvaluatedType::Label:
        case EvaluatedType::LabelSet:
        case EvaluatedType::PropertyType:
        case EvaluatedType::EdgeType:
        case EvaluatedType::_SIZE:
        case EvaluatedType::Any:
            return ValueType::Invalid;
        break;
    }

    return ValueType::Invalid;
}

