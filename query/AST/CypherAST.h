#pragma once

#include <memory>
#include <vector>
#include <stdint.h>
#include <string_view>
#include <unordered_map>

namespace db {

class SourceManager;
class DiagnosticsManager;
class Parameter;
class Symbol;
class SymbolChain;
class LabelExpr;
class QualifiedName;
class QuantifiedPath;
class FunctionInvocation;
class Literal;
class NullLiteral;
class BoolLiteral;
class IntegerLiteral;
class DoubleLiteral;
class StringLiteral;
class CharLiteral;
class ListLiteral;
class MapLiteral;
class WildcardLiteral;
class NormalFormLiteral;
class EmbeddingLiteral;
class Expr;
class ExprChain;
class BinaryExpr;
class LogicalExpr;
class LiteralExpr;
class EntityTypeExpr;
class ExistsExpr;
class CountSubqueryExpr;
class CollectSubqueryExpr;
class ParameterExpr;
class PropertyExpr;
class PropertyLookupExpr;
class StringExpr;
class SymbolExpr;
class UnaryExpr;
class FunctionInvocationExpr;
class IndexExpr;
class ListExpr;
class ListSliceExpr;
class ListComprehensionExpr;
class PatternComprehensionExpr;
class ListPredicateExpr;
class ReduceExpr;
class AllReduceExpr;
class MapProjectionExpr;
class CaseExpr;
class Pattern;
class PatternElement;
class EntityPattern;
class NodePattern;
class EdgePattern;
class Projection;
class Stmt;
class SubStmt;
class SetItem;
class Limit;
class Skip;
class OrderBy;
class OrderByItem;
class StmtContainer;
class MatchStmt;
class ShortestPathStmt;
class CallStmt;
class CallSubqueryStmt;
class CreateStmt;
class MergeStmt;
class NextSegmentStmt;
class SetStmt;
class RemoveStmt;
class DeleteStmt;
class QueryCommand;
class SinglePartQuery;
class UnionQuery;
class ConditionalQuery;
class ChangeQuery;
class ReturnStmt;
class WhereClause;
class YieldClause;
class YieldItems;
class DeclContext;
class VarDecl;
class MapShape;
class ParameterDecl;
class NodePatternData;
class EdgePatternData;
class CypherParserState;
class ListGraphQuery;
class ListAvailableGraphsQuery;
class CreateGraphQuery;
class ProcedureLookup;
class ProcedureManager;
class LoadGraphQuery;
class LoadGMLQuery;
class LoadParquetQuery;
class LoadJsonlQuery;
class LoadCommitQuery;
class S3ConnectQuery;
class S3TransferQuery;
class CommitQuery;
class ShowProceduresQuery;
class LoadCSVStmt;
class CreateVectorIndexQuery;
class LoadVectorQuery;
class LoadEmbeddingQuery;
class DeleteVectorIndexQuery;
class ShowVectorIndexesQuery;
class InstallExtensionQuery;
class ShowExtensionsQuery;
class VectorSearchStmt;
class CreateNodePropertyIndexQuery;
class CreateEdgePropertyIndexQuery;
class DropIndexQuery;
class MergeDataPartsQuery;
class UnwindStmt;
class WithStmt;
class ExplainRequest;

class CypherAST {
public:
    friend Parameter;
    friend Symbol;
    friend SymbolChain;
    friend LabelExpr;
    friend QualifiedName;
    friend QuantifiedPath;
    friend FunctionInvocation;
    friend Literal;
    friend NullLiteral;
    friend BoolLiteral;
    friend IntegerLiteral;
    friend DoubleLiteral;
    friend StringLiteral;
    friend CharLiteral;
    friend ListLiteral;
    friend MapLiteral;
    friend WildcardLiteral;
    friend NormalFormLiteral;
    friend EmbeddingLiteral;
    friend ExprChain;
    friend BinaryExpr;
    friend LogicalExpr;
    friend LiteralExpr;
    friend EntityTypeExpr;
    friend ExistsExpr;
    friend CountSubqueryExpr;
    friend CollectSubqueryExpr;
    friend ParameterExpr;
    friend PropertyExpr;
    friend PropertyLookupExpr;
    friend StringExpr;
    friend SymbolExpr;
    friend UnaryExpr;
    friend FunctionInvocationExpr;
    friend IndexExpr;
    friend ListExpr;
    friend ListSliceExpr;
    friend ListComprehensionExpr;
    friend PatternComprehensionExpr;
    friend ListPredicateExpr;
    friend ReduceExpr;
    friend AllReduceExpr;
    friend MapProjectionExpr;
    friend CaseExpr;
    friend Pattern;
    friend PatternElement;
    friend NodePattern;
    friend EdgePattern;
    friend Projection;
    friend SetItem;
    friend Limit;
    friend Skip;
    friend OrderBy;
    friend OrderByItem;
    friend StmtContainer;
    friend MatchStmt;
    friend ShortestPathStmt;
    friend CallStmt;
    friend CallSubqueryStmt;
    friend CreateStmt;
    friend MergeStmt;
    friend NextSegmentStmt;
    friend SetStmt;
    friend RemoveStmt;
    friend DeleteStmt;
    friend ReturnStmt;
    friend WhereClause;
    friend YieldClause;
    friend YieldItems;
    friend SinglePartQuery;
    friend UnionQuery;
    friend ConditionalQuery;
    friend ChangeQuery;
    friend DeclContext;
    friend VarDecl;
    friend MapShape;
    friend ParameterDecl;
    friend NodePatternData;
    friend EdgePatternData;
    friend LoadGraphQuery;
    friend ListGraphQuery;
    friend ListAvailableGraphsQuery;
    friend CreateGraphQuery;
    friend LoadGMLQuery;
    friend LoadParquetQuery;
    friend LoadJsonlQuery;
    friend LoadCommitQuery;
    friend S3ConnectQuery;
    friend S3TransferQuery;
    friend CommitQuery;
    friend ShowProceduresQuery;
    friend LoadCSVStmt;
    friend CreateVectorIndexQuery;
    friend LoadVectorQuery;
    friend LoadEmbeddingQuery;
    friend DeleteVectorIndexQuery;
    friend ShowVectorIndexesQuery;
    friend InstallExtensionQuery;
    friend ShowExtensionsQuery;
    friend VectorSearchStmt;
    friend CreateNodePropertyIndexQuery;
    friend CreateEdgePropertyIndexQuery;
    friend DropIndexQuery;
    friend MergeDataPartsQuery;
    friend UnwindStmt;
    friend WithStmt;

    using QueryCommands = std::vector<QueryCommand*>;

    struct Checkpoint {
        size_t _parameters {0};
        size_t _symbols {0};
        size_t _symbolChains {0};
        size_t _labelExprs {0};
        size_t _qualifiedNames {0};
        size_t _quantifiedPaths {0};
        size_t _functionInvocations {0};
        size_t _literals {0};
        size_t _expressions {0};
        size_t _exprChains {0};
        size_t _patterns {0};
        size_t _patternElems {0};
        size_t _entityPatterns {0};
        size_t _projections {0};
        size_t _whereClauses {0};
        size_t _yieldClauses {0};
        size_t _yieldItems {0};
        size_t _stmts {0};
        size_t _subStmts {0};
        size_t _setItems {0};
        size_t _orderByItems {0};
        size_t _stmtContainers {0};
        size_t _queries {0};
        size_t _subQueries {0};
        size_t _declContexts {0};
        size_t _varDecls {0};
        size_t _parameterDecls {0};
        size_t _nodePatternDatas {0};
        size_t _edgePatternDatas {0};
        size_t _unnamedVarIdentifiers {0};
    };

    CypherAST(const ProcedureManager* procedures,
              std::string_view queryString);

    ~CypherAST();

    CypherAST(const CypherAST&) = delete;
    CypherAST(CypherAST&&) = delete;
    CypherAST& operator=(const CypherAST&) = delete;
    CypherAST& operator=(CypherAST&&) = delete;

    const QueryCommands& queries() const { return _queries; }

    // Moves a command out of the top-level list and into the one a holder reads it
    // through, once that holder is built over it
    void nestQuery(QueryCommand* query);

    void saveCheckpoint(Checkpoint& checkpoint) const;
    void rollback(const Checkpoint& checkpoint);

    const std::vector<Expr*>& getExpressions() const { return _expressions; }
    const std::vector<EntityPattern*>& getEntityPatterns() const { return _entityPatterns; }

    std::string* createString();

    SourceManager* getSourceManager() { return _sourceManager; }
    const SourceManager* getSourceManager() const { return _sourceManager; }

    DiagnosticsManager* getDiagnosticsManager() { return _diagnosticsManager; }
    const DiagnosticsManager* getDiagnosticsManager() const { return _diagnosticsManager; }

    ProcedureLookup* getProcedureLookup() { return _procedureLookup.get(); }
    const ProcedureLookup* getProcedureLookup() const { return _procedureLookup.get(); }

    // What the query's EXPLAIN prefix asks the engine to report, created by the first
    // call. Null for a query carrying no prefix, which is what tells the engine to run
    // it rather than explain it.
    ExplainRequest& explainRequest();
    const ExplainRequest* getExplainRequest() const { return _explainRequest.get(); }

    // A parameter has one value for the whole request, so every $name in it, in any
    // scope, union branch or subquery, reads the same declaration
    ParameterDecl* findParameterDecl(std::string_view name);
    const std::vector<ParameterDecl*>& parameterDecls() const { return _parameterDecls; }

private:
    SourceManager* _sourceManager {nullptr};
    DiagnosticsManager* _diagnosticsManager {nullptr};

    std::vector<Parameter*> _parameters;
    std::vector<Symbol*> _symbols;
    std::vector<SymbolChain*> _symbolChains;
    std::vector<LabelExpr*> _labelExprs;
    std::vector<QualifiedName*> _qualifiedNames;
    std::vector<QuantifiedPath*> _quantifiedPaths;
    std::vector<FunctionInvocation*> _functionInvocations;
    std::vector<Literal*> _literals;
    std::vector<Expr*> _expressions;
    std::vector<ExprChain*> _exprChains;
    std::vector<Pattern*> _patterns;
    std::vector<PatternElement*> _patternElems;
    std::vector<EntityPattern*> _entityPatterns;
    std::vector<Projection*> _projections;
    std::vector<WhereClause*> _whereClauses;
    std::vector<YieldClause*> _yieldClauses;
    std::vector<YieldItems*> _yieldItems;
    std::vector<Stmt*> _stmts;
    std::vector<SubStmt*> _subStmts;
    std::vector<SetItem*> _setItems;
    std::vector<OrderBy*> _orderBys;
    std::vector<OrderByItem*> _orderByItems;
    std::vector<StmtContainer*> _stmtContainers;
    QueryCommands _queries;

    // The commands a top-level one holds: the branches of a union, which the AST
    // owns like any other command but which queries() must not report as scripts of
    // their own
    QueryCommands _subQueries;
    std::vector<DeclContext*> _declContexts;
    std::vector<VarDecl*> _varDecls;
    std::vector<MapShape*> _mapShapes;
    std::vector<ParameterDecl*> _parameterDecls;
    std::unordered_map<std::string_view, ParameterDecl*> _parameterDeclMap;
    std::vector<NodePatternData*> _nodePatternDatas;
    std::vector<EdgePatternData*> _edgePatternDatas;
    std::vector<std::string*> _unnamedVarIdentifiers;

    std::unique_ptr<ProcedureLookup> _procedureLookup;
    std::unique_ptr<ExplainRequest> _explainRequest;

    void addParameter(Parameter* parameter);
    void addSymbol(Symbol* symbol);
    void addSymbolChain(SymbolChain* symbol);
    void addLabelExpr(LabelExpr* expr);
    void addQualifiedName(QualifiedName* name);
    void addQuantifiedPath(QuantifiedPath* path);
    void addLiteral(Literal* literal);
    void addExprChain(ExprChain* exprChain);
    void addExpr(Expr* expr);
    void addPattern(Pattern* pattern);
    void addPatternElement(PatternElement* element);
    void addEntityPattern(EntityPattern* pattern);
    void addProjection(Projection* projection);
    void addWhereClause(WhereClause* clause);
    void addYieldClause(YieldClause* clause);
    void addYieldItems(YieldItems* items);
    void addStmt(Stmt* stmt);
    void addSubStmt(SubStmt* subStmt);
    void addSetItem(SetItem* item);
    void addOrderByItem(OrderByItem* item);
    void addStmtContainer(StmtContainer* container);
    void addQuery(QueryCommand* query);

    void addDeclContext(DeclContext* ctxt);
    void addVarDecl(VarDecl* decl);
    void addMapShape(MapShape* shape);
    void addParameterDecl(ParameterDecl* decl);
    void addNodePatternData(NodePatternData* data);
    void addEdgePatternData(EdgePatternData* data);
    void addFunctionInvocation(FunctionInvocation* invocation);

    template <typename Object>
    void truncateObjects(std::vector<Object*>& objects, size_t count);
};

}
