#pragma once

#include <span>
#include <vector>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include "decl/EvaluatedType.h"
#include "decl/ExprType.h"
#include "expr/CaseExpr.h"
#include "metadata/PropertyType.h"
#include "metadata/ValueComponent.h"
#include "views/GraphView.h"

namespace db {
class GraphMetadata;
}

namespace db {

class CypherAST;
class CypherAnalyzer;
class ParameterMap;
class ParameterValue;
class DeclContext;
class FunctionResolver;
class LoadCSVStmt;
class VarDecl;
class Expr;
class BinaryExpr;
class LogicalExpr;
class UnaryExpr;
class SymbolExpr;
class LiteralExpr;
class ParameterExpr;
class PropertyExpr;
class PropertyLookupExpr;
class StringExpr;
class EntityTypeExpr;
class FunctionInvocationExpr;
class IndexExpr;
class Symbol;
class NodePattern;
class EdgePattern;
class ListExpr;
class ListComprehensionExpr;
class ListPredicateExpr;
class ReduceExpr;
class AllReduceExpr;
class MapProjectionExpr;
class ExistsExpr;
class CountSubqueryExpr;
class CollectSubqueryExpr;
class ListSliceExpr;
class MapLiteral;
class MapShape;
class PatternComprehensionExpr;
class ReadStmtAnalyzer;

class ExprAnalyzer {
public:
    ExprAnalyzer(CypherAST* ast, const GraphView& graphView, const ParameterMap* parameters = nullptr);
    ~ExprAnalyzer();

    ExprAnalyzer(const ExprAnalyzer&) = delete;
    ExprAnalyzer(ExprAnalyzer&&) = delete;
    ExprAnalyzer& operator=(const ExprAnalyzer&) = delete;
    ExprAnalyzer& operator=(ExprAnalyzer&&) = delete;

    void setDeclContext(DeclContext* ctxt) { _ctxt = ctxt; }

    // The analyzer an EXISTS body is analyzed by: its statements are a query of their own,
    // which only the query analyzer knows how to walk
    void setQueryAnalyzer(CypherAnalyzer* analyzer) { _queryAnalyzer = analyzer; }

    // The analyzer of the MATCH a pattern comprehension holds its pattern as, which
    // declares the variables that pattern binds
    void setReadAnalyzer(ReadStmtAnalyzer* readAnalyzer) { _readAnalyzer = readAnalyzer; }

    // Collects, while set, every variable an expression reads from a scope enclosing the
    // current one. A hop of a quantified pattern analyses its predicate in a scope of its
    // own, and what that predicate reaches out of it is what the exploration must hand it
    void setImportSink(std::vector<const VarDecl*>* sink) { _importSink = sink; }
    std::vector<const VarDecl*>* getImportSink() const { return _importSink; }

    // Declares the statement a CSV row variable is loaded by, so `row[2]` and `row.age`
    // resolve to fields of that statement rather than to accesses of their own
    void registerCSVSource(const VarDecl* alias, LoadCSVStmt* loadCSV);

    // A subquery body reads an imported row through a declaration of its own, which reads
    // the fields of the load the source was bound by
    void importCSVSource(const VarDecl* imported, const VarDecl* source);

    // Expressions
    void analyzeRootExpr(Expr* expr);
    void analyzeExpr(Expr* expr);
    void analyzeBinaryExpr(BinaryExpr* expr);
    void analyzeLogicalExpr(LogicalExpr* expr);
    void analyzeUnaryExpr(UnaryExpr* expr);
    void analyzeSymbolExpr(SymbolExpr* expr);
    void analyzeLiteralExpr(LiteralExpr* expr);
    void analyzeParameterExpr(ParameterExpr* expr);
    void analyzeListExpr(ListExpr* expr);
    void analyzeListComprehensionExpr(ListComprehensionExpr* expr);
    void analyzePatternComprehensionExpr(PatternComprehensionExpr* expr);
    void analyzeListPredicateExpr(ListPredicateExpr* expr);
    void analyzeReduceExpr(ReduceExpr* expr);
    void analyzeAllReduceExpr(AllReduceExpr* expr);
    void analyzeMapProjectionExpr(MapProjectionExpr* expr);
    void analyzeCaseExpr(CaseExpr* expr);
    void analyzeExistsExpr(ExistsExpr* expr);
    void analyzeCountSubqueryExpr(CountSubqueryExpr* expr);
    void analyzeCollectSubqueryExpr(CollectSubqueryExpr* expr);
    void analyzeStringExpr(StringExpr* expr);
    void analyzeEntityTypeExpr(EntityTypeExpr* expr);
    void analyzeTypeTestOfAnExpr(EntityTypeExpr* expr, Expr* operand);
    void analyzeFuncInvocExpr(FunctionInvocationExpr* expr, const FunctionResolver* resolver);
    void analyzeIndexExpr(IndexExpr* expr);
    void analyzeListSliceExpr(ListSliceExpr* expr);
    void analyzePropertyLookupExpr(PropertyLookupExpr* expr);

    ValueType analyzePropertyExpr(PropertyExpr* expr,
                                  bool allowCreate = false,
                                  ValueType defaultType = ValueType::Invalid);

    // A write and an index name a property of the graph; a component read off one and a key
    // read out of one are computed from it, and name nothing that can be written or indexed.
    void throwIfReadsPartOfAProperty(const PropertyExpr* expr);

    void addToBeCreatedType(std::string_view name, ValueType type, const void* obj = nullptr);

    // A property a write of a value whose type is only known per row creates as it runs,
    // which a read later in the query reads as such a value
    void addCellCreatedProperty(std::string_view name);

    static bool propTypeCompatible(ValueType vt, EvaluatedType exprType);

    // The type property @param name has in this query: the graph's, or the one a write
    // earlier in the query creates it with. Invalid for a name neither knows.
    ValueType resolvePropertyType(std::string_view name) const;

    // The value bound to the parameter @param name, or an error at @param obj when none is
    const ParameterValue& boundParameterValue(std::string_view name, const void* obj) const;

    /// Adds an empty declaration for the given NodePattern
    void registerNodePatternDeclaration(const NodePattern* node);

    /// Adds an empty declaration for the given EdgePattern
    void registerEdgePatternDeclaration(const EdgePattern* edge);

private:
    CypherAST* _ast {nullptr};
    CypherAnalyzer* _queryAnalyzer {nullptr};
    GraphView _graphView;
    const ParameterMap* _parameters {nullptr};
    DeclContext* _ctxt {nullptr};
    ReadStmtAnalyzer* _readAnalyzer {nullptr};
    const GraphMetadata& _graphMetadata;

    std::unordered_map<std::string_view, ValueType> _toBeCreatedTypes;
    std::unordered_set<std::string_view> _cellCreatedProperties;

    // The LOAD CSV each row variable in scope was bound by
    std::unordered_map<const VarDecl*, LoadCSVStmt*> _csvSources;

    std::unordered_set<const Expr*> _analyzedExprs;
    std::vector<const VarDecl*>* _importSink {nullptr};

    // The declaration a name reads as, noting it when it came from an enclosing scope
    VarDecl* resolveVariable(std::string_view name);

    // Lets @param expr and the expressions under it be analyzed again, as a reduce's body
    // is once its accumulator has widened
    void forgetAnalysis(const Expr* expr);

    template <typename FoldExpr>
    void openFoldScope(FoldExpr* expr, std::string_view foldName);

    template <typename FoldExpr>
    void closeFoldScope(FoldExpr* expr);

    void analyzeListElements(Expr* expr, std::span<Expr* const> elements);
    void analyzeMapEntries(Expr* expr, const MapLiteral* map);

    // What a read of @param key out of a value of @param mapType is typed as: the type of
    // the field where the map names its keys and holds this one, a tagged cell otherwise
    static ExprType mapKeyReadType(const ExprType& mapType, std::string_view key);

    // The keys of @param map and the type of the value under each, for a map built per row.
    // Null for a map of literals, which is a constant the plan reads the keys of itself, and
    // for one holding a value of no type a column carries.
    const MapShape* mapShapeOf(const MapLiteral* map);

    // The type a CASE has once @param branch is folded into the type its earlier branches
    // already share, reporting a pair no column type can hold
    EvaluatedType unifyCaseBranch(EvaluatedType carried, const Expr* branch) const;

    // Rejects a CASE subject that is not a value
    void requireCaseSubject(const Expr* subject) const;

    // One WHEN value of @param branch, read as a predicate when the CASE has no subject
    // and as something to compare that subject against when it has one
    void analyzeCaseTest(const CaseExpr::Branch& branch, const Expr* subject, CaseExpr::Test& test);

    // The type the arguments of a call to @param name share, folded the way a CASE folds
    // its branches, reporting a pair no column type can hold
    EvaluatedType unifiedArgumentType(std::string_view name, std::span<Expr* const> args) const;

    // row[i] over a LOAD CSV row, which reads a field rather than an element. A constant
    // index names the field the load publishes it under; a computed one names none
    void analyzeCSVRowIndex(IndexExpr* expr);

    Expr* createDottedForm(const IndexExpr* expr);

    [[noreturn]] void throwTargetInsideAProperty(const PropertyExpr* expr, const VarDecl* varDecl);

    // The component @param name names of a value of @param ownerType, an instant, a duration
    // or a point. Raises where it names none.
    void resolveComponent(const Expr* expr,
                          EvaluatedType ownerType,
                          std::string_view name,
                          ValueComponent& component) const;

    LoadCSVStmt* findCSVSource(const VarDecl* alias) const;

    // The declaration the load publishes field @param slot under, created by the first
    // access to reach that field so every later one resolves to the same column
    VarDecl* declareCSVField(LoadCSVStmt& loadCSV, size_t slot);

    [[noreturn]] void throwError(std::string_view msg, const void* obj = 0) const;
};

}
