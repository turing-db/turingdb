#pragma once

#include <span>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "stmt/CallSubqueryStmt.h"
#include "views/GraphView.h"

namespace db {

class CypherAST;
class ParameterMap;
class Expr;
class VarDecl;
class ReadStmtAnalyzer;
class WriteStmtAnalyzer;
class ExprAnalyzer;
class QueryCommand;
class RegularQuery;
class SinglePartQuery;
class UnionQuery;
class ConditionalQuery;
class LoadGraphQuery;
class CreateGraphQuery;
class DeclContext;
class ChangeQuery;
class LoadGMLQuery;
class LoadParquetQuery;
class LoadJsonlQuery;
class ChangeQuery;
class S3ConnectQuery;
class S3TransferQuery;
class CreateVectorIndexQuery;
class LoadVectorQuery;
class LoadEmbeddingQuery;
class InstallExtensionQuery;
class OrderBy;
class Skip;
class Limit;
class ReturnStmt;
class Stmt;
class StmtContainer;
class WithStmt;
class NextSegmentStmt;
class ExistsExpr;
class CountSubqueryExpr;
class CollectSubqueryExpr;
class Pattern;
class Projection;
class Pattern;
class PatternComprehensionExpr;
class CreateNodePropertyIndexQuery;
class CreateEdgePropertyIndexQuery;
class DropIndexQuery;

class CypherAnalyzer {
public:
    CypherAnalyzer(CypherAST* ast, GraphView graphView, const ParameterMap* parameters = nullptr);
    ~CypherAnalyzer();

    CypherAnalyzer(const CypherAnalyzer&) = delete;
    CypherAnalyzer(CypherAnalyzer&&) = delete;
    CypherAnalyzer& operator=(const CypherAnalyzer&) = delete;
    CypherAnalyzer& operator=(CypherAnalyzer&&) = delete;

    CypherAST* getAST() const { return _ast; }

    void analyze();

    // Query types
    void analyze(const SinglePartQuery* query);
    void analyze(const ReturnStmt* returnSt);
    void analyze(WithStmt* withSt);
    void analyze(CallSubqueryStmt* subquery);
    void analyze(NextSegmentStmt* segment);
    void analyze(const LoadGraphQuery* loadGraph);
    void analyze(const CreateGraphQuery* createGraph);
    void analyze(LoadGMLQuery* loadGML);
    void analyze(LoadParquetQuery* loadParquet);
    void analyze(LoadJsonlQuery* loadJsonl);
    void analyze(const S3ConnectQuery* s3Connect);
    void analyze(S3TransferQuery* s3Transfer);
    void analyze(const CreateVectorIndexQuery* query);
    void analyze(const LoadVectorQuery* query);
    void analyze(const LoadEmbeddingQuery* query);
    void analyze(const InstallExtensionQuery* query);
    void analyze(const CreateNodePropertyIndexQuery* query);
    void analyze(const CreateEdgePropertyIndexQuery* query);

    // Analyzes the body of an EXISTS subquery under a scope of its own, seeded with the
    // variables in flight so the body reads them and binds nothing outside itself
    void analyzeExistsBody(ExistsExpr* exists);

    // Analyzes the body of a COUNT subquery, scoped as an EXISTS body is
    void analyzeCountSubqueryBody(CountSubqueryExpr* count);

    // Analyzes the body of a COLLECT subquery, scoped as an EXISTS body is, whose every
    // branch ends in a RETURN of one column
    void analyzeCollectSubqueryBody(CollectSubqueryExpr* collect);

    // Sub-statements
    void analyze(OrderBy* orderBySt, const Projection* projection);
    void analyze(Skip* skipSt);
    void analyze(Limit* limitSt);

private:
    using DeclSet = std::unordered_set<const VarDecl*>;

    // How a branch of a subquery body reads the variables it imports
    enum class BranchImports {
        // Named by the scope clause: the WHEN predicate and every clause of the body read them
        SCOPE_CLAUSE,

        // Named by a leading WITH, which runs once the WHEN predicate has picked the branch
        LEADING_WITH,

        // The table a NEXT segment reads: the WHEN predicate reads it, and a WITH of the
        // body descopes what it does not project, bar what a CALL around the segment imports
        NEXT_SEGMENT,
    };

    CypherAST* _ast {nullptr};
    GraphView _graphView;
    const GraphMetadata& _graphMetadata;
    DeclContext* _ctxt {nullptr};

    std::unique_ptr<ExprAnalyzer> _exprAnalyzer;
    std::unique_ptr<ReadStmtAnalyzer> _readAnalyzer;
    std::unique_ptr<WriteStmtAnalyzer> _writeAnalyzer;

    // What the scope clause of the subquery being analyzed imports, as the body declares
    // it, empty outside one and while a nested body is analyzed under its own. A body
    // importing through a leading WITH holds none: those names are an ordinary projection,
    // which an ordinary WITH descopes.
    std::vector<VarDecl*> _subqueryImports;

    constexpr static int64_t MAX_VECTOR_INDEX_DIMENSION = 8192;

    // The EXISTS and COUNT bodies analyzed so far: a SET analyzes its value expression twice
    std::unordered_set<const RegularQuery*> _analyzedBodies;

    // The declaration each import of a subquery body, and each variable a projection
    // carries on, was made from
    std::unordered_map<const VarDecl*, const VarDecl*> _declSources;

    // The projection whose ORDER BY is being analyzed, and the variables its aggregate or
    // DISTINCT consumed: the ORDER BY reads only its columns, a renamed variable included,
    // so a subquery body there imports those and declares the consumed names itself
    const Projection* _orderedProjection {nullptr};
    DeclSet _consumedVariables;

    void analyzeTopLevelQuery(RegularQuery* query);

    // The shared body of a query and of a subquery's. @param returnRequired says whether a
    // body ending on a reading clause needs a RETURN: an EXISTS body does not
    void analyzeQueryBody(const SinglePartQuery* query, bool returnRequired);

    void analyzeProjection(Projection* projection, const Stmt* clause);
    void openWithScope(WithStmt* withSt);

    // Declares one variable per projected item in @param scope, under the name the item
    // publishes, and records it on the projection for the code generator to bind
    void publishProjection(Projection* projection, DeclContext* scope);

    void setScope(DeclContext* scope);

    // A single query opening on a WITH of plain variables imports them, when no scope
    // clause says what the body reads
    void importThroughLeadingWith(const SinglePartQuery* query, CallSubqueryStmt::Imports& imports) const;

    // `CALL (*)` imports every variable in scope
    void importEveryVariable(CallSubqueryStmt* subquery) const;

    // Analyzes every query of @param body, each under its own scope, seeded with what
    // @param imports names as @param mode reads it. Fills @param returnScopes with the
    // scope each single query's RETURN reads, in the order the branches are written.
    void analyzeSubqueryBody(RegularQuery* body,
                             std::span<const Symbol* const> imports,
                             BranchImports mode,
                             std::vector<DeclContext*>& returnScopes);

    // @returns the scope the query's RETURN reads
    DeclContext* analyzeSubqueryBranch(SinglePartQuery* query,
                                       std::span<const Symbol* const> imports,
                                       BranchImports mode);

    void analyzeConditionalPredicates(ConditionalQuery* conditional,
                                      std::span<const Symbol* const> imports,
                                      BranchImports mode);
    void analyzePredicates(const ConditionalQuery* conditional);

    void importIntoQuery(RegularQuery* query,
                         std::span<const Symbol* const> imports,
                         DeclContext* outer,
                         DeclContext* inner);

    void throwOnPatternPredicateVariable(const Pattern* pattern, const DeclContext* outer) const;

    // Analyzes the body of an EXISTS, COUNT or COLLECT subquery. A UNION in it names its
    // columns when a branch returns them, or when @param dedupNamesColumns and it dedups.
    void analyzeCorrelatedBody(RegularQuery* body, bool dedupNamesColumns);

    void analyzeCorrelatedPredicates(ConditionalQuery* conditional);

    // Analyzes one query of an EXISTS body, correlated with the variables in flight
    void analyzeExistsBranch(const SinglePartQuery* body);

    // Declares in @param inner every variable in flight, and fills @param correlated with
    // those declarations
    void importCorrelatedVariables(DeclContext* inner, std::vector<VarDecl*>& correlated);

    // Declares what a returning body publishes in the scope around the CALL, rejecting a
    // name that scope already holds
    void publishSubqueryReturn(const CallSubqueryStmt* subquery);

    // Declares in @param scope the columns the branches of a body return, under the
    // declarations the first branch makes
    void publishBranchReturns(RegularQuery* body, DeclContext* scope);
    void publishUnionBranchReturn(Projection* branchProjection, const Projection* firstProjection);

    // Adds to a barrier of a subquery body the imports it does not project, so what the
    // scope clause named stays readable below it. Answers whether it added one.
    bool carrySubqueryImports(Projection* projection, bool isAggregate, bool hasGroupingKeys) const;

    // Declares again in @param scope, opened by a barrier of a subquery body, each import
    // the barrier did not carry, and fills @param redeclared with them. A barrier that
    // carries nothing is one only a body run once per row has, where an import holds one
    // value for the whole run.
    void redeclareDroppedImports(DeclContext* scope, std::vector<const VarDecl*>& redeclared) const;

    // Rejects the item that publishes an imported name under another variable
    void throwOnRedeclaredImport(const Projection* projection,
                                 std::string_view import,
                                 const VarDecl* decl) const;
    void analyzeWithAliases(const Projection* projection) const;
    void declareItemAlias(Expr* item, std::string_view alias);
    void analyzeDistinct(const Projection* projection, bool isAggregate) const;
    void analyzeAggregateOrderBy(const Projection* projection) const;
    void throwOnOrderByAggregate(const Projection* projection, const Stmt* clause) const;
    void analyzeAggregateItems(const Projection* projection) const;
    void throwOnImplicitGroupingKey(const Expr* expr,
                                    const Projection* projection,
                                    DeclSet& elements) const;
    bool isGroupWise(const Expr* expr, const Projection* projection) const;
    bool isGroupWise(const Expr* expr, const Projection* projection, DeclSet& elements) const;
    bool isGroupWise(const PatternComprehensionExpr* comprehension,
                     const Projection* projection,
                     DeclSet& elements) const;
    bool joinsGroupWiseVariables(const Pattern* pattern,
                                 const Projection* projection,
                                 DeclSet& elements) const;

    // Whether every variable of the scope around @param body that the body reads is a
    // grouping key or an element
    bool readsGroupWiseVariables(const RegularQuery* body,
                                 const Projection* projection,
                                 const DeclSet& elements) const;

    // Fills @param read with every declaration the query reads, and the ones each was made from
    void collectReadDecls(DeclSet& read) const;

    // Every branch of a union must project the same columns, in the same order and
    // under the same names: the union emits one result table, so a branch naming
    // other columns has no column of that table to fill
    void analyzeUnionColumns(const RegularQuery* first, const RegularQuery* branch) const;
    const Projection* unionBranchProjection(const RegularQuery* branch) const;
    static void collectProjectionNames(const Projection* projection,
                                       std::vector<std::string_view>& names);

    // The branches of a WHEN fill the same columns too, and a branch ending on a write
    // fills none, so either every branch returns them or none does
    void analyzeConditionalColumns(const RegularQuery* first, const RegularQuery* branch) const;

    void throwOnDifferentColumns(std::string_view branches,
                                 std::span<const std::string_view> firstNames,
                                 std::span<const std::string_view> names,
                                 const RegularQuery* branch) const;

    void throwOnReadAfterUpdate(const StmtContainer* stmts) const;
    void analyzeShortestPathReturn(const SinglePartQuery* query) const;
    const VarDecl* findConsumedVariable(const Expr* expr,
                                        const VarDecl* distDecl,
                                        const VarDecl* pathDecl) const;

    // A graph name is the name of its directory, so a separator or a dot is turned away
    void throwIfInvalidGraphName(std::string_view graphName, const void* obj) const;

    void throwIfInvalidPropertyName(std::string_view propertyName, const void* obj) const;

    [[noreturn]] void throwError(std::string_view msg, const void* obj = 0) const;
};

}
