//===----------------------------------------------------------------------===//
//                         DuckDB
//
// mysql_sql_writer.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/query_node.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/tableref.hpp"

#include "mysql_types.hpp"

namespace duckdb {
class BaseTableRef;
class CaseExpression;
class TableCatalogEntry;
class FunctionArgument;
class CastExpression;
class ClientContext;
class ColumnRefExpression;
class FunctionExpression;
class OperatorExpression;
class RecursiveCTENode;
class SelectNode;
class SetOperationNode;
class SubqueryExpression;
class WindowExpression;
class CommonTableExpressionMap;

//! Serializes a parsed query tree into MySQL-compatible SQL.
//! This mirrors the structure of the DuckDB ToString() methods, with MySQL-specific
//! differences applied during serialization:
//! * identifiers are quoted with backticks
//! * string literals escape backslashes (MySQL treats backslash as an escape character)
//! * cast types are remapped (e.g. INTEGER -> SIGNED, VARCHAR -> CHAR)
//! * functions are remapped where semantics are identical under a different name
//!   (e.g. count_star() -> count(*), log -> log10, length -> char_length)
//! * ORDER BY entries get an explicit NULL ordering key (MySQL sorts NULLs first when
//!   ascending, DuckDB defaults to NULLS LAST)
//! * unnamed derived tables get a generated alias (required by MySQL)
//! * the literals a FLOAT column is compared with in a WHERE / ON clause are written as the FLOAT values DuckDB
//!   casts them to (MySQL compares a FLOAT column with a DECIMAL / integer / string literal as DOUBLE values)
//! * zero (and, optionally, incomplete) dates are read as NULL, so the tables with DATE / DATETIME / TIMESTAMP
//!   columns are replaced with derived tables that return these values as NULL, and the references to such
//!   columns of the UPDATE / DELETE target table (which cannot be a derived table) are replaced likewise
//! * MySQL VECTOR columns are read as BLOB, but cannot be compared with binary strings: they are cast to BINARY,
//!   in the same derived tables and references as the dates
//! Constructs that cannot be serialized are rejected up-front by MySQLCatalog::SupportsPushdown -
//! encountering them here is an internal error.
struct MySQLVersion;

class MySQLSQLWriter {
public:
	MySQLSQLWriter(ClientContext &context, const MySQLVersion &version, optional_ptr<Catalog> catalog = nullptr);

	//! Convert a query node to a MySQL-compatible SQL string, the tables are looked up in the catalog
	static vector<string> ToStatements(ClientContext &context, const MySQLVersion &version, Catalog &catalog,
	                                   const QueryNode &node);
	//! Convert a statement to a MySQL-compatible SQL string
	static vector<string> ToStatements(ClientContext &context, const MySQLVersion &version,
	                                   const SQLStatement &statement);
	//! Convert a query node to a MySQL-compatible SQL string without looking up its tables: they do not have to
	//! exist in MySQL, and their zero dates are not replaced with NULLs
	static string ToSQL(ClientContext &context, const MySQLVersion &version, const QueryNode &node);
	//! Convert an expression to a MySQL-compatible SQL string
	static string ToSQL(ClientContext &context, const MySQLVersion &version, const ParsedExpression &expr);

private:
	string WriteQueryNode(const QueryNode &node);
	string WriteQueryNodeInternal(const QueryNode &node);
	string WriteSelectNode(const SelectNode &node);
	string WriteUpdateNode(const UpdateQueryNode &node);
	string WriteDeleteNode(const DeleteQueryNode &node);
	string WriteSetOperationNode(const SetOperationNode &node);
	string WriteRecursiveCTENode(const RecursiveCTENode &node);
	string WriteCTEMap(const CommonTableExpressionMap &cte_map);
	string WriteResultModifiers(const QueryNode &node,
	                            optional_ptr<const vector<unique_ptr<ParsedExpression>>> select_list);
	string WriteOrderList(const vector<OrderByNode> &orders,
	                      optional_ptr<const vector<unique_ptr<ParsedExpression>>> select_list);

	string WriteTableRef(const TableRef &ref);
	string WriteBaseTableRef(const BaseTableRef &base);
	string WriteNormalizedBaseTableRef(const BaseTableRef &base,
	                                   optional_ptr<const ParsedExpression> where_clause = nullptr);
	optional_ptr<TableCatalogEntry> LookupTable(const BaseTableRef &base);
	case_insensitive_set_t GetDateColumns(const BaseTableRef &base);
	case_insensitive_set_t GetVectorColumns(const BaseTableRef &base);
	string WriteRawDateCondition(const ParsedExpression &conjunct, const string &binding_name,
	                             const case_insensitive_set_t &date_columns);
	string WriteDMLWhereClause(const ParsedExpression &condition);
	void SetDMLTarget(const TableRef &target);
	void AddToTableScope(const TableRef &ref);
	bool IsFloatColumn(const ParsedExpression &expr);
	bool TryGetLiteral(const ParsedExpression &expr, Value &result);
	bool TryWriteFloatLiterals(ExpressionType comparison_type, const ParsedExpression &column,
	                           const vector<reference<const ParsedExpression>> &literals, vector<string> &result);

	string WriteExpression(const ParsedExpression &expr);
	string WriteExpressionList(const vector<unique_ptr<ParsedExpression>> &expressions, const string &separator = ", ");
	string WriteArgumentList(const vector<FunctionArgument> &arguments);
	string WriteFunction(const FunctionExpression &func);
	string WriteFunctionCall(const string &function_name, const vector<FunctionArgument> &children, bool distinct);
	string WriteWindow(const WindowExpression &window);
	string WriteOperator(const OperatorExpression &op);
	string WriteCase(const CaseExpression &case_expr);
	string WriteSubquery(const SubqueryExpression &subquery);
	string WriteColumnRef(const ColumnRefExpression &column_ref);
	string WriteConstant(const Value &value);
	string WriteCastType(const LogicalType &type);
	string WriteIdentifier(const string &identifier);

	vector<string> WriteStatement(const SQLStatement &statement);
	vector<string> WriteCreateStatement(const CreateInfo &info);
	vector<string> WriteCreateTableStatement(const CreateTableInfo &info);

	string WriteDropStatement(const DropInfo &info);
	string WriteDropTableStatement(const DropInfo &info);

	string WriteAlterStatement(const AlterInfo &info);
	string WriteAlterTableStatement(const AlterTableInfo &info);

	string WriteQualifiedName(const QualifiedName &name);

private:
	ClientContext &context;
	//! The NO PAD binary collation attached to string literals (derived from the server version)
	string binary_collation;
	//! Counter for generating aliases for unnamed derived tables (MySQL requires an alias)
	idx_t unnamed_subquery_index = 0;
	//! The catalog the tables are looked up in, the tables are not normalized without it
	optional_ptr<Catalog> catalog;
	//! Decides which dates are read as NULL
	MySQLTypeConfig type_config;
	//! The names of the CTEs visible in the query node that is being written (with the nesting count)
	case_insensitive_map_t<idx_t> cte_names;
	//! The nesting level of the query node that is being written
	idx_t query_depth = 0;
	//! The tables of the FROM clause, set while the ON and WHERE clauses of the query node are written: there the
	//! column references are resolved against these tables first (not against the aliases of the select list)
	struct TableScope {
		//! The columns of the base tables by the binding name of the table, with whether the column is a FLOAT
		case_insensitive_map_t<case_insensitive_map_t<bool>> tables;
		//! Whether there are tables with unknown columns (subqueries, CTEs, ...), an unqualified column reference
		//! may refer to them
		bool has_unknown_tables = false;
	} table_scope;
	//! The UPDATE / DELETE target table, the references to its date and VECTOR columns are normalized
	struct DMLTarget {
		bool active = false;
		string binding_name;
		case_insensitive_set_t date_columns;
		case_insensitive_set_t vector_columns;
		idx_t query_depth = 0;
	} dml_target;
};

} // namespace duckdb
