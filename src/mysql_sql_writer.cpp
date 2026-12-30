#include "mysql_sql_writer.hpp"

#include <unordered_map>

#include "duckdb.hpp"
#include "duckdb/common/index_map.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/constraints/foreign_key_constraint.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/expression/between_expression.hpp"
#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_data/create_info.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/statement/alter_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"

#include "mysql_types.hpp"
#include "mysql_utils.hpp"
#include "mysql_version.hpp"
#include "storage/mysql_table_entry.hpp"

namespace duckdb {

MySQLSQLWriter::MySQLSQLWriter(ClientContext &context, const MySQLVersion &version, optional_ptr<Catalog> catalog)
    : context(context), binary_collation(version.GetBinaryCollation()), catalog(catalog), type_config(context) {
}

vector<string> MySQLSQLWriter::ToStatements(ClientContext &context, const MySQLVersion &version, Catalog &catalog,
                                            const QueryNode &node) {
	MySQLSQLWriter writer(context, version, catalog);
	vector<string> statements;
	statements.emplace_back(writer.WriteQueryNode(node));
	return statements;
}

string MySQLSQLWriter::ToSQL(ClientContext &context, const MySQLVersion &version, const QueryNode &node) {
	return MySQLSQLWriter(context, version).WriteQueryNode(node);
}

string MySQLSQLWriter::ToSQL(ClientContext &context, const MySQLVersion &version, const ParsedExpression &expr) {
	return MySQLSQLWriter(context, version).WriteExpression(expr);
}

//===--------------------------------------------------------------------===//
// Identifiers / Constants / Types
//===--------------------------------------------------------------------===//
string MySQLSQLWriter::WriteIdentifier(const string &identifier) {
	return MySQLUtils::WriteIdentifier(identifier);
}

//! Write a DOUBLE literal - MySQL reads numeric literals without an exponent as DECIMAL values (with a
//! different result type and exact arithmetic), so the exponent is always included
static string MySQLWriteDoubleLiteral(double value) {
	auto result = Value::DOUBLE(value).ToString();
	if (result.find_first_of("eE") == string::npos) {
		result += "e0";
	}
	return result;
}

string MySQLSQLWriter::WriteConstant(const Value &value) {
	if (value.IsNull()) {
		return "NULL";
	}
	auto type_id = value.type().id();
	switch (type_id) {
	case LogicalTypeId::BOOLEAN:
		return BooleanValue::Get(value) ? "TRUE" : "FALSE";
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::DECIMAL:
		return value.ToString();
	case LogicalTypeId::FLOAT:
		// MySQL has no FLOAT literals - write the exact value of the float as a DOUBLE literal and cast it back,
		// so that it compares equal to the same value in a FLOAT column
		return "CAST(" + MySQLWriteDoubleLiteral(FloatValue::Get(value)) + " AS FLOAT)";
	case LogicalTypeId::DOUBLE:
		return MySQLWriteDoubleLiteral(DoubleValue::Get(value));
	case LogicalTypeId::VARCHAR:
		if (binary_collation.empty()) {
			// SupportsPushdown blocks string literals when the server has no binary collation
			throw InternalException("MySQLSQLWriter: no binary collation available for this server version");
		}
		// WriteLiteral escapes both quotes and backslashes
		// (MySQL treats backslash as an escape character within string literals)
		// The explicit binary collation makes any comparison involving the literal byte-wise,
		// matching DuckDB's string comparison semantics (MySQL's default collation is
		// case-insensitive). The collation is a NO PAD collation, so trailing spaces are
		// significant as well. Comparisons against non-string types are unaffected - MySQL
		// still coerces the string to the other operand's type (date, number, ...).
		return "(" + MySQLUtils::WriteLiteral(StringValue::Get(value)) + " COLLATE " + binary_collation + ")";
	case LogicalTypeId::BLOB:
		return MySQLUtils::TransformConstant(value);
	case LogicalTypeId::DATE:
		return "DATE " + MySQLUtils::WriteLiteral(value.ToString());
	case LogicalTypeId::TIME:
		return "TIME " + MySQLUtils::WriteLiteral(value.ToString());
	case LogicalTypeId::TIMESTAMP:
		return "TIMESTAMP " + MySQLUtils::WriteLiteral(value.ToString());
	case LogicalTypeId::TIMESTAMP_TZ: {
		// MySQL has no time zone aware literals - convert the value to a timestamp in the DuckDB
		// session time zone, the same way DuckDB casts it when comparing it against or assigning
		// it to a (DATETIME / TIMESTAMP) column
		auto local_value = value.TryCastAs(context, LogicalType::TIMESTAMP);
		if (!local_value) {
			throw InternalException("MySQLSQLWriter: TIMESTAMP WITH TIME ZONE literal cannot be converted to "
			                        "TIMESTAMP - should have been blocked by SupportsPushdown");
		}
		return "TIMESTAMP " + MySQLUtils::WriteLiteral(local_value->ToString());
	}
	default:
		throw InternalException("MySQLSQLWriter: unsupported constant type %s - should have been blocked by "
		                        "SupportsPushdown",
		                        value.type().ToString());
	}
}

string MySQLSQLWriter::WriteCastType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		return "SIGNED";
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		return "UNSIGNED";
	case LogicalTypeId::VARCHAR:
		return "CHAR";
	case LogicalTypeId::DATE:
		return "DATE";
	case LogicalTypeId::TIME:
		return "TIME";
	case LogicalTypeId::TIMESTAMP:
		return "DATETIME";
	case LogicalTypeId::FLOAT:
		return "FLOAT";
	case LogicalTypeId::DOUBLE:
		return "DOUBLE";
	case LogicalTypeId::DECIMAL:
		return StringUtil::Format("DECIMAL(%d,%d)", DecimalType::GetWidth(type), DecimalType::GetScale(type));
	default:
		throw InternalException("MySQLSQLWriter: unsupported cast type %s - should have been blocked by "
		                        "SupportsPushdown",
		                        type.ToString());
	}
}

//===--------------------------------------------------------------------===//
// Expressions
//===--------------------------------------------------------------------===//
string MySQLSQLWriter::WriteExpressionList(const vector<unique_ptr<ParsedExpression>> &expressions,
                                           const string &separator) {
	string result;
	for (auto &expr : expressions) {
		if (!result.empty()) {
			result += separator;
		}
		result += WriteExpression(*expr);
	}
	return result;
}

//! The names of the column reference as they are written: "schema.table.column" references are written as
//! "table.column", as the tables with date columns are replaced with derived tables that keep only the table name
//! (MySQL cannot qualify the columns of a derived table with a schema). The table names within a FROM clause are
//! unique (see MySQLCollectJoinTableNames), so the reference refers to the same table.
static vector<Identifier> MySQLColumnRefNames(const ColumnRefExpression &column_ref) {
	auto &names = column_ref.ColumnNames();
	if (names.size() == 3) {
		return vector<Identifier>(names.begin() + 1, names.end());
	}
	return names;
}

string MySQLSQLWriter::WriteColumnRef(const ColumnRefExpression &column_ref) {
	// SQL value functions without parentheses (CURRENT_TIMESTAMP, ...) are parsed as unqualified
	// column references - write the ones MySQL supports in the same form unquoted, so MySQL
	// evaluates them instead of looking up a column
	static const case_insensitive_set_t MYSQL_VALUE_FUNCTIONS = {"current_date", "current_time", "current_timestamp",
	                                                             "localtime", "localtimestamp"};
	if (!column_ref.IsQualified() && MYSQL_VALUE_FUNCTIONS.count(column_ref.GetColumnName().GetIdentifierName()) > 0) {
		return StringUtil::Upper(column_ref.GetColumnName().GetIdentifierName());
	}
	auto names = MySQLColumnRefNames(column_ref);
	string result;
	for (auto &column_name : names) {
		if (!result.empty()) {
			result += ".";
		}
		result += WriteIdentifier(column_name.GetIdentifierName());
	}
	if (dml_target.active) {
		// a column of the UPDATE / DELETE target table: unqualified references are only resolved against the
		// target outside of subqueries (inside them they may refer to the tables of the subquery)
		bool is_target_column =
		    (names.size() == 1 && query_depth == dml_target.query_depth) ||
		    (names.size() == 2 && StringUtil::CIEquals(names[0].GetIdentifierName(), dml_target.binding_name));
		if (is_target_column && dml_target.date_columns.count(names.back().GetIdentifierName()) > 0) {
			return MySQLTypes::WriteNormalizedDate(type_config, result);
		}
		if (is_target_column && dml_target.vector_columns.count(names.back().GetIdentifierName()) > 0) {
			return MySQLTypes::WriteVectorAsBinary(result);
		}
	}
	return result;
}

string MySQLSQLWriter::WriteArgumentList(const vector<FunctionArgument> &arguments) {
	string result;
	for (auto &argument : arguments) {
		if (!result.empty()) {
			result += ", ";
		}
		result += WriteExpression(argument.GetExpression());
	}
	return result;
}

string MySQLSQLWriter::WriteFunctionCall(const string &function_name, const vector<FunctionArgument> &children,
                                         bool distinct) {
	auto name = StringUtil::Lower(function_name);
	if ((name == "count_star" || name == "count") && children.empty()) {
		return "count(*)";
	}
	if (name == "concat") {
		// DuckDB's concat skips NULL inputs - the MySQL equivalent is concat_ws with an empty separator
		string result = "concat_ws(''";
		for (auto &child : children) {
			result += ", " + WriteExpression(child.GetExpression());
		}
		result += ")";
		return result;
	}
	if (name == "avg" && children.size() == 1) {
		// MySQL's avg returns DECIMAL(x, 4) for integer inputs - cast to DOUBLE to match DuckDB
		return "avg(" + string(distinct ? "DISTINCT " : "") + "CAST(" + WriteExpression(children[0].GetExpression()) +
		       " AS DOUBLE))";
	}
	if ((name == "greatest" || name == "least") && children.size() >= 2) {
		// MySQL returns NULL when ANY argument is NULL while DuckDB skips NULLs.
		// Replace every argument with a COALESCE over all arguments starting at itself:
		// each rotation yields the argument itself when it is non-NULL and some other
		// non-NULL argument otherwise, so the result is NULL only if all arguments are NULL
		string result = name + "(";
		vector<string> args;
		for (auto &child : children) {
			args.push_back(WriteExpression(child.GetExpression()));
		}
		for (idx_t i = 0; i < args.size(); i++) {
			if (i > 0) {
				result += ", ";
			}
			result += "COALESCE(";
			for (idx_t k = 0; k < args.size(); k++) {
				if (k > 0) {
					result += ", ";
				}
				result += args[(i + k) % args.size()];
			}
			result += ")";
		}
		result += ")";
		return result;
	}
	if (name == "microsecond" && children.size() == 1) {
		// DuckDB's microsecond includes the seconds component, MySQL's does not
		auto child = WriteExpression(children[0].GetExpression());
		return "(microsecond(" + child + ") + second(" + child + ") * 1000000)";
	}
	if ((name == "dayofweek" || name == "weekday") && children.size() == 1) {
		// DuckDB numbers days Sunday=0 .. Saturday=6; MySQL's DAYOFWEEK is Sunday=1 .. Saturday=7
		return "(dayofweek(" + WriteExpression(children[0].GetExpression()) + ") - 1)";
	}
	if (name == "isodow" && children.size() == 1) {
		// DuckDB's ISO day-of-week is Monday=1 .. Sunday=7; MySQL's WEEKDAY is Monday=0 .. Sunday=6
		return "(weekday(" + WriteExpression(children[0].GetExpression()) + ") + 1)";
	}
	if (name == "week" && children.size() == 1) {
		// DuckDB's week is the ISO week; MySQL's default week mode is not - mode 3 matches
		return "week(" + WriteExpression(children[0].GetExpression()) + ", 3)";
	}
	if (name == "trunc" && children.size() == 1) {
		// MySQL spells truncation towards zero as truncate(x, d)
		return "truncate(" + WriteExpression(children[0].GetExpression()) + ", 0)";
	}
	if (name == "log" && children.size() == 1) {
		// DuckDB's log(x) is log base 10; MySQL's log(x) is the natural logarithm
		// (the two-argument log(b, x) has identical semantics in both systems)
		name = "log10";
	} else if (name == "length" || name == "len") {
		// MySQL's length() counts bytes; char_length() counts characters like DuckDB
		name = "char_length";
	} else if (name == "stddev") {
		// DuckDB's stddev is the sample standard deviation; MySQL's is the population variant
		name = "stddev_samp";
	} else if (name == "variance") {
		// DuckDB's variance is the sample variance; MySQL's is the population variant
		name = "var_samp";
	}
	string result = name + "(";
	if (distinct) {
		result += "DISTINCT ";
	}
	result += WriteArgumentList(children);
	result += ")";
	return result;
}

string MySQLSQLWriter::WriteFunction(const FunctionExpression &func) {
	auto &children = func.GetArguments();
	auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	if (name == "~~" || name == "!~~") {
		// [NOT] LIKE - DuckDB's LIKE has no default escape character, while MySQL's default
		// escape character is backslash; disable it with an empty ESCAPE clause
		D_ASSERT(children.size() == 2);
		return "(" + WriteExpression(children[0].GetExpression()) + (name == "~~" ? " LIKE " : " NOT LIKE ") +
		       WriteExpression(children[1].GetExpression()) + " ESCAPE '')";
	}
	static const case_insensitive_set_t OPERATOR_NAMES = {"+", "-", "*", "/", "%", "||"};
	if (func.IsOperator() || OPERATOR_NAMES.count(name) > 0) {
		if (name == "||") {
			// DuckDB's || propagates NULL inputs - identical to MySQL's concat
			// (note: MySQL's || is a logical OR unless PIPES_AS_CONCAT is enabled)
			D_ASSERT(children.size() == 2);
			return "concat(" + WriteExpression(children[0].GetExpression()) + ", " +
			       WriteExpression(children[1].GetExpression()) + ")";
		}
		if (children.size() == 1) {
			return "(" + name + WriteExpression(children[0].GetExpression()) + ")";
		}
		if (children.size() == 2) {
			return "(" + WriteExpression(children[0].GetExpression()) + " " + name + " " +
			       WriteExpression(children[1].GetExpression()) + ")";
		}
		throw InternalException("MySQLSQLWriter: unsupported operator %s - should have been blocked by "
		                        "SupportsPushdown",
		                        name);
	}
	return WriteFunctionCall(func.FunctionName().GetIdentifierName(), children, func.Distinct());
}

static string MySQLWriteWindowBoundary(WindowBoundary boundary, const string &boundary_expr) {
	switch (boundary) {
	case WindowBoundary::UNBOUNDED_PRECEDING:
		return "UNBOUNDED PRECEDING";
	case WindowBoundary::UNBOUNDED_FOLLOWING:
		return "UNBOUNDED FOLLOWING";
	case WindowBoundary::CURRENT_ROW_ROWS:
	case WindowBoundary::CURRENT_ROW_RANGE:
		return "CURRENT ROW";
	case WindowBoundary::EXPR_PRECEDING_ROWS:
		return boundary_expr + " PRECEDING";
	case WindowBoundary::EXPR_FOLLOWING_ROWS:
		return boundary_expr + " FOLLOWING";
	default:
		throw InternalException("MySQLSQLWriter: unsupported window boundary - should have been blocked by "
		                        "SupportsPushdown");
	}
}

string MySQLSQLWriter::WriteWindow(const WindowExpression &window) {
	string result =
	    WriteFunctionCall(window.FunctionName().GetIdentifierName(), window.GetArguments(), window.Distinct());
	result += " OVER (";
	string sep;
	if (!window.Partitions().empty()) {
		result += "PARTITION BY " + WriteExpressionList(window.Partitions());
		sep = " ";
	}
	if (!window.OrderBy().empty()) {
		result += sep + "ORDER BY " + WriteOrderList(window.OrderBy(), nullptr);
		sep = " ";
	}
	auto window_start = window.WindowStart();
	auto window_end = window.WindowEnd();
	if (!(window_start == WindowBoundary::UNBOUNDED_PRECEDING && window_end == WindowBoundary::CURRENT_ROW_RANGE)) {
		// non-default frame
		bool is_rows =
		    window_start == WindowBoundary::CURRENT_ROW_ROWS || window_start == WindowBoundary::EXPR_PRECEDING_ROWS ||
		    window_start == WindowBoundary::EXPR_FOLLOWING_ROWS || window_end == WindowBoundary::CURRENT_ROW_ROWS ||
		    window_end == WindowBoundary::EXPR_PRECEDING_ROWS || window_end == WindowBoundary::EXPR_FOLLOWING_ROWS;
		string start_expr = window.StartExpr() ? WriteExpression(*window.StartExpr()) : string();
		string end_expr = window.EndExpr() ? WriteExpression(*window.EndExpr()) : string();
		result += sep + (is_rows ? "ROWS" : "RANGE");
		result += " BETWEEN " + MySQLWriteWindowBoundary(window_start, start_expr);
		result += " AND " + MySQLWriteWindowBoundary(window_end, end_expr);
	}
	result += ")";
	return result;
}

string MySQLSQLWriter::WriteOperator(const OperatorExpression &op) {
	auto &children = op.GetChildren();
	switch (op.GetExpressionType()) {
	case ExpressionType::OPERATOR_IS_NULL:
		return "(" + WriteExpression(*children[0]) + " IS NULL)";
	case ExpressionType::OPERATOR_IS_NOT_NULL:
		return "(" + WriteExpression(*children[0]) + " IS NOT NULL)";
	case ExpressionType::OPERATOR_NOT:
		return "(NOT " + WriteExpressionList(children) + ")";
	case ExpressionType::OPERATOR_COALESCE:
		return "COALESCE(" + WriteExpressionList(children) + ")";
	case ExpressionType::OPERATOR_NULLIF:
		return "NULLIF(" + WriteExpressionList(children) + ")";
	case ExpressionType::COMPARE_IN:
	case ExpressionType::COMPARE_NOT_IN: {
		string result = "(" + WriteExpression(*children[0]);
		result += op.GetExpressionType() == ExpressionType::COMPARE_IN ? " IN (" : " NOT IN (";
		vector<reference<const ParsedExpression>> elements;
		for (idx_t i = 1; i < children.size(); i++) {
			elements.push_back(*children[i]);
		}
		vector<string> float_literals;
		if (TryWriteFloatLiterals(op.GetExpressionType(), *children[0], elements, float_literals)) {
			result += StringUtil::Join(float_literals, ", ");
		} else {
			for (idx_t i = 1; i < children.size(); i++) {
				if (i > 1) {
					result += ", ";
				}
				result += WriteExpression(*children[i]);
			}
		}
		result += "))";
		return result;
	}
	default:
		throw InternalException("MySQLSQLWriter: unsupported operator type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

string MySQLSQLWriter::WriteCase(const CaseExpression &case_expr) {
	string result = "CASE";
	for (auto &check : case_expr.CaseChecks()) {
		result += " WHEN " + WriteExpression(*check.when_expr);
		result += " THEN " + WriteExpression(*check.then_expr);
	}
	result += " ELSE " + WriteExpression(case_expr.Else());
	result += " END";
	return result;
}

//! Serialize a comparison between two (already serialized) operands
static string MySQLWriteComparison(ExpressionType type, const string &left, const string &right) {
	string comparison_operator;
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		comparison_operator = "=";
		break;
	case ExpressionType::COMPARE_NOTEQUAL:
		comparison_operator = "<>";
		break;
	case ExpressionType::COMPARE_LESSTHAN:
		comparison_operator = "<";
		break;
	case ExpressionType::COMPARE_GREATERTHAN:
		comparison_operator = ">";
		break;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		comparison_operator = "<=";
		break;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		comparison_operator = ">=";
		break;
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		// IS NOT DISTINCT FROM maps to MySQL's NULL-safe equality operator <=>
		return "(" + left + " <=> " + right + ")";
	case ExpressionType::COMPARE_DISTINCT_FROM:
		// <=> never returns NULL, so negating it is safe
		return "(NOT (" + left + " <=> " + right + "))";
	default:
		throw InternalException("MySQLSQLWriter: unsupported comparison type - should have been blocked by "
		                        "SupportsPushdown");
	}
	return "(" + left + " " + comparison_operator + " " + right + ")";
}

string MySQLSQLWriter::WriteSubquery(const SubqueryExpression &subquery) {
	switch (subquery.GetSubqueryType()) {
	case SubqueryType::EXISTS:
		return "EXISTS(" + WriteQueryNode(*subquery.Subquery()->node) + ")";
	case SubqueryType::NOT_EXISTS:
		return "NOT EXISTS(" + WriteQueryNode(*subquery.Subquery()->node) + ")";
	case SubqueryType::SCALAR:
		return "(" + WriteQueryNode(*subquery.Subquery()->node) + ")";
	case SubqueryType::ANY:
		return MySQLWriteComparison(subquery.GetComparisonType(), WriteExpression(*subquery.GetChild()),
		                            "ANY(" + WriteQueryNode(*subquery.Subquery()->node) + ")");
	default:
		throw InternalException("MySQLSQLWriter: unsupported subquery type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

string MySQLSQLWriter::WriteExpression(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT:
		return WriteConstant(expr.Cast<ConstantExpression>().GetLiteral().ToValue());
	case ExpressionClass::COLUMN_REF:
		return WriteColumnRef(expr.Cast<ColumnRefExpression>());
	case ExpressionClass::STAR: {
		auto &star = expr.Cast<StarExpression>();
		if (!star.RelationName().empty()) {
			// qualified star (e.g. t.*)
			return WriteIdentifier(star.RelationName().GetIdentifierName()) + ".*";
		}
		return "*";
	}
	case ExpressionClass::FUNCTION:
		return WriteFunction(expr.Cast<FunctionExpression>());
	case ExpressionClass::WINDOW:
		return WriteWindow(expr.Cast<WindowExpression>());
	case ExpressionClass::COMPARISON: {
		auto &comparison = expr.Cast<ComparisonExpression>();
		vector<string> float_literals;
		if (TryWriteFloatLiterals(expr.GetExpressionType(), comparison.Left(), {comparison.Right()}, float_literals)) {
			return MySQLWriteComparison(expr.GetExpressionType(), WriteExpression(comparison.Left()),
			                            float_literals[0]);
		}
		if (TryWriteFloatLiterals(expr.GetExpressionType(), comparison.Right(), {comparison.Left()}, float_literals)) {
			return MySQLWriteComparison(expr.GetExpressionType(), float_literals[0],
			                            WriteExpression(comparison.Right()));
		}
		return MySQLWriteComparison(expr.GetExpressionType(), WriteExpression(comparison.Left()),
		                            WriteExpression(comparison.Right()));
	}
	case ExpressionClass::CONJUNCTION: {
		auto &conjunction = expr.Cast<ConjunctionExpression>();
		auto op = expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND ? " AND " : " OR ";
		return "(" + WriteExpressionList(conjunction.GetChildren(), op) + ")";
	}
	case ExpressionClass::OPERATOR:
		return WriteOperator(expr.Cast<OperatorExpression>());
	case ExpressionClass::CASE:
		return WriteCase(expr.Cast<CaseExpression>());
	case ExpressionClass::CAST: {
		auto &cast_expr = expr.Cast<CastExpression>();
		// the cast target is an unbound type expression - resolve it against the built-in types
		const TypeExpression &target_type_expr = cast_expr.TargetType();
		LogicalType target_type = MySQLTypes::ToLogicalType(target_type_expr);
		if (cast_expr.Child().GetExpressionClass() == ExpressionClass::CONSTANT) {
			// casts of literals are evaluated locally and serialized as the resulting value -
			// MySQL's CAST diverges from DuckDB's for malformed input (NULL / partial values
			// instead of errors), numeric strings ('1e2', '5.7') and time zone offsets
			// (SupportsPushdown verifies that the cast succeeds)
			Value cast_result;
			if (!TryGetLiteral(expr, cast_result)) {
				throw InternalException("MySQLSQLWriter: cast of literal failed - should have been blocked by "
				                        "SupportsPushdown");
			}
			return WriteConstant(cast_result);
		}
		return "CAST(" + WriteExpression(cast_expr.Child()) + " AS " + WriteCastType(target_type) + ")";
	}
	case ExpressionClass::BETWEEN: {
		auto &between = expr.Cast<BetweenExpression>();
		vector<string> float_literals;
		if (TryWriteFloatLiterals(expr.GetExpressionType(), between.Input(),
		                          {between.LowerBound(), between.UpperBound()}, float_literals)) {
			return "(" + WriteExpression(between.Input()) + " BETWEEN " + float_literals[0] + " AND " +
			       float_literals[1] + ")";
		}
		return "(" + WriteExpression(between.Input()) + " BETWEEN " + WriteExpression(between.LowerBound()) + " AND " +
		       WriteExpression(between.UpperBound()) + ")";
	}
	case ExpressionClass::SUBQUERY:
		return WriteSubquery(expr.Cast<SubqueryExpression>());
	default:
		throw InternalException("MySQLSQLWriter: unsupported expression class - should have been blocked by "
		                        "SupportsPushdown");
	}
}

//===--------------------------------------------------------------------===//
// Table references
//===--------------------------------------------------------------------===//
string MySQLSQLWriter::WriteBaseTableRef(const BaseTableRef &base) {
	string result;
	if (!base.GetQualifiedName().Schema().empty()) {
		result += WriteIdentifier(base.GetQualifiedName().Schema().GetIdentifierName()) + ".";
	}
	result += WriteIdentifier(base.Table().GetIdentifierName());
	if (!base.alias.empty()) {
		result += " AS " + WriteIdentifier(base.alias.GetIdentifierName());
	}
	return result;
}

optional_ptr<TableCatalogEntry> MySQLSQLWriter::LookupTable(const BaseTableRef &base) {
	if (!catalog) {
		return nullptr;
	}
	auto &schema = base.GetQualifiedName().Schema();
	if (schema.empty() && cte_names.count(base.Table().GetIdentifierName()) > 0) {
		// a reference to a CTE
		return nullptr;
	}
	QualifiedName name(catalog->GetName(), schema.empty() ? Identifier(DEFAULT_SCHEMA) : schema, base.Table());
	return Catalog::GetEntry<TableCatalogEntry>(context, name, OnEntryNotFound::RETURN_NULL);
}

case_insensitive_set_t MySQLSQLWriter::GetDateColumns(const BaseTableRef &base) {
	case_insensitive_set_t result;
	auto table = LookupTable(base);
	if (!table) {
		return result;
	}
	for (auto &column : table->GetColumns().Logical()) {
		if (MySQLTypes::IsDateTimeType(column.GetType())) {
			result.insert(column.GetName().GetIdentifierName());
		}
	}
	return result;
}

case_insensitive_set_t MySQLSQLWriter::GetVectorColumns(const BaseTableRef &base) {
	case_insensitive_set_t result;
	auto table = LookupTable(base);
	if (!table) {
		return result;
	}
	auto &mysql_table = table->Cast<MySQLTableEntry>();
	for (auto &column : table->GetColumns().Logical()) {
		if (mysql_table.IsVectorColumn(column.Logical())) {
			result.insert(column.GetName().GetIdentifierName());
		}
	}
	return result;
}

static string MySQLBindingName(const TableRef &ref) {
	if (!ref.alias.empty()) {
		return ref.alias.GetIdentifierName();
	}
	if (ref.type == TableReferenceType::BASE_TABLE) {
		return ref.Cast<BaseTableRef>().Table().GetIdentifierName();
	}
	return string();
}

//! Whether the expression is a reference to one of the date columns of the table with the binding name
static bool MySQLIsDateColumnRef(const ParsedExpression &expr, const string &binding_name,
                                 const case_insensitive_set_t &date_columns) {
	if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return false;
	}
	auto names = MySQLColumnRefNames(expr.Cast<ColumnRefExpression>());
	if (names.size() == 1) {
		return date_columns.count(names[0].GetIdentifierName()) > 0;
	}
	return names.size() == 2 && StringUtil::CIEquals(names[0].GetIdentifierName(), binding_name) &&
	       date_columns.count(names[1].GetIdentifierName()) > 0;
}

//! Whether the expression is a literal (casts of literals are evaluated locally)
static bool MySQLIsLiteral(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT:
		return true;
	case ExpressionClass::CAST:
		return expr.Cast<CastExpression>().Child().GetExpressionClass() == ExpressionClass::CONSTANT;
	default:
		return false;
	}
}

string MySQLSQLWriter::WriteRawDateCondition(const ParsedExpression &conjunct, const string &binding_name,
                                             const case_insensitive_set_t &date_columns) {
	// a simple predicate "P(col)" on a date column, written against the stored values: the values that are read as
	// NULL ("Z(col)") are excluded or, when P(NULL) is TRUE (IS NULL), included. Unlike the predicate against the
	// normalized column, this can use an index on the column.
	optional_ptr<const ParsedExpression> column;
	bool null_matches = false;
	switch (conjunct.GetExpressionClass()) {
	case ExpressionClass::COMPARISON: {
		switch (conjunct.GetExpressionType()) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			break;
		default:
			return string();
		}
		auto &comparison = conjunct.Cast<ComparisonExpression>();
		if (MySQLIsLiteral(comparison.Right())) {
			column = comparison.Left();
		} else if (MySQLIsLiteral(comparison.Left())) {
			column = comparison.Right();
		}
		break;
	}
	case ExpressionClass::BETWEEN: {
		auto &between = conjunct.Cast<BetweenExpression>();
		if (MySQLIsLiteral(between.LowerBound()) && MySQLIsLiteral(between.UpperBound())) {
			column = between.Input();
		}
		break;
	}
	case ExpressionClass::OPERATOR: {
		auto &op = conjunct.Cast<OperatorExpression>();
		auto &children = op.GetChildren();
		if (children.empty()) {
			return string();
		}
		switch (conjunct.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
			null_matches = true;
			break;
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			break;
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN:
			for (idx_t i = 1; i < children.size(); i++) {
				if (!MySQLIsLiteral(*children[i])) {
					return string();
				}
			}
			break;
		default:
			return string();
		}
		column = *children[0];
		break;
	}
	default:
		return string();
	}
	if (!column || !MySQLIsDateColumnRef(*column, binding_name, date_columns)) {
		return string();
	}
	// write the predicate and the column against the stored values
	auto dml_target_active = dml_target.active;
	dml_target.active = false;
	auto predicate = WriteExpression(conjunct);
	auto column_sql = WriteExpression(*column);
	dml_target.active = dml_target_active;
	auto null_date = MySQLTypes::WriteNullDateCondition(type_config, column_sql);
	if (null_matches) {
		return "(" + predicate + " OR " + null_date + ")";
	}
	return "(" + predicate + " AND NOT " + null_date + ")";
}

//! Collect the conjuncts of the top-level AND
static void MySQLCollectConjuncts(const ParsedExpression &expr, vector<reference<const ParsedExpression>> &result) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expr.Cast<ConjunctionExpression>().GetChildren()) {
			MySQLCollectConjuncts(*child, result);
		}
		return;
	}
	result.push_back(expr);
}

string MySQLSQLWriter::WriteNormalizedBaseTableRef(const BaseTableRef &base,
                                                   optional_ptr<const ParsedExpression> where_clause) {
	auto table = LookupTable(base);
	if (!table) {
		return WriteBaseTableRef(base);
	}
	auto vector_columns = GetVectorColumns(base);
	case_insensitive_set_t date_columns;
	string select_list;
	for (auto &column : table->GetColumns().Logical()) {
		auto column_name = column.GetName().GetIdentifierName();
		auto column_sql = WriteIdentifier(column_name);
		if (!select_list.empty()) {
			select_list += ", ";
		}
		if (MySQLTypes::IsDateTimeType(column.GetType())) {
			date_columns.insert(column_name);
			select_list += MySQLTypes::WriteNormalizedDate(type_config, column_sql) + " AS " + column_sql;
		} else if (vector_columns.count(column_name) > 0) {
			select_list += MySQLTypes::WriteVectorAsBinary(column_sql) + " AS " + column_sql;
		} else {
			select_list += column_sql;
		}
	}
	if (date_columns.empty() && vector_columns.empty()) {
		return WriteBaseTableRef(base);
	}
	// the derived table keeps the binding name of the table, MySQL merges it into the outer query
	auto binding_name = MySQLBindingName(base);
	string result = "(SELECT " + select_list + " FROM " + WriteBaseTableRef(base);
	if (where_clause) {
		// the outer WHERE clause compares the normalized values, which cannot use an index on the date column - repeat
		// the simple predicates on the date columns against the stored values within the derived table
		vector<reference<const ParsedExpression>> conjuncts;
		MySQLCollectConjuncts(*where_clause, conjuncts);
		vector<string> conditions;
		for (auto &conjunct : conjuncts) {
			auto condition = WriteRawDateCondition(conjunct.get(), binding_name, date_columns);
			if (!condition.empty()) {
				conditions.push_back(std::move(condition));
			}
		}
		if (!conditions.empty()) {
			result += " WHERE " + StringUtil::Join(conditions, " AND ");
		}
	}
	result += ") AS " + WriteIdentifier(binding_name);
	return result;
}

void MySQLSQLWriter::SetDMLTarget(const TableRef &target) {
	dml_target = DMLTarget();
	if (target.type != TableReferenceType::BASE_TABLE) {
		return;
	}
	dml_target.date_columns = GetDateColumns(target.Cast<BaseTableRef>());
	dml_target.vector_columns = GetVectorColumns(target.Cast<BaseTableRef>());
	dml_target.binding_name = MySQLBindingName(target);
	dml_target.query_depth = query_depth;
	dml_target.active = !dml_target.date_columns.empty() || !dml_target.vector_columns.empty();
}

string MySQLSQLWriter::WriteDMLWhereClause(const ParsedExpression &condition) {
	if (!dml_target.active) {
		return WriteExpression(condition);
	}
	// the simple predicates on the date columns of the target are written against the stored values, so that
	// they can use an index on the column
	vector<reference<const ParsedExpression>> conjuncts;
	MySQLCollectConjuncts(condition, conjuncts);
	vector<string> conditions;
	for (auto &conjunct : conjuncts) {
		auto raw_condition = WriteRawDateCondition(conjunct.get(), dml_target.binding_name, dml_target.date_columns);
		conditions.push_back(raw_condition.empty() ? WriteExpression(conjunct.get()) : std::move(raw_condition));
	}
	return "(" + StringUtil::Join(conditions, " AND ") + ")";
}

string MySQLSQLWriter::WriteTableRef(const TableRef &ref) {
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE:
		return WriteNormalizedBaseTableRef(ref.Cast<BaseTableRef>());
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		string result = "(" + WriteTableRef(*join.left) + " ";
		if (join.ref_type == JoinRefType::CROSS) {
			result += "CROSS JOIN ";
		} else if (join.ref_type == JoinRefType::REGULAR || join.ref_type == JoinRefType::NATURAL) {
			if (join.ref_type == JoinRefType::NATURAL) {
				result += "NATURAL ";
			}
			switch (join.type) {
			case JoinType::INNER:
				result += "INNER JOIN ";
				break;
			case JoinType::LEFT:
				result += "LEFT JOIN ";
				break;
			case JoinType::RIGHT:
				result += "RIGHT JOIN ";
				break;
			default:
				throw InternalException("MySQLSQLWriter: unsupported join type - should have been blocked by "
				                        "SupportsPushdown");
			}
		} else {
			throw InternalException("MySQLSQLWriter: unsupported join ref type - should have been blocked by "
			                        "SupportsPushdown");
		}
		result += WriteTableRef(*join.right);
		if (join.condition) {
			result += " ON " + WriteExpression(*join.condition);
		} else if (!join.using_columns.empty()) {
			result += " USING (";
			for (idx_t i = 0; i < join.using_columns.size(); i++) {
				if (i > 0) {
					result += ", ";
				}
				result += WriteIdentifier(join.using_columns[i].GetIdentifierName());
			}
			result += ")";
		}
		result += ")";
		return result;
	}
	case TableReferenceType::SUBQUERY: {
		auto &subquery = ref.Cast<SubqueryRef>();
		// MySQL requires an alias for every derived table - generate one if there is none
		// (the alias of an unaliased subquery is unset, it has no name to read)
		string alias = subquery.alias.empty() ? string() : subquery.alias.GetIdentifierName();
		if (alias.empty()) {
			alias = "mysql_unnamed_subquery" + to_string(++unnamed_subquery_index);
		}
		return "(" + WriteQueryNode(*subquery.subquery->node) + ") AS " + WriteIdentifier(alias);
	}
	case TableReferenceType::EXPRESSION_LIST: {
		// MySQL and MariaDB name the columns of a VALUES table differently from DuckDB (column_0 / the values
		// of the first row) - write the list as a UNION ALL whose first SELECT names the columns like DuckDB
		auto &expr_list = ref.Cast<ExpressionListRef>();
		string result = "(";
		for (idx_t row_idx = 0; row_idx < expr_list.values.size(); row_idx++) {
			auto &row = expr_list.values[row_idx];
			result += row_idx == 0 ? "SELECT " : " UNION ALL SELECT ";
			for (idx_t col_idx = 0; col_idx < row.size(); col_idx++) {
				if (col_idx > 0) {
					result += ", ";
				}
				result += WriteExpression(*row[col_idx]);
				if (row_idx == 0) {
					string name = col_idx < expr_list.expected_names.size()
					                  ? expr_list.expected_names[col_idx].GetIdentifierName()
					                  : "col" + to_string(col_idx);
					result += " AS " + WriteIdentifier(name);
				}
			}
		}
		string alias = ref.alias.GetIdentifierName();
		if (alias.empty()) {
			alias = "mysql_unnamed_subquery" + to_string(++unnamed_subquery_index);
		}
		return result + ") AS " + WriteIdentifier(alias);
	}
	default:
		throw InternalException("MySQLSQLWriter: unsupported table ref type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

//===--------------------------------------------------------------------===//
// FLOAT comparisons
//===--------------------------------------------------------------------===//
bool MySQLSQLWriter::TryGetLiteral(const ParsedExpression &expr, Value &result) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT:
		result = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		return true;
	case ExpressionClass::CAST: {
		auto &cast_expr = expr.Cast<CastExpression>();
		if (cast_expr.IsTryCast() || cast_expr.Child().GetExpressionClass() != ExpressionClass::CONSTANT) {
			return false;
		}
		LogicalType target_type = MySQLTypes::ToLogicalType(cast_expr.TargetType());
		auto value = cast_expr.Child().Cast<ConstantExpression>().GetLiteral().ToValue();
		// strings without an explicit offset are cast to TIMESTAMP WITH TIME ZONE in the
		// session time zone, which requires the client context
		auto cast_result = target_type.id() == LogicalTypeId::TIMESTAMP_TZ ? value.TryCastAs(context, target_type)
		                                                                   : value.DefaultTryCastAs(target_type);
		if (!cast_result) {
			return false;
		}
		result = std::move(*cast_result);
		return true;
	}
	default:
		return false;
	}
}

void MySQLSQLWriter::AddToTableScope(const TableRef &ref) {
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE: {
		auto table = LookupTable(ref.Cast<BaseTableRef>());
		if (!table) {
			table_scope.has_unknown_tables = true;
			return;
		}
		auto &columns = table_scope.tables[MySQLBindingName(ref)];
		for (auto &column : table->GetColumns().Logical()) {
			columns[column.GetName().GetIdentifierName()] = column.GetType().id() == LogicalTypeId::FLOAT;
		}
		return;
	}
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		AddToTableScope(*join.left);
		AddToTableScope(*join.right);
		return;
	}
	default:
		table_scope.has_unknown_tables = true;
		return;
	}
}

//! Whether the expression is a reference to a FLOAT column of one of the tables in the FROM clause
bool MySQLSQLWriter::IsFloatColumn(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return false;
	}
	auto names = MySQLColumnRefNames(expr.Cast<ColumnRefExpression>());
	if (names.size() == 2) {
		auto table = table_scope.tables.find(names[0].GetIdentifierName());
		if (table == table_scope.tables.end()) {
			return false;
		}
		auto column = table->second.find(names[1].GetIdentifierName());
		return column != table->second.end() && column->second;
	}
	if (names.size() != 1 || table_scope.has_unknown_tables) {
		return false;
	}
	// an unqualified reference: the tables that have a column with this name must all have a FLOAT one
	bool found = false;
	for (auto &table : table_scope.tables) {
		auto column = table.second.find(names[0].GetIdentifierName());
		if (column == table.second.end()) {
			continue;
		}
		if (!column->second) {
			return false;
		}
		found = true;
	}
	return found;
}

//! DuckDB compares a FLOAT column with DECIMAL, integer and string literals as FLOAT values: the literals are cast
//! to FLOAT. MySQL compares them as DOUBLE values, where the stored FLOAT 0.1 (0.100000001490116...) is not equal
//! to the literal 0.1. When the expression is a FLOAT column and DuckDB compares it with the literals as FLOAT
//! values, the literals are written as the FLOAT values they are cast to, as DOUBLE literals with the exact value:
//! the comparison in DOUBLE precision is then the comparison of the FLOAT values.
bool MySQLSQLWriter::TryWriteFloatLiterals(ExpressionType comparison_type, const ParsedExpression &column,
                                           const vector<reference<const ParsedExpression>> &literals,
                                           vector<string> &result) {
	result.clear();
	if (!IsFloatColumn(column)) {
		return false;
	}
	vector<Value> values;
	LogicalType compared_type = LogicalType::FLOAT;
	for (auto &literal : literals) {
		Value value;
		if (!TryGetLiteral(literal.get(), value)) {
			return false;
		}
		if (!BoundComparisonExpression::TryBindComparison(context, compared_type, value.type(), compared_type,
		                                                  comparison_type)) {
			return false;
		}
		values.push_back(std::move(value));
	}
	if (compared_type.id() != LogicalTypeId::FLOAT) {
		// e.g. DOUBLE literals: the values are compared as DOUBLE values in DuckDB as well
		return false;
	}
	for (auto &value : values) {
		auto float_value = value.DefaultTryCastAs(LogicalType::FLOAT);
		if (!float_value) {
			return false;
		}
		if (float_value->IsNull()) {
			result.push_back("NULL");
			continue;
		}
		if (!Value::FloatIsFinite(FloatValue::Get(*float_value))) {
			return false;
		}
		result.push_back(MySQLWriteDoubleLiteral(FloatValue::Get(*float_value)));
	}
	return true;
}

//===--------------------------------------------------------------------===//
// Result modifiers
//===--------------------------------------------------------------------===//
string MySQLSQLWriter::WriteOrderList(const vector<OrderByNode> &orders,
                                      optional_ptr<const vector<unique_ptr<ParsedExpression>>> select_list) {
	auto &config = DBConfig::GetConfig(context);
	string result;
	for (auto &order : orders) {
		auto order_type = config.ResolveOrder(context, order.type);
		auto null_order = config.ResolveNullOrder(context, order_type, order.null_order);
		auto direction = order_type == OrderType::DESCENDING ? " DESC" : " ASC";

		// figure out the expression whose NULL ordering we need to make explicit:
		// MySQL sorts NULLs first when ascending, DuckDB defaults to NULLS LAST
		string null_key;
		auto &expr = *order.expression;
		if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto val = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
			if (val.type().IsIntegral() && !val.IsNull() && select_list) {
				// positional reference (e.g. ORDER BY 1) - resolve it against the select list
				// SupportsPushdown verifies that this resolution is possible
				auto bigint_value = val.DefaultTryCastAs(LogicalType::BIGINT);
				if (bigint_value && !bigint_value->IsNull()) {
					auto index = BigIntValue::Get(*bigint_value);
					if (index >= 1 && idx_t(index) <= select_list->size()) {
						auto &target = *(*select_list)[idx_t(index) - 1];
						// reference the output column by its alias where possible - expressions over
						// output columns satisfy MySQL's ONLY_FULL_GROUP_BY checks where raw expression
						// copies may not
						null_key = target.GetAlias().empty() ? WriteExpression(target)
						                                     : WriteIdentifier(target.GetAlias().GetIdentifierName());
					}
				}
			}
			// other constants do not influence the ordering - no NULL ordering key required
		} else {
			null_key = WriteExpression(expr);
		}
		if (!result.empty()) {
			result += ", ";
		}
		if (!null_key.empty()) {
			// NULLS LAST -> "expr IS NULL" ascending (false sorts before true)
			// NULLS FIRST -> "expr IS NULL" descending
			result += "(" + null_key + " IS NULL)";
			result += null_order == OrderByNullType::NULLS_FIRST ? " DESC" : " ASC";
			result += ", ";
		}
		result += WriteExpression(expr);
		result += direction;
	}
	return result;
}

string MySQLSQLWriter::WriteResultModifiers(const QueryNode &node,
                                            optional_ptr<const vector<unique_ptr<ParsedExpression>>> select_list) {
	string result;
	for (auto &modifier : node.modifiers) {
		switch (modifier->type) {
		case ResultModifierType::ORDER_MODIFIER: {
			auto &order_modifier = modifier->Cast<OrderModifier>();
			result += " ORDER BY " + WriteOrderList(order_modifier.orders, select_list);
			break;
		}
		case ResultModifierType::LIMIT_MODIFIER: {
			auto &limit_modifier = modifier->Cast<LimitModifier>();
			if (limit_modifier.limit) {
				result += " LIMIT " + WriteExpression(*limit_modifier.limit);
			}
			if (limit_modifier.offset) {
				result += " OFFSET " + WriteExpression(*limit_modifier.offset);
			}
			break;
		}
		case ResultModifierType::DISTINCT_MODIFIER:
			// handled in WriteSelectNode
			break;
		default:
			throw InternalException("MySQLSQLWriter: unsupported result modifier - should have been blocked by "
			                        "SupportsPushdown");
		}
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Query nodes
//===--------------------------------------------------------------------===//
string MySQLSQLWriter::WriteCTEMap(const CommonTableExpressionMap &cte_map) {
	if (cte_map.map.empty()) {
		return string();
	}
	bool has_recursive = false;
	for (auto &kv : cte_map.map) {
		if (kv.second->query_node && kv.second->query_node->type == QueryNodeType::RECURSIVE_CTE_NODE) {
			has_recursive = true;
			break;
		}
	}
	string result = "WITH ";
	if (has_recursive) {
		result += "RECURSIVE ";
	}
	bool first_cte = true;
	for (auto &kv : cte_map.map) {
		if (!first_cte) {
			result += ", ";
		}
		auto &cte = *kv.second;
		result += WriteIdentifier(kv.first.GetIdentifierName());
		if (!cte.aliases.empty()) {
			result += " (";
			for (idx_t k = 0; k < cte.aliases.size(); k++) {
				if (k > 0) {
					result += ", ";
				}
				result += WriteIdentifier(cte.aliases[k].GetIdentifierName());
			}
			result += ")";
		}
		result += " AS (";
		result += WriteQueryNode(*cte.query_node);
		result += ")";
		first_cte = false;
	}
	result += " ";
	return result;
}

string MySQLSQLWriter::WriteSelectNode(const SelectNode &node) {
	string result = WriteCTEMap(node.cte_map);
	result += "SELECT ";
	for (auto &modifier : node.modifiers) {
		if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
			result += "DISTINCT ";
			break;
		}
	}
	for (idx_t i = 0; i < node.select_list.size(); i++) {
		if (i > 0) {
			result += ", ";
		}
		auto &select_expr = *node.select_list[i];
		result += WriteExpression(select_expr);
		if (!select_expr.GetAlias().empty()) {
			result += " AS " + WriteIdentifier(select_expr.GetAlias().GetIdentifierName());
		} else if (select_expr.GetExpressionClass() != ExpressionClass::STAR &&
		           select_expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			// alias the column with DuckDB's name for the expression so that the result column
			// names match what DuckDB itself would produce (MySQL names result columns after the
			// serialized - and remapped - SQL text otherwise)
			auto duckdb_name = select_expr.ToString();
			if (duckdb_name.size() <= 64) { // MySQL's identifier length limit
				result += " AS " + WriteIdentifier(duckdb_name);
			}
		}
	}
	if (node.from_table && node.from_table->type != TableReferenceType::EMPTY_FROM) {
		AddToTableScope(*node.from_table);
	}
	if (node.from_table && node.from_table->type == TableReferenceType::BASE_TABLE) {
		// the only table, the WHERE clause can only refer to its columns (or to the outer queries)
		result +=
		    " FROM " + WriteNormalizedBaseTableRef(node.from_table->Cast<BaseTableRef>(), node.where_clause.get());
	} else if (node.from_table && node.from_table->type != TableReferenceType::EMPTY_FROM) {
		result += " FROM " + WriteTableRef(*node.from_table);
	} else if (node.where_clause || node.having || !node.groups.grouping_sets.empty()) {
		// MariaDB requires a FROM clause when WHERE / GROUP BY / HAVING is present
		result += " FROM DUAL";
	}
	if (node.where_clause) {
		result += " WHERE " + WriteExpression(*node.where_clause);
	}
	// the clauses below can refer to the aliases of the select list
	table_scope = TableScope();
	if (!node.groups.grouping_sets.empty()) {
		if (node.groups.grouping_sets.size() > 1) {
			throw InternalException("MySQLSQLWriter: GROUPING SETS should have been blocked by SupportsPushdown");
		}
		result += " GROUP BY ";
		bool first = true;
		for (auto &group_index : node.groups.grouping_sets[0]) {
			if (!first) {
				result += ", ";
			}
			result += WriteExpression(*node.groups.group_expressions[group_index]);
			first = false;
		}
	}
	if (node.having) {
		result += " HAVING " + WriteExpression(*node.having);
	}
	if (node.qualify || node.sample) {
		throw InternalException("MySQLSQLWriter: QUALIFY / SAMPLE should have been blocked by SupportsPushdown");
	}
	result += WriteResultModifiers(node, &node.select_list);
	return result;
}

string MySQLSQLWriter::WriteUpdateNode(const UpdateQueryNode &node) {
	string result = WriteCTEMap(node.cte_map);
	result += "UPDATE ";
	// the target table cannot be a derived table, the references to its date and VECTOR columns are
	// normalized instead
	result += node.table->type == TableReferenceType::BASE_TABLE ? WriteBaseTableRef(node.table->Cast<BaseTableRef>())
	                                                             : WriteTableRef(*node.table);
	if (node.from_table) {
		result += ", " + WriteTableRef(*node.from_table);
	}
	result += " SET ";
	SetDMLTarget(*node.table);
	string target_alias;
	if (node.table && node.from_table) {
		if (!node.table->alias.empty()) {
			target_alias = node.table->alias.GetIdentifierName();
		} else if (node.table->type == TableReferenceType::BASE_TABLE) {
			target_alias = node.table->Cast<BaseTableRef>().Table().GetIdentifierName();
		}
	}
	for (idx_t i = 0; i < node.set_info->columns.size(); i++) {
		if (i > 0) {
			result += ", ";
		}
		if (!target_alias.empty()) {
			result += WriteIdentifier(target_alias) + ".";
		}
		result += WriteIdentifier(node.set_info->columns[i].GetIdentifierName()) + " = " +
		          WriteExpression(*node.set_info->expressions[i]);
	}
	if (node.set_info->condition) {
		AddToTableScope(*node.table);
		if (node.from_table) {
			AddToTableScope(*node.from_table);
		}
		result += " WHERE " + WriteDMLWhereClause(*node.set_info->condition);
		table_scope = TableScope();
	}
	if (!node.returning_list.empty()) {
		throw InternalException("MySQLSQLWriter: RETURNING clause should have been blocked by SupportsPushdown");
	}
	result += WriteResultModifiers(node, nullptr);
	return result;
}

string MySQLSQLWriter::WriteDeleteNode(const DeleteQueryNode &node) {
	string result = WriteCTEMap(node.cte_map);
	result += "DELETE FROM ";
	// the target table cannot be a derived table, the references to its date and VECTOR columns are
	// normalized instead
	result += node.table->type == TableReferenceType::BASE_TABLE ? WriteBaseTableRef(node.table->Cast<BaseTableRef>())
	                                                             : WriteTableRef(*node.table);
	if (!node.using_clauses.empty()) {
		result += " USING ";
		for (idx_t i = 0; i < node.using_clauses.size(); i++) {
			if (i > 0) {
				result += ", ";
			}
			result += WriteTableRef(*node.using_clauses[i]);
		}
	}
	SetDMLTarget(*node.table);
	if (node.condition) {
		AddToTableScope(*node.table);
		for (auto &clause : node.using_clauses) {
			AddToTableScope(*clause);
		}
		result += " WHERE " + WriteDMLWhereClause(*node.condition);
		table_scope = TableScope();
	}
	if (!node.returning_list.empty()) {
		throw InternalException("MySQLSQLWriter: RETURNING clause should have been blocked by SupportsPushdown");
	}
	result += WriteResultModifiers(node, nullptr);
	return result;
}

string MySQLSQLWriter::WriteSetOperationNode(const SetOperationNode &node) {
	string result = WriteCTEMap(node.cte_map);
	for (idx_t i = 0; i < node.children.size(); i++) {
		if (i > 0) {
			switch (node.setop_type) {
			case SetOperationType::UNION:
				result += node.setop_all ? " UNION ALL " : " UNION ";
				break;
			case SetOperationType::EXCEPT:
				result += node.setop_all ? " EXCEPT ALL " : " EXCEPT ";
				break;
			case SetOperationType::INTERSECT:
				result += node.setop_all ? " INTERSECT ALL " : " INTERSECT ";
				break;
			default:
				throw InternalException("MySQLSQLWriter: unsupported set operation - should have been blocked by "
				                        "SupportsPushdown");
			}
		}
		result += "(" + WriteQueryNode(*node.children[i]) + ")";
	}
	result += WriteResultModifiers(node, nullptr);
	return result;
}

string MySQLSQLWriter::WriteRecursiveCTENode(const RecursiveCTENode &node) {
	string result = WriteCTEMap(node.cte_map);
	result += "(" + WriteQueryNode(*node.left) + ")";
	result += node.union_all ? " UNION ALL " : " UNION ";
	result += "(" + WriteQueryNode(*node.right) + ")";
	result += WriteResultModifiers(node, nullptr);
	return result;
}

string MySQLSQLWriter::WriteQueryNode(const QueryNode &node) {
	// the CTEs are visible within the node, including the nested query nodes
	for (auto &cte : node.cte_map.map) {
		cte_names[cte.first.GetIdentifierName()]++;
	}
	query_depth++;
	auto dml_target_p = dml_target;
	// the tables of the outer query nodes are not looked at: a reference may be to a table of this node
	auto table_scope_p = std::move(table_scope);
	table_scope = TableScope();
	auto result = WriteQueryNodeInternal(node);
	table_scope = std::move(table_scope_p);
	dml_target = std::move(dml_target_p);
	query_depth--;
	for (auto &cte : node.cte_map.map) {
		auto entry = cte_names.find(cte.first.GetIdentifierName());
		if (--entry->second == 0) {
			cte_names.erase(entry);
		}
	}
	return result;
}

string MySQLSQLWriter::WriteQueryNodeInternal(const QueryNode &node) {
	switch (node.type) {
	case QueryNodeType::SELECT_NODE:
		return WriteSelectNode(node.Cast<SelectNode>());
	case QueryNodeType::UPDATE_QUERY_NODE:
		return WriteUpdateNode(node.Cast<UpdateQueryNode>());
	case QueryNodeType::DELETE_QUERY_NODE:
		return WriteDeleteNode(node.Cast<DeleteQueryNode>());
	case QueryNodeType::SET_OPERATION_NODE:
		return WriteSetOperationNode(node.Cast<SetOperationNode>());
	case QueryNodeType::RECURSIVE_CTE_NODE:
		return WriteRecursiveCTENode(node.Cast<RecursiveCTENode>());
	default:
		throw InternalException("MySQLSQLWriter: unsupported query node type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

vector<string> MySQLSQLWriter::ToStatements(ClientContext &context, const MySQLVersion &version,
                                            const SQLStatement &statement) {
	MySQLSQLWriter writer(context, version);
	return writer.WriteStatement(statement);
}

vector<string> WrapIntoVector(string sql) {
	vector<string> res;
	res.emplace_back(std::move(sql));
	return res;
}

vector<string> MySQLSQLWriter::WriteStatement(const SQLStatement &statement) {
	switch (statement.type) {
	case StatementType::CREATE_STATEMENT:
		return WriteCreateStatement(*statement.Cast<CreateStatement>().info);
	case StatementType::DROP_STATEMENT: {
		string res = WriteDropStatement(*statement.Cast<DropStatement>().info);
		return WrapIntoVector(res);
	}
	case StatementType::ALTER_STATEMENT: {
		string res = WriteAlterStatement(*statement.Cast<AlterStatement>().info);
		return WrapIntoVector(res);
	}
	default:
		throw InternalException("MySQLSQLWriter: unsupported statement type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

vector<string> MySQLSQLWriter::WriteCreateStatement(const CreateInfo &info) {
	switch (info.type) {
	case CatalogType::TABLE_ENTRY:
		return WriteCreateTableStatement(info.Cast<CreateTableInfo>());
	default:
		throw InternalException("MySQLSQLWriter: unsupported CreateInfo type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

static string MySQLColumnsToSQL(const ColumnList &columns, const vector<unique_ptr<Constraint>> &constraints,
                                const std::unordered_map<string, LogicalType> &column_types) {
	string result;

	result += "(";

	// find all columns that have NOT NULL specified, but are NOT primary key
	// columns
	logical_index_set_t not_null_columns;
	logical_index_set_t unique_columns;
	logical_index_set_t pk_columns;
	identifier_set_t multi_key_pks;
	vector<string> extra_constraints;
	for (auto &constraint : constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			auto &not_null = constraint->Cast<NotNullConstraint>();
			not_null_columns.insert(not_null.index);
		} else if (constraint->type == ConstraintType::UNIQUE) {
			auto &pk = constraint->Cast<UniqueConstraint>();
			auto constraint_columns = IdentifiersToStrings(pk.columns);
			if (pk.index.index != DConstants::INVALID_INDEX) {
				// no columns specified: single column constraint
				if (pk.is_primary_key) {
					pk_columns.insert(pk.index);
				} else {
					unique_columns.insert(pk.index);
				}
			} else {
				// multi-column constraint, this constraint needs to go at the end after
				// all columns
				if (pk.is_primary_key) {
					// multi key pk column: insert set of columns into multi_key_pks
					for (auto &col : pk.columns) {
						multi_key_pks.insert(col);
					}
				}
				extra_constraints.push_back(constraint->ToString());
			}
		} else if (constraint->type == ConstraintType::FOREIGN_KEY) {
			auto &fk = constraint->Cast<ForeignKeyConstraint>();
			if (fk.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE ||
			    fk.info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
				extra_constraints.push_back(constraint->ToString());
			} else {
				throw InternalException("MySQLSQLWriter: unsupported constraint - should have been blocked by "
				                        "SupportsPushdown: \"%s\"",
				                        constraint->ToString());
			}
		} else if (constraint->type == ConstraintType::CHECK) {
			// write CHECK constraint as is, accepted by the server even if not enforced
			extra_constraints.push_back(constraint->ToString());
		} else {
			throw InternalException("MySQLSQLWriter: unsupported constraint - should have been blocked by "
			                        "SupportsPushdown: \"%s\"",
			                        constraint->ToString());
		}
	}

	for (const ColumnDefinition &column : columns.Logical()) {
		if (column.Oid() > 0) {
			result += ", ";
		}
		string col_name = column.Name().GetIdentifierName();
		result += MySQLUtils::WriteIdentifier(col_name);
		result += " ";
		auto it = column_types.find(col_name);
		D_ASSERT(it != column_types.end());
		const LogicalType &column_type = it->second;
		result += MySQLTypes::TypeToString(column_type);
		bool not_null = not_null_columns.find(column.Logical()) != not_null_columns.end();
		bool is_single_key_pk = pk_columns.find(column.Logical()) != pk_columns.end();
		bool is_multi_key_pk = multi_key_pks.find(Identifier(column.Name().GetIdentifierName())) != multi_key_pks.end();
		bool is_unique = unique_columns.find(column.Logical()) != unique_columns.end();
		if (not_null && !is_single_key_pk && !is_multi_key_pk) {
			// NOT NULL but not a primary key column
			result += " NOT NULL";
		}
		if (is_single_key_pk) {
			// single column pk: insert constraint here
			result += " PRIMARY KEY";
		}
		if (is_unique) {
			// single column unique: insert constraint here
			result += " UNIQUE";
		}
		if (column.Generated()) {
			result += " GENERATED ALWAYS AS(";
			if (column.GeneratedExpression().GetExpressionType() == ExpressionType::OPERATOR_CAST) {
				const CastExpression &cast_expr = column.GeneratedExpression().Cast<CastExpression>();
				result += cast_expr.Child().ToString();
			} else {
				result += column.GeneratedExpression().ToString();
			}
			result += ")";
		} else if (column.HasDefaultValue()) {
			result += " DEFAULT(";
			result += column.DefaultValue().ToString();
			result += ")";
		}
		if (column_type.id() == LogicalTypeId::VARCHAR) {
			string collation = StringType::GetCollation(column_type);
			if (!collation.empty()) {
				result += " COLLATE ";
				result += MySQLUtils::WriteIdentifier(collation);
			}
		}
	}
	// print any extra constraints that still need to be printed
	for (auto &extra_constraint : extra_constraints) {
		result += ", ";
		result += extra_constraint;
	}

	result += ")";
	return result;
}

vector<string> MySQLSQLWriter::WriteCreateTableStatement(const CreateTableInfo &info) {
	MySQLTypeConfig type_config(context);
	std::unordered_map<string, LogicalType> column_types;
	for (idx_t i = 0; i < info.columns.LogicalColumnCount(); i++) {
		const ColumnDefinition &col = info.columns.GetColumn(LogicalIndex(i));
		const unique_ptr<ParsedExpression> &expr = UnboundType::GetTypeExpression(col.GetType());
		LogicalType duckdb_type = MySQLTypes::ToLogicalType(expr.get());
		LogicalType mysql_type = MySQLTypes::ToMySQLType(type_config, duckdb_type);
		column_types.emplace(col.Name().GetIdentifierName(), std::move(mysql_type));
	}

	string qualified_name = WriteQualifiedName(info.GetQualifiedName());

	string result;
	vector<string> statements;
	result += "CREATE TABLE ";
	switch (info.on_conflict) {
	case OnCreateConflict::ERROR_ON_CONFLICT:
		break;
	case OnCreateConflict::IGNORE_ON_CONFLICT:
		// an existing table must be left as it is
		result += "IF NOT EXISTS ";
		break;
	case OnCreateConflict::REPLACE_ON_CONFLICT: {
		string drop = "DROP TABLE IF EXISTS ";
		drop += qualified_name;
		statements.emplace_back(drop);
		break;
	}
	default:
		throw InternalException("MySQLSQLWriter: unsupported OnCreateConflict - should have been blocked by "
		                        "SupportsPushdown");
	}
	result += qualified_name;
	result += MySQLColumnsToSQL(info.columns, info.constraints, column_types);
	statements.emplace_back(std::move(result));
	return statements;
}

string MySQLSQLWriter::WriteDropStatement(const DropInfo &info) {
	switch (info.type) {
	case CatalogType::TABLE_ENTRY:
		return WriteDropTableStatement(info);
	default:
		throw InternalException("MySQLSQLWriter: unsupported DROP catalog type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

string MySQLSQLWriter::WriteDropTableStatement(const DropInfo &info) {
	string result = "DROP TABLE ";
	switch (info.if_not_found) {
	case OnEntryNotFound::THROW_EXCEPTION:
		break;
	case OnEntryNotFound::RETURN_NULL:
		result += "IF EXISTS ";
		break;
	default:
		throw InternalException("MySQLSQLWriter: unsupported OnEntryNotFound - should have been blocked by "
		                        "SupportsPushdown");
	}

	result += WriteQualifiedName(info.GetQualifiedName());

	return result;
}

string MySQLSQLWriter::WriteQualifiedName(const QualifiedName &name) {
	string res;
	Identifier schema = name.Schema();
	// TODO: default schema
	if (!schema.empty() && schema != Identifier::DefaultSchema()) {
		res += MySQLUtils::WriteIdentifier(schema.GetIdentifierName());
		res += ".";
	}
	res += MySQLUtils::WriteIdentifier(name.Name().GetIdentifierName());
	return res;
}

string MySQLSQLWriter::WriteAlterStatement(const AlterInfo &info) {
	switch (info.type) {
	case AlterType::ALTER_TABLE:
		return WriteAlterTableStatement(info.Cast<AlterTableInfo>());
	default:
		throw InternalException("MySQLSQLWriter: unsupported ALTER catalog type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

string MySQLSQLWriter::WriteAlterTableStatement(const AlterTableInfo &info) {
	string result = "ALTER TABLE ";
	result += WriteQualifiedName(info.GetQualifiedName());

	switch (info.alter_table_type) {
	case AlterTableType::RENAME_TABLE: {
		const RenameTableInfo &rename_info = info.Cast<RenameTableInfo>();
		result += " RENAME TO ";
		result += MySQLUtils::WriteIdentifier(rename_info.new_table_name.GetIdentifierName());
		return result;
	}
	case AlterTableType::RENAME_COLUMN: {
		const RenameColumnInfo &rename_info = info.Cast<RenameColumnInfo>();
		result += " RENAME COLUMN  ";
		result += MySQLUtils::WriteIdentifier(rename_info.old_name.GetIdentifierName());
		result += " TO ";
		result += MySQLUtils::WriteIdentifier(rename_info.new_name.GetIdentifierName());
		return result;
	}
	case AlterTableType::ADD_COLUMN: {
		const AddColumnInfo &add_info = info.Cast<AddColumnInfo>();
		result += " ADD COLUMN  ";
		if (add_info.if_column_not_exists) {
			result += "IF NOT EXISTS ";
		}
		result += MySQLUtils::WriteIdentifier(add_info.new_column.Name().GetIdentifierName());
		result += " ";
		result += add_info.new_column.Type().ToString();
		return result;
	}
	case AlterTableType::REMOVE_COLUMN: {
		const RemoveColumnInfo &remove_info = info.Cast<RemoveColumnInfo>();
		result += " DROP COLUMN  ";
		if (remove_info.if_column_exists) {
			throw InternalException("MySQLSQLWriter: DROP COLUMN IF EXISTS - should have been blocked by "
			                        "SupportsPushdown");
		}
		result += MySQLUtils::WriteIdentifier(remove_info.removed_column.GetIdentifierName());
		return result;
	}
	default:
		throw InternalException("MySQLSQLWriter: unsupported ALTER table type - should have been blocked by "
		                        "SupportsPushdown");
	}
}

} // namespace duckdb
