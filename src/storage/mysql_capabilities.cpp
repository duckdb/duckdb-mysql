#include "storage/mysql_capabilities.hpp"

#include "duckdb.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/alter_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

#include "mysql_sql_writer.hpp"
#include "mysql_types.hpp"

namespace duckdb {

bool MySQLCapabilities::SupportsType(const LogicalType &type, bool for_cast) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:      // TRUE / FALSE literals; MySQL has no boolean cast target
	case LogicalTypeId::SQLNULL:      // NULL literal
	case LogicalTypeId::BLOB:         // x'..' literals; DuckDB's VARCHAR -> BLOB cast interprets
	                                  // backslash escapes, MySQL's CAST AS BINARY does not
	case LogicalTypeId::TIMESTAMP_TZ: // TIMESTAMP '..' literals in the session time zone; MySQL has
	                                  // no time zone aware cast target
		return !for_cast;
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT: // CAST(x AS SIGNED)
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:   // CAST(x AS UNSIGNED)
	case LogicalTypeId::VARCHAR:   // CAST(x AS CHAR)
	case LogicalTypeId::TIMESTAMP: // CAST(x AS DATETIME)
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::FLOAT:  // CAST(x AS FLOAT) - MySQL 8.0.17+
	case LogicalTypeId::DOUBLE: // CAST(x AS DOUBLE) - MySQL 8.0.17+
	case LogicalTypeId::DECIMAL:
		return true;
	default:
		return false;
	}
}

//! Check whether a constant value is representable in MySQL - MySQL has no infinity / NaN
//! doubles and no infinite dates / timestamps
bool MySQLCapabilities::SupportsValue(const Value &value) {
	if (value.IsNull()) {
		return true;
	}
	switch (value.type().id()) {
	case LogicalTypeId::FLOAT:
		return Value::FloatIsFinite(FloatValue::Get(value));
	case LogicalTypeId::DOUBLE:
		return Value::DoubleIsFinite(DoubleValue::Get(value));
	case LogicalTypeId::DATE:
		return Value::IsFinite(DateValue::Get(value));
	case LogicalTypeId::TIMESTAMP:
		return Value::IsFinite(TimestampValue::Get(value));
	case LogicalTypeId::TIMESTAMP_TZ:
		return Value::IsFinite(TimestampTZValue::Get(value));
	default:
		return true;
	}
}

//! TIMESTAMP WITH TIME ZONE literals are serialized as TIMESTAMP literals in the session time zone
//! (see MySQLSQLWriter::WriteConstant), this is only equivalent where the value is compared against
//! or assigned to a DATETIME / TIMESTAMP column
static bool MySQLIsTimestampTZLiteral(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT: {
		auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		return value.type().id() == LogicalTypeId::TIMESTAMP_TZ;
	}
	case ExpressionClass::CAST: {
		// typed literals (TIMESTAMPTZ '...') are casts of a string constant
		auto &cast_expr = expr.Cast<CastExpression>();
		return cast_expr.Child().GetExpressionClass() == ExpressionClass::CONSTANT &&
		       MySQLTypes::ToLogicalType(cast_expr.TargetType()).id() == LogicalTypeId::TIMESTAMP_TZ;
	}
	default:
		return false;
	}
}

bool MySQLSupportsFunction(const FunctionExpression &func) {
	auto &function_name = func.FunctionName().GetIdentifierName();

	// Whitelist of functions that can be pushed into MySQL 8.0+ - either because the name and
	// semantics are identical, or because MySQLSQLWriter rewrites them during serialization:
	//   "count_star"  — serialized as count(*)
	//   "concat"      — serialized as concat_ws('', ...) (DuckDB's concat skips NULLs)
	//   "||"          — serialized as concat(...) (both propagate NULLs)
	//   "avg"         — serialized as avg(CAST(x AS DOUBLE)) (MySQL's avg over integers is DECIMAL(x,4))
	//   "log"         — log(x) is serialized as log10(x); the two-argument log(b, x) matches
	//   "length"/"len" — serialized as char_length (MySQL's length counts bytes)
	//   "stddev"/"variance" — serialized as the sample variants stddev_samp/var_samp
	//   "week"        — serialized as week(x, 3) (ISO weeks)
	//   "dayofweek"/"weekday" — serialized as (dayofweek(x) - 1) (DuckDB numbers from Sunday=0)
	//   "isodow"      — serialized as (weekday(x) + 1) (ISO numbering from Monday=1)
	//   "microsecond" — serialized as (microsecond(x) + second(x) * 1000000)
	//   "trunc"       — serialized as truncate(x, 0)
	//   "greatest"/"least" — serialized as a COALESCE rotation (MySQL propagates NULL arguments)
	//   "substring"/"substr" — only pushed with literal positive offsets (see SupportsPushdown)
	//   "lpad"/"rpad" — only pushed with a literal non-negative length (see SupportsPushdown)
	//   "~~"/"!~~"    — [NOT] LIKE, serialized with an empty ESCAPE clause (DuckDB's LIKE has no
	//                   default escape character, MySQL's default escape is backslash)
	// Excluded (verified mismatches that cannot be fixed by rewriting):
	//   "/"           — DuckDB division by zero yields inf, MySQL yields NULL
	//   "sqrt"/"ln"/"log"/"log2"/"log10"/"asin"/"acos" — MySQL returns NULL on domain errors
	//                   (sqrt(-1), ln(0), asin(2), ...) where DuckDB yields nan / -inf
	//   "exp"/"pow"/"power"/"cot" — MySQL raises an out-of-range error (exp(1000), pow(0,-1),
	//                   cot(0)) where DuckDB yields inf
	//   "round"       — MySQL rounds doubles half-to-even (round(2.5e0) = 2), DuckDB rounds
	//                   half away from zero (3); we cannot know the argument type pre-bind
	//   "upper"/"lower" — MySQL only applies simple case mapping (upper('ß') = 'ß'), DuckDB
	//                   applies full Unicode case mapping ('ẞ')
	//   "reverse"     — MySQL reverses code points, splitting combining sequences; DuckDB
	//                   reverses grapheme clusters
	//   "bin"         — MySQL coerces string arguments to numbers (bin('abc') = '0'), DuckDB
	//                   converts the characters
	//   "unhex"       — MySQL returns NULL for invalid input, DuckDB raises an error
	//   "repeat"      — MySQL returns NULL when the result exceeds @@max_allowed_packet
	//   "monthname"/"dayname" — depend on the server's lc_time_names locale setting
	//   "any_value"   — MySQL's ANY_VALUE is not an aggregate (it returns a value per row
	//                   without GROUP BY) and may return NULL for groups with non-NULL values;
	//                   DuckDB returns the first non-NULL value
	//   "random"      — pushing would ignore DuckDB's setseed()
	//   "translate"   — not available in MySQL
	//   "format"      — different semantics (MySQL: number formatting; DuckDB: printf-style)
	//   "make_date"/"make_time"/"make_timestamp" — MySQL's makedate/maketime take different arguments
	//   "left"/"right" — negative offsets behave differently
	//   "instr"       — MySQL's INSTR only matches case-sensitively with BINARY arguments, but those
	//                   make it count byte positions instead of character positions
	//   "ascii"       — MySQL returns the first byte, DuckDB the first code point
	//   "md5"/"sha1"  — removed in MySQL 9.0
	//   "regexp_replace" — different regex dialect (RE2 vs ICU)
	//   "now"         — DuckDB returns the transaction timestamp with time zone; MySQL the statement time
	//   "bit_and"/"bit_or"/"bit_xor" — MySQL operates on (and returns) unsigned 64-bit integers
	//   "corr"/"covar_pop"/"covar_samp" — not available in MySQL
	//   "group_concat" — MySQL silently truncates the result to @@group_concat_max_len (1024 by default)
	//   "if"/"lcase"/"ucase" — not available in DuckDB (pushing would mask a binder error)
	// Double-precision overflow in "+"/"-"/"*"/"degrees" (e.g. 1e308 * 10) raises an out-of-range
	// error in MySQL where DuckDB yields inf - this requires inputs near the limits of the DOUBLE
	// range and remains a documented limitation.
	static const case_insensitive_set_t MYSQL_SCALAR_FUNCTIONS = {
	    // String
	    "concat",
	    "concat_ws",
	    "char_length",
	    "character_length",
	    "length",
	    "len",
	    "bit_length",
	    "trim",
	    "ltrim",
	    "rtrim",
	    "replace",
	    "lpad",
	    "rpad",
	    "hex",
	    "substring",
	    "substr",
	    "~~",
	    "!~~",
	    // Math
	    "abs",
	    "ceil",
	    "ceiling",
	    "floor",
	    "sin",
	    "cos",
	    "tan",
	    "atan",
	    "atan2",
	    "degrees",
	    "radians",
	    "pi",
	    "sign",
	    "mod",
	    "trunc",
	    "+",
	    "-",
	    "*",
	    "%",
	    "||",
	    // Date / time
	    "year",
	    "month",
	    "day",
	    "hour",
	    "minute",
	    "second",
	    "dayofmonth",
	    "dayofweek",
	    "dayofyear",
	    "weekday",
	    "isodow",
	    "week",
	    "weekofyear",
	    "microsecond",
	    "quarter",
	    "last_day",
	    // Conditional / NULL handling
	    "coalesce",
	    "nullif",
	    "ifnull",
	    "greatest",
	    "least",
	    // Aggregate
	    "count",
	    "count_star",
	    "sum",
	    "avg",
	    "min",
	    "max",
	    "stddev",
	    "stddev_pop",
	    "stddev_samp",
	    "variance",
	    "var_pop",
	    "var_samp",
	};
	return MYSQL_SCALAR_FUNCTIONS.count(function_name) > 0;
}

//! Whether an aggregate can be pushed down with the given number of arguments - aggregates that take a single argument
//! in MySQL can have more in DuckDB (e.g. min(x, n) returns the n smallest values)
static bool MySQLSupportsAggregateArgumentCount(const string &function_name, idx_t argument_count) {
	static const case_insensitive_set_t SINGLE_ARGUMENT_AGGREGATES = {
	    "sum", "avg", "min", "max", "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp"};
	return SINGLE_ARGUMENT_AGGREGATES.count(function_name) == 0 || argument_count == 1;
}

//! Collect the binding names of all tables within a join tree - MySQL requires unique
//! table names/aliases within a join, while DuckDB can disambiguate duplicates
static void MySQLCollectJoinTableNames(const TableRef &ref, case_insensitive_set_t &names, bool &duplicate) {
	switch (ref.type) {
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		MySQLCollectJoinTableNames(*join.left, names, duplicate);
		MySQLCollectJoinTableNames(*join.right, names, duplicate);
		break;
	}
	case TableReferenceType::BASE_TABLE: {
		auto &base = ref.Cast<BaseTableRef>();
		const auto &name = base.alias.empty() ? base.Table() : base.alias;
		if (!names.insert(name.GetIdentifierName()).second) {
			duplicate = true;
		}
		break;
	}
	case TableReferenceType::SUBQUERY: {
		if (!ref.alias.empty() && !names.insert(ref.alias.GetIdentifierName()).second) {
			duplicate = true;
		}
		break;
	}
	default:
		break;
	}
}

static void MySQLCollectColumnRefs(const QueryNode &node, case_insensitive_set_t &names);

//! Collect the names of all unqualified column references in an expression tree, descending
//! into subqueries
static void MySQLCollectColumnRefs(const ParsedExpression &expr, case_insensitive_set_t &names) {
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		if (!colref.IsQualified()) {
			names.insert(colref.GetColumnName().GetIdentifierName());
		}
	}
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expr.Cast<SubqueryExpression>();
		if (subquery.Subquery() && subquery.Subquery()->node) {
			MySQLCollectColumnRefs(*subquery.Subquery()->node, names);
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { MySQLCollectColumnRefs(child, names); });
}

static void MySQLCollectColumnRefs(const TableRef &ref, case_insensitive_set_t &names) {
	switch (ref.type) {
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		MySQLCollectColumnRefs(*join.left, names);
		MySQLCollectColumnRefs(*join.right, names);
		if (join.condition) {
			MySQLCollectColumnRefs(*join.condition, names);
		}
		break;
	}
	case TableReferenceType::SUBQUERY: {
		auto &subquery = ref.Cast<SubqueryRef>();
		if (subquery.subquery && subquery.subquery->node) {
			MySQLCollectColumnRefs(*subquery.subquery->node, names);
		}
		break;
	}
	case TableReferenceType::EXPRESSION_LIST: {
		auto &expr_list = ref.Cast<ExpressionListRef>();
		for (auto &row : expr_list.values) {
			for (auto &expr : row) {
				MySQLCollectColumnRefs(*expr, names);
			}
		}
		break;
	}
	default:
		break;
	}
}

static void MySQLCollectColumnRefs(const QueryNode &node, case_insensitive_set_t &names) {
	for (auto &cte_pair : node.cte_map.map) {
		if (cte_pair.second->query_node) {
			MySQLCollectColumnRefs(*cte_pair.second->query_node, names);
		}
	}
	for (auto &modifier : node.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				MySQLCollectColumnRefs(*order.expression, names);
			}
		}
	}
	switch (node.type) {
	case QueryNodeType::SELECT_NODE: {
		auto &select = node.Cast<SelectNode>();
		for (auto &expr : select.select_list) {
			MySQLCollectColumnRefs(*expr, names);
		}
		if (select.from_table) {
			MySQLCollectColumnRefs(*select.from_table, names);
		}
		if (select.where_clause) {
			MySQLCollectColumnRefs(*select.where_clause, names);
		}
		for (auto &group : select.groups.group_expressions) {
			MySQLCollectColumnRefs(*group, names);
		}
		if (select.having) {
			MySQLCollectColumnRefs(*select.having, names);
		}
		if (select.qualify) {
			MySQLCollectColumnRefs(*select.qualify, names);
		}
		break;
	}
	case QueryNodeType::SET_OPERATION_NODE: {
		auto &setop = node.Cast<SetOperationNode>();
		for (auto &child : setop.children) {
			MySQLCollectColumnRefs(*child, names);
		}
		break;
	}
	case QueryNodeType::RECURSIVE_CTE_NODE: {
		auto &cte = node.Cast<RecursiveCTENode>();
		MySQLCollectColumnRefs(*cte.left, names);
		MySQLCollectColumnRefs(*cte.right, names);
		break;
	}
	default:
		break;
	}
}

//! MySQL cannot resolve select-list aliases in the WHERE clause or within other select-list
//! expressions (error 1054), while DuckDB can. Both systems prefer a real table column over an
//! alias, so an alias reference is only a problem when no column with that name exists - which
//! cannot be known pre-bind. We approximate: a name is assumed to be a real column if it is also
//! referenced at a position where alias resolution is impossible (in a select-list item at or
//! before the item that defines the alias). Otherwise the query is conservatively not pushed down.
bool MySQLCapabilities::SupportsSelectAliasUsage(const SelectNode &select) {
	// find the first select-list item that defines each alias
	case_insensitive_map_t<idx_t> alias_definitions;
	for (idx_t i = 0; i < select.select_list.size(); i++) {
		// an unaliased item has an unset alias, which has no name to read
		auto &alias_identifier = select.select_list[i]->GetAlias();
		if (alias_identifier.empty()) {
			continue;
		}
		auto &alias = alias_identifier.GetIdentifierName();
		if (alias_definitions.find(alias) == alias_definitions.end()) {
			alias_definitions[alias] = i;
		}
	}
	if (alias_definitions.empty()) {
		return true;
	}
	// collect the column references per select-list item
	vector<case_insensitive_set_t> item_refs(select.select_list.size());
	for (idx_t i = 0; i < select.select_list.size(); i++) {
		MySQLCollectColumnRefs(*select.select_list[i], item_refs[i]);
	}
	// a reference at or before the defining item cannot be an alias reference - it must be a column
	case_insensitive_set_t column_evidence;
	for (idx_t i = 0; i < select.select_list.size(); i++) {
		for (auto &name : item_refs[i]) {
			auto entry = alias_definitions.find(name);
			if (entry == alias_definitions.end() || entry->second >= i) {
				column_evidence.insert(name);
			}
		}
	}
	// collect the names that DuckDB might resolve as an alias where MySQL cannot:
	// references in the WHERE clause and lateral references in later select-list items
	case_insensitive_set_t suspects;
	if (select.where_clause) {
		MySQLCollectColumnRefs(*select.where_clause, suspects);
	}
	for (idx_t i = 0; i < select.select_list.size(); i++) {
		for (auto &name : item_refs[i]) {
			auto entry = alias_definitions.find(name);
			if (entry != alias_definitions.end() && entry->second < i) {
				suspects.insert(name);
			}
		}
	}
	for (auto &name : suspects) {
		if (alias_definitions.find(name) != alias_definitions.end() && column_evidence.count(name) == 0) {
			return false;
		}
	}
	return true;
}

//! Check whether a join tree contains a NATURAL or USING join - these coalesce the join columns
//! when expanding an unqualified *, and MySQL places the coalesced columns first while DuckDB
//! keeps them in the position of the left table's column order
static bool MySQLJoinTreeHasCoalescingJoin(const TableRef &ref) {
	if (ref.type != TableReferenceType::JOIN) {
		return false;
	}
	auto &join = ref.Cast<JoinRef>();
	if (join.ref_type == JoinRefType::NATURAL || !join.using_columns.empty()) {
		return true;
	}
	return MySQLJoinTreeHasCoalescingJoin(*join.left) || MySQLJoinTreeHasCoalescingJoin(*join.right);
}

static bool ExpressionHasAggregate(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr.Cast<FunctionExpression>();
		auto &func_name = func.FunctionName().GetIdentifierName();
		static const case_insensitive_set_t AGGREGATE_FUNCTIONS = {"count",       "count_star", "sum",     "avg",
		                                                           "min",         "max",        "stddev",  "stddev_pop",
		                                                           "stddev_samp", "variance",   "var_pop", "var_samp"};
		if (AGGREGATE_FUNCTIONS.count(func_name) > 0) {
			return true;
		}
	}
	bool has_aggregate = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		if (ExpressionHasAggregate(child)) {
			has_aggregate = true;
		}
	});
	return has_aggregate;
}

//! Check whether a list of ORDER BY entries can be rewritten for MySQL (see MySQLRewriteOrderEntries)
bool MySQLCapabilities::SupportsOrderEntries(const vector<OrderByNode> &orders,
                                             optional_ptr<const vector<unique_ptr<ParsedExpression>>> select_list) {
	for (auto &order : orders) {
		// note: explicit NULLS FIRST / NULLS LAST is supported - the serializer encodes the NULL
		// placement through the injected "expr IS NULL" ordering key
		auto &expr = *order.expression;
		if (expr.GetExpressionClass() == ExpressionClass::STAR) {
			// ORDER BY ALL is DuckDB-specific
			return false;
		}
		// SELECT ... COUNT(*) cnt FROM ... GROUP BY ... ORDER BY cnt
		// MariaDB: reference 'cnt' not supported (reference to group function)
		if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &colref = expr.Cast<ColumnRefExpression>();
			if (!colref.IsQualified() && select_list) {
				auto &colname = colref.GetColumnName().GetIdentifierName();
				for (auto &select_item : *select_list) {
					// an unaliased item has an unset alias, which has no name to read
					auto &alias = select_item->GetAlias();
					if (!alias.empty() && StringUtil::CIEquals(alias.GetIdentifierName(), colname)) {
						if (ExpressionHasAggregate(*select_item)) {
							if (version.server_type == MySQLServerType::MARIADB) {
								return false;
							}
						}
					}
				}
			}
		}
		if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto val = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
			if (!val.type().IsIntegral()) {
				// ORDER BY with a non-integer literal is a binder error in DuckDB (unless
				// order_by_non_integer_literal is set), while MySQL silently ignores it
				return false;
			}
			{
				// positional reference - it must be resolvable against the select list so that
				// the NULL ordering can be made explicit when serializing
				if (!select_list || val.IsNull()) {
					return false;
				}
				auto bigint_value = val.DefaultTryCastAs(LogicalType::BIGINT);
				if (!bigint_value || bigint_value->IsNull()) {
					return false;
				}
				auto index = BigIntValue::Get(*bigint_value);
				if (index < 1 || idx_t(index) > select_list->size()) {
					return false;
				}
				auto &target = *(*select_list)[idx_t(index) - 1];
				if (target.GetAlias().empty() && target.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
					// without an alias we would have to copy the expression into the NULL ordering key,
					// which can violate MySQL's ONLY_FULL_GROUP_BY checks for positional GROUP BY
					return false;
				}
			}
		}
	}
	return true;
}

static bool MySQLIsIntegerLiteral(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	auto val = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
	return val.type().IsIntegral() && !val.IsNull();
}

static bool MySQLIsIntegerLiteralAtLeast(const ParsedExpression &expr, int64_t minimum_value) {
	if (!MySQLIsIntegerLiteral(expr)) {
		return false;
	}
	auto val = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
	auto bigint_value = val.DefaultTryCastAs(LogicalType::BIGINT);
	if (!bigint_value || bigint_value->IsNull()) {
		return false;
	}
	return BigIntValue::Get(*bigint_value) >= minimum_value;
}

static bool MySQLIsIntegerLiteralAtMost(const ParsedExpression &expr, int64_t maximum_value) {
	if (!MySQLIsIntegerLiteral(expr)) {
		return false;
	}
	auto val = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
	auto bigint_value = val.DefaultTryCastAs(LogicalType::BIGINT);
	if (!bigint_value || bigint_value->IsNull()) {
		return false;
	}
	return BigIntValue::Get(*bigint_value) <= maximum_value;
}

bool MySQLCapabilities::SupportsResultModifiers(const QueryNode &node,
                                                optional_ptr<const vector<unique_ptr<ParsedExpression>>> select_list) {
	for (auto &modifier : node.modifiers) {
		switch (modifier->type) {
		case ResultModifierType::ORDER_MODIFIER: {
			auto &order_mod = modifier->Cast<OrderModifier>();
			if (!SupportsOrderEntries(order_mod.orders, select_list)) {
				return false;
			}
			break;
		}
		case ResultModifierType::LIMIT_MODIFIER: {
			auto &limit_mod = modifier->Cast<LimitModifier>();
			if (limit_mod.limit_type != LimitValueType::ROW_COUNT) {
				// MySQL has no LIMIT n PERCENT
				return false;
			}
			if (limit_mod.offset && !limit_mod.limit) {
				// MySQL cannot parse OFFSET without LIMIT
				return false;
			}
			// MySQL only supports non-negative integer literals in LIMIT / OFFSET
			// (negative values are a binder error in DuckDB, but a syntax error in MySQL -
			// keep them local so the user gets DuckDB's error message)
			if (limit_mod.limit && !MySQLIsIntegerLiteralAtLeast(*limit_mod.limit, 0)) {
				return false;
			}
			if (limit_mod.offset && !MySQLIsIntegerLiteralAtLeast(*limit_mod.offset, 0)) {
				return false;
			}
			break;
		}
		case ResultModifierType::DISTINCT_MODIFIER: {
			auto &distinct_mod = modifier->Cast<DistinctModifier>();
			if (!distinct_mod.distinct_on_targets.empty()) {
				// MySQL has no DISTINCT ON
				return false;
			}
			if (!select_list) {
				// DISTINCT is only serialized as part of a SELECT node
				return false;
			}
			break;
		}
		default:
			// unknown result modifier
			return false;
		}
	}
	return true;
}

bool MySQLCapabilities::SupportsCTEMap(const CommonTableExpressionMap &cte_map) {
	for (auto &cte_pair : cte_map.map) {
		auto &cte_info = *cte_pair.second;
		if (cte_pair.first.size() > 64) {
			// MySQL limits identifiers to 64 characters ("Identifier name is too long")
			return false;
		}
		for (auto &alias : cte_info.aliases) {
			if (alias.size() > 64) {
				// CTE column names are also subject to MySQL's identifier length limit
				return false;
			}
		}
		if (cte_info.materialized != CTEMaterialize::CTE_MATERIALIZE_DEFAULT) {
			// AS [NOT] MATERIALIZED is not supported in MySQL
			return false;
		}
		if (!cte_info.key_targets.empty()) {
			// USING KEY is DuckDB-specific
			return false;
		}
	}
	return true;
}

bool MySQLCapabilities::SupportsWindow(const WindowExpression &window) {
	if (window.IgnoreNulls()) {
		// MySQL has no IGNORE NULLS
		return false;
	}
	if (window.Filter()) {
		// MySQL has no FILTER on window functions
		return false;
	}
	if (window.Distinct()) {
		// MySQL window functions do not support DISTINCT
		return false;
	}
	if (!window.ArgOrders().empty()) {
		// ORDER BY within the argument list is DuckDB-specific
		return false;
	}
	if (window.WindowExclude() != WindowExcludeMode::NO_OTHER) {
		// MySQL has no EXCLUDE clause
		return false;
	}
	for (auto boundary : {window.WindowStart(), window.WindowEnd()}) {
		switch (boundary) {
		case WindowBoundary::CURRENT_ROW_GROUPS:
		case WindowBoundary::EXPR_PRECEDING_GROUPS:
		case WindowBoundary::EXPR_FOLLOWING_GROUPS:
			// MySQL has no GROUPS frame mode
			return false;
		case WindowBoundary::EXPR_PRECEDING_RANGE:
		case WindowBoundary::EXPR_FOLLOWING_RANGE:
			// RANGE frames with an offset require a single numeric ORDER BY key in MySQL,
			// which conflicts with making the NULL ordering explicit
			return false;
		default:
			break;
		}
	}
	// frame offsets must be integer literals in MySQL
	if (window.StartExpr() && !MySQLIsIntegerLiteral(*window.StartExpr())) {
		return false;
	}
	if (window.EndExpr() && !MySQLIsIntegerLiteral(*window.EndExpr())) {
		return false;
	}
	// the NULL ordering of the window ORDER BY must be made explicit when serializing
	if (!SupportsOrderEntries(window.OrderBy())) {
		return false;
	}
	auto &children = window.GetArguments();
	for (auto &child : children) {
		if (child.HasName()) {
			// MySQL has no named function arguments
			return false;
		}
	}
	switch (window.GetExpressionType()) {
	case ExpressionType::WINDOW_LEAD:
	case ExpressionType::WINDOW_LAG:
		// MySQL requires a literal non-negative offset; DuckDB also accepts negative offsets
		// and arbitrary expressions
		if (children.size() >= 2 && !MySQLIsIntegerLiteralAtLeast(children[1].GetExpression(), 0)) {
			return false;
		}
		// MariaDB does not support the third arg
		if (children.size() > 2 && version.server_type == MySQLServerType::MARIADB) {
			return false;
		}
		break;
	case ExpressionType::WINDOW_NTILE:
		// MySQL requires a literal positive bucket count
		if (children.size() == 1 && !MySQLIsIntegerLiteralAtLeast(children[0].GetExpression(), 1)) {
			return false;
		}
		break;
	case ExpressionType::WINDOW_NTH_VALUE:
		// MySQL requires a literal positive position
		if (children.size() == 2 && !MySQLIsIntegerLiteralAtLeast(children[1].GetExpression(), 1)) {
			return false;
		}
		break;
	default:
		break;
	}
	if (!MySQLSupportsAggregateArgumentCount(window.FunctionName().GetIdentifierName(), children.size())) {
		return false;
	}
	// whitelist of window functions supported by MySQL 8.0+ with identical semantics
	// (count_star is rewritten to count(*) during serialization)
	static const case_insensitive_set_t MYSQL_WINDOW_FUNCTIONS = {
	    "row_number", "rank",        "dense_rank", "percent_rank", "cume_dist",   "ntile",      "lead",
	    "lag",        "first_value", "last_value", "nth_value",    "count",       "count_star", "sum",
	    "avg",        "min",         "max",        "stddev_pop",   "stddev_samp", "var_pop",    "var_samp",
	};
	return MYSQL_WINDOW_FUNCTIONS.count(window.FunctionName().GetIdentifierName()) > 0;
}

bool MySQLCapabilities::Supports(RemoteCapability capability) const {
	switch (capability) {
	case RemoteCapability::IS_REMOTE:
	case RemoteCapability::EXECUTE_QUERY_NODE:
	case RemoteCapability::EXECUTE_STATEMENT:
	case RemoteCapability::CONNECT:
		return true;
	default:
		return false;
	}
}

bool MySQLCapabilities::SupportsPushdown(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CAST: {
		auto &cast_expr = expr.Cast<CastExpression>();
		if (cast_expr.IsTryCast()) {
			// MySQL has no TRY_CAST
			return false;
		}
		// the cast target is an unbound type expression - resolve it against the built-in types
		const TypeExpression &target_type_expr = cast_expr.TargetType();
		LogicalType target_type = MySQLTypes::ToLogicalType(target_type_expr);
		if (!SupportsType(target_type, true) && !MySQLIsTimestampTZLiteral(expr)) {
			// TIMESTAMP WITH TIME ZONE has no MySQL cast target, only casts of literals (evaluated
			// locally, see below) are supported
			return false;
		}
		// MySQL's CAST semantics differ from DuckDB's in several ways: malformed input returns
		// NULL or a partial value instead of raising an error (CAST('abc' AS SIGNED) is 0,
		// CAST('12abc' AS SIGNED) is 12), numeric strings are truncated instead of parsed
		// (CAST('1e2' AS SIGNED) is 1, CAST('5.7' AS SIGNED) is 5) and time zone offsets are
		// converted to the session time zone instead of being ignored. Casts of literals are
		// therefore evaluated locally and serialized as the resulting value (see
		// MySQLSQLWriter::WriteExpression) - verify here that this is possible. Casts of
		// non-literal expressions over malformed data remain a documented limitation.
		if (cast_expr.Child().GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto value = cast_expr.Child().Cast<ConstantExpression>().GetLiteral().ToValue();
			auto cast_result = value.DefaultTryCastAs(target_type);
			if (!cast_result) {
				return false;
			}
			// the cast result must also be representable in MySQL
			if (!SupportsValue(*cast_result)) {
				return false;
			}
			if (cast_result->type().id() == LogicalTypeId::VARCHAR && version.GetBinaryCollation().empty()) {
				// the folded result is serialized as a string literal, which requires a binary collation
				return false;
			}
		}
		return true;
	}
	case ExpressionClass::CONSTANT: {
		auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		if (!SupportsType(value.type(), false)) {
			return false;
		}
		if (value.type().id() == LogicalTypeId::VARCHAR && version.GetBinaryCollation().empty()) {
			// string literals can only be pushed if the server has a NO PAD binary collation
			// to give comparisons byte-wise (DuckDB) semantics
			return false;
		}
		return SupportsValue(value);
	}
	case ExpressionClass::FUNCTION: {
		auto &func = expr.Cast<FunctionExpression>();
		auto &function_name = func.FunctionName().GetIdentifierName();
		if (func.Filter()) {
			// FILTER (WHERE ...) on aggregates is not supported in MySQL
			return false;
		}
		if (func.OrderBy() && !func.OrderBy()->orders.empty()) {
			// ORDER BY within an aggregate requires function-specific syntax in MySQL
			return false;
		}
		if (func.ExportState()) {
			return false;
		}
		if (func.Distinct()) {
			// DISTINCT within aggregates is only supported for a small set of functions in MySQL
			// (avg is excluded: it is serialized as avg(CAST(x AS DOUBLE)), which would deduplicate
			// the DOUBLE-cast values instead of the original ones)
			static const case_insensitive_set_t MYSQL_DISTINCT_AGGREGATES = {"count", "sum", "min", "max"};
			if (MYSQL_DISTINCT_AGGREGATES.count(function_name) == 0) {
				return false;
			}
		}
		// functions that are rewritten during serialization, with restrictions on their arguments
		auto &children = func.GetArguments();
		for (auto &child : children) {
			if (child.HasName()) {
				// MySQL has no named function arguments
				return false;
			}
			if (MySQLIsTimestampTZLiteral(child.GetExpression())) {
				// the literal is serialized without its time zone offset, functions that format or
				// inspect it would produce different results than DuckDB
				return false;
			}
		}
		if (children.size() > 1 &&
		    (StringUtil::CIEquals(function_name, "trim") || StringUtil::CIEquals(function_name, "ltrim") ||
		     StringUtil::CIEquals(function_name, "rtrim"))) {
			// the two-argument variants of trim/ltrim/rtrim are not supported in MySQL
			return false;
		}
		static const case_insensitive_set_t MYSQL_SINGLE_ARGUMENT_REWRITES = {"week",   "dayofweek",   "weekday",
		                                                                      "isodow", "microsecond", "trunc"};
		if (MYSQL_SINGLE_ARGUMENT_REWRITES.count(function_name) > 0 && children.size() != 1) {
			return false;
		}
		if (StringUtil::CIEquals(function_name, "greatest") || StringUtil::CIEquals(function_name, "least")) {
			// rewritten into a COALESCE rotation, which grows quadratically - bound the argument count
			if (children.size() < 2 || children.size() > 8) {
				return false;
			}
		}
		if (StringUtil::CIEquals(function_name, "lpad") || StringUtil::CIEquals(function_name, "rpad")) {
			// MySQL returns NULL for negative lengths where DuckDB returns an empty string, and
			// returns NULL when the result exceeds @@max_allowed_packet - only push down calls
			// with a literal length that is non-negative and small enough for any server setting
			if (children.size() != 3 || !MySQLIsIntegerLiteralAtLeast(children[1].GetExpression(), 0) ||
			    !MySQLIsIntegerLiteralAtMost(children[1].GetExpression(), 1000000)) {
				return false;
			}
		}
		if (StringUtil::CIEquals(function_name, "substring") || StringUtil::CIEquals(function_name, "substr")) {
			// MySQL handles zero and negative offsets differently - only push down calls with
			// literal positive offsets (and a literal non-negative length)
			if (children.size() < 2 || children.size() > 3) {
				return false;
			}
			if (!MySQLIsIntegerLiteralAtLeast(children[1].GetExpression(), 1)) {
				return false;
			}
			if (children.size() == 3 && !MySQLIsIntegerLiteralAtLeast(children[2].GetExpression(), 0)) {
				return false;
			}
		}
		if (!MySQLSupportsAggregateArgumentCount(function_name, children.size())) {
			return false;
		}
		return MySQLSupportsFunction(func);
	}
	case ExpressionClass::WINDOW: {
		auto &window = expr.Cast<WindowExpression>();
		if (!version.SupportsWindowFunctions()) {
			// window functions require MySQL 8.0 / MariaDB 10.2
			return false;
		}
		return SupportsWindow(window);
	}
	case ExpressionClass::COMPARISON: {
		switch (expr.GetExpressionType()) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		case ExpressionType::COMPARE_DISTINCT_FROM:
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			// IS [NOT] DISTINCT FROM is serialized using MySQL's NULL-safe <=> operator
			break;
		default:
			// other comparison types are not supported in MySQL
			return false;
		}
		// string comparisons are safe to push: the serializer attaches an explicit binary
		// collation to string literals, which makes the comparison byte-wise like DuckDB
		return true;
	}
	case ExpressionClass::BETWEEN:
		return true;
	case ExpressionClass::OPERATOR: {
		switch (expr.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL:
		case ExpressionType::OPERATOR_NOT:
		case ExpressionType::OPERATOR_COALESCE:
		case ExpressionType::OPERATOR_NULLIF:
			return true;
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN:
			return true;
		default:
			// TRY(...), array indexing and other operators are DuckDB-specific
			return false;
		}
	}
	case ExpressionClass::SUBQUERY: {
		auto &subquery = expr.Cast<SubqueryExpression>();
		if (subquery.GetSubqueryType() == SubqueryType::ANY) {
			// MySQL does not support LIMIT within IN / ANY / ALL subqueries (error 1235)
			for (auto &modifier : subquery.Subquery()->node->modifiers) {
				if (modifier->type == ResultModifierType::LIMIT_MODIFIER) {
					return false;
				}
			}
		}
		switch (subquery.GetComparisonType()) {
		case ExpressionType::INVALID: // EXISTS / scalar subqueries
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			return true;
		default:
			return false;
		}
	}
	case ExpressionClass::STAR: {
		auto &star = expr.Cast<StarExpression>();
		if (!star.ExcludeList().empty() || !star.ReplaceList().empty() || !star.RenameList().empty()) {
			// EXCLUDE / REPLACE / RENAME are DuckDB-specific
			return false;
		}
		if (star.Expression() || star.IsColumns()) {
			// COLUMNS(...) expressions are DuckDB-specific
			return false;
		}
		return true;
	}
	case ExpressionClass::CASE:
	case ExpressionClass::CONJUNCTION:
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::TYPE:
		return true;
	default:
		// parameters, COLLATE, lambdas, positional references, ... - not supported
		return false;
	}
}

bool MySQLCapabilities::SupportsPushdown(const TableRef &ref) {
	if (ref.sample) {
		// MySQL has no TABLESAMPLE
		return false;
	}
	if (!ref.column_name_alias.empty()) {
		// MySQL has no column alias lists (e.g. FROM tbl AS t(a, b))
		return false;
	}
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE: {
		auto &base = ref.Cast<BaseTableRef>();
		if (base.at_clause) {
			// AT (...) time travel clauses are DuckDB-specific
			return false;
		}
		return true;
	}
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		switch (join.ref_type) {
		case JoinRefType::REGULAR:
		case JoinRefType::NATURAL:
		case JoinRefType::CROSS:
			break;
		default:
			// ASOF / POSITIONAL joins are DuckDB-specific
			return false;
		}
		switch (join.type) {
		case JoinType::INNER:
		case JoinType::LEFT:
		case JoinType::RIGHT:
			break;
		default:
			// SEMI / ANTI / FULL OUTER joins are not supported in MySQL - worse, MySQL parses
			// "x SEMI JOIN y" as "x AS semi JOIN y" and silently computes an inner join instead
			return false;
		}
		// MySQL requires unique table names/aliases within a join (e.g. a self-join without
		// aliases fails with "Not unique table/alias")
		case_insensitive_set_t join_table_names;
		bool duplicate_table_name = false;
		MySQLCollectJoinTableNames(join, join_table_names, duplicate_table_name);
		if (duplicate_table_name) {
			return false;
		}
		return true;
	}
	case TableReferenceType::SUBQUERY:
	case TableReferenceType::EMPTY_FROM:
		return true;
	case TableReferenceType::TABLE_FUNCTION:
		// mysql doesn't support any table functions
		return false;
	case TableReferenceType::EXPRESSION_LIST:
		// VALUES lists are serialized as a UNION ALL of SELECTs. Note: MySQL unifies the column types of
		// mixed rows like (1), ('x') without errors, where DuckDB fails to cast 'x' to INTEGER
		return true;
	default:
		// pivot references, column data references, ... - not supported
		return false;
	}
}

//! Collects the names of the CTEs defined anywhere in a query, and the names of the tables that are
//! referenced with a catalog or schema qualifier
struct MySQLCTENameCollector {
	case_insensitive_set_t cte_names;
	case_insensitive_set_t qualified_table_names;

	void Collect(const QueryNode &node) {
		for (auto &cte_pair : node.cte_map.map) {
			cte_names.insert(cte_pair.first.GetIdentifierName());
			if (cte_pair.second->query_node) {
				Collect(*cte_pair.second->query_node);
			}
		}
		for (auto &modifier : node.modifiers) {
			switch (modifier->type) {
			case ResultModifierType::ORDER_MODIFIER:
				for (auto &order : modifier->Cast<OrderModifier>().orders) {
					Collect(*order.expression);
				}
				break;
			case ResultModifierType::LIMIT_MODIFIER: {
				auto &limit_mod = modifier->Cast<LimitModifier>();
				Collect(limit_mod.limit);
				Collect(limit_mod.offset);
				break;
			}
			default:
				break;
			}
		}
		switch (node.type) {
		case QueryNodeType::SELECT_NODE: {
			auto &select = node.Cast<SelectNode>();
			Collect(select.select_list);
			Collect(select.from_table);
			Collect(select.where_clause);
			Collect(select.groups.group_expressions);
			Collect(select.having);
			Collect(select.qualify);
			break;
		}
		case QueryNodeType::SET_OPERATION_NODE:
			for (auto &child : node.Cast<SetOperationNode>().children) {
				Collect(*child);
			}
			break;
		case QueryNodeType::RECURSIVE_CTE_NODE: {
			auto &cte = node.Cast<RecursiveCTENode>();
			Collect(*cte.left);
			Collect(*cte.right);
			break;
		}
		case QueryNodeType::UPDATE_QUERY_NODE: {
			auto &update = node.Cast<UpdateQueryNode>();
			Collect(update.table);
			Collect(update.from_table);
			if (update.set_info) {
				Collect(update.set_info->expressions);
				Collect(update.set_info->condition);
			}
			Collect(update.returning_list);
			break;
		}
		case QueryNodeType::DELETE_QUERY_NODE: {
			auto &del = node.Cast<DeleteQueryNode>();
			Collect(del.table);
			for (auto &using_clause : del.using_clauses) {
				Collect(using_clause);
			}
			Collect(del.condition);
			Collect(del.returning_list);
			break;
		}
		default:
			break;
		}
	}

	void Collect(const unique_ptr<TableRef> &ref) {
		if (!ref) {
			return;
		}
		switch (ref->type) {
		case TableReferenceType::BASE_TABLE: {
			auto &name = ref->Cast<BaseTableRef>().GetQualifiedName();
			if (!name.Catalog().empty() || !name.Schema().empty()) {
				qualified_table_names.insert(name.Name().GetIdentifierName());
			}
			break;
		}
		case TableReferenceType::JOIN: {
			auto &join = ref->Cast<JoinRef>();
			Collect(join.left);
			Collect(join.right);
			Collect(join.condition);
			break;
		}
		case TableReferenceType::SUBQUERY:
			Collect(*ref->Cast<SubqueryRef>().subquery->node);
			break;
		default:
			break;
		}
	}

	void Collect(const ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			if (subquery.Subquery() && subquery.Subquery()->node) {
				Collect(*subquery.Subquery()->node);
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) { Collect(child); });
	}

	void Collect(const unique_ptr<ParsedExpression> &expr) {
		if (expr) {
			Collect(*expr);
		}
	}

	void Collect(const vector<unique_ptr<ParsedExpression>> &expressions) {
		for (auto &expr : expressions) {
			Collect(*expr);
		}
	}
};

//! The catalog name is removed from the table references of a pushed down query - a table that DuckDB reads
//! because it is qualified (FROM db.tbl) would then refer to a CTE with the same name in MySQL
static bool MySQLHasQualifiedTableNamedLikeCTE(const QueryNode &node) {
	MySQLCTENameCollector collector;
	collector.Collect(node);
	for (auto &table_name : collector.qualified_table_names) {
		if (collector.cte_names.count(table_name) > 0) {
			return true;
		}
	}
	return false;
}

bool MySQLCapabilities::SupportsPushdown(const QueryNode &node) {
	if (MySQLHasQualifiedTableNamedLikeCTE(node)) {
		return false;
	}
	if (!node.cte_map.map.empty() && !version.SupportsCTEs()) {
		// common table expressions require MySQL 8.0 / MariaDB 10.2
		return false;
	}
	if (!SupportsCTEMap(node.cte_map)) {
		return false;
	}
	if (!node.cte_map.map.empty() &&
	    (node.type == QueryNodeType::UPDATE_QUERY_NODE || node.type == QueryNodeType::DELETE_QUERY_NODE) &&
	    !version.SupportsCTEsInDML()) {
		// WITH ... UPDATE / WITH ... DELETE require MySQL 8.0 / MariaDB 12.3
		return false;
	}
	switch (node.type) {
	case QueryNodeType::SELECT_NODE: {
		auto &select = node.Cast<SelectNode>();
		if (select.qualify) {
			// MySQL cannot execute QUALIFY
			return false;
		}
		if (select.aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
			// GROUP BY ALL is DuckDB-specific and would be serialized verbatim
			return false;
		}
		if (select.groups.grouping_sets.size() > 1) {
			// ROLLUP / CUBE / GROUPING SETS are serialized as GROUP BY GROUPING SETS,
			// which MySQL only supports with a secondary engine (HeatWave)
			return false;
		}
		if (select.sample) {
			// MySQL has no USING SAMPLE
			return false;
		}
		if (select.having && select.groups.grouping_sets.empty()) {
			// HAVING without GROUP BY: MySQL resolves bare column references against the select
			// list and filters rows, while DuckDB turns the query into an aggregation and raises
			// a binder error for non-aggregated columns
			return false;
		}
		for (auto &expr : select.select_list) {
			if (MySQLIsTimestampTZLiteral(*expr)) {
				// MySQL would return the literal as a TIMESTAMP in the session time zone instead of
				// a TIMESTAMP WITH TIME ZONE value
				return false;
			}
		}
		if (!SupportsSelectAliasUsage(select)) {
			// the query references select-list aliases at positions MySQL cannot resolve
			return false;
		}
		if (select.from_table && MySQLJoinTreeHasCoalescingJoin(*select.from_table)) {
			// NATURAL / USING joins coalesce the join columns when expanding an unqualified *,
			// and MySQL orders the result columns differently than DuckDB
			for (auto &expr : select.select_list) {
				if (expr->GetExpressionClass() == ExpressionClass::STAR &&
				    expr->Cast<StarExpression>().RelationName().empty()) {
					return false;
				}
			}
		}
		return SupportsResultModifiers(node, &select.select_list);
	}
	case QueryNodeType::SET_OPERATION_NODE: {
		auto &setop = node.Cast<SetOperationNode>();
		if (setop.setop_type == SetOperationType::UNION_BY_NAME) {
			// UNION BY NAME is DuckDB-specific
			return false;
		}
		if (setop.setop_type == SetOperationType::EXCEPT || setop.setop_type == SetOperationType::INTERSECT) {
			// EXCEPT / INTERSECT require MySQL 8.0.31 / MariaDB 10.3 (ALL variants: MariaDB 10.5)
			if (!version.SupportsExceptIntersect(setop.setop_all)) {
				return false;
			}
		}
		// there is no select list to resolve positional ORDER BY references against
		return SupportsResultModifiers(node);
	}
	case QueryNodeType::RECURSIVE_CTE_NODE: {
		auto &cte = node.Cast<RecursiveCTENode>();
		if (!version.SupportsCTEs()) {
			// recursive CTEs require MySQL 8.0 / MariaDB 10.2
			return false;
		}
		if (!cte.key_targets.empty()) {
			// USING KEY is DuckDB-specific
			return false;
		}
		return SupportsResultModifiers(node);
	}
	case QueryNodeType::UPDATE_QUERY_NODE: {
		auto &update = node.Cast<UpdateQueryNode>();
		if (!update.returning_list.empty()) {
			return false;
		}
		if (!SupportsPushdown(*update.table)) {
			return false;
		}
		if (update.from_table) {
			if (!SupportsPushdown(*update.from_table)) {
				return false;
			}
			for (auto &modifier : update.modifiers) {
				if (modifier->type == ResultModifierType::ORDER_MODIFIER ||
				    modifier->type == ResultModifierType::LIMIT_MODIFIER) {
					return false;
				}
			}
		}
		if (!update.set_info) {
			return false;
		}
		for (auto &expr : update.set_info->expressions) {
			if (!SupportsPushdown(*expr)) {
				return false;
			}
		}
		if (update.set_info->condition && !SupportsPushdown(*update.set_info->condition)) {
			return false;
		}
		return SupportsResultModifiers(node);
	}
	case QueryNodeType::DELETE_QUERY_NODE: {
		auto &del = node.Cast<DeleteQueryNode>();
		if (!del.returning_list.empty()) {
			return false;
		}
		if (!SupportsPushdown(*del.table)) {
			return false;
		}
		if (!del.using_clauses.empty()) {
			for (auto &clause : del.using_clauses) {
				if (!SupportsPushdown(*clause)) {
					return false;
				}
			}
			for (auto &modifier : del.modifiers) {
				if (modifier->type == ResultModifierType::ORDER_MODIFIER ||
				    modifier->type == ResultModifierType::LIMIT_MODIFIER) {
					return false;
				}
			}
		}
		if (del.condition && !SupportsPushdown(*del.condition)) {
			return false;
		}
		return SupportsResultModifiers(node);
	}
	case QueryNodeType::INSERT_QUERY_NODE:
		return false;
	default:
		// unknown query node type
		return false;
	}
}

bool MySQLCapabilities::SupportsPushdown(const SQLStatement &statement) {
	switch (statement.type) {
	case StatementType::CREATE_STATEMENT: {
		auto &stmt = statement.Cast<CreateStatement>();
		CreateInfo &create_info = *stmt.info;

		// entry type
		switch (create_info.type) {
		case CatalogType::TABLE_ENTRY: {
			CreateTableInfo &info = create_info.Cast<CreateTableInfo>();

			// IF NOT EXISTS, OR REPLACE
			switch (info.on_conflict) {
			case OnCreateConflict::ERROR_ON_CONFLICT:
			case OnCreateConflict::IGNORE_ON_CONFLICT:
			case OnCreateConflict::REPLACE_ON_CONFLICT:
				break;
			default:
				return false;
			}

			// constraints
			for (auto &constr : info.constraints) {
				switch (constr->type) {
				case ConstraintType::NOT_NULL:
				case ConstraintType::CHECK:
				case ConstraintType::UNIQUE:
				case ConstraintType::FOREIGN_KEY:
					break;
				default:
					return false;
				}
			}

			// other options
			if (info.temporary) {
				return false;
			}
			if (info.internal) {
				return false;
			}
			if (info.partition_keys.size() > 0) {
				return false;
			}
			if (info.sort_keys.size() > 0) {
				return false;
			}
			if (info.options.size() > 0) {
				return false;
			}
			if (info.query) {
				return false;
			}

			return SupportsColumns(info.columns);
		}
		default:
			return false;
		}
	}
	case StatementType::DROP_STATEMENT: {
		auto &stmt = statement.Cast<DropStatement>();
		DropInfo &info = *stmt.info;

		switch (info.type) {
		case CatalogType::TABLE_ENTRY: {
			if (info.cascade) {
				return false;
			}

			return true;
		}
		default:
			return false;
		}
	}
	case StatementType::ALTER_STATEMENT: {
		auto &stmt = statement.Cast<AlterStatement>();
		AlterInfo &alter_info = *stmt.info;

		switch (alter_info.type) {
		case AlterType::ALTER_TABLE: {
			AlterTableInfo &alter_table_info = alter_info.Cast<AlterTableInfo>();

			/*
	switch (alter_table_info.if_not_found) {
		case OnEntryNotFound::RETURN_NULL:
			return false;
		default:
			break;
	}
			*/

			switch (alter_table_info.alter_table_type) {
			case AlterTableType::RENAME_TABLE:
			case AlterTableType::RENAME_COLUMN:
			case AlterTableType::ADD_COLUMN:
				return true;
			case AlterTableType::REMOVE_COLUMN: {
				const RemoveColumnInfo &remove_info = alter_table_info.Cast<RemoveColumnInfo>();
				if (remove_info.if_column_exists) {
					return false;
				}
			}
				return true;
			default:
				return false;
			}
			return true;
		}
		default:
			return false;
		}
	}
	default:
		return false;
	}
}

bool MySQLCapabilities::SupportsColumns(const ColumnList &column_list) {
	MySQLTypeConfig type_config;
	for (idx_t i = 0; i < column_list.LogicalColumnCount(); i++) {
		const ColumnDefinition &col = column_list.GetColumn(LogicalIndex(i));
		const unique_ptr<ParsedExpression> &expr = UnboundType::GetTypeExpression(col.GetType());
		LogicalType duckdb_type = MySQLTypes::ToLogicalType(expr.get());
		try {
			MySQLTypes::ToMySQLType(type_config, duckdb_type);
		} catch (const std::exception &) {
			return false;
		}
	}
	return true;
}
} // namespace duckdb
