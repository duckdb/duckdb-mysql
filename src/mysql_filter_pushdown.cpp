#include "mysql_filter_pushdown.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "duckdb.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"

#include "dbconnector/query/query_writer.hpp"
#include "dbconnector/table_scan/filter_pushdown.hpp"
#include "dbconnector/table_scan/filter_util.hpp"

#include "mysql_scanner.hpp"
#include "mysql_types.hpp"
#include "storage/mysql_catalog.hpp"

namespace duckdb {

static string WriteDistinctFrom(ExpressionType distinct_type, const string &column_name,
                                const string &constant_string) {
	string res = StringUtil::Format("%s %s %s", column_name, "<=>", constant_string);
	switch (distinct_type) {
	// "a IS DISTINCT b" is trasformed to "NOT (a <=> b)"
	case ExpressionType::COMPARE_DISTINCT_FROM:
		return "NOT (" + res + ")";
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return res;
	default:
		throw InvalidInputException("Unsupported DISTINCT FROM comparion type: %s", EnumUtil::ToString(distinct_type));
	}
}

static dbconnector::table_scan::FilterConstantRange GetConstantRange(const Value &constant) {
	using dbconnector::table_scan::FilterConstantRange;

	if (constant.IsNull()) {
		return FilterConstantRange::FINITE;
	}
	switch (constant.type().id()) {
	case LogicalTypeId::FLOAT: {
		auto value = FloatValue::Get(constant);
		if (Value::FloatIsFinite(value)) {
			return FilterConstantRange::FINITE;
		}
		// DuckDB sorts nan above infinity
		return value < 0 ? FilterConstantRange::BELOW_ALL_VALUES : FilterConstantRange::ABOVE_ALL_VALUES;
	}
	case LogicalTypeId::DOUBLE: {
		auto value = DoubleValue::Get(constant);
		if (Value::DoubleIsFinite(value)) {
			return FilterConstantRange::FINITE;
		}
		return value < 0 ? FilterConstantRange::BELOW_ALL_VALUES : FilterConstantRange::ABOVE_ALL_VALUES;
	}
	case LogicalTypeId::DATE: {
		auto value = DateValue::Get(constant);
		if (Value::IsFinite(value)) {
			return FilterConstantRange::FINITE;
		}
		return value == date_t::ninfinity() ? FilterConstantRange::BELOW_ALL_VALUES
		                                    : FilterConstantRange::ABOVE_ALL_VALUES;
	}
	case LogicalTypeId::TIMESTAMP: {
		auto value = TimestampValue::Get(constant);
		if (Value::IsFinite(value)) {
			return FilterConstantRange::FINITE;
		}
		return value == timestamp_t::ninfinity() ? FilterConstantRange::BELOW_ALL_VALUES
		                                         : FilterConstantRange::ABOVE_ALL_VALUES;
	}
	default:
		return FilterConstantRange::FINITE;
	}
}

static Identifier GetCatalogName(const LogicalGet &get) {
	auto &table_scan = get.function;
	if (MySQLCatalog::IsMySQLScan(table_scan.GetName().GetIdentifierName())) {
		auto &bdata = get.bind_data->Cast<MySQLBindData>();
		return bdata.table_name.Catalog();
	}
	if (MySQLCatalog::IsMySQLQuery(table_scan.GetName().GetIdentifierName())) {
		auto &bdata = get.bind_data->Cast<MySQLQueryBindData>();
		return bdata.catalog_name;
	}
	throw InvalidInputException("Specified LogicalGet is not for MySQL");
}

bool MySQLFilterPushdown::CanPushExpressionDown(ClientContext &ctx, const LogicalGet &get, Expression &expr) {
	if (!get.GetExpressionColumn(expr).IsValid()) {
		return false;
	}
	using namespace dbconnector;

	auto catalog_name = GetCatalogName(get);
	auto attached_catalog = MySQLCatalog::Lookup(ctx, catalog_name);
	MySQLFilterPushdown pushdown(std::move(attached_catalog));
	auto pushdown_config = pushdown.CreatePushdownConfig();
	string filter = table_scan::FilterPushdown::TransformFilterExpression(pushdown_config, "dummy", expr);
	return !filter.empty();
}

dbconnector::table_scan::FilterPushdown::Config MySQLFilterPushdown::CreatePushdownConfig() {
	using namespace dbconnector;

	MySQLCatalog &catalog = attached_catalog.Get<MySQLCatalog>();
	const MySQLVersion &version = catalog.GetVersion();
	return table_scan::FilterPushdown::CreateConfig('`', '\'', query::QuoteEscapeStyle::BACKSLASH, "x'", "'",
	                                                version.GetBinaryCollation(), WriteDistinctFrom, GetConstantRange);
}

//! Replace the FLOAT constants of the filter with DOUBLE constants that hold the same value
static void WidenFloatConstants(unique_ptr<Expression> &expr) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::BOUND_CONSTANT: {
		// constant expressions are immutable, the constant is replaced
		auto &constant = expr->Cast<BoundConstantExpression>();
		auto &value = constant.GetValue();
		if (value.type().id() == LogicalTypeId::FLOAT && !value.IsNull()) {
			expr = constant.WithValue(Value::DOUBLE(FloatValue::Get(value)));
		}
		return;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		// the optional filters keep the filter that is pushed down in their bind data
		auto &func = expr->Cast<BoundFunctionExpression>();
		auto &function_name = func.Function().GetName();
		if (func.BindInfo() && function_name == OptionalFilterScalarFun::NAME) {
			auto &data = func.BindInfoMutable().write().Cast<OptionalFilterFunctionData>();
			if (data.child_filter_expr) {
				WidenFloatConstants(data.child_filter_expr);
			}
		} else if (func.BindInfo() && function_name == SelectivityOptionalFilterScalarFun::NAME) {
			auto &data = func.BindInfoMutable().write().Cast<SelectivityOptionalFilterFunctionData>();
			if (data.child_filter_expr) {
				WidenFloatConstants(data.child_filter_expr);
			}
		}
		break;
	}
	default:
		break;
	}
	ExpressionIterator::EnumerateChildren(*expr, [](unique_ptr<Expression> &child) { WidenFloatConstants(child); });
}

//! MySQL has no FLOAT literals: a FLOAT constant that is written with the digits DuckDB prints it with ("0.1") is
//! read as a DECIMAL value, and the FLOAT column is compared with it as DOUBLE values - where the stored 0.1
//! (0.100000001490116...) is not equal to it. DuckDB compares both as FLOAT values, so the constants are written
//! with their exact values instead, as DOUBLE constants: the comparison of the column with them in DOUBLE
//! precision is the comparison of the FLOAT values.
static string WriteFloatFilter(const dbconnector::table_scan::FilterPushdown::Config &config, const string &column_name,
                               const TableFilter &filter) {
	using namespace dbconnector;

	auto &expr = table_scan::FilterUtil::GetExpression(filter, "MySQLFilterPushdown::TransformFilters");
	auto double_expr = expr.Copy();
	WidenFloatConstants(double_expr);
	auto quoted_name = query::QueryWriter::WriteQuotedAndEscaped(config.identifier_config, column_name);
	return table_scan::FilterPushdown::TransformFilterExpression(config, quoted_name, *double_expr);
}

//! VECTOR columns are read as BLOB, but MySQL does not allow to compare them with binary strings
static string WriteVectorFilter(const dbconnector::table_scan::FilterPushdown::Config &config,
                                const string &column_name, const TableFilter &filter) {
	using namespace dbconnector;

	auto &expr = table_scan::FilterUtil::GetExpression(filter, "MySQLFilterPushdown::TransformFilters");
	auto quoted_name = query::QueryWriter::WriteQuotedAndEscaped(config.identifier_config, column_name);
	return table_scan::FilterPushdown::TransformFilterExpression(config, MySQLTypes::WriteVectorAsBinary(quoted_name),
	                                                             expr);
}

//! Zero (and, optionally, incomplete) dates are read as NULL, but MySQL evaluates the filter against the stored
//! value - rewrite the filter "P(col)" into "(P(col) AND NOT Z(col)) OR (Z(col) AND P(NULL))", where Z(col) is TRUE
//! for the stored values that are read as NULL. P(NULL) is a constant expression, so MySQL folds it and can still
//! use an index on the column for P(col).
static string WriteDateTimeFilter(const dbconnector::table_scan::FilterPushdown::Config &config,
                                  const MySQLTypeConfig &type_config, const string &column_name,
                                  const TableFilter &filter, const string &column_filter) {
	using namespace dbconnector;

	auto &expr = table_scan::FilterUtil::GetExpression(filter, "MySQLFilterPushdown::TransformFilters");
	auto null_filter = table_scan::FilterPushdown::TransformFilterExpression(config, "NULL", expr);
	if (null_filter.empty()) {
		return string();
	}
	auto quoted_name = query::QueryWriter::WriteQuotedAndEscaped(config.identifier_config, column_name);
	auto null_date = MySQLTypes::WriteNullDateCondition(type_config, quoted_name);
	return "((" + column_filter + " AND NOT " + null_date + ") OR (" + null_date + " AND " + null_filter + "))";
}

string MySQLFilterPushdown::TransformFilters(ClientContext &context, const vector<column_t> &column_ids,
                                             optional_ptr<TableFilterSet> filters, const vector<string> &names,
                                             const vector<LogicalType> &types, const vector<bool> &is_vector) {
	using namespace dbconnector::table_scan;

	if (!filters || !filters->HasFilters()) {
		// no filters
		return string();
	}

	auto pushdown_config = CreatePushdownConfig();
	MySQLTypeConfig type_config(context);

	string result;
	for (auto &entry : filters->ColumnFilters()) {
		column_t col_id = column_ids[entry.GetIndex()];
		auto column_name = names[col_id];
		auto &filter = entry.Filter();
		string new_filter;
		if (!IsVirtualColumn(col_id) && types[col_id].id() == LogicalTypeId::FLOAT) {
			new_filter = WriteFloatFilter(pushdown_config, column_name, filter);
		} else if (!IsVirtualColumn(col_id) && is_vector[col_id]) {
			new_filter = WriteVectorFilter(pushdown_config, column_name, filter);
		} else {
			new_filter = FilterPushdown::TransformFilter(pushdown_config, column_name, filter, col_id);
		}
		if (!new_filter.empty() && !IsVirtualColumn(col_id) && MySQLTypes::IsDateTimeType(types[col_id])) {
			new_filter = WriteDateTimeFilter(pushdown_config, type_config, column_name, filter, new_filter);
		}
		if (new_filter.empty()) {
			if (FilterUtil::IsInternalFilter(filter)) {
				continue;
			}
			throw NotImplementedException(
			    "Unsupported filter pushdown, use 'mysql_enable_filter_pushdown=FALSE' to disable pushdowns."
			    " Problematic filter: \"%s\"",
			    FilterUtil::ToString(filter));
		}
		if (!result.empty()) {
			result += " AND ";
		}
		result += new_filter;
	}
	return result;
}

} // namespace duckdb
