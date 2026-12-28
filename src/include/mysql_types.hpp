//===----------------------------------------------------------------------===//
//                         DuckDB
//
// mysql_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "mysql.h"

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/parsed_expression.hpp"

namespace duckdb {

struct MySQLTypeData {
	string type_name;
	string column_type;
	int64_t precision;
	int64_t scale;
};

enum class MySQLTypeAnnotation { STANDARD, CAST_TO_VARCHAR, NUMERIC_AS_DOUBLE, CTID, JSONB, FIXED_LENGTH_CHAR };

struct MySQLType {
	idx_t oid = 0;
	MySQLTypeAnnotation info = MySQLTypeAnnotation::STANDARD;
	vector<MySQLType> children;
};

struct MySQLTypeConfig {
	bool bit1_as_boolean = false;
	bool tinyint1_as_boolean = false;
	bool time_as_time = false;
	bool incomplete_dates_as_nulls = false;

	MySQLTypeConfig();
	MySQLTypeConfig(Context &context);
	MySQLTypeConfig(ClientContext &context);
};

class MySQLTypes {
public:
	static LogicalType ToMySQLType(const MySQLTypeConfig &type_config, const LogicalType &input);
	static LogicalType TypeToLogicalType(const MySQLTypeConfig &type_config, const MySQLTypeData &input);
	static LogicalType FieldToLogicalType(const MySQLTypeConfig &type_config, MYSQL_FIELD *field);
	static string TypeToString(const LogicalType &input);

	//! Whether the values of a column of this type are read from MySQL DATE / DATETIME / TIMESTAMP values - these
	//! can hold zero dates (and incomplete dates), which are read as NULL
	static bool IsDateTimeType(const LogicalType &type);
	//! A MySQL condition that is TRUE for the stored DATE / DATETIME / TIMESTAMP values that are read as NULL (see
	//! WriteDateTime in mysql_result.cpp) and FALSE for all the other values, including NULL
	static string WriteNullDateCondition(const MySQLTypeConfig &type_config, const string &column);
	//! A MySQL expression that returns the DATE / DATETIME / TIMESTAMP value as it is read: the values that are
	//! read as NULL are replaced with NULL
	static string WriteNormalizedDate(const MySQLTypeConfig &type_config, const string &column);
	//! A MySQL expression that returns the VECTOR value as it is read: as a binary string. MySQL VECTOR values can
	//! only be compared with other VECTOR values and only for equality.
	static string WriteVectorAsBinary(const string &column);
	static LogicalType ToLogicalType(optional_ptr<ParsedExpression> type_expr_ptr);
	static LogicalType ToLogicalType(const TypeExpression &type_expr);
};

} // namespace duckdb
