//===----------------------------------------------------------------------===//
//                         DuckDB
//
// mysql_parameter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "mysql.h"

#include "duckdb.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

struct MySQLParameter {
	Value value;
	enum_field_types buffer_type = MYSQL_TYPE_NULL;
	bool is_unsigned = false;

	vector<char> bind_buffer;
	unsigned long bind_length = 0;

	MySQLParameter(const string &query, Value value_p);

	MYSQL_BIND CreateBind();
};

} // namespace duckdb
