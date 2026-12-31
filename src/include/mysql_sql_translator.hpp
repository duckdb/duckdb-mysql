//===----------------------------------------------------------------------===//
//                         DuckDB
//
// mysql_sql_translator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {

//! Translates the SQL in which MySQL and MariaDB report the definitions of views, default values and indexes in
//! information_schema into the syntax of DuckDB. The servers write these definitions themselves, so only this
//! canonical form is handled: all identifiers are quoted with backticks, and all other words are keywords, types
//! or functions.
//!
//! Only the syntax is translated, the result can still use functions that DuckDB does not have.
class MySQLSQLTranslator {
public:
	//! Throws a NotImplementedException if there is syntax that has another meaning in DuckDB
	static string ToDuckDB(const string &sql);
	//! As above, also returns the names of the functions that exist in DuckDB with other semantics
	static string ToDuckDB(const string &sql, case_insensitive_set_t &ambiguous_functions);
	//! MySQL (but not MariaDB) reports the expressions of default values and of indexes with escaped quotes and
	//! backslashes
	static string UnescapeExpression(const string &sql);
};

} // namespace duckdb
