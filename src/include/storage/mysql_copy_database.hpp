//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/mysql_copy_database.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"

namespace duckdb {
struct DBConfig;
class MySQLTransaction;

//! COPY FROM DATABASE with a MySQL database as the target, or from a MySQL database into a DuckDB database.
//! The objects that the target cannot represent are skipped, with a warning in the DuckDB log, instead of failing
//! the statement. Errors that are not about a single object (e.g. a name that is taken in the target, or a value that
//! cannot be converted) still fail it.
struct MySQLCopyDatabase {
	static void Register(DBConfig &config);
};

//! The settings of the MySQL session while COPY FROM DATABASE writes into MySQL: values that do not fit into their
//! column are errors also if the server is not in the strict mode, and foreign keys are not checked while rows are
//! inserted - the tables are filled in any order, and a row can refer to a later row of the same table.
//! The settings are restored when the last user of the session is done. If there is an error the transaction is
//! rolled back, and the connection is reset when it is returned to the pool.
class MySQLCopySession {
public:
	explicit MySQLCopySession(bool check_foreign_keys) : check_foreign_keys(check_foreign_keys) {
	}

	void Begin(ClientContext &context, MySQLTransaction &transaction);
	void End(ClientContext &context, MySQLTransaction &transaction);

private:
	const bool check_foreign_keys;
	mutex lock;
	idx_t users = 0;
	string restore_sql;
};

//! Inserts the rows of a table that COPY FROM DATABASE copies into MySQL
class LogicalMySQLCopyInsert : public LogicalInsert {
public:
	LogicalMySQLCopyInsert(TableCatalogEntry &table, TableIndex table_index, unordered_set<idx_t> unspecified_columns_p,
	                       shared_ptr<MySQLCopySession> copy_session_p)
	    : LogicalInsert(table, table_index), unspecified_columns(std::move(unspecified_columns_p)),
	      copy_session(std::move(copy_session_p)) {
	}

	//! Physical indexes of the columns that the source does not have
	unordered_set<idx_t> unspecified_columns;
	shared_ptr<MySQLCopySession> copy_session;
};

} // namespace duckdb
