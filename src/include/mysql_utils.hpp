//===----------------------------------------------------------------------===//
//                         DuckDB
//
// mysql_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "mysql.h"

#include "duckdb.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_set.hpp"

namespace duckdb {
class MySQLSchemaEntry;
class MySQLTransaction;

// The option remained from libmysql,
// is translated to libmariadb options on connect
enum mysql_ssl_mode_compat {
	SSL_MODE_DISABLED,
	SSL_MODE_PREFERRED,
	SSL_MODE_REQUIRED,
	SSL_MODE_VERIFY_CA,
	SSL_MODE_VERIFY_IDENTITY
};

struct MySQLConnectionParameters {
	string host;
	string user;
	string passwd;
	string db;
	uint32_t port = 0;
	string unix_socket;
	idx_t client_flag = CLIENT_COMPRESS | CLIENT_IGNORE_SIGPIPE | CLIENT_MULTI_STATEMENTS;
	unsigned int ssl_mode = SSL_MODE_PREFERRED;
	string ssl_ca;
	string ssl_ca_path;
	string ssl_cert;
	string ssl_cipher;
	string ssl_crl;
	string ssl_crl_path;
	string ssl_key;
	uint32_t connect_timeout = 0;
};

enum class MySQLResultStreaming { UNINITIALIZED, ALLOW_STREAMING, FORCE_MATERIALIZATION };

enum class MySQLResultStreamingUser { UNINITIALIZED, REQUIRE_STREAMING, FORCE_MATERIALIZATION };

enum class MySQLConnectorInterface { UNINITIALIZED, BASIC, PREPARED_STATEMENT };

class MySQLUtils {
public:
	static std::tuple<MySQLConnectionParameters, unordered_set<string>> ParseConnectionParameters(const string &dsn);
	static MYSQL *Connect(const string &dsn, const string &attach_path);

	static string WriteIdentifier(const string &identifier);
	static string WriteLiteral(const string &identifier);
	static string EscapeQuotes(const string &text, char quote);
	static string WriteQuoted(const string &text, char quote);
	static string TransformConstant(const Value &val);

	//! The error message of the last failed call, without the excerpt of the SQL that MySQL adds to syntax errors
	static string GetErrorMessage(MYSQL *con);
	static string GetErrorMessage(MYSQL_STMT *stmt);

	//! Returns the first keyword of the statement (upper-cased), skipping the leading whitespace and comments
	static string FirstKeyword(const string &sql);
	//! Whether the statement is a transaction control or a locking statement. Most of these statements cannot be run
	//! in the prepared statement protocol (BEGIN, START TRANSACTION, SAVEPOINT, LOCK TABLES, XA, ...), none of them
	//! return a result set
	static bool IsTransactionControl(const string &sql);

private:
	static mutex libmariadb_races_lock;
	static bool real_connect_succeeded_at_least_once;

	static MYSQL *CallMySQLInit();
	//! mysql_init and set the options from the config on the new handle
	static MYSQL *InitHandle(const MySQLConnectionParameters &config);
	static MYSQL *CallMySQLRealConnect(MYSQL *mysql, const char *host, const char *user, const char *passwd,
	                                   const char *db, unsigned int port, const char *unix_socket,
	                                   unsigned long clientflag);
};

} // namespace duckdb
