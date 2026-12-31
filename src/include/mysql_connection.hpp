//===----------------------------------------------------------------------===//
//                         DuckDB
//
// mysql_connection.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/mutex.hpp"

#include "mysql_result.hpp"
#include "mysql_statement.hpp"
#include "mysql_types.hpp"
#include "mysql_utils.hpp"

namespace duckdb {
class MySQLBinaryWriter;
class MySQLTextWriter;
struct MySQLBinaryReader;
class MySQLSchemaEntry;
class MySQLTableEntry;
struct MySQLStatement;
class MySQLResult;
struct IndexInfo;

struct OwnedMySQLConnection {

	explicit OwnedMySQLConnection(MYSQL *conn = nullptr) : connection(conn) {
	}

	~OwnedMySQLConnection() {
		if (!connection) {
			return;
		}
		mysql_close(connection);
		connection = nullptr;
	}

	unsigned long GetID() {
		if (!connection) {
			return 0;
		}
		return mysql_thread_id(connection);
	}

	MYSQL *connection;
};

//! An error returned by the server (or by the client library) for a query
struct MySQLQueryError {
	unsigned int code = 0;
	string message;
};

struct MySQLConnectionInitOptions {
	MySQLTypeConfig type_config;
	string time_zone;
};

class MySQLConnection {
public:
	explicit MySQLConnection(shared_ptr<OwnedMySQLConnection> connection, MySQLTypeConfig type_config_p,
	                         const string &connection_string);
	~MySQLConnection();
	// disable copy constructors
	MySQLConnection(const MySQLConnection &other) = delete;
	MySQLConnection &operator=(const MySQLConnection &) = delete;
	//! enable move constructors
	MySQLConnection(MySQLConnection &&other) noexcept;
	MySQLConnection &operator=(MySQLConnection &&) noexcept;

public:
	static MySQLConnection Open(MySQLTypeConfig type_config, const string &connection_string,
	                            const string &attach_path);
	void Initialize(ClientContext &context, const MySQLConnectionInitOptions &options);
	void Execute(ClientContext &context, const string &query);
	void Execute(ClientContext &context, const string &query, const vector<Value> &params);
	//! Runs a query with the text protocol, returns false (and sets the error) if the server rejects it
	bool TryExecute(ClientContext &context, const string &query, MySQLQueryError &error);
	//! Not streamed result is read eagerly into a buffer-managed collection
	unique_ptr<MySQLResult> Query(ClientContext &context, const string &query,
	                              MySQLResultStreaming streaming = MySQLResultStreaming::FORCE_MATERIALIZATION);
	unique_ptr<MySQLResult> Query(ClientContext &context, const string &query, const vector<Value> &params,
	                              MySQLResultStreaming streaming);
	unique_ptr<MySQLResult> QueryStmt(ClientContext &context, MySQLStatement &stmt, const vector<Value> &params,
	                                  MySQLResultStreaming streaming);
	unique_ptr<MySQLStatement> Prepare(const string &query);

	vector<IndexInfo> GetIndexInfo(const string &table_name);

	bool IsOpen();
	void Close();

	static void DebugSetPrintQueries(bool print);
	static bool DebugPrintQueries();

	void SetTypeConfig(MySQLTypeConfig new_config) {
		type_config = std::move(new_config);
	}

	bool IsConnectionHealthy(const string &health_check_query);
	//! Runs KILL QUERY for the specified connection ID using a separate connection
	static bool TryCancelQuery(ClientContext &context, const MySQLTypeConfig &type_config,
	                           const string &connection_string, unsigned long connection_id);
	void Reset();
	string GetServerInfo();

private:
	unique_ptr<MySQLResult> QueryInternal(optional_ptr<ClientContext> context, const string &query,
	                                      const vector<Value> &params, MySQLResultStreaming streaming,
	                                      MySQLConnectorInterface con_interface);
	idx_t MySQLExecute(optional_ptr<ClientContext> context, MYSQL_STMT *stmt, const string &query,
	                   const vector<Value> &params, bool streaming, bool prepared = false);
	void DrainBasicResult(optional_ptr<ClientContext> context, const string &query);

	MYSQL *GetConn() {
		if (!connection || !connection->connection) {
			throw InternalException("MySQLConnection::GetConn - no connection available");
		}
		return connection->connection;
	}

	mutex query_lock;
	shared_ptr<OwnedMySQLConnection> connection;
	MySQLTypeConfig type_config;
	string connection_string;
};

} // namespace duckdb
