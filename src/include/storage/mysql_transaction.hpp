//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/mysql_transaction.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/enums/access_mode.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/transaction/transaction.hpp"

#include "mysql_connection.hpp"
#include "storage/mysql_connection_pool.hpp"

namespace duckdb {
class MySQLCatalog;
class MySQLSchemaEntry;
class MySQLTableEntry;

enum class MySQLTransactionState { TRANSACTION_NOT_YET_STARTED, TRANSACTION_STARTED, TRANSACTION_FINISHED };

class MySQLTransaction : public Transaction {
public:
	MySQLTransaction(MySQLCatalog &mysql_catalog, TransactionManager &manager, Context &context);

	void Start();
	void Commit(ClientContext &context);
	void Rollback(ClientContext &context);

	MySQLConnection &GetConnection(ClientContext &context);
	uint64_t GetConnectionId();
	//! DDL statements commit the transaction in MySQL, start another one so that the statements that follow can be
	//! rolled back
	void RestartAfterDDL(ClientContext &context);
	static MySQLTransaction &Get(ClientContext &context, Catalog &catalog);
	AccessMode GetAccessMode() const {
		return access_mode;
	}

	const MySQLTypeConfig &GetTypeConfig() const {
		return conn_init_opts.type_config;
	}
	MySQLCatalog &GetCatalog() {
		return catalog;
	}
	optional_ptr<CatalogEntry> ReferenceEntry(shared_ptr<CatalogEntry> &entry);

	//! The options the connections are initialized with (type config, session time zone), read from the settings
	static MySQLConnectionInitOptions GetConnectionInitOptions(Context &context);

private:
	static bool GetTransactionsEnabled(Context &context);

	MySQLCatalog &catalog;
	const bool transactions_enabled = true;
	const AccessMode access_mode = AccessMode::READ_WRITE;
	const MySQLConnectionInitOptions conn_init_opts;

	mutex transaction_lock;
	MySQLTransactionState transaction_state = MySQLTransactionState::TRANSACTION_NOT_YET_STARTED;
	MySQLPooledConnection pooled_connection;

	reference_map_t<CatalogEntry, shared_ptr<CatalogEntry>> referenced_entries;
};

} // namespace duckdb
