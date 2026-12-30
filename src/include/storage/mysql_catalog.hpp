//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/mysql_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/enums/access_mode.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include "dbconnector/attached/attached_catalog.hpp"
#include "dbconnector/connect.hpp"

#include "storage/mysql_capabilities.hpp"
#include "storage/mysql_connection_pool.hpp"
#include "storage/mysql_schema_set.hpp"

namespace duckdb {
class MySQLSchemaEntry;

class MySQLCatalog : public Catalog {
public:
	explicit MySQLCatalog(AttachedDatabase &db_p, string connection_string, string attach_path, AccessMode access_mode,
	                      vector<string> schemas_to_load, shared_ptr<MySQLConnectionPool> pool_p,
	                      bool remote_pushdown_enabled);
	~MySQLCatalog();

	Identifier catalog_name;
	string connection_string;
	string attach_path;
	AccessMode access_mode;

public:
	void Initialize(bool load_builtin) override;
	string GetCatalogType() override {
		return "mysql";
	}
	//! The schema that unqualified names resolve in. The pushed down SQL leaves such names unqualified, so that
	//! MySQL resolves them in the database of the connection - the schema is reported only when it is this database
	optional<Identifier> GetDefaultSchema() const override;

	static string GetConnectionString(ClientContext &context, const string &attach_path, string secret_name);

	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;

	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;

	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;

	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;

	unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
	                                            unique_ptr<LogicalOperator> plan) override;

	DatabaseSize GetDatabaseSize(ClientContext &context) override;

	//! Whether or not this is an in-memory MySQL database
	bool InMemory() override;
	string GetDBPath() override;

	bool Supports(RemoteCapability capability) const override {
		return capabilities.Supports(capability);
	}
	// expressions and table references are only checked as parts of an enclosing query node, they are
	// never pushed down on their own - so the remote pushdown setting is applied to the query nodes
	bool SupportsPushdown(const ParsedExpression &expression) override {
		return capabilities.SupportsPushdown(expression);
	}
	bool SupportsPushdown(const TableRef &ref) override {
		return capabilities.SupportsPushdown(ref);
	}
	bool SupportsPushdown(const QueryNode &node) override;
	bool SupportsPushdown(const SQLStatement &statement) override {
		return remote_pushdown_enabled && capabilities.SupportsPushdown(statement);
	}

	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, const string &sql) override;
	unique_ptr<TableRef>
	RemoteExecuteInternal(ClientContext &context, vector<string> statements,
	                      vector<unique_ptr<ParsedExpression>> extra_args = vector<unique_ptr<ParsedExpression>>());

	//! Returns the ID of the pinned connection that runs the statements the client issues while CONNECT-ed to this
	//! database, pinning a connection first if there is none yet. All the statements of the CONNECT session run on
	//! this connection, so that the transactions the client issues (BEGIN / COMMIT / ROLLBACK) and the MySQL
	//! session state span them
	uint64_t GetConnectSessionConnection(ClientContext &context);

	void ClearCache();

	//! The MySQL database that the "main" schema is mapped to, empty if there is none
	const string &GetDefaultDatabase() const {
		return default_schema;
	}
	//! Whether the catalog has the MySQL database as a schema (once the database exists) - it does not have it if
	//! the catalog was attached with a list of schemas without this one
	bool IncludesSchema(const string &name) const {
		return schemas.IncludesSchema(name);
	}

	static void MaterializeMySQLScans(PhysicalOperator &op);
	static bool IsMySQLScan(const string &name);
	static bool IsMySQLQuery(const string &name);

	static dbconnector::attached::AttachedCatalog Lookup(ClientContext &ctx, const Identifier &name);

	MySQLConnectionPool &GetConnectionPool();
	shared_ptr<MySQLConnectionPool> GetConnectionPoolPtr();
	//! The server version, fetched when the database was attached
	const MySQLVersion &GetVersion() const {
		return capabilities.GetVersion();
	}

private:
	void DropSchema(ClientContext &context, DropInfo &info) override;

private:
	MySQLSchemaSet schemas;
	string default_schema;
	//! The database the connections use by default (the "db" connection parameter)
	string connection_database;
	MySQLCapabilities capabilities;
	shared_ptr<MySQLConnectionPool> connection_pool;
	bool remote_pushdown_enabled;
	//! The CONNECT sessions of the clients
	std::shared_ptr<dbconnector::connect::ConnectSessions<MySQLConnection>> connect_sessions;
};

} // namespace duckdb
