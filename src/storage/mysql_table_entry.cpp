#include "storage/mysql_table_entry.hpp"

#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/table_storage_info.hpp"

#include "mysql_filter_pushdown.hpp"
#include "mysql_scanner.hpp"
#include "storage/mysql_catalog.hpp"
#include "storage/mysql_schema_entry.hpp"
#include "storage/mysql_transaction.hpp"

namespace duckdb {

static bool TableIsInternal(const SchemaCatalogEntry &schema, const string &name) {
	if (schema.name != "mysql") {
		return false;
	}
	// this is a list of all system tables
	// https://dev.mysql.com/doc/refman/8.0/en/system-schema.html#system-schema-data-dictionary-tables
	unordered_set<string> system_tables {"audit_log_filter",
	                                     "audit_log_user",
	                                     "columns_priv",
	                                     "component",
	                                     "db",
	                                     "default_roles",
	                                     "engine_cost",
	                                     "event",
	                                     "events",
	                                     "firewall_group_allowlist",
	                                     "firewall_groups",
	                                     "firewall_memebership",
	                                     "firewall_users",
	                                     "firewall_whitelist",
	                                     "func",
	                                     "general_log",
	                                     "global_grants",
	                                     "gtid_executed",
	                                     "help_category",
	                                     "help_keyword",
	                                     "help_relation",
	                                     "help_topic",
	                                     "innodb_index_stats",
	                                     "innodb_table_stats",
	                                     "innodb_dynamic_metadata",
	                                     "ndb_binlog_index",
	                                     "password_history",
	                                     "parameters",
	                                     "plugin",
	                                     "procs_priv",
	                                     "proxies_priv",
	                                     "replication_asynchronous_connection_failover",
	                                     "replication_asynchronous_connection_failover_managed",
	                                     "replication_group_configuration_version",
	                                     "replication_group_member_actions",
	                                     "role_edges",
	                                     "routines",
	                                     "server_cost",
	                                     "servers",
	                                     "slave_master_info",
	                                     "slave_relay_log_info",
	                                     "slave_worker_info",
	                                     "slow_log",
	                                     "tables_priv",
	                                     "time_zone",
	                                     "time_zone_leap_second",
	                                     "time_zone_name",
	                                     "time_zone_transition",
	                                     "time_zone_transition_type",
	                                     "user"};
	return system_tables.find(name) != system_tables.end();
}

MySQLTableEntry::MySQLTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info)
    : TableCatalogEntry(catalog, schema, info), columns(std::move(info.columns)) {
	this->internal = TableIsInternal(schema, name.GetIdentifierName());
	for (auto &col : columns.Logical()) {
		if (col.HasDefaultValue()) {
			default_columns.insert(col.Logical().index);
		}
	}
}

MySQLTableEntry::MySQLTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, MySQLTableInfo &info)
    : TableCatalogEntry(catalog, schema, *info.create_info), columns(std::move(info.create_info->columns)),
      generated_columns(std::move(info.generated_columns)), default_columns(std::move(info.default_columns)),
      vector_columns(std::move(info.vector_columns)) {
	this->internal = TableIsInternal(schema, name.GetIdentifierName());
}

const ColumnList &MySQLTableEntry::GetColumns() const {
	return columns;
}

bool MySQLTableEntry::IsGeneratedColumn(LogicalIndex index) const {
	return generated_columns.find(index.index) != generated_columns.end();
}

bool MySQLTableEntry::HasDefaultValue(LogicalIndex index) const {
	return default_columns.find(index.index) != default_columns.end();
}

bool MySQLTableEntry::IsVectorColumn(LogicalIndex index) const {
	return vector_columns.find(index.index) != vector_columns.end();
}

unique_ptr<BaseStatistics> MySQLTableEntry::GetStatistics(ClientContext &context, column_t column_id) {
	return nullptr;
}

void MySQLTableEntry::BindUpdateConstraints(Binder &binder, LogicalGet &, LogicalProjection &, LogicalUpdate &,
                                            ClientContext &) {
}

static bool GetBoolSetting(ClientContext &context, const std::string &name) {
	Value val;
	if (context.TryGetCurrentSetting(Identifier(name), val)) {
		return BooleanValue::Get(val);
	}
	return false;
}

TableFunction MySQLTableEntry::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) {
	MySQLCatalog &catalog = ParentCatalog().Cast<MySQLCatalog>();
	MySQLTransaction &transaction = MySQLTransaction::Get(context, catalog);
	auto result = make_uniq<MySQLBindData>(*this, context.shared_from_this());
	for (auto &col : columns.Logical()) {
		result->types.push_back(col.GetType());
		result->names.emplace_back(col.GetName().GetIdentifierName());
		result->is_vector.push_back(IsVectorColumn(col.Logical()));
	}
	bind_data = std::move(result);

	auto function = MySQLScanFunction();
	function.filter_pushdown = GetBoolSetting(context, "mysql_enable_filter_pushdown");
	if (function.filter_pushdown) {
		function.pushdown_expression = MySQLFilterPushdown::CanPushExpressionDown;
	}
	return function;
}

TableStorageInfo MySQLTableEntry::GetStorageInfo(ClientContext &context) {
	auto &transaction = Transaction::Get(context, catalog).Cast<MySQLTransaction>();
	auto &db = transaction.GetConnection(context);
	TableStorageInfo result;
	result.cardinality = 0;
	result.index_info = db.GetIndexInfo(name.GetIdentifierName());
	return result;
}

dbconnector::attached::AttachedTable MySQLTableEntry::Lookup(ClientContext &ctx, QualifiedName name) {
	using namespace dbconnector::attached;

	AttachedTable table = AttachedTable::Lookup(ctx, "mysql", name);
	if (!table) {
		throw InvalidInputException("Attached MySQL table, name: %s is not found in the specified client session",
		                            name.ToString());
	}
	return table;
}

} // namespace duckdb
