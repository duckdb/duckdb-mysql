#include "storage/mysql_table_set.hpp"

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/dependency_list.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/constraints/list.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

#include "mysql_types.hpp"
#include "storage/mysql_catalog.hpp"
#include "storage/mysql_schema_entry.hpp"
#include "storage/mysql_transaction.hpp"

namespace duckdb {

MySQLTableSet::MySQLTableSet(MySQLSchemaEntry &schema) : MySQLInSchemaSet(schema) {
}

void MySQLTableSet::AddColumn(MySQLTransaction &transaction, MySQLResult &result, MySQLTableInfo &table_info,
                              idx_t column_offset) {
	MySQLTypeData type_info;
	idx_t column_index = column_offset;
	auto column_name = result.GetString(column_index);
	type_info.type_name = result.GetString(column_index + 1);
	type_info.column_type = result.GetString(column_index + 2);
	string default_value; // TODO
	auto is_nullable = result.GetString(column_index + 4);
	type_info.precision = result.IsNull(column_index + 5) ? -1 : result.GetInt64(column_index + 5);
	type_info.scale = result.IsNull(column_index + 6) ? -1 : result.GetInt64(column_index + 6);

	auto column_type = MySQLTypes::TypeToLogicalType(transaction.GetTypeConfig(), type_info);
	ColumnDefinition column(Identifier(std::move(column_name)), std::move(column_type));
	if (!default_value.empty()) {
		auto expressions = Parser::GetBuiltinParser().ParseExpressionList(default_value);
		if (expressions.empty()) {
			throw InternalException("Expression list is empty");
		}
		column.SetDefaultValue(std::move(expressions[0]));
	}
	if (!result.IsNull(column_index + 8)) {
		column.SetComment(result.GetString(column_index + 8));
	}
	auto &create_info = *table_info.create_info;
	auto column_idx = create_info.columns.LogicalColumnCount();
	if (is_nullable != "YES") {
		create_info.constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(column_idx)));
	}
	if (!result.IsNull(column_index + 3)) {
		// MariaDB reports "NULL" for the columns without a default, string literal defaults are quoted there
		auto &version = transaction.GetCatalog().GetVersion();
		bool is_mariadb_null =
		    version.server_type == MySQLServerType::MARIADB && result.GetString(column_index + 3) == "NULL";
		if (!is_mariadb_null) {
			table_info.default_columns.insert(column_idx);
		}
	}
	if (!result.IsNull(column_index + 9)) {
		// "VIRTUAL GENERATED" or "STORED GENERATED", note that "DEFAULT_GENERATED" is used for expression defaults
		auto extra = StringUtil::Upper(result.GetString(column_index + 9));
		if (StringUtil::Contains(extra, "VIRTUAL GENERATED") || StringUtil::Contains(extra, "STORED GENERATED")) {
			table_info.generated_columns.insert(column_idx);
		}
	}
	if (type_info.type_name == "vector" &&
	    transaction.GetCatalog().GetVersion().server_type != MySQLServerType::MARIADB) {
		table_info.vector_columns.insert(column_idx);
	}
	create_info.columns.AddColumn(std::move(column));
}

void MySQLTableSet::LoadEntries(ClientContext &context, MySQLTransaction &transaction) {
	auto query = StringUtil::Replace(R"(
SELECT c.table_name, c.column_name, c.data_type, c.column_type, c.column_default, c.is_nullable, c.numeric_precision, c.numeric_scale, t.table_comment, c.column_comment, c.extra
FROM information_schema.columns c
LEFT JOIN information_schema.tables t
	ON t.TABLE_CATALOG = c.TABLE_CATALOG
	AND t.TABLE_SCHEMA = c.TABLE_SCHEMA
	AND t.TABLE_NAME = c.TABLE_NAME
WHERE c.table_schema=${SCHEMA_NAME}
ORDER BY c.table_name, c.ordinal_position;
)",
	                                 "${SCHEMA_NAME}", MySQLUtils::WriteLiteral(schema.name.GetIdentifierName()));

	auto result = transaction.GetConnection(context).Query(context, query);

	vector<unique_ptr<MySQLTableInfo>> tables;
	unique_ptr<MySQLTableInfo> info;

	while (result->Next()) {
		auto table_name = result->GetString(0);
		if (!info || info->GetTableName() != table_name) {
			if (info) {
				tables.push_back(std::move(info));
			}
			info = make_uniq<MySQLTableInfo>(schema, table_name);
			if (!result->IsNull(8)) {
				info->create_info->comment = result->GetString(8);
			}
		}
		AddColumn(transaction, *result, *info, 1);
	}
	if (info) {
		tables.push_back(std::move(info));
	}
	for (auto &tbl_info : tables) {
		auto table_entry = make_shared_ptr<MySQLTableEntry>(catalog, schema, *tbl_info);
		CreateEntry(transaction, std::move(table_entry));
	}
}

string GetTableInfoQuery(const string &schema_name, const string &table_name) {
	return StringUtil::Replace(StringUtil::Replace(R"(
SELECT c.column_name, c.data_type, c.column_type, c.column_default, c.is_nullable, c.numeric_precision, c.numeric_scale, t.table_comment, c.column_comment, c.extra
FROM information_schema.columns c
LEFT JOIN information_schema.tables t
	ON t.TABLE_CATALOG = c.TABLE_CATALOG
	AND t.TABLE_SCHEMA = c.TABLE_SCHEMA
	AND t.TABLE_NAME = c.TABLE_NAME
WHERE c.table_schema=${SCHEMA_NAME} AND c.table_name=${TABLE_NAME}
ORDER BY c.table_name, c.ordinal_position;
)",
	                                               "${SCHEMA_NAME}", MySQLUtils::WriteLiteral(schema_name)),
	                           "${TABLE_NAME}", MySQLUtils::WriteLiteral(table_name));
}

unique_ptr<MySQLTableInfo> MySQLTableSet::GetTableInfo(ClientContext &context, MySQLTransaction &transaction,
                                                       MySQLSchemaEntry &schema, const string &table_name) {
	auto query = GetTableInfoQuery(schema.name.GetIdentifierName(), table_name);
	auto result = transaction.GetConnection(context).Query(context, query);
	auto table_info = make_uniq<MySQLTableInfo>(schema, table_name);
	bool first = true;
	while (result->Next()) {
		if (first) {
			if (!result->IsNull(7)) {
				table_info->create_info->comment = result->GetString(7);
			}
			first = false;
		}
		AddColumn(transaction, *result, *table_info, 0);
	}
	return table_info;
}

optional_ptr<CatalogEntry> MySQLTableSet::RefreshTable(ClientContext &context, MySQLTransaction &transaction,
                                                       const string &table_name) {
	auto table_info = GetTableInfo(context, transaction, schema, table_name);
	auto table_entry = make_shared_ptr<MySQLTableEntry>(catalog, schema, *table_info);
	auto table_ptr = table_entry.get();
	CreateEntry(transaction, std::move(table_entry));
	return table_ptr;
}

// FIXME - this is almost entirely copied from TableCatalogEntry::ColumnsToSQL -
// should be unified
string MySQLColumnsToSQL(const ColumnList &columns, const vector<unique_ptr<Constraint>> &constraints) {
	std::stringstream ss;

	ss << "(";

	// find all columns that have NOT NULL specified, but are NOT primary key
	// columns
	logical_index_set_t not_null_columns;
	logical_index_set_t unique_columns;
	logical_index_set_t pk_columns;
	identifier_set_t multi_key_pks;
	vector<string> extra_constraints;
	for (auto &constraint : constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			auto &not_null = constraint->Cast<NotNullConstraint>();
			not_null_columns.insert(not_null.index);
		} else if (constraint->type == ConstraintType::UNIQUE) {
			auto &pk = constraint->Cast<UniqueConstraint>();
			auto constraint_columns = IdentifiersToStrings(pk.columns);
			if (pk.index.index != DConstants::INVALID_INDEX) {
				// no columns specified: single column constraint
				if (pk.is_primary_key) {
					pk_columns.insert(pk.index);
				} else {
					unique_columns.insert(pk.index);
				}
			} else {
				// multi-column constraint, this constraint needs to go at the end after
				// all columns
				if (pk.is_primary_key) {
					// multi key pk column: insert set of columns into multi_key_pks
					for (auto &col : pk.columns) {
						multi_key_pks.insert(col);
					}
				}
				extra_constraints.push_back(constraint->ToString());
			}
		} else if (constraint->type == ConstraintType::FOREIGN_KEY) {
			auto &fk = constraint->Cast<ForeignKeyConstraint>();
			if (fk.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE ||
			    fk.info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
				extra_constraints.push_back(constraint->ToString());
			}
		} else {
			extra_constraints.push_back(constraint->ToString());
		}
	}

	for (auto &column : columns.Logical()) {
		if (column.Oid() > 0) {
			ss << ", ";
		}
		ss << MySQLUtils::WriteIdentifier(column.Name().GetIdentifierName()) << " ";
		ss << MySQLTypes::TypeToString(column.Type());
		bool not_null = not_null_columns.find(column.Logical()) != not_null_columns.end();
		bool is_single_key_pk = pk_columns.find(column.Logical()) != pk_columns.end();
		bool is_multi_key_pk = multi_key_pks.find(Identifier(column.Name().GetIdentifierName())) != multi_key_pks.end();
		bool is_unique = unique_columns.find(column.Logical()) != unique_columns.end();
		if (not_null && !is_single_key_pk && !is_multi_key_pk) {
			// NOT NULL but not a primary key column
			ss << " NOT NULL";
		}
		if (is_single_key_pk) {
			// single column pk: insert constraint here
			ss << " PRIMARY KEY";
		}
		if (is_unique) {
			// single column unique: insert constraint here
			ss << " UNIQUE";
		}
		if (column.Generated()) {
			ss << " GENERATED ALWAYS AS(" << column.GeneratedExpression().ToString() << ")";
		} else if (column.HasDefaultValue()) {
			ss << " DEFAULT(" << column.DefaultValue().ToString() << ")";
		}
	}
	// print any extra constraints that still need to be printed
	for (auto &extra_constraint : extra_constraints) {
		ss << ", ";
		ss << extra_constraint;
	}

	ss << ")";
	return ss.str();
}

string GetMySQLCreateTable(MySQLTransaction &transaction, CreateTableInfo &info) {
	const auto &type_config = transaction.GetTypeConfig();
	for (idx_t i = 0; i < info.columns.LogicalColumnCount(); i++) {
		auto &col = info.columns.GetColumnMutable(LogicalIndex(i));
		col.SetType(MySQLTypes::ToMySQLType(type_config, col.GetType()));
	}

	std::stringstream ss;
	ss << "CREATE TABLE ";
	if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		ss << "IF NOT EXISTS ";
	}
	Identifier schema = info.GetQualifiedName().Schema();
	if (!schema.empty() && schema != Identifier::DefaultSchema()) {
		ss << MySQLUtils::WriteIdentifier(schema.GetIdentifierName());
		ss << ".";
	}
	ss << MySQLUtils::WriteIdentifier(info.GetTableName().GetIdentifierName());
	ss << MySQLColumnsToSQL(info.columns, info.constraints);
	ss << ";";
	return ss.str();
}

optional_ptr<CatalogEntry> MySQLTableSet::CreateTable(ClientContext &context, MySQLTransaction &transaction,
                                                      BoundCreateTableInfo &info) {
	auto create_sql = GetMySQLCreateTable(transaction, info.Base());
	transaction.GetConnection(context).Execute(context, create_sql);
	auto tbl_entry = make_shared_ptr<MySQLTableEntry>(catalog, schema, info.Base());
	return CreateEntry(transaction, std::move(tbl_entry));
}

void MySQLTableSet::AlterTable(ClientContext &context, MySQLTransaction &transaction, RenameTableInfo &info) {
	string sql = "ALTER TABLE ";
	sql += MySQLUtils::WriteIdentifier(info.GetQualifiedName().Name().GetIdentifierName());
	sql += " RENAME TO ";
	sql += MySQLUtils::WriteIdentifier(info.new_table_name.GetIdentifierName());
	transaction.GetConnection(context).Execute(context, sql);
}

void MySQLTableSet::AlterTable(ClientContext &context, MySQLTransaction &transaction, RenameColumnInfo &info) {
	string sql = "ALTER TABLE ";
	sql += MySQLUtils::WriteIdentifier(info.GetQualifiedName().Name().GetIdentifierName());
	sql += " RENAME COLUMN  ";
	sql += MySQLUtils::WriteIdentifier(info.old_name.GetIdentifierName());
	sql += " TO ";
	sql += MySQLUtils::WriteIdentifier(info.new_name.GetIdentifierName());

	transaction.GetConnection(context).Execute(context, sql);
}

void MySQLTableSet::AlterTable(ClientContext &context, MySQLTransaction &transaction, AddColumnInfo &info) {
	string sql = "ALTER TABLE ";
	sql += MySQLUtils::WriteIdentifier(info.GetQualifiedName().Name().GetIdentifierName());
	sql += " ADD COLUMN  ";
	if (info.if_column_not_exists) {
		sql += "IF NOT EXISTS ";
	}
	sql += MySQLUtils::WriteIdentifier(info.new_column.Name().GetIdentifierName());
	sql += " ";
	sql += info.new_column.Type().ToString();
	transaction.GetConnection(context).Execute(context, sql);
}

void MySQLTableSet::AlterTable(ClientContext &context, MySQLTransaction &transaction, RemoveColumnInfo &info) {
	string sql = "ALTER TABLE ";
	sql += MySQLUtils::WriteIdentifier(info.GetQualifiedName().Name().GetIdentifierName());
	sql += " DROP COLUMN  ";
	if (info.if_column_exists) {
		throw NotImplementedException("DROP COLUMN IF EXISTS not supported in MySQL");
	}
	sql += MySQLUtils::WriteIdentifier(info.removed_column.GetIdentifierName());
	transaction.GetConnection(context).Execute(context, sql);
}

void MySQLTableSet::AlterTable(ClientContext &context, MySQLTransaction &transaction, AlterTableInfo &alter) {
	switch (alter.alter_table_type) {
	case AlterTableType::RENAME_TABLE:
		AlterTable(context, transaction, alter.Cast<RenameTableInfo>());
		break;
	case AlterTableType::RENAME_COLUMN:
		AlterTable(context, transaction, alter.Cast<RenameColumnInfo>());
		break;
	case AlterTableType::ADD_COLUMN:
		AlterTable(context, transaction, alter.Cast<AddColumnInfo>());
		break;
	case AlterTableType::REMOVE_COLUMN:
		AlterTable(context, transaction, alter.Cast<RemoveColumnInfo>());
		break;
	default:
		throw BinderException("Unsupported ALTER TABLE type - MySQL tables only "
		                      "support RENAME TABLE, RENAME COLUMN, "
		                      "ADD COLUMN and DROP COLUMN");
	}
	ClearEntries();
}

} // namespace duckdb
