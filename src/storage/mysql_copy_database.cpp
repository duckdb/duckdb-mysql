#include "storage/mysql_copy_database.hpp"

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/index_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/index/unbound_index.hpp"
#include "duckdb/execution/operator/persistent/physical_export.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/parser/constraints/list.hpp"
#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/copy_database_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator_extension.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"

#include "mysql_connection.hpp"
#include "mysql_sql_translator.hpp"
#include "mysql_sql_writer.hpp"
#include "mysql_types.hpp"
#include "mysql_utils.hpp"
#include "storage/mysql_capabilities.hpp"
#include "storage/mysql_catalog.hpp"
#include "storage/mysql_schema_entry.hpp"
#include "storage/mysql_table_entry.hpp"
#include "storage/mysql_transaction.hpp"

namespace duckdb {

static bool IsMySQLCatalog(Catalog &catalog) {
	return catalog.GetCatalogType() == "mysql";
}

//! The databases in which the server keeps its own objects
static bool IsSystemDatabase(const string &name) {
	static const case_insensitive_set_t SYSTEM_DATABASES = {"mysql", "information_schema", "performance_schema", "sys"};
	return SYSTEM_DATABASES.count(name) > 0;
}

//! The first line of an error that is about a single object - errors that are not are thrown again
static string GetSkipReason(const std::exception &ex) {
	ErrorData error(ex);
	switch (error.Type()) {
	case ExceptionType::BINDER:
	case ExceptionType::CATALOG:
	case ExceptionType::PARSER:
	case ExceptionType::SYNTAX:
	case ExceptionType::NOT_IMPLEMENTED:
	case ExceptionType::INVALID_INPUT:
	case ExceptionType::CONVERSION:
	case ExceptionType::OUT_OF_RANGE:
	case ExceptionType::MISMATCH_TYPE:
	case ExceptionType::INVALID_TYPE:
	case ExceptionType::EXPRESSION:
	case ExceptionType::EXECUTOR:
		break;
	default:
		error.Throw();
	}
	auto &message = error.RawMessage();
	return message.substr(0, message.find('\n'));
}

//! Whether an error of the server is not about the statement: all other statements would fail as well
static bool IsServerError(unsigned int code) {
	if ((code >= 2000 && code < 3000) || (code >= 5000 && code < 6000)) {
		// the client library, e.g. a lost connection
		return true;
	}
	switch (code) {
	case 1021: // disk full
	case 1037: // out of memory
	case 1038: // out of sort memory
	case 1041: // out of resources
	case 1044: // access to the database denied
	case 1045: // access denied
	case 1114: // table is full
	case 1142: // command denied for the table
	case 1143: // command denied for the column
	case 1205: // lock wait timeout
	case 1213: // deadlock
	case 1227: // privilege required
	case 1290: // the server is running with an option (e.g. --read-only) that prevents the statement
	case 1317: // interrupted
	case 1370: // command denied for the routine
	case 1792: // read-only transaction
	case 1836: // read-only mode
		return true;
	default:
		return false;
	}
}

//===--------------------------------------------------------------------===//
// Warnings
//===--------------------------------------------------------------------===//
class CopyDatabaseReport {
public:
	CopyDatabaseReport(ClientContext &context, bool enabled) : context(context), enabled(enabled) {
	}

	void Warn(const string &message) {
		if (enabled) {
			DUCKDB_LOG_WARNING(context, "COPY FROM DATABASE: " + message);
		}
	}
	void WarnSkipped(const string &type, const string &name, const string &reason) {
		Warn(StringUtil::Format("skipped %s \"%s\": %s", type, name, reason));
	}

private:
	ClientContext &context;
	const bool enabled;
};

//===--------------------------------------------------------------------===//
// Queries
//===--------------------------------------------------------------------===//
//! Visits all parts of a query, including the ones of its subqueries
class QueryVisitor {
public:
	std::function<void(ParsedExpression &)> on_expression = [](ParsedExpression &) {
	};
	std::function<void(TableRef &)> on_table_ref = [](TableRef &) {
	};
	std::function<void(QueryNode &)> on_node = [](QueryNode &) {
	};

	void Visit(QueryNode &node) {
		std::function<void(unique_ptr<ParsedExpression> &)> visit_expression = [&](unique_ptr<ParsedExpression> &expr) {
			Visit(*expr);
		};
		std::function<void(TableRef &)> visit_table_ref = [&](TableRef &ref) {
			if (ref.type == TableReferenceType::SUBQUERY) {
				VisitNodes(*ref.Cast<SubqueryRef>().subquery->node, visit_expression);
			}
			on_table_ref(ref);
		};
		// visits the expressions and the tables of the nested nodes too, but not the nodes
		ParsedExpressionIterator::EnumerateQueryNodeChildren(node, visit_expression, visit_table_ref);
		VisitNodes(node, visit_expression);
	}

	void Visit(ParsedExpression &expr) {
		on_expression(expr);
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			Visit(*subquery.SubqueryMutable()->node);
		}
		std::function<void(ParsedExpression &)> visit_child = [&](ParsedExpression &child) {
			Visit(child);
		};
		ParsedExpressionIterator::EnumerateChildren(expr, visit_child);
	}

private:
	//! Visits a node and the nodes in it, except for the ones in table references and in expressions
	void VisitNodes(QueryNode &node, const std::function<void(unique_ptr<ParsedExpression> &)> &visit_expression) {
		switch (node.type) {
		case QueryNodeType::SET_OPERATION_NODE:
			for (auto &child : node.Cast<SetOperationNode>().children) {
				VisitNodes(*child, visit_expression);
			}
			break;
		case QueryNodeType::RECURSIVE_CTE_NODE: {
			auto &recursive_node = node.Cast<RecursiveCTENode>();
			for (auto &expr : recursive_node.key_targets) {
				visit_expression(expr);
			}
			VisitNodes(*recursive_node.left, visit_expression);
			VisitNodes(*recursive_node.right, visit_expression);
			break;
		}
		default:
			break;
		}
		for (auto &cte : node.cte_map.map) {
			for (auto &expr : cte.second->key_targets) {
				visit_expression(expr);
			}
			for (auto &expr : cte.second->payload_aggregates) {
				visit_expression(expr);
			}
			if (cte.second->query_node) {
				VisitNodes(*cte.second->query_node, visit_expression);
			}
		}
		on_node(node);
	}
};

//! Binds a query in a schema, sets the reason if it uses an object of another database. DuckDB also looks up names in
//! the current database: a name that is missing in the database of the query can resolve to an unrelated object.
static vector<Identifier> CheckReferences(ClientContext &context, Catalog &catalog,
                                          const vector<Identifier> &schema_path, const SelectStatement &query,
                                          string &reason) {
	auto binder = Binder::CreateBinder(context);
	binder->SetSearchPath(catalog, schema_path);
	binder->SetCatalogLookupCallback([&](CatalogEntry &entry) {
		auto &entry_catalog = entry.ParentCatalog();
		if (entry_catalog.IsSystemCatalog() || entry.internal || !reason.empty()) {
			// the built-in types are found in the first database of the search path
			return;
		}
		if (&entry_catalog == &catalog) {
			if (entry.type == CatalogType::MACRO_ENTRY || entry.type == CatalogType::TABLE_MACRO_ENTRY) {
				reason = StringUtil::Format("it uses the macro \"%s\"", entry.name.GetIdentifierName());
			}
			return;
		}
		reason = StringUtil::Format("it references \"%s\" in another database, \"%s\"", entry.name.GetIdentifierName(),
		                            entry_catalog.GetName().GetIdentifierName());
	});
	auto copy = query.Copy();
	return binder->Bind(*copy).names;
}

static void VerifyReferences(ClientContext &context, Catalog &catalog, const vector<Identifier> &schema_path,
                             vector<unique_ptr<ParsedExpression>> expressions, unique_ptr<TableRef> table) {
	auto node = make_uniq<SelectNode>();
	node->select_list = std::move(expressions);
	node->from_table = table ? std::move(table) : make_uniq<EmptyTableRef>();
	SelectStatement query;
	query.node = std::move(node);
	string reason;
	CheckReferences(context, catalog, schema_path, query, reason);
	if (!reason.empty()) {
		throw BinderException(reason);
	}
}

//! References to the columns of the only table, without the name of the table
static unique_ptr<ParsedExpression> UnqualifyColumns(const ParsedExpression &expr) {
	auto result = expr.Copy();
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(*result, [](ColumnRefExpression &column) {
		auto &names = column.ColumnNamesMutable();
		names.erase(names.begin(), names.end() - 1);
	});
	return result;
}

//===--------------------------------------------------------------------===//
// MySQL Session
//===--------------------------------------------------------------------===//
void MySQLCopySession::Begin(ClientContext &context, MySQLTransaction &transaction) {
	lock_guard<mutex> guard(lock);
	if (users++ > 0) {
		return;
	}
	auto &connection = transaction.GetConnection();
	auto result = connection.Query(context, "SELECT CONCAT('SET SESSION sql_mode=', QUOTE(@@SESSION.sql_mode), "
	                                        "', foreign_key_checks=', @@SESSION.foreign_key_checks)");
	if (!result->Next()) {
		throw InternalException("No session settings returned");
	}
	restore_sql = result->GetString(0);
	result.reset();
	// a zero in an AUTO_INCREMENT column (of an existing table) is a value as any other
	connection.Execute(context, StringUtil::Format("SET SESSION sql_mode='STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO,"
	                                               "NO_ENGINE_SUBSTITUTION', foreign_key_checks=%d",
	                                               check_foreign_keys ? 1 : 0));
}

void MySQLCopySession::End(ClientContext &context, MySQLTransaction &transaction) {
	lock_guard<mutex> guard(lock);
	if (--users == 0) {
		transaction.GetConnection().Execute(context, restore_sql);
	}
}

//===--------------------------------------------------------------------===//
// Source Objects (DuckDB)
//===--------------------------------------------------------------------===//
template <class T>
struct CopyEntry {
	CopyEntry(T &entry, string database_p, string label_p)
	    : entry(entry), database(std::move(database_p)), label(std::move(label_p)) {
	}

	T &entry;
	//! The MySQL database into which the entry is copied
	string database;
	//! The name in warnings
	string label;

	const string &Name() const {
		return entry.name.GetIdentifierName();
	}
};

//! Collects the objects of a DuckDB database (or of another attached database) that can be copied to MySQL
class CopyToMySQLSource {
public:
	CopyToMySQLSource(ClientContext &context, Catalog &source, MySQLCatalog &target, bool report_p)
	    : context(context), source(source), target(target), report(context, report_p) {
		auto default_schema = source.GetDefaultSchema();
		main_schema = default_schema ? *default_schema : Identifier::DefaultSchema();
		for (auto &entry : PhysicalExport::GetNaiveExportOrder(context, source)) {
			Collect(entry.get());
		}
		// the main schema and the schema with the name of the default database are copied to the same MySQL database
		unordered_set<string> names;
		for (auto &table : tables) {
			CheckUnique(names, "table", table.database, table.Name());
		}
		for (auto &view : views) {
			CheckUnique(names, "view", view.database, view.Name());
		}
	}

	ClientContext &context;
	Catalog &source;
	MySQLCatalog &target;
	CopyDatabaseReport report;

	vector<CopyEntry<TableCatalogEntry>> tables;
	vector<CopyEntry<ViewCatalogEntry>> views;
	vector<CopyEntry<IndexCatalogEntry>> indexes;
	//! The MySQL databases of the schemas, including the empty ones
	vector<string> databases;

public:
	bool IsMainSchema(const vector<Identifier> &schema_path) const {
		return schema_path.size() == 1 && schema_path[0] == main_schema;
	}

	//! The MySQL database of a schema, returns false and sets the reason if it is not copied
	bool TryGetDatabase(const vector<Identifier> &schema_path, string &database, string &reason) const {
		if (schema_path.size() != 1) {
			reason = "MySQL does not have nested schemas, its objects are not copied";
			return false;
		}
		if (IsMainSchema(schema_path)) {
			database = target.GetDefaultDatabase();
			if (database.empty()) {
				throw BinderException("Cannot copy the schema \"%s\": no database was provided in the connection "
				                      "string of the MySQL database",
				                      main_schema.GetIdentifierName());
			}
			return true;
		}
		database = schema_path[0].GetIdentifierName();
		if (IsSystemDatabase(database)) {
			reason = "MySQL has a system database with this name, its objects are not copied";
			return false;
		}
		if (!target.IncludesSchema(database)) {
			reason = "the target database is attached with a list of schemas without this one, its objects are not "
			         "copied";
			return false;
		}
		return true;
	}

private:
	static void CheckUnique(unordered_set<string> &names, const string &type, const string &database,
	                        const string &name) {
		if (!names.insert(StringUtil::Lower(database) + "." + StringUtil::Lower(name)).second) {
			// the views and the foreign keys that use one of the objects would get the other one
			throw CatalogException("Cannot copy %s \"%s\": two schemas are copied to the MySQL database \"%s\", and "
			                       "both have an object with this name",
			                       type, name, database);
		}
	}

	void Collect(CatalogEntry &entry) {
		auto &name = entry.name.GetIdentifierName();
		string database;
		string reason;
		if (entry.type == CatalogType::SCHEMA_ENTRY) {
			auto schema_path = entry.Cast<SchemaCatalogEntry>().GetSchemaPath();
			if (IsMainSchema(schema_path)) {
				// always exists, and can be empty
				return;
			}
			if (!TryGetDatabase(schema_path, database, reason)) {
				report.WarnSkipped("schema", name, reason);
				return;
			}
			databases.push_back(std::move(database));
			return;
		}
		auto schema_path = entry.ParentSchema().GetSchemaPath();
		auto label = IsMainSchema(schema_path) ? name : schema_path.back().GetIdentifierName() + "." + name;
		switch (entry.type) {
		case CatalogType::TABLE_ENTRY:
		case CatalogType::VIEW_ENTRY:
		case CatalogType::INDEX_ENTRY:
			break;
		default:
			// these do not need a database
			if (schema_path.size() == 1 && !IsMainSchema(schema_path) &&
			    !TryGetDatabase(schema_path, database, reason)) {
				return;
			}
			if (schema_path.size() == 1) {
				WarnUnsupported(entry, label);
			}
			return;
		}
		if (!TryGetDatabase(schema_path, database, reason)) {
			// reported with the schema
			return;
		}
		switch (entry.type) {
		case CatalogType::TABLE_ENTRY: {
			auto &table = entry.Cast<TableCatalogEntry>();
			tables.emplace_back(table, std::move(database), std::move(label));
			table.ScanTriggers(source.GetCatalogTransaction(context), [&](CatalogEntry &trigger) {
				report.WarnSkipped("trigger", trigger.name.GetIdentifierName(), "DuckDB triggers cannot be copied");
			});
			break;
		}
		case CatalogType::VIEW_ENTRY:
			views.emplace_back(entry.Cast<ViewCatalogEntry>(), std::move(database), std::move(label));
			break;
		default:
			indexes.emplace_back(entry.Cast<IndexCatalogEntry>(), std::move(database), std::move(label));
			break;
		}
	}

	void WarnUnsupported(CatalogEntry &entry, const string &label) {
		switch (entry.type) {
		case CatalogType::SEQUENCE_ENTRY:
			report.WarnSkipped("sequence", label, "DuckDB sequences cannot be copied");
			break;
		case CatalogType::TYPE_ENTRY:
			report.WarnSkipped("type", label, "MySQL does not support user-defined types");
			break;
		case CatalogType::MACRO_ENTRY:
		case CatalogType::TABLE_MACRO_ENTRY:
			report.WarnSkipped("macro", label, "MySQL does not support macros");
			break;
		default:
			report.WarnSkipped(StringUtil::Lower(CatalogTypeToString(entry.type)), label,
			                   "it cannot be stored in MySQL");
			break;
		}
	}

private:
	Identifier main_schema;
};

//===--------------------------------------------------------------------===//
// Types (DuckDB to MySQL)
//===--------------------------------------------------------------------===//
//! InnoDB limits the size of an index key, and characters take up to 4 bytes
static constexpr idx_t MAX_KEY_BYTES = 3072;
static constexpr idx_t MAX_CHARACTER_BYTES = 4;
//! The usual length of the indexed prefix of a long text
static constexpr idx_t MAX_PREFIX_LENGTH = 255;

//! The type in which the values of a column are sent to MySQL: they are inserted as literals, and MySQL converts them
//! to the type of the column. Unlike MySQLTypes::ToMySQLType this does not lose the digits of large integers, and
//! nested values are written as text.
static LogicalType GetTransferType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
		// without the name of a user-defined type
		return LogicalType(type.id());
	case LogicalTypeId::DECIMAL:
		return LogicalType::DECIMAL(DecimalType::GetWidth(type), DecimalType::GetScale(type));
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
		return LogicalType::TIMESTAMP;
	default:
		return LogicalType::VARCHAR;
	}
}

struct MySQLColumnType {
	string sql;
	//! Whether this is a string type
	bool is_text = false;
	bool is_blob = false;
	//! The maximum length of a string in characters (or bytes), 0 if it is a LONGTEXT or a LONGBLOB
	idx_t length = 0;
	//! The number of bytes in an index, for other types than strings
	idx_t key_bytes = 20;

	bool IsString() const {
		return is_text || is_blob;
	}
	bool IsUnbounded() const {
		return IsString() && length == 0;
	}
};

static bool TryWriteEnumType(const LogicalType &type, string &result) {
	static constexpr idx_t MAX_MEMBER_LENGTH = 255;
	static constexpr idx_t MAX_TOTAL_SIZE = 32000;
	result = "ENUM(";
	for (idx_t i = 0; i < EnumType::GetSize(type); i++) {
		auto member = EnumType::GetString(type, i).GetString();
		if (member.empty() || member.back() == ' ' || member.size() > MAX_MEMBER_LENGTH) {
			// MySQL uses the empty string for invalid values, and removes trailing spaces
			return false;
		}
		result += (i > 0 ? ", " : "") + MySQLUtils::WriteLiteral(member);
		if (result.size() > MAX_TOTAL_SIZE) {
			return false;
		}
	}
	result += ")";
	return EnumType::GetSize(type) > 0;
}

//! The type of a column in MySQL. The columns of a key (key_bytes is not 0) cannot be a LONGTEXT or a LONGBLOB.
static MySQLColumnType GetColumnType(const LogicalType &type, idx_t key_bytes) {
	MySQLColumnType result;
	switch (type.id()) {
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
		result.sql = "DECIMAL(39, 0)";
		return result;
	case LogicalTypeId::DECIMAL: {
		static constexpr uint8_t MAX_SCALE = 30;
		if (DecimalType::GetScale(type) <= MAX_SCALE) {
			result.sql = GetTransferType(type).ToString();
			return result;
		}
		break;
	}
	case LogicalTypeId::TIME:
		result.sql = "TIME(6)";
		return result;
	case LogicalTypeId::UUID: {
		static constexpr idx_t UUID_LENGTH = 36;
		result.sql = "CHAR(36)";
		result.key_bytes = UUID_LENGTH * MAX_CHARACTER_BYTES;
		return result;
	}
	case LogicalTypeId::ENUM:
		if (TryWriteEnumType(type, result.sql)) {
			return result;
		}
		break;
	case LogicalTypeId::BLOB:
		result.is_blob = true;
		result.length = key_bytes;
		result.sql = key_bytes == 0 ? "LONGBLOB" : StringUtil::Format("VARBINARY(%d)", result.length);
		return result;
	default: {
		auto transfer_type = GetTransferType(type);
		if (transfer_type.id() != LogicalTypeId::VARCHAR) {
			result.sql = MySQLTypes::TypeToString(transfer_type);
			return result;
		}
		break;
	}
	}
	result.is_text = true;
	result.length = key_bytes / MAX_CHARACTER_BYTES;
	result.sql = key_bytes == 0 ? "LONGTEXT" : StringUtil::Format("VARCHAR(%d)", result.length);
	return result;
}

//! The number of bytes that each of the strings in a key can have
static idx_t GetStringKeyBytes(const vector<MySQLColumnType> &types) {
	idx_t strings = 0;
	idx_t other_bytes = 0;
	for (auto &type : types) {
		if (type.IsString()) {
			strings++;
		} else {
			other_bytes += type.key_bytes;
		}
	}
	if (strings == 0 || other_bytes >= MAX_KEY_BYTES) {
		return MAX_CHARACTER_BYTES;
	}
	return MaxValue<idx_t>((MAX_KEY_BYTES - other_bytes) / strings, MAX_CHARACTER_BYTES);
}

//===--------------------------------------------------------------------===//
// Expressions (DuckDB to MySQL)
//===--------------------------------------------------------------------===//
//! The kinds of values for which MySQL computes the same results as DuckDB
enum class PortableKind : uint8_t { NOT_PORTABLE, NULL_VALUE, BOOLEAN, INTEGER, NUMBER, TEXT, TIMESTAMP };

static PortableKind GetPortableTypeKind(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return PortableKind::BOOLEAN;
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		return PortableKind::INTEGER;
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		// the results of arithmetics are unsigned in MySQL
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::DOUBLE:
		return PortableKind::NUMBER;
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
		return PortableKind::TIMESTAMP;
	case LogicalTypeId::VARCHAR:
		// copied with a binary collation - but a collation of the column is not copied
		return type.HasAlias() || !StringType::GetCollation(type).empty() ? PortableKind::NOT_PORTABLE
		                                                                  : PortableKind::TEXT;
	default:
		return PortableKind::NOT_PORTABLE;
	}
}

//! The kind of the values of an expression, NOT_PORTABLE unless MySQL computes exactly what DuckDB does. MySQL also
//! accepts expressions that it computes differently, e.g. it rounds the result of a division.
static PortableKind GetPortableKind(const ParsedExpression &expr, const ColumnList &columns) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &name = expr.Cast<ColumnRefExpression>().GetColumnName();
		return columns.ColumnExists(name) ? GetPortableTypeKind(columns.GetColumn(name).Type())
		                                  : PortableKind::NOT_PORTABLE;
	}
	case ExpressionClass::CONSTANT: {
		auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		return value.IsNull() ? PortableKind::NULL_VALUE : GetPortableTypeKind(value.type());
	}
	case ExpressionClass::CAST: {
		// e.g. DATE '2020-01-02', which is evaluated before it is written
		auto &cast = expr.Cast<CastExpression>();
		if (cast.IsTryCast() || cast.Child().GetExpressionClass() != ExpressionClass::CONSTANT) {
			return PortableKind::NOT_PORTABLE;
		}
		try {
			return GetPortableTypeKind(MySQLTypes::ToLogicalType(cast.TargetType()));
		} catch (std::exception &ex) {
			GetSkipReason(ex);
			return PortableKind::NOT_PORTABLE;
		}
	}
	case ExpressionClass::FUNCTION: {
		auto &function = expr.Cast<FunctionExpression>();
		auto &name = function.FunctionName().GetIdentifierName();
		if (name != "+" && name != "-" && name != "*") {
			return PortableKind::NOT_PORTABLE;
		}
		for (auto &argument : function.GetArguments()) {
			if (GetPortableKind(argument.GetExpression(), columns) != PortableKind::INTEGER) {
				return PortableKind::NOT_PORTABLE;
			}
		}
		return PortableKind::INTEGER;
	}
	default:
		return PortableKind::NOT_PORTABLE;
	}
}

static bool AreComparable(const vector<const_reference<ParsedExpression>> &operands, const ColumnList &columns) {
	auto common_kind = PortableKind::NULL_VALUE;
	for (auto &operand : operands) {
		auto kind = GetPortableKind(operand.get(), columns);
		if (kind == PortableKind::NOT_PORTABLE) {
			return false;
		}
		if (kind == PortableKind::INTEGER) {
			kind = PortableKind::NUMBER;
		}
		if (kind == PortableKind::NULL_VALUE) {
			continue;
		}
		if (common_kind != PortableKind::NULL_VALUE && common_kind != kind) {
			return false;
		}
		common_kind = kind;
	}
	return true;
}

//! Whether MySQL evaluates a condition to what DuckDB evaluates it to
static bool IsPortableCondition(const ParsedExpression &expr, const ColumnList &columns) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONJUNCTION:
		for (auto &child : expr.Cast<ConjunctionExpression>().GetChildren()) {
			if (!IsPortableCondition(*child, columns)) {
				return false;
			}
		}
		return true;
	case ExpressionClass::COMPARISON: {
		switch (expr.GetExpressionType()) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			break;
		default:
			return false;
		}
		auto &comparison = expr.Cast<ComparisonExpression>();
		return AreComparable({comparison.Left(), comparison.Right()}, columns);
	}
	case ExpressionClass::BETWEEN: {
		auto &between = expr.Cast<BetweenExpression>();
		return AreComparable({between.Input(), between.LowerBound(), between.UpperBound()}, columns);
	}
	case ExpressionClass::OPERATOR: {
		auto &children = expr.Cast<OperatorExpression>().GetChildren();
		switch (expr.GetExpressionType()) {
		case ExpressionType::OPERATOR_NOT:
			return IsPortableCondition(*children[0], columns);
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			return children[0]->GetExpressionClass() == ExpressionClass::COLUMN_REF;
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN: {
			vector<const_reference<ParsedExpression>> operands;
			for (auto &child : children) {
				operands.push_back(*child);
			}
			return AreComparable(operands, columns);
		}
		default:
			return false;
		}
	}
	default:
		return false;
	}
}

//! Checks whether MySQLSQLWriter can write parts of a query, and whether MySQL evaluates them as DuckDB does
class MySQLPortabilityChecker {
public:
	explicit MySQLPortabilityChecker(const MySQLVersion &version) : capabilities(version) {
	}

	//! Why the query cannot be written, empty if it can
	string reason;
	//! Functions that have the same name in MySQL, if it has them, but not always the same results
	case_insensitive_set_t ambiguous_functions;

	void Check(QueryNode &node) {
		QueryVisitor visitor;
		visitor.on_expression = [&](ParsedExpression &expr) {
			CheckExpression(expr);
		};
		visitor.on_table_ref = [&](TableRef &ref) {
			if (reason.empty() && !capabilities.SupportsPushdown(ref)) {
				SetUnsupported(ref.ToString());
			}
		};
		visitor.on_node = [&](QueryNode &child) {
			if (reason.empty() && !capabilities.SupportsPushdown(child)) {
				SetUnsupported(child.ToString());
			}
		};
		visitor.Visit(node);
	}
	void Check(ParsedExpression &expr) {
		QueryVisitor visitor;
		visitor.on_expression = [&](ParsedExpression &child) {
			CheckExpression(child);
		};
		visitor.Visit(expr);
	}

private:
	void SetUnsupported(const string &sql) {
		reason = StringUtil::Format("%s cannot be translated to MySQL", sql);
	}

	void CheckExpression(ParsedExpression &expr) {
		if (!reason.empty()) {
			return;
		}
		try {
			if (capabilities.SupportsPushdown(expr)) {
				return;
			}
		} catch (std::exception &ex) {
			// e.g. a cast to a user-defined type
			reason = GetSkipReason(ex);
			return;
		}
		if (expr.GetExpressionClass() != ExpressionClass::FUNCTION || !IsAmbiguousFunction(expr)) {
			SetUnsupported(expr.ToString());
			return;
		}
		ambiguous_functions.insert(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName());
	}

	//! Whether MySQL can have the function. Operators are excluded: ^ is a power in DuckDB, but a bitwise XOR in MySQL
	static bool IsAmbiguousFunction(ParsedExpression &expr) {
		auto &function = expr.Cast<FunctionExpression>();
		auto &name = function.FunctionName().GetIdentifierName();
		if (MySQLSupportsFunction(function) || function.Filter() || function.Distinct() || function.ExportState() ||
		    (function.OrderBy() && !function.OrderBy()->orders.empty())) {
			return false;
		}
		for (auto &argument : function.GetArguments()) {
			if (argument.HasName()) {
				return false;
			}
		}
		if (name == "/") {
			return true;
		}
		// format() formats a number in MySQL
		return !function.IsOperator() && !name.empty() && (StringUtil::CharacterIsAlpha(name[0]) || name[0] == '_') &&
		       !StringUtil::CIEquals(name, "format");
	}

private:
	MySQLCapabilities capabilities;
};

//===--------------------------------------------------------------------===//
// Copy into MySQL
//===--------------------------------------------------------------------===//
class CopySchemaToMySQL {
public:
	CopySchemaToMySQL(ClientContext &context, CopyToMySQLSource &source)
	    : context(context), source(source), report(source.report), target(source.target), version(target.GetVersion()),
	      transaction(MySQLTransaction::Get(context, target)), connection(transaction.GetConnection()) {
	}

	void Copy() {
		// DDL statements cannot be rolled back in MySQL: find these errors before there is anything to undo
		CheckNames();
		MySQLCopySession session(true);
		session.Begin(context, transaction);
		try {
			CopyObjects();
		} catch (...) {
			Undo();
			target.ClearCache();
			throw;
		}
		session.End(context, transaction);
		transaction.RestartAfterDDL();
		// the tables are read as MySQL has created them
		target.ClearCache();
	}

private:
	//! A constraint that is added after all tables are created
	struct PendingConstraint {
		string database;
		string table_name;
		string table_label;
		//! The key of the referenced table, empty if there is none
		string referenced_table;
		string description;
		string sql;
	};

	static string GetKey(const string &database, const string &name) {
		return StringUtil::Lower(database) + "." + StringUtil::Lower(name);
	}
	static string WriteName(const string &database, const string &name) {
		return MySQLUtils::WriteIdentifier(database) + "." + MySQLUtils::WriteIdentifier(name);
	}
	static string WriteColumns(const vector<string> &columns) {
		string result;
		for (auto &column : columns) {
			result += (result.empty() ? "" : ", ") + MySQLUtils::WriteIdentifier(column);
		}
		return "(" + result + ")";
	}

	//! Runs a statement, returns false if MySQL does not accept it
	bool TryExecute(const string &sql, string &reason) {
		MySQLQueryError error;
		if (connection.TryExecute(context, sql, error)) {
			return true;
		}
		if (IsServerError(error.code)) {
			throw IOException("Failed to run query: %s", error.message);
		}
		reason = std::move(error.message);
		return false;
	}

	void CheckNames() {
		unordered_set<string> databases;
		auto result = connection.Query(context, "SELECT schema_name FROM information_schema.schemata");
		while (result->Next()) {
			databases.insert(StringUtil::Lower(result->GetString(0)));
		}
		auto add_database = [&](const string &database) {
			if (databases.insert(StringUtil::Lower(database)).second) {
				missing_databases.push_back(database);
			}
		};
		string names;
		unordered_set<string> used_databases;
		auto use_database = [&](const string &database) {
			add_database(database);
			if (used_databases.insert(StringUtil::Lower(database)).second) {
				names += (names.empty() ? "" : ", ") + MySQLUtils::WriteLiteral(database);
			}
		};
		for (auto &database : source.databases) {
			add_database(database);
		}
		for (auto &table : source.tables) {
			use_database(table.database);
		}
		for (auto &view : source.views) {
			use_database(view.database);
		}
		if (names.empty()) {
			return;
		}
		unordered_set<string> existing;
		result = connection.Query(
		    context,
		    "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema IN (" + names + ")");
		while (result->Next()) {
			existing.insert(GetKey(result->GetString(0), result->GetString(1)));
		}
		for (auto &table : source.tables) {
			CheckName(existing, "table", table.database, table.Name());
		}
		for (auto &view : source.views) {
			CheckName(existing, "view", view.database, view.Name());
		}
	}

	static void CheckName(const unordered_set<string> &existing, const string &type, const string &database,
	                      const string &name) {
		if (existing.count(GetKey(database, name)) > 0) {
			throw CatalogException("Cannot copy %s \"%s\": the target MySQL database \"%s\" has an object with this "
			                       "name",
			                       type, name, database);
		}
	}

	void CopyObjects() {
		for (auto &database : missing_databases) {
			connection.Execute(context, "CREATE DATABASE " + MySQLUtils::WriteIdentifier(database) +
			                                " DEFAULT CHARACTER SET utf8mb4");
			undo.push_back("DROP DATABASE IF EXISTS " + MySQLUtils::WriteIdentifier(database));
		}
		for (auto &table : source.tables) {
			CopyTable(table);
		}
		for (auto &index : source.indexes) {
			CopyIndex(index);
		}
		// MySQL chooses the names of the constraints: after the indexes, which have names
		for (auto &constraint : unique_constraints) {
			AddConstraint(constraint);
		}
		for (auto &constraint : check_constraints) {
			AddConstraint(constraint);
		}
		for (auto &constraint : foreign_keys) {
			AddConstraint(constraint);
		}
		CopyViews();
	}

	void Undo() {
		// the tables are dropped in any order
		undo.push_back("SET SESSION foreign_key_checks=0");
		for (idx_t i = undo.size(); i > 0; i--) {
			try {
				MySQLQueryError error;
				connection.TryExecute(context, undo[i - 1], error);
			} catch (std::exception &) {
				// the original error is reported
			}
		}
	}

	//===--------------------------------------------------------------------===//
	// Tables
	//===--------------------------------------------------------------------===//
	static vector<string> GetUniqueColumns(const UniqueConstraint &constraint, const ColumnList &columns) {
		if (constraint.HasIndex()) {
			return {columns.GetColumn(constraint.GetIndex()).Name().GetIdentifierName()};
		}
		return IdentifiersToStrings(constraint.GetColumnNames());
	}

	static bool IsReferencingKey(const ForeignKeyConstraint &constraint) {
		// the other type is the referenced side, which the referencing table creates
		return constraint.info.type != ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE;
	}

	//! The names of the columns of an index, empty if it has expressions
	static vector<string> GetIndexColumns(const CreateIndexInfo &info) {
		vector<string> result;
		for (auto &expr : info.parsed_expressions) {
			if (expr->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return {};
			}
			result.push_back(expr->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		}
		return result;
	}

	//! The types of the columns of a table: the ones in a key get a limited length
	case_insensitive_map_t<MySQLColumnType> GetColumnTypes(const CopyEntry<TableCatalogEntry> &table) {
		auto &columns = table.entry.GetColumns();
		vector<vector<string>> keys;
		for (auto &constraint : table.entry.GetConstraints()) {
			if (constraint->type == ConstraintType::UNIQUE) {
				keys.push_back(GetUniqueColumns(constraint->Cast<UniqueConstraint>(), columns));
			} else if (constraint->type == ConstraintType::FOREIGN_KEY) {
				auto &foreign_key = constraint->Cast<ForeignKeyConstraint>();
				if (IsReferencingKey(foreign_key)) {
					keys.push_back(IdentifiersToStrings(foreign_key.fk_columns));
				}
			}
		}
		for (auto &index : source.indexes) {
			if (index.database != table.database || index.entry.GetTableName() != table.entry.name) {
				continue;
			}
			auto info = index.entry.GetInfo();
			auto &index_info = info->Cast<CreateIndexInfo>();
			if (index_info.constraint_type == IndexConstraintType::UNIQUE) {
				keys.push_back(GetIndexColumns(index_info));
			}
		}
		case_insensitive_map_t<idx_t> key_bytes;
		for (auto &key : keys) {
			vector<MySQLColumnType> key_types;
			for (auto &column : key) {
				key_types.push_back(GetColumnType(columns.GetColumn(Identifier(column)).Type(), 0));
			}
			auto string_bytes = GetStringKeyBytes(key_types);
			for (auto &column : key) {
				auto entry = key_bytes.emplace(column, string_bytes).first;
				entry->second = MinValue<idx_t>(entry->second, string_bytes);
			}
		}
		case_insensitive_map_t<MySQLColumnType> result;
		for (auto &column : columns.Logical()) {
			auto &name = column.Name().GetIdentifierName();
			auto entry = key_bytes.find(name);
			result[name] = GetColumnType(column.Type(), entry == key_bytes.end() ? 0 : entry->second);
		}
		return result;
	}

	//! Writes a comment, unless it is longer than MySQL allows
	string WriteComment(const Value &comment, idx_t max_length, const string &description) {
		if (comment.IsNull()) {
			return string();
		}
		auto text = comment.ToString();
		if (text.empty()) {
			return string();
		}
		if (text.size() > max_length) {
			report.Warn(StringUtil::Format("%s is copied without its comment: it is too long", description));
			return string();
		}
		return " COMMENT " + MySQLUtils::WriteLiteral(text);
	}

	string WriteColumn(const string &table_label, const ColumnDefinition &column, const MySQLColumnType &type,
	                   bool not_null) {
		static constexpr idx_t MAX_COLUMN_COMMENT = 1024;
		auto &name = column.Name().GetIdentifierName();
		auto description = StringUtil::Format("column \"%s\" of table \"%s\"", name, table_label);
		string result = MySQLUtils::WriteIdentifier(name) + " " + type.sql;
		if (not_null) {
			result += " NOT NULL";
		}
		switch (column.Type().id()) {
		case LogicalTypeId::VARCHAR:
			if (!StringType::GetCollation(column.Type()).empty()) {
				report.Warn(description + " is copied without its collation");
			}
			break;
		case LogicalTypeId::TIMESTAMP_NS:
			report.Warn(description + " is copied with a precision of microseconds");
			break;
		default:
			break;
		}
		if (column.Generated()) {
			// MySQL can compute other values than DuckDB
			report.Warn(StringUtil::Format("generated column \"%s\" of table \"%s\" is copied as a regular column",
			                               name, table_label));
		} else if (column.HasDefaultValue()) {
			string reason;
			auto default_value = WriteDefault(column, type, reason);
			if (reason.empty()) {
				result += default_value;
			} else {
				report.Warn(description + " is copied without its default value: " + reason);
			}
		}
		result += WriteComment(column.Comment(), MAX_COLUMN_COMMENT, description);
		return result;
	}

	bool SupportsDefaultExpressions() const {
		return version.server_type == MySQLServerType::MARIADB ? version.IsAtLeast(10, 2, 1)
		                                                       : version.IsAtLeast(8, 0, 13);
	}

	//! Writes the constant that the default value of a column evaluates to, sets the reason if there is none
	string WriteDefault(const ColumnDefinition &column, const MySQLColumnType &type, string &reason) {
		auto &default_value = column.DefaultValue();
		auto transfer_type = GetTransferType(column.Type());
		auto function = StringUtil::Lower(StringUtil::Replace(default_value.ToString(), "()", ""));
		if (transfer_type.id() == LogicalTypeId::TIMESTAMP &&
		    (function == "current_timestamp" || function == "now" || function == "get_current_timestamp" ||
		     function == "transaction_timestamp")) {
			return " DEFAULT CURRENT_TIMESTAMP(6)";
		}
		bool is_current_date = transfer_type.id() == LogicalTypeId::DATE && function == "current_date";
		if ((is_current_date || type.IsUnbounded()) && !SupportsDefaultExpressions()) {
			reason = "this version of MySQL does not support it";
			return string();
		}
		if (is_current_date) {
			return " DEFAULT (CURRENT_DATE)";
		}
		Value value;
		try {
			auto binder = Binder::CreateBinder(context);
			ConstantBinder constant_binder(*binder, context, "DEFAULT value");
			constant_binder.target_type = column.Type();
			auto default_copy = default_value.Copy();
			auto bound = constant_binder.Bind(default_copy);
			// functions that depend on the query or the session (e.g. now()) are constants after binding, but
			// require a rebind
			if (!bound->IsFoldable() || !bound->IsConsistent() ||
			    binder->GetStatementProperties().always_require_rebind) {
				reason = StringUtil::Format("%s is not a constant", default_value.ToString());
				return string();
			}
			value = ExpressionExecutor::EvaluateScalar(context, *bound).CastAs(context, transfer_type);
		} catch (std::exception &ex) {
			reason = GetSkipReason(ex);
			return string();
		}
		if (value.IsNull()) {
			return string();
		}
		string literal;
		switch (transfer_type.id()) {
		case LogicalTypeId::BLOB:
			literal = MySQLUtils::TransformConstant(value);
			break;
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
			if (!Value::DoubleIsFinite(value.GetValue<double>())) {
				reason = StringUtil::Format("MySQL does not support the value %s", value.ToString());
				return string();
			}
			literal = value.ToString();
			break;
		case LogicalTypeId::DATE:
		case LogicalTypeId::TIMESTAMP:
			if (!value.IsFinite(value.GetValue<timestamp_t>())) {
				reason = StringUtil::Format("MySQL does not support the value %s", value.ToString());
				return string();
			}
			literal = MySQLUtils::WriteLiteral(value.ToString());
			break;
		case LogicalTypeId::VARCHAR:
			literal = MySQLUtils::WriteLiteral(value.ToString());
			break;
		default:
			literal = value.ToString();
			break;
		}
		// long strings can only have expressions as default values
		return type.IsUnbounded() ? " DEFAULT (" + literal + ")" : " DEFAULT " + literal;
	}

	void CopyTable(const CopyEntry<TableCatalogEntry> &table) {
		static constexpr idx_t MAX_TABLE_COMMENT = 2048;
		auto &name = table.Name();
		auto key = GetKey(table.database, name);
		auto &columns = table.entry.GetColumns();
		auto column_types = GetColumnTypes(table);

		logical_index_set_t not_null_columns;
		vector<string> primary_key;
		vector<PendingConstraint> table_unique, table_check, table_foreign_keys;
		auto alter_sql = "ALTER TABLE " + WriteName(table.database, name) + " ADD ";
		for (auto &constraint : table.entry.GetConstraints()) {
			PendingConstraint pending;
			pending.database = table.database;
			pending.table_name = name;
			pending.table_label = table.label;
			pending.description = constraint->ToString();
			switch (constraint->type) {
			case ConstraintType::NOT_NULL:
				not_null_columns.insert(constraint->Cast<NotNullConstraint>().index);
				break;
			case ConstraintType::UNIQUE: {
				auto &unique = constraint->Cast<UniqueConstraint>();
				auto unique_columns = GetUniqueColumns(unique, columns);
				if (unique.IsPrimaryKey()) {
					primary_key = std::move(unique_columns);
					break;
				}
				pending.description = "UNIQUE" + WriteColumns(unique_columns);
				pending.sql = alter_sql + pending.description;
				table_unique.push_back(std::move(pending));
				break;
			}
			case ConstraintType::CHECK: {
				auto &expr = *constraint->Cast<CheckConstraint>().expression;
				if (!IsPortableCondition(expr, columns)) {
					WarnConstraint(pending, "MySQL can evaluate it differently");
					break;
				}
				auto check = UnqualifyColumns(expr);
				MySQLPortabilityChecker checker(version);
				checker.Check(*check);
				if (!checker.reason.empty()) {
					WarnConstraint(pending, checker.reason);
					break;
				}
				pending.sql = alter_sql + "CHECK (" + MySQLSQLWriter::ToSQL(context, version, *check) + ")";
				table_check.push_back(std::move(pending));
				break;
			}
			case ConstraintType::FOREIGN_KEY: {
				auto &foreign_key = constraint->Cast<ForeignKeyConstraint>();
				if (!IsReferencingKey(foreign_key)) {
					break;
				}
				auto &referenced_name = foreign_key.info.table.GetIdentifierName();
				pending.referenced_table = GetKey(table.database, referenced_name);
				pending.sql = alter_sql + "FOREIGN KEY " + WriteColumns(IdentifiersToStrings(foreign_key.fk_columns)) +
				              " REFERENCES " + WriteName(table.database, referenced_name) + " " +
				              WriteColumns(IdentifiersToStrings(foreign_key.pk_columns));
				table_foreign_keys.push_back(std::move(pending));
				break;
			}
			default:
				WarnConstraint(pending, "MySQL does not support it");
				break;
			}
		}

		string sql = "CREATE TABLE " + WriteName(table.database, name) + " (";
		bool first = true;
		for (auto &column : columns.Logical()) {
			sql += first ? "" : ", ";
			first = false;
			sql += WriteColumn(table.label, column, column_types[column.Name().GetIdentifierName()],
			                   not_null_columns.count(column.Logical()) > 0);
		}
		if (!primary_key.empty()) {
			sql += ", PRIMARY KEY " + WriteColumns(primary_key);
		}
		// strings are compared as in DuckDB - the default collation of MySQL ignores the case, so that different
		// strings can violate a unique constraint
		auto collation = version.GetBinaryCollation();
		sql += ") DEFAULT CHARACTER SET utf8mb4 COLLATE " + (collation.empty() ? "utf8mb4_bin" : collation);
		sql += WriteComment(table.entry.comment, MAX_TABLE_COMMENT, StringUtil::Format("table \"%s\"", table.label));
		string reason;
		if (!TryExecute(sql, reason)) {
			report.WarnSkipped("table", table.label, reason);
			return;
		}
		undo.push_back("DROP TABLE IF EXISTS " + WriteName(table.database, name));
		created.insert(key);
		tables.emplace(key, CreatedTable {table.entry, std::move(column_types)});
		std::move(table_unique.begin(), table_unique.end(), std::back_inserter(unique_constraints));
		std::move(table_check.begin(), table_check.end(), std::back_inserter(check_constraints));
		std::move(table_foreign_keys.begin(), table_foreign_keys.end(), std::back_inserter(foreign_keys));
	}

	void WarnConstraint(const PendingConstraint &constraint, const string &reason) {
		report.Warn(StringUtil::Format("table \"%s\" is copied without the constraint %s: %s", constraint.table_label,
		                               constraint.description, reason));
	}

	void AddConstraint(const PendingConstraint &constraint) {
		if (!constraint.referenced_table.empty() && created.count(constraint.referenced_table) == 0) {
			WarnConstraint(constraint, "the referenced table is not copied");
			return;
		}
		string reason;
		if (!TryExecute(constraint.sql, reason)) {
			WarnConstraint(constraint, reason);
		}
	}

	//===--------------------------------------------------------------------===//
	// Indexes
	//===--------------------------------------------------------------------===//
	void CopyIndex(const CopyEntry<IndexCatalogEntry> &index) {
		static constexpr idx_t MAX_INDEX_COMMENT = 1024;
		auto &name = index.Name();
		auto info = unique_ptr_cast<CreateInfo, CreateIndexInfo>(index.entry.GetInfo());
		if (!info->index_type.empty() && !StringUtil::CIEquals(info->index_type, "ART")) {
			report.WarnSkipped("index", index.label,
			                   StringUtil::Format("%s indexes cannot be copied", info->index_type));
			return;
		}
		auto table_name = index.entry.GetTableName().GetIdentifierName();
		auto entry = tables.find(GetKey(index.database, table_name));
		if (entry == tables.end()) {
			report.WarnSkipped("index", index.label, "its table is not copied");
			return;
		}
		auto &table = entry->second;
		bool is_unique = info->constraint_type == IndexConstraintType::UNIQUE;

		vector<MySQLColumnType> types;
		for (auto &expr : info->parsed_expressions) {
			if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				auto &column_name = expr->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
				types.push_back(table.column_types[column_name]);
			}
		}
		auto string_bytes = GetStringKeyBytes(types);

		string parts;
		for (auto &expr : info->parsed_expressions) {
			parts += parts.empty() ? "" : ", ";
			if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				auto &column_name = expr->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
				parts += MySQLUtils::WriteIdentifier(column_name) +
				         WriteKeyPrefix(table.column_types[column_name], string_bytes);
				continue;
			}
			string reason;
			auto expr_sql = WriteIndexExpression(*expr, table.entry.GetColumns(), is_unique, reason);
			if (!reason.empty()) {
				report.WarnSkipped("index", index.label, reason);
				return;
			}
			// expressions are written in parentheses
			parts += "(" + expr_sql + ")";
		}
		auto sql = StringUtil::Format("CREATE %sINDEX %s ON %s (%s)", is_unique ? "UNIQUE " : "",
		                              MySQLUtils::WriteIdentifier(name), WriteName(index.database, table_name), parts);
		sql += WriteComment(index.entry.comment, MAX_INDEX_COMMENT, StringUtil::Format("index \"%s\"", index.label));
		string reason;
		if (!TryExecute(sql, reason)) {
			report.WarnSkipped("index", index.label, reason);
		}
	}

	//! Only the start of long strings can be indexed. The strings in unique indexes have a type that fits.
	static string WriteKeyPrefix(const MySQLColumnType &type, idx_t string_bytes) {
		if (!type.IsString()) {
			return string();
		}
		auto max_length = type.is_text ? string_bytes / MAX_CHARACTER_BYTES : string_bytes;
		if (type.IsUnbounded()) {
			return StringUtil::Format("(%d)", MinValue<idx_t>(max_length, MAX_PREFIX_LENGTH));
		}
		return type.length > max_length ? StringUtil::Format("(%d)", max_length) : string();
	}

	string WriteIndexExpression(const ParsedExpression &expr, const ColumnList &columns, bool is_unique,
	                            string &reason) {
		if (version.server_type == MySQLServerType::MARIADB) {
			reason = "MariaDB does not support indexes on expressions";
			return string();
		}
		if (is_unique && GetPortableKind(expr, columns) == PortableKind::NOT_PORTABLE) {
			// different values of the expression would make MySQL reject the rows
			reason = StringUtil::Format("MySQL can evaluate the unique key %s differently", expr.ToString());
			return string();
		}
		auto unqualified = UnqualifyColumns(expr);
		MySQLPortabilityChecker checker(version);
		checker.Check(*unqualified);
		if (!checker.reason.empty()) {
			reason = checker.reason;
			return string();
		}
		return MySQLSQLWriter::ToSQL(context, version, *unqualified);
	}

	//===--------------------------------------------------------------------===//
	// Views
	//===--------------------------------------------------------------------===//
	struct PendingView {
		string label;
		string database;
		string name;
		string sql;
		//! The keys of the tables and views that the view uses, with their names
		vector<pair<string, string>> references;
		case_insensitive_set_t ambiguous_functions;
		string error;
	};

	optional_ptr<SchemaCatalogEntry> GetSourceSchema(const Identifier &name) {
		return source.source.GetSchema(context, name, OnEntryNotFound::RETURN_NULL);
	}

	bool HasTable(SchemaCatalogEntry &schema, const Identifier &name) {
		return schema.GetEntry(source.source.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY, name) != nullptr;
	}

	//! Finds the schema of a table that a view uses, as DuckDB does: a name with two parts can start with the name of
	//! the schema or of the database, a name with one part is first looked up in the schema of the view
	optional_ptr<SchemaCatalogEntry> ResolveTable(const QualifiedName &name, SchemaCatalogEntry &view_schema) {
		auto &main_schema = source.source.GetSchema(context, Identifier::DefaultSchema());
		if (name.Path().size() > 3) {
			return nullptr;
		}
		if (!name.Catalog().empty()) {
			return name.Schema().empty() ? main_schema : GetSourceSchema(name.Schema());
		}
		if (!name.Schema().empty()) {
			auto schema = GetSourceSchema(name.Schema());
			if (schema && HasTable(*schema, name.Name())) {
				return schema;
			}
			return name.Schema() == source.source.GetName() ? &main_schema : nullptr;
		}
		return HasTable(view_schema, name.Name()) ? view_schema : main_schema;
	}

	//! Writes the names of the tables of a view as they are in MySQL
	string TranslateReferences(QueryNode &node, SchemaCatalogEntry &view_schema, PendingView &view) {
		string reason;
		case_insensitive_set_t cte_names;
		QueryVisitor cte_visitor;
		cte_visitor.on_node = [&](QueryNode &child) {
			for (auto &cte : child.cte_map.map) {
				cte_names.insert(cte.first.GetIdentifierName());
			}
		};
		cte_visitor.Visit(node);

		QueryVisitor visitor;
		visitor.on_table_ref = [&](TableRef &ref) {
			if (ref.type != TableReferenceType::BASE_TABLE || !reason.empty()) {
				return;
			}
			auto &table = ref.Cast<BaseTableRef>();
			auto name = table.GetQualifiedName();
			auto &table_name = name.Name().GetIdentifierName();
			auto schema = ResolveTable(name, view_schema);
			bool exists = schema && HasTable(*schema, name.Name());
			if (name.Schema().empty() && name.Catalog().empty() && cte_names.count(table_name) > 0) {
				if (exists) {
					reason = StringUtil::Format("\"%s\" is both a table and a common table expression", table_name);
				}
				return;
			}
			string database;
			if (!exists || !source.TryGetDatabase(schema->GetSchemaPath(), database, reason)) {
				reason = StringUtil::Format("it uses \"%s\", which is not copied", table_name);
				return;
			}
			view.references.emplace_back(GetKey(database, table_name), table_name);
			table.SetQualifiedName(QualifiedName(Identifier(), Identifier(database), name.Name()));
		};
		visitor.on_expression = [&](ParsedExpression &expr) {
			if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return;
			}
			auto &names = expr.Cast<ColumnRefExpression>().ColumnNamesMutable();
			if (names.size() > 2) {
				// database.schema.table.column
				names.erase(names.begin(), names.end() - 2);
			}
		};
		visitor.Visit(node);
		return reason;
	}

	//! Translates a view to MySQL, returns the reason if that is not possible
	string TranslateView(ViewCatalogEntry &entry, PendingView &view) {
		auto info = unique_ptr_cast<CreateInfo, CreateViewInfo>(entry.GetInfo());
		string reason;
		vector<Identifier> column_names;
		try {
			column_names =
			    CheckReferences(context, source.source, entry.ParentSchema().GetSchemaPath(), *info->query, reason);
		} catch (std::exception &ex) {
			reason = GetSkipReason(ex);
		}
		if (!reason.empty()) {
			return reason;
		}
		for (idx_t i = 0; i < info->aliases.size() && i < column_names.size(); i++) {
			column_names[i] = info->aliases[i];
		}
		QueryResult::DeduplicateColumns(column_names);

		auto &node = *info->query->node;
		reason = TranslateReferences(node, entry.ParentSchema(), view);
		if (!reason.empty()) {
			return reason;
		}
		MySQLPortabilityChecker checker(version);
		checker.Check(node);
		if (!checker.reason.empty()) {
			return checker.reason;
		}
		view.ambiguous_functions = std::move(checker.ambiguous_functions);
		view.sql = "CREATE VIEW " + WriteName(view.database, view.name) + " " +
		           WriteColumns(IdentifiersToStrings(column_names)) + " AS " +
		           MySQLSQLWriter::ToSQL(context, version, node);
		return string();
	}

	bool TryCreateView(PendingView &view) {
		for (auto &reference : view.references) {
			if (created.count(reference.first) == 0) {
				view.error = StringUtil::Format("it uses \"%s\", which is not copied", reference.second);
				return false;
			}
		}
		if (!TryExecute(view.sql, view.error)) {
			return false;
		}
		auto drop_sql = "DROP VIEW IF EXISTS " + WriteName(view.database, view.name);
		// some errors are only found when the view is used
		if (!TryExecute("SELECT * FROM " + WriteName(view.database, view.name) + " LIMIT 0", view.error)) {
			connection.Execute(context, drop_sql);
			return false;
		}
		undo.push_back(drop_sql);
		created.insert(GetKey(view.database, view.name));
		return true;
	}

	void CopyViews() {
		vector<PendingView> pending;
		for (auto &entry : source.views) {
			PendingView view;
			view.label = entry.label;
			view.database = entry.database;
			view.name = entry.Name();
			auto reason = TranslateView(entry.entry, view);
			if (!reason.empty()) {
				report.WarnSkipped("view", view.label, reason);
				continue;
			}
			pending.push_back(std::move(view));
			if (!entry.entry.comment.IsNull()) {
				view_comments.insert(entry.label);
			}
		}
		// a view can use a view that comes later: try again for as long as views are created
		bool progress = true;
		while (progress) {
			progress = false;
			vector<PendingView> failed;
			for (auto &view : pending) {
				if (!TryCreateView(view)) {
					failed.push_back(std::move(view));
					continue;
				}
				progress = true;
				if (!view.ambiguous_functions.empty()) {
					report.Warn(StringUtil::Format(
					    "view \"%s\" is copied, but MySQL can evaluate these functions differently: %s", view.label,
					    JoinSorted(view.ambiguous_functions)));
				}
				if (view_comments.count(view.label) > 0) {
					report.Warn(StringUtil::Format("view \"%s\" is copied without its comment", view.label));
				}
			}
			pending = std::move(failed);
		}
		for (auto &view : pending) {
			report.WarnSkipped("view", view.label, view.error);
		}
	}

public:
	static string JoinSorted(const case_insensitive_set_t &names) {
		vector<string> sorted(names.begin(), names.end());
		std::sort(sorted.begin(), sorted.end());
		return StringUtil::Join(sorted, ", ");
	}

private:
	struct CreatedTable {
		TableCatalogEntry &entry;
		case_insensitive_map_t<MySQLColumnType> column_types;
	};

	ClientContext &context;
	CopyToMySQLSource &source;
	CopyDatabaseReport &report;
	MySQLCatalog &target;
	const MySQLVersion &version;
	MySQLTransaction &transaction;
	MySQLConnection &connection;

	vector<string> missing_databases;
	//! The statements that remove what was created, in the order in which it was created
	vector<string> undo;
	//! The keys of the tables and views that were created
	unordered_set<string> created;
	unordered_map<string, CreatedTable> tables;
	vector<PendingConstraint> unique_constraints;
	vector<PendingConstraint> check_constraints;
	vector<PendingConstraint> foreign_keys;
	case_insensitive_set_t view_comments;
};

//===--------------------------------------------------------------------===//
// Source Objects (MySQL)
//===--------------------------------------------------------------------===//
struct MySQLSourceDatabase {
	explicit MySQLSourceDatabase(string name_p) : name(std::move(name_p)) {
	}

	string name;
	vector<reference<MySQLTableEntry>> tables;
	vector<string> views;
};

//! Collects the objects of a MySQL database that can be copied to DuckDB, warns about the others if report is set
class CopyFromMySQLSource {
public:
	CopyFromMySQLSource(ClientContext &context, MySQLCatalog &source, bool report_p)
	    : context(context), source(source), report(context, report_p),
	      connection(MySQLTransaction::Get(context, source).GetConnection()) {
		for (auto &schema_ref : source.GetSchemas(context)) {
			auto &schema = schema_ref.get();
			auto &name = schema.name.GetIdentifierName();
			if (IsSystemDatabase(name)) {
				if (StringUtil::CIEquals(name, source.GetDefaultDatabase())) {
					report.WarnSkipped("schema", name, "it is a system database");
				}
				continue;
			}
			Collect(schema.Cast<MySQLSchemaEntry>());
		}
		std::sort(
		    databases.begin(), databases.end(),
		    [](const MySQLSourceDatabase &left, const MySQLSourceDatabase &right) { return left.name < right.name; });
		if (report_p) {
			ReportUnsupported("trigger", "trigger",
			                  "SELECT trigger_name FROM information_schema.triggers WHERE "
			                  "trigger_schema=%s ORDER BY 1");
			ReportUnsupported("event", "event",
			                  "SELECT event_name FROM information_schema.events WHERE "
			                  "event_schema=%s ORDER BY 1");
			ReportUnsupported(
			    "routine", "stored routine",
			    "SELECT routine_name FROM information_schema.routines WHERE routine_schema=%s ORDER BY 1");
		}
	}

	ClientContext &context;
	MySQLCatalog &source;
	CopyDatabaseReport report;
	MySQLConnection &connection;
	vector<MySQLSourceDatabase> databases;

public:
	unique_ptr<MySQLResult> Query(const string &sql) {
		return connection.Query(context, sql);
	}

private:
	void Collect(MySQLSchemaEntry &schema) {
		auto &database_name = schema.name.GetIdentifierName();
		MySQLSourceDatabase database(database_name);
		auto result = Query("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema=" +
		                    MySQLUtils::WriteLiteral(database_name) + " ORDER BY table_name");
		while (result->Next()) {
			auto name = result->GetString(0);
			auto type = StringUtil::Upper(result->GetString(1));
			if (type == "VIEW") {
				database.views.push_back(std::move(name));
				continue;
			}
			if (type == "SEQUENCE") {
				// MariaDB lists sequences as tables
				report.WarnSkipped("sequence", database_name + "." + name, "MariaDB sequences cannot be copied");
				continue;
			}
			auto entry =
			    schema.GetEntry(source.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY, Identifier(name));
			if (!entry) {
				report.WarnSkipped("table", database_name + "." + name, "its columns cannot be read");
				continue;
			}
			database.tables.push_back(entry->Cast<MySQLTableEntry>());
		}
		databases.push_back(std::move(database));
	}

	void ReportUnsupported(const string &type, const string &description, const string &sql) {
		for (auto &database : databases) {
			auto result = Query(StringUtil::Format(sql, MySQLUtils::WriteLiteral(database.name)));
			while (result->Next()) {
				report.WarnSkipped(type, database.name + "." + result->GetString(0),
				                   StringUtil::Format("a MySQL %s cannot be copied", description));
			}
		}
	}
};

//===--------------------------------------------------------------------===//
// Copy from MySQL into DuckDB
//===--------------------------------------------------------------------===//
class CopySchemaFromMySQL {
public:
	CopySchemaFromMySQL(ClientContext &context, CopyFromMySQLSource &source, Catalog &target)
	    : context(context), source(source), report(source.report), target(target),
	      is_mariadb(source.source.GetVersion().server_type == MySQLServerType::MARIADB) {
	}

	void Copy() {
		for (auto &database : source.databases) {
			CreateSchemaInfo info;
			info.SetQualifiedName(QualifiedName(target.GetName(), Identifier(database.name), Identifier()));
			info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
			target.CreateSchema(context, info);

			ReadColumns(database.name);
			ReadIndexes(database.name);
			ReadConstraints(database.name);
			for (auto &table : database.tables) {
				CopyTable(database.name, table.get());
			}
			for (auto &index : indexes) {
				CopyIndex(database.name, index);
			}
			for (auto &view : database.views) {
				auto columns = view_columns.find(view);
				pending_views.emplace_back(database.name, view,
				                           columns == view_columns.end() ? vector<string>() : columns->second);
			}
		}
		CopyViews();
	}

private:
	struct ColumnInfo {
		bool has_default = false;
		string default_value;
		string data_type;
		string column_type;
		string extra;
	};
	struct IndexPart {
		string column_name;
		//! Set instead of the column name for an index on an expression
		string expression;
		bool has_prefix = false;
	};
	struct IndexInfo {
		string table_name;
		string name;
		string type;
		bool is_unique = false;
		vector<IndexPart> parts;
	};
	struct PendingView {
		PendingView(string database_p, string name_p, vector<string> column_names_p)
		    : database(std::move(database_p)), name(std::move(name_p)), column_names(std::move(column_names_p)) {
		}

		string database;
		string name;
		vector<string> column_names;
		string definition;
		string error;
	};

	static string GetStringOrEmpty(MySQLResult &result, idx_t column) {
		return result.IsNull(column) ? string() : result.GetString(column);
	}

	QualifiedName GetTargetName(const string &database, const string &name) {
		return QualifiedName(target.GetName(), Identifier(database), Identifier(name));
	}

	//! The columns of the tables of a database, with what the table entries do not have
	void ReadColumns(const string &database) {
		columns.clear();
		view_columns.clear();
		auto result = source.Query("SELECT table_name, column_name, column_default, data_type, column_type, extra FROM "
		                           "information_schema.columns WHERE table_schema=" +
		                           MySQLUtils::WriteLiteral(database) + " ORDER BY table_name, ordinal_position");
		while (result->Next()) {
			ColumnInfo info;
			info.has_default = !result->IsNull(2);
			info.default_value = GetStringOrEmpty(*result, 2);
			info.data_type = StringUtil::Lower(result->GetString(3));
			info.column_type = StringUtil::Lower(result->GetString(4));
			info.extra = StringUtil::Lower(GetStringOrEmpty(*result, 5));
			auto table_name = result->GetString(0);
			auto column_name = result->GetString(1);
			view_columns[table_name].push_back(column_name);
			columns[table_name][column_name] = std::move(info);
		}
	}

	void ReadIndexes(const string &database) {
		indexes.clear();
		primary_keys.clear();
		bool has_expressions = !is_mariadb && source.source.GetVersion().IsAtLeast(8, 0, 13);
		auto result = source.Query(
		    StringUtil::Format("SELECT table_name, index_name, CAST(non_unique AS CHAR), column_name, CAST(sub_part AS "
		                       "CHAR), index_type, %s FROM information_schema.statistics WHERE table_schema=%s ORDER "
		                       "BY table_name, index_name, seq_in_index",
		                       has_expressions ? "expression" : "NULL", MySQLUtils::WriteLiteral(database)));
		while (result->Next()) {
			auto table_name = result->GetString(0);
			auto index_name = result->GetString(1);
			IndexPart part;
			part.column_name = GetStringOrEmpty(*result, 3);
			part.has_prefix = !result->IsNull(4);
			part.expression = has_expressions ? GetStringOrEmpty(*result, 6) : string();
			if (index_name == "PRIMARY") {
				primary_keys[table_name].push_back(std::move(part));
				continue;
			}
			if (indexes.empty() || indexes.back().table_name != table_name || indexes.back().name != index_name) {
				IndexInfo index;
				index.table_name = table_name;
				index.name = index_name;
				index.is_unique = result->GetString(2) == "0";
				index.type = StringUtil::Upper(result->GetString(5));
				indexes.push_back(std::move(index));
			}
			indexes.back().parts.push_back(std::move(part));
		}
	}

	void ReadConstraints(const string &database) {
		check_tables.clear();
		foreign_key_tables.clear();
		auto literal = MySQLUtils::WriteLiteral(database);
		auto result = source.Query("SELECT table_name, constraint_type FROM information_schema.table_constraints WHERE "
		                           "constraint_type IN ('CHECK', 'FOREIGN KEY') AND table_schema=" +
		                           literal);
		while (result->Next()) {
			auto is_check = result->GetString(1) == "CHECK";
			if (is_check && is_mariadb) {
				continue;
			}
			(is_check ? check_tables : foreign_key_tables).insert(result->GetString(0));
		}
		if (!is_mariadb || !source.source.GetVersion().IsAtLeast(10, 2, 22)) {
			return;
		}
		// JSON columns have a constraint that the user did not add
		result = source.Query("SELECT DISTINCT table_name FROM information_schema.check_constraints WHERE "
		                      "check_clause NOT LIKE 'json_valid(`%`)' AND constraint_schema=" +
		                      literal);
		while (result->Next()) {
			check_tables.insert(result->GetString(0));
		}
	}

	//! Converts a default value to an expression of DuckDB
	unique_ptr<ParsedExpression> GetDefaultValue(const ColumnDefinition &column, const ColumnInfo &info) {
		if (info.data_type == "bit") {
			return GetBitDefault(column, info);
		}
		if (!is_mariadb && !StringUtil::Contains(info.extra, "default_generated")) {
			// the text of the value
			if (column.Type().id() == LogicalTypeId::BLOB) {
				throw NotImplementedException("MySQL does not report the default values of binary columns reliably");
			}
			if (column.Type().id() == LogicalTypeId::BOOLEAN) {
				return ConstantExpression::Boolean(Value(info.default_value).DefaultCastAs(LogicalType::BIGINT) !=
				                                   Value::BIGINT(0));
			}
			if (column.Type().IsNumeric()) {
				return ConstantExpression::Number(info.default_value);
			}
			return ConstantExpression::String(info.default_value);
		}
		if ((info.data_type == "binary" || info.data_type == "varbinary") && info.default_value != "''" &&
		    StringUtil::StartsWith(info.default_value, "'")) {
			// newer versions of MariaDB return x'00ff', older ones convert the bytes to UTF-8 and can lose some of them
			throw NotImplementedException(
			    "this version of MariaDB does not report the default values of binary columns reliably");
		}
		auto sql = is_mariadb ? info.default_value : MySQLSQLTranslator::UnescapeExpression(info.default_value);
		case_insensitive_set_t ambiguous_functions;
		auto parser = Parser::GetBuiltinParser();
		auto expressions = parser.ParseExpressionList(MySQLSQLTranslator::ToDuckDB(sql, ambiguous_functions));
		if (expressions.size() != 1) {
			throw ParserException("not a single expression");
		}
		if (!column.Type().IsTemporal()) {
			auto text = StringUtil::Lower(expressions[0]->ToString());
			for (auto &function : {"now()", "current_date", "current_time"}) {
				if (expressions[0]->GetExpressionClass() != ExpressionClass::CONSTANT &&
				    StringUtil::Contains(text, function)) {
					throw NotImplementedException("%s has another format in DuckDB", function);
				}
			}
		}
		return std::move(expressions[0]);
	}

	//! b'101'
	static unique_ptr<ParsedExpression> GetBitDefault(const ColumnDefinition &column, const ColumnInfo &info) {
		string bits;
		for (auto c : info.default_value) {
			if (c == '0' || c == '1') {
				bits += c;
			}
		}
		if (info.default_value != "b'" + bits + "'") {
			throw NotImplementedException("%s cannot be translated", info.default_value);
		}
		if (column.Type().id() == LogicalTypeId::BOOLEAN) {
			return ConstantExpression::Boolean(StringUtil::Contains(bits, "1"));
		}
		// the values are read as the bytes in which MySQL stores them
		static constexpr idx_t BITS_PER_BYTE = 8;
		idx_t width = 1;
		if (sscanf(info.column_type.c_str(), "bit(%llu)", reinterpret_cast<unsigned long long *>(&width)) != 1) {
			throw NotImplementedException("the type %s is not known", info.column_type);
		}
		auto size = (width + BITS_PER_BYTE - 1) / BITS_PER_BYTE * BITS_PER_BYTE;
		bits = string(size > bits.size() ? size - bits.size() : 0, '0') + bits;
		string blob;
		for (idx_t i = 0; i < bits.size(); i += BITS_PER_BYTE) {
			blob += StringUtil::Format("\\x%02X", std::stoi(bits.substr(i, BITS_PER_BYTE), nullptr, 2));
		}
		return ConstantExpression::String(blob);
	}

	static Value GetComment(const Value &comment) {
		// MySQL does not distinguish an empty comment from no comment
		return comment.IsNull() || comment.ToString().empty() ? Value() : comment;
	}

	//! Sets the default value of a column if DuckDB can evaluate it
	void SetDefaultValue(const string &database, const string &table_label, const ColumnInfo &info,
	                     ColumnDefinition &column) {
		if (!info.has_default || StringUtil::Contains(info.extra, "stored generated") ||
		    StringUtil::Contains(info.extra, "virtual generated")) {
			return;
		}
		if (is_mariadb && info.default_value == "NULL") {
			return;
		}
		try {
			auto column_with_default = column.Copy();
			column_with_default.SetDefaultValue(GetDefaultValue(column, info));
			vector<unique_ptr<ParsedExpression>> expressions;
			expressions.push_back(column_with_default.DefaultValue().Copy());
			VerifyReferences(context, target, {Identifier(database)}, std::move(expressions), nullptr);
			auto binder = Binder::CreateBinder(context);
			vector<unique_ptr<Expression>> bound_defaults;
			binder->BindDefaultValue(column_with_default, bound_defaults, target.GetName().GetIdentifierName());
			if (bound_defaults[0]->IsFoldable()) {
				// e.g. a zero date is not a date in DuckDB
				ExpressionExecutor::EvaluateScalar(context, *bound_defaults[0]);
			}
			column = std::move(column_with_default);
		} catch (std::exception &ex) {
			report.Warn(StringUtil::Format("column \"%s\" of table \"%s\" is copied without its default value: %s",
			                               column.Name().GetIdentifierName(), table_label, GetSkipReason(ex)));
		}
	}

	void CopyTable(const string &database, MySQLTableEntry &table) {
		auto &name = table.name.GetIdentifierName();
		auto label = database + "." + name;
		auto info = unique_ptr_cast<CreateInfo, CreateTableInfo>(table.GetInfo());
		info->SetQualifiedName(GetTargetName(database, name));
		info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
		info->comment = GetComment(info->comment);

		auto &column_infos = columns[name];
		ColumnList target_columns;
		for (auto &source_column : info->columns.Logical()) {
			auto &column_name = source_column.Name().GetIdentifierName();
			auto &column_info = column_infos[column_name];
			ColumnDefinition column(source_column.Name(), source_column.Type());
			column.SetComment(GetComment(source_column.Comment()));
			SetDefaultValue(database, label, column_info, column);
			if (StringUtil::Contains(column_info.extra, "auto_increment")) {
				report.Warn(StringUtil::Format("column \"%s\" of table \"%s\" is copied without AUTO_INCREMENT",
				                               column_name, label));
			}
			if (StringUtil::Contains(column_info.extra, "on update")) {
				report.Warn(StringUtil::Format("column \"%s\" of table \"%s\" is copied without its ON UPDATE clause",
				                               column_name, label));
			}
			if (table.IsGeneratedColumn(source_column.Logical())) {
				report.Warn(StringUtil::Format("generated column \"%s\" of table \"%s\" is copied as a regular column",
				                               column_name, label));
			}
			target_columns.AddColumn(std::move(column));
		}
		info->columns = std::move(target_columns);

		auto primary_key = primary_keys.find(name);
		if (primary_key != primary_keys.end()) {
			vector<Identifier> key_columns;
			for (auto &part : primary_key->second) {
				key_columns.emplace_back(part.column_name);
			}
			info->constraints.push_back(make_uniq<UniqueConstraint>(std::move(key_columns), true));
		}

		unique_ptr<BoundCreateTableInfo> bound_info;
		try {
			auto binder = Binder::CreateBinder(context);
			bound_info = binder->BindCreateTableInfo(std::move(info));
		} catch (std::exception &ex) {
			report.WarnSkipped("table", label, GetSkipReason(ex));
			return;
		}
		target.CreateTable(context, *bound_info);
		created_tables.insert(label);

		if (check_tables.count(name) > 0) {
			report.Warn(StringUtil::Format("table \"%s\" is copied without its CHECK constraints", label));
		}
		if (foreign_key_tables.count(name) > 0) {
			report.Warn(StringUtil::Format("table \"%s\" is copied without its FOREIGN KEY constraints", label));
		}
	}

	//! The names of indexes are unique in a schema in DuckDB, but only in a table in MySQL
	string GetIndexName(const string &database, const IndexInfo &index) {
		auto result = index.name;
		if (index_names.insert(database + "." + result).second) {
			return result;
		}
		auto base = index.table_name + "_" + index.name;
		result = base;
		for (idx_t i = 1; !index_names.insert(database + "." + result).second; i++) {
			result = base + "_" + to_string(i);
		}
		report.Warn(StringUtil::Format("index \"%s\" of table \"%s.%s\" is copied as \"%s\"", index.name, database,
		                               index.table_name, result));
		return result;
	}

	void CopyIndex(const string &database, const IndexInfo &index) {
		auto label = StringUtil::Format("%s.%s.%s", database, index.table_name, index.name);
		if (created_tables.count(database + "." + index.table_name) == 0) {
			report.WarnSkipped("index", label, "its table is not copied");
			return;
		}
		if (index.type != "BTREE" && index.type != "HASH") {
			report.WarnSkipped("index", label, StringUtil::Format("%s indexes cannot be copied", index.type));
			return;
		}
		auto table_name = GetTargetName(database, index.table_name);
		auto &table = Catalog::GetEntry<TableCatalogEntry>(context, table_name);
		auto info = make_uniq<CreateIndexInfo>();
		info->table = table.name;
		info->index_type = "ART";
		info->constraint_type = index.is_unique ? IndexConstraintType::UNIQUE : IndexConstraintType::NONE;
		info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
		bool has_prefix = false;
		try {
			for (auto &part : index.parts) {
				unique_ptr<ParsedExpression> expr;
				has_prefix = has_prefix || part.has_prefix;
				if (part.expression.empty()) {
					expr = make_uniq<ColumnRefExpression>(Identifier(part.column_name));
				} else {
					if (index.is_unique) {
						// different values of the expression would make DuckDB reject the rows
						throw NotImplementedException("DuckDB can evaluate the unique key %s differently",
						                              MySQLSQLTranslator::UnescapeExpression(part.expression));
					}
					auto parser = Parser::GetBuiltinParser();
					auto expressions = parser.ParseExpressionList(
					    MySQLSQLTranslator::ToDuckDB(MySQLSQLTranslator::UnescapeExpression(part.expression)));
					if (expressions.size() != 1) {
						throw ParserException("not a single expression");
					}
					expr = std::move(expressions[0]);
				}
				AddColumnIds(*expr, table, *info);
				info->parsed_expressions.push_back(expr->Copy());
				info->expressions.push_back(std::move(expr));
			}
			// the final name is only chosen for an index that is created
			info->SetQualifiedName(GetTargetName(database, index.name));
			VerifyIndex(table_name, *info);
		} catch (std::exception &ex) {
			report.WarnSkipped("index", label, GetSkipReason(ex));
			return;
		}
		info->SetQualifiedName(GetTargetName(database, GetIndexName(database, index)));
		if (has_prefix) {
			report.Warn(StringUtil::Format("index \"%s\" is copied without the prefix lengths of its columns", label));
		}

		// as PhysicalCopyDatabase
		auto index_entry = target.CreateIndex(context, *info);
		auto &data_table = table.GetStorage();
		IndexStorageInfo storage_info(info->GetIndexName());
		storage_info.options.emplace("v1_0_0_storage", false);
		auto unbound_index = make_uniq<UnboundIndex>(info->Copy(), std::move(storage_info),
		                                             data_table.GetTableIOManager(), target.GetAttached());
		data_table.AddIndex(std::move(unbound_index), index_entry->oid);
		data_table.GetDataTableInfo()->BindIndexes(context);
	}

	static void AddColumnIds(const ParsedExpression &expr, TableCatalogEntry &table, CreateIndexInfo &info) {
		ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(expr, [&](const ColumnRefExpression &column) {
			auto id = table.GetColumn(column.GetColumnName()).Oid();
			if (std::find(info.column_ids.begin(), info.column_ids.end(), id) == info.column_ids.end()) {
				info.column_ids.push_back(id);
			}
		});
	}

	//! Creating an index that cannot be bound would leave it in the catalog: plan a CREATE INDEX first
	void VerifyIndex(const QualifiedName &table_name, const CreateIndexInfo &info) {
		vector<unique_ptr<ParsedExpression>> expressions;
		for (auto &expr : info.parsed_expressions) {
			expressions.push_back(expr->Copy());
		}
		auto table_ref = make_uniq<BaseTableRef>();
		table_ref->SetQualifiedName(table_name);
		VerifyReferences(context, target, {table_name.Schema()}, std::move(expressions), std::move(table_ref));

		CreateStatement statement;
		statement.info = info.Copy();
		auto &statement_info = statement.info->Cast<CreateIndexInfo>();
		statement_info.column_ids.clear();
		statement_info.expressions.clear();
		for (auto &expr : info.parsed_expressions) {
			statement_info.expressions.push_back(expr->Copy());
		}
		auto binder = Binder::CreateBinder(context);
		binder->Bind(static_cast<SQLStatement &>(statement));
	}

	//===--------------------------------------------------------------------===//
	// Views
	//===--------------------------------------------------------------------===//
	//! MySQL writes the names of all tables with their database. The name can also be the one of a database that is
	//! attached to DuckDB, so it is removed for the tables in the schema of the view.
	static void RemoveDatabaseName(QueryNode &node, const string &database) {
		QueryVisitor visitor;
		visitor.on_table_ref = [&](TableRef &ref) {
			if (ref.type != TableReferenceType::BASE_TABLE) {
				return;
			}
			auto &table = ref.Cast<BaseTableRef>();
			auto name = table.GetQualifiedName();
			if (name.Schema().empty()) {
				// a common table expression
				return;
			}
			auto &schema = name.Schema().GetIdentifierName();
			if (StringUtil::CIEquals(schema, database)) {
				table.SetQualifiedName(QualifiedName(table.Table()));
			} else if (IsSystemDatabase(schema)) {
				// DuckDB also has an information_schema, which is not the one of the MySQL server
				throw BinderException("it uses the system database \"%s\"", schema);
			}
		};
		visitor.on_expression = [&](ParsedExpression &expr) {
			if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return;
			}
			auto &names = expr.Cast<ColumnRefExpression>().ColumnNamesMutable();
			if (names.size() == 3 && StringUtil::CIEquals(names[0].GetIdentifierName(), database)) {
				names.erase(names.begin());
			}
		};
		visitor.Visit(node);
	}

	bool TryCreateView(PendingView &view) {
		unique_ptr<CreateViewInfo> info;
		case_insensitive_set_t ambiguous_functions;
		try {
			auto sql = MySQLSQLTranslator::ToDuckDB(view.definition, ambiguous_functions);
			auto parser = Parser::GetBuiltinParser();
			parser.ParseQuery(sql);
			if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
				throw ParserException("not a SELECT statement");
			}
			info = make_uniq<CreateViewInfo>(GetTargetName(view.database, view.name));
			info->query = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
			info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
			RemoveDatabaseName(*info->query->node, view.database);
			string reason;
			auto names = CheckReferences(context, target, {Identifier(view.database)}, *info->query, reason);
			if (!reason.empty()) {
				throw BinderException(reason);
			}
			if (names.size() != view.column_names.size()) {
				throw BinderException("it has other columns in DuckDB");
			}
			if (IdentifiersToStrings(names) != view.column_names) {
				info->aliases = StringsToIdentifiers(view.column_names);
			}
			auto binder = Binder::CreateBinder(context);
			binder->BindCreateViewInfo(*info);
		} catch (std::exception &ex) {
			view.error = GetSkipReason(ex);
			return false;
		}
		target.CreateView(context, *info);
		if (!ambiguous_functions.empty()) {
			report.Warn(
			    StringUtil::Format("view \"%s.%s\" is copied, but DuckDB can evaluate these functions differently: %s",
			                       view.database, view.name, CopySchemaToMySQL::JoinSorted(ambiguous_functions)));
		}
		return true;
	}

	void CopyViews() {
		vector<PendingView> pending;
		for (auto &view : pending_views) {
			auto result = source.Query("SELECT view_definition FROM information_schema.views WHERE table_schema=" +
			                           MySQLUtils::WriteLiteral(view.database) +
			                           " AND table_name=" + MySQLUtils::WriteLiteral(view.name));
			view.definition = result->Next() ? GetStringOrEmpty(*result, 0) : string();
			if (view.definition.empty()) {
				report.WarnSkipped("view", view.database + "." + view.name,
				                   "its definition cannot be read, this requires the SHOW VIEW privilege");
				continue;
			}
			pending.push_back(std::move(view));
		}
		// a view can use a view that comes later: try again for as long as views are created
		bool created = true;
		while (created) {
			created = false;
			vector<PendingView> failed;
			for (auto &view : pending) {
				if (TryCreateView(view)) {
					created = true;
				} else {
					failed.push_back(std::move(view));
				}
			}
			pending = std::move(failed);
		}
		for (auto &view : pending) {
			report.WarnSkipped("view", view.database + "." + view.name, view.error);
		}
	}

private:
	ClientContext &context;
	CopyFromMySQLSource &source;
	CopyDatabaseReport &report;
	Catalog &target;
	const bool is_mariadb;

	//! The objects of the database that is being copied
	case_insensitive_map_t<case_insensitive_map_t<ColumnInfo>> columns;
	case_insensitive_map_t<vector<string>> view_columns;
	case_insensitive_map_t<vector<IndexPart>> primary_keys;
	vector<IndexInfo> indexes;
	case_insensitive_set_t check_tables;
	case_insensitive_set_t foreign_key_tables;

	case_insensitive_set_t created_tables;
	case_insensitive_set_t index_names;
	vector<PendingView> pending_views;
};

//===--------------------------------------------------------------------===//
// COPY FROM DATABASE ... (SCHEMA)
//===--------------------------------------------------------------------===//
class MySQLCopySchema : public PhysicalOperator {
public:
	MySQLCopySchema(PhysicalPlan &physical_plan, vector<LogicalType> types, Identifier source_name,
	                Identifier target_name)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, std::move(types), 1),
	      source_name(std::move(source_name)), target_name(std::move(target_name)) {
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &source_catalog = Catalog::GetCatalog(context.client, source_name);
		auto &target_catalog = Catalog::GetCatalog(context.client, target_name);
		if (IsMySQLCatalog(target_catalog)) {
			CopyToMySQLSource source(context.client, source_catalog, target_catalog.Cast<MySQLCatalog>(), true);
			CopySchemaToMySQL(context.client, source).Copy();
		} else {
			auto &mysql_catalog = source_catalog.Cast<MySQLCatalog>();
			// other clients can have changed the tables
			mysql_catalog.ClearCache();
			CopyFromMySQLSource source(context.client, mysql_catalog, true);
			CopySchemaFromMySQL(context.client, source, target_catalog).Copy();
		}
		return SourceResultType::FINISHED;
	}

	bool IsSource() const override {
		return true;
	}

	string GetName() const override {
		return "MYSQL_COPY_SCHEMA";
	}

private:
	Identifier source_name;
	Identifier target_name;
};

class LogicalMySQLCopySchema : public LogicalExtensionOperator {
public:
	LogicalMySQLCopySchema(Identifier source_name, Identifier target_name)
	    : source_name(std::move(source_name)), target_name(std::move(target_name)) {
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		return planner.Make<MySQLCopySchema>(types, source_name, target_name);
	}

	void Serialize(Serializer &serializer) const override {
		throw NotImplementedException("Cannot serialize COPY FROM DATABASE with a MySQL database");
	}

	void ResolveTypes() override {
		types = {LogicalType::BOOLEAN};
	}

private:
	Identifier source_name;
	Identifier target_name;
};

//===--------------------------------------------------------------------===//
// COPY FROM DATABASE ... (DATA)
//===--------------------------------------------------------------------===//
static void WarnMissingTable(ClientContext &context, const string &label) {
	// copying the schema has skipped the table
	CopyDatabaseReport(context, true)
	    .Warn(StringUtil::Format("skipped the rows of table \"%s\": the table does not exist in the target database",
	                             label));
}

static unique_ptr<TableRef> GetTableRef(TableCatalogEntry &table) {
	auto result = make_uniq<BaseTableRef>();
	result->SetQualifiedName(
	    table.ParentSchema().GetQualifiedName(table.name).WithCatalog(table.ParentCatalog().GetName()));
	return std::move(result);
}

//! Inserts the rows of a table into a table with the same column names in MySQL
static unique_ptr<LogicalOperator> BindCopyIntoMySQL(ClientContext &context, Binder &binder, TableCatalogEntry &table,
                                                     MySQLTableEntry &target,
                                                     const shared_ptr<MySQLCopySession> &session) {
	auto &source_columns = table.GetColumns();
	for (auto &column : source_columns.Logical()) {
		if (!target.ColumnExists(column.Name())) {
			throw BinderException("Cannot copy table \"%s\": the table in the target database does not have the column "
			                      "\"%s\"",
			                      table.name.GetIdentifierName(), column.Name().GetIdentifierName());
		}
	}
	auto select_node = make_uniq<SelectNode>();
	unordered_set<idx_t> unspecified_columns;
	for (auto &column : target.GetColumns().Physical()) {
		if (!source_columns.ColumnExists(column.Name()) || target.IsGeneratedColumn(column.Logical())) {
			unspecified_columns.insert(column.Physical().index);
			select_node->select_list.push_back(ConstantExpression::Null());
			continue;
		}
		auto &source_column = source_columns.GetColumn(column.Name());
		unique_ptr<ParsedExpression> value = make_uniq<ColumnRefExpression>(source_column.Name(), table.name);
		auto transfer_type = GetTransferType(source_column.Type());
		if (transfer_type != source_column.Type()) {
			value = make_uniq<CastExpression>(transfer_type, std::move(value));
		}
		select_node->select_list.push_back(std::move(value));
	}
	select_node->from_table = GetTableRef(table);
	SelectStatement select;
	select.node = std::move(select_node);
	auto select_binder = Binder::CreateBinder(context, &binder);
	auto result =
	    make_uniq<LogicalMySQLCopyInsert>(target, binder.GenerateTableIndex(), std::move(unspecified_columns), session);
	result->AddChild(select_binder->Bind(static_cast<SQLStatement &>(select)).plan);
	return std::move(result);
}

static unique_ptr<LogicalOperator> BindCopyFromMySQL(Binder &binder, TableCatalogEntry &table,
                                                     const QualifiedName &target_name) {
	InsertStatement insert;
	auto &insert_node = *insert.node;
	insert_node.qualified_name = target_name;
	auto select_node = make_uniq<SelectNode>();
	for (auto &column : table.GetColumns().Logical()) {
		insert_node.columns.push_back(column.Name());
		select_node->select_list.push_back(make_uniq<ColumnRefExpression>(column.Name(), table.name));
	}
	select_node->from_table = GetTableRef(table);
	insert_node.select_statement = make_uniq<SelectStatement>();
	insert_node.select_statement->node = std::move(select_node);
	return binder.Bind(static_cast<SQLStatement &>(insert)).plan;
}

static unique_ptr<LogicalOperator> BindCopyData(ClientContext &context, Binder &binder, Catalog &source_catalog,
                                                Catalog &target_catalog) {
	vector<unique_ptr<LogicalOperator>> insert_nodes;
	if (IsMySQLCatalog(target_catalog)) {
		CopyToMySQLSource source(context, source_catalog, target_catalog.Cast<MySQLCatalog>(), false);
		auto session = make_shared_ptr<MySQLCopySession>(false);
		for (auto &table : source.tables) {
			QualifiedName target_name(target_catalog.GetName(), Identifier(table.database), table.entry.name);
			auto target = Catalog::GetEntry<TableCatalogEntry>(context, target_name, OnEntryNotFound::RETURN_NULL);
			if (!target) {
				WarnMissingTable(context, table.label);
				continue;
			}
			insert_nodes.push_back(
			    BindCopyIntoMySQL(context, binder, table.entry, target->Cast<MySQLTableEntry>(), session));
		}
	} else {
		CopyFromMySQLSource source(context, source_catalog.Cast<MySQLCatalog>(), false);
		for (auto &database : source.databases) {
			for (auto &table : database.tables) {
				QualifiedName target_name(target_catalog.GetName(), Identifier(database.name), table.get().name);
				if (!Catalog::GetEntry<TableCatalogEntry>(context, target_name, OnEntryNotFound::RETURN_NULL)) {
					WarnMissingTable(context, database.name + "." + table.get().name.GetIdentifierName());
					continue;
				}
				insert_nodes.push_back(BindCopyFromMySQL(binder, table.get(), target_name));
			}
		}
	}
	if (!insert_nodes.empty()) {
		return binder.UnionOperators(std::move(insert_nodes));
	}
	vector<unique_ptr<Expression>> row;
	row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	vector<vector<unique_ptr<Expression>>> rows;
	rows.push_back(std::move(row));
	unique_ptr<LogicalOperator> result = make_uniq<LogicalExpressionGet>(
	    binder.GenerateTableIndex(), vector<LogicalType> {LogicalType::BIGINT}, std::move(rows));
	result->children.push_back(make_uniq<LogicalDummyScan>(binder.GenerateTableIndex()));
	return result;
}

//===--------------------------------------------------------------------===//
// Extension
//===--------------------------------------------------------------------===//
//! Whether the statement copies into a MySQL database, or from a MySQL database into a DuckDB database. Copying
//! between MySQL databases is left to DuckDB.
static bool HandlesStatement(ClientContext &context, SQLStatement &statement) {
	if (statement.type != StatementType::COPY_DATABASE_STATEMENT) {
		return false;
	}
	auto &copy = statement.Cast<CopyDatabaseStatement>();
	auto source = Catalog::GetCatalogEntry(context, copy.from_database);
	auto target = Catalog::GetCatalogEntry(context, copy.to_database);
	if (!source || !target || source.get() == target.get() || target->IsSystemCatalog()) {
		// DuckDB reports the error
		return false;
	}
	return IsMySQLCatalog(*source) ? target->IsDuckCatalog() : IsMySQLCatalog(*target);
}

static BoundStatement BindMySQLCopyDatabase(ClientContext &context, Binder &binder, OperatorExtensionInfo *info,
                                            SQLStatement &statement) {
	BoundStatement result;
	if (!HandlesStatement(context, statement)) {
		return result;
	}
	auto &copy = statement.Cast<CopyDatabaseStatement>();
	auto &source = Catalog::GetCatalog(context, copy.from_database);
	auto &target = Catalog::GetCatalog(context, copy.to_database);
	if (copy.copy_type == CopyDatabaseType::COPY_SCHEMA) {
		result.types = {LogicalType::BOOLEAN};
		result.names = {"Success"};
		result.plan = make_uniq<LogicalMySQLCopySchema>(source.GetName(), target.GetName());
	} else {
		result.types = {LogicalType::BIGINT};
		result.names = {"Count"};
		result.plan = BindCopyData(context, binder, source, target);
	}
	auto &properties = binder.GetStatementProperties();
	properties.return_type = StatementReturnType::NOTHING;
	properties.RegisterDBRead(source, context);
	DatabaseModificationType modification;
	modification |= DatabaseModificationType::INSERT_DATA;
	modification |= DatabaseModificationType::CREATE_CATALOG_ENTRY;
	properties.RegisterDBModify(target, context, modification);
	return result;
}

//! DuckDB only asks operator extensions to bind the statements that it fails to bind itself. It could bind some of
//! these, depending on the objects in the databases: always fail, so that all of them are handled the same way.
static void PreBindMySQLCopyDatabase(PlannerExtensionInput &input, SQLStatement &statement) {
	if (HandlesStatement(input.context, statement)) {
		throw BinderException("COPY FROM DATABASE with a MySQL database is bound by the mysql_scanner extension");
	}
}

class MySQLCopyDatabaseExtension : public OperatorExtension {
public:
	MySQLCopyDatabaseExtension() {
		Bind = BindMySQLCopyDatabase;
	}

	std::string GetName() override {
		return "mysql_copy_database";
	}

	unique_ptr<LogicalExtensionOperator> Deserialize(Deserializer &deserializer) override {
		throw NotImplementedException("Cannot deserialize COPY FROM DATABASE with a MySQL database");
	}
};

void MySQLCopyDatabase::Register(DBConfig &config) {
	PlannerExtension planner_extension;
	planner_extension.pre_bind_function = PreBindMySQLCopyDatabase;
	PlannerExtension::Register(config, std::move(planner_extension));
	OperatorExtension::Register(config, make_shared_ptr<MySQLCopyDatabaseExtension>());
}

} // namespace duckdb
