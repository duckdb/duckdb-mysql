#include "storage/mysql_insert.hpp"

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

#include "mysql_connection.hpp"
#include "mysql_types.hpp"
#include "storage/mysql_catalog.hpp"
#include "storage/mysql_copy_database.hpp"
#include "storage/mysql_table_entry.hpp"
#include "storage/mysql_transaction.hpp"

namespace duckdb {

MySQLInsert::MySQLInsert(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
                         unordered_set<idx_t> unspecified_columns_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(&table), schema(nullptr),
      unspecified_columns(std::move(unspecified_columns_p)) {
}

MySQLInsert::MySQLInsert(PhysicalPlan &physical_plan, LogicalOperator &op, SchemaCatalogEntry &schema,
                         unique_ptr<BoundCreateTableInfo> info)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(nullptr), schema(&schema),
      info(std::move(info)) {
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class MySQLInsertGlobalState : public GlobalSinkState {
public:
	explicit MySQLInsertGlobalState(ClientContext &context, MySQLTableEntry &table,
	                                const vector<LogicalType> &varchar_types)
	    : table(table), insert_count(0) {
		varchar_chunk.Initialize(context, varchar_types);
	}

	MySQLTableEntry &table;
	DataChunk varchar_chunk;
	idx_t insert_count;
	string base_insert_query;
	string insert_values;
	//! Indexes of the input columns that are written into the VALUES list
	vector<idx_t> value_columns;
	//! Indexes of the input columns that map to MySQL generated columns, these are not written
	vector<idx_t> generated_columns;
	//! For each entry in value_columns, whether NULL values are written as DEFAULT
	vector<bool> use_default;
};

vector<string> GetInsertColumns(const MySQLInsert &insert, MySQLTableEntry &entry, MySQLInsertGlobalState &gstate) {
	vector<string> column_names;
	auto &columns = entry.GetColumns();
	// the input contains all physical columns of the table (with NULLs filled in for unspecified columns),
	// skip the unspecified columns so MySQL applies their defaults, and skip the MySQL generated columns
	// as MySQL does not allow inserting into them, NULL values of the columns with defaults are written as DEFAULT
	for (auto &col : columns.Physical()) {
		if (insert.unspecified_columns.count(col.Physical().index) > 0) {
			continue;
		}
		if (entry.IsGeneratedColumn(col.Logical())) {
			gstate.generated_columns.push_back(col.Physical().index);
		} else {
			column_names.emplace_back(col.GetName().GetIdentifierName());
			gstate.value_columns.push_back(col.Physical().index);
			gstate.use_default.push_back(!insert.copy_session && entry.HasDefaultValue(col.Logical()));
		}
	}
	return column_names;
}

string GetBaseInsertQuery(const MySQLTableEntry &table, const vector<string> &column_names) {
	string query;
	query += "INSERT INTO ";
	query += MySQLUtils::WriteIdentifier(table.schema.name.GetIdentifierName());
	query += ".";
	query += MySQLUtils::WriteIdentifier(table.name.GetIdentifierName());
	query += " ";
	if (!column_names.empty()) {
		query += "(";
		for (idx_t c = 0; c < column_names.size(); c++) {
			if (c > 0) {
				query += ", ";
			}
			query += MySQLUtils::WriteIdentifier(column_names[c]);
		}
		query += ")";
	}
	query += " VALUES ";
	return query;
}

unique_ptr<GlobalSinkState> MySQLInsert::GetGlobalSinkState(ClientContext &context) const {
	MySQLTableEntry *insert_table;
	if (!table) {
		auto &schema_ref = *schema.get_mutable();
		insert_table =
		    &schema_ref.CreateTable(schema_ref.GetCatalogTransaction(context), *info)->Cast<MySQLTableEntry>();
	} else {
		insert_table = &table.get_mutable()->Cast<MySQLTableEntry>();
	}
	auto &child_types = children[0].get().GetTypes();
	vector<LogicalType> varchar_types(child_types.size(), LogicalType::VARCHAR);
	auto result = make_uniq<MySQLInsertGlobalState>(context, *insert_table, varchar_types);
	auto insert_columns = GetInsertColumns(*this, *insert_table, *result);
	result->base_insert_query = GetBaseInsertQuery(*insert_table, insert_columns);
	if (copy_session) {
		copy_session->Begin(context, MySQLTransaction::Get(context, insert_table->catalog));
	}
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
static void MySQLCastBlob(const Vector &input, Vector &result, idx_t count) {
	static constexpr const char *HEX_TABLE = "0123456789ABCDEF";
	auto input_data = FlatVector::GetData<string_t>(input);
	auto result_data = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t r = 0; r < count; r++) {
		if (FlatVector::IsNull(input, r)) {
			FlatVector::SetNull(result, r, true);
			continue;
		}
		auto blob_data = const_data_ptr_cast(input_data[r].GetData());
		auto blob_size = input_data[r].GetSize();
		if (blob_size == 0) {
			result_data[r] = StringVector::AddString(result, "''");
			continue;
		}
		string result_blob = "0x";
		for (idx_t b = 0; b < blob_size; b++) {
			auto blob_entry = blob_data[b];
			auto byte_a = blob_entry >> 4;
			auto byte_b = blob_entry & 0x0F;
			result_blob += string(1, HEX_TABLE[byte_a]);
			result_blob += string(1, HEX_TABLE[byte_b]);
		}
		result_data[r] = StringVector::AddString(result, result_blob);
	}
}

SinkResultType MySQLInsert::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	static constexpr const idx_t INSERT_FLUSH_SIZE = 8000;

	auto &gstate = input.global_state.Cast<MySQLInsertGlobalState>();
	auto &transaction = MySQLTransaction::Get(context.client, gstate.table.catalog);
	auto &con = transaction.GetConnection(context.client);
	// cast to varchar
	D_ASSERT(chunk.ColumnCount() == gstate.varchar_chunk.ColumnCount());
	chunk.Flatten();
	gstate.varchar_chunk.Reset();
	for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
		switch (chunk.data[c].GetType().id()) {
		case LogicalTypeId::BLOB:
			MySQLCastBlob(chunk.data[c], gstate.varchar_chunk.data[c], chunk.size());
			break;
		case LogicalTypeId::TIMESTAMP_TZ: {
			Vector timestamp_vector(LogicalType::TIMESTAMP);
			timestamp_vector.Reinterpret(chunk.data[c]);
			VectorOperations::Cast(context.client, timestamp_vector, gstate.varchar_chunk.data[c], chunk.size());
			break;
		}
		default:
			VectorOperations::Cast(context.client, chunk.data[c], gstate.varchar_chunk.data[c], chunk.size());
			break;
		}
	}
	gstate.varchar_chunk.SetChildCardinality(chunk.size());
	// for each column type check if we need to add quotes or not
	vector<bool> add_quotes;
	for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
		bool add_quotes_for_type;
		switch (chunk.data[c].GetType().id()) {
		case LogicalTypeId::BOOLEAN:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::USMALLINT:
		case LogicalTypeId::UINTEGER:
		case LogicalTypeId::UBIGINT:
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
		case LogicalTypeId::BLOB:
			add_quotes_for_type = false;
			break;
		default:
			add_quotes_for_type = true;
			break;
		}
		add_quotes.push_back(add_quotes_for_type);
	}

	// values for generated columns can only be NULL (i.e. the column was not specified)
	for (auto c : gstate.generated_columns) {
		for (idx_t r = 0; r < chunk.size(); r++) {
			if (!FlatVector::IsNull(chunk.data[c], r)) {
				auto &col = gstate.table.GetColumns().GetColumn(PhysicalIndex(c));
				throw InvalidInputException("Cannot insert into a generated column \"%s\"",
				                            col.GetName().GetIdentifierName());
			}
		}
	}

	// generate INSERT INTO statements
	for (idx_t r = 0; r < chunk.size(); r++) {
		if (!gstate.insert_values.empty()) {
			gstate.insert_values += ", ";
		}
		gstate.insert_values += "(";
		for (idx_t i = 0; i < gstate.value_columns.size(); i++) {
			auto c = gstate.value_columns[i];
			if (i > 0) {
				gstate.insert_values += ", ";
			}
			if (FlatVector::IsNull(gstate.varchar_chunk.data[c], r)) {
				gstate.insert_values += gstate.use_default[i] ? "DEFAULT" : "NULL";
			} else {
				auto data = FlatVector::GetDataMutable<string_t>(gstate.varchar_chunk.data[c]);
				if (add_quotes[c]) {
					gstate.insert_values += MySQLUtils::WriteLiteral(data[r].GetString());
				} else {
					gstate.insert_values += data[r].GetString();
				}
			}
		}
		gstate.insert_values += ")";
		if (gstate.insert_values.size() >= INSERT_FLUSH_SIZE) {
			// perform the actual insert
			con.Execute(context.client, gstate.base_insert_query + gstate.insert_values);
			// reset the to-be-inserted values
			gstate.insert_values = string();
		}
	}
	gstate.insert_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType MySQLInsert::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                       OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<MySQLInsertGlobalState>();
	if (!gstate.insert_values.empty()) {
		// perform the final insert
		auto &transaction = MySQLTransaction::Get(context, gstate.table.catalog);
		auto &con = transaction.GetConnection(context);
		con.Execute(context, gstate.base_insert_query + gstate.insert_values);
	}
	if (copy_session) {
		copy_session->End(context, MySQLTransaction::Get(context, gstate.table.catalog));
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType MySQLInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                              OperatorSourceInput &input) const {
	auto &insert_gstate = sink_state->Cast<MySQLInsertGlobalState>();
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(insert_gstate.insert_count));

	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string MySQLInsert::GetName() const {
	return table ? "MYSQL_INSERT" : "MYSQL_CREATE_TABLE_AS";
}

InsertionOrderPreservingMap<string> MySQLInsert::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = table ? table->name.GetIdentifierName() : info->Base().GetTableName().GetIdentifierName();
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &AddCastToMySQLTypes(ClientContext &context, PhysicalPlanGenerator &planner, PhysicalOperator &plan) {
	// check if we need to cast anything
	bool require_cast = false;
	MySQLTypeConfig type_config(context);
	auto &child_types = plan.GetTypes();
	for (auto &type : child_types) {
		auto mysql_type = MySQLTypes::ToMySQLType(type_config, type);
		if (mysql_type != type) {
			require_cast = true;
			break;
		}
	}
	if (!require_cast) {
		return plan;
	}

	vector<LogicalType> mysql_types;
	vector<unique_ptr<Expression>> select_list;
	for (idx_t i = 0; i < child_types.size(); i++) {
		auto &type = child_types[i];
		unique_ptr<Expression> expr;
		expr = make_uniq<BoundReferenceExpression>(type, i);

		auto mysql_type = MySQLTypes::ToMySQLType(type_config, type);
		if (mysql_type != type) {
			// add a cast
			expr = BoundCastExpression::AddCastToType(context, std::move(expr), mysql_type);
		}
		mysql_types.push_back(std::move(mysql_type));
		select_list.push_back(std::move(expr));
	}
	// we need to cast: add casts
	auto &proj =
	    planner.Make<PhysicalProjection>(std::move(mysql_types), std::move(select_list), plan.estimated_cardinality);
	proj.children.push_back(plan);
	return proj;
}

PhysicalOperator &MySQLCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                           optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for insertion into MySQL table");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw BinderException("ON CONFLICT clause not yet supported for insertion into MySQL table");
	}

	if (!plan) {
		throw InternalException("MySQLCatalog::PlanInsert: insert without a child plan");
	}
	MySQLCatalog::MaterializeMySQLScans(*plan);
	auto copy_insert = dynamic_cast<LogicalMySQLCopyInsert *>(&op);
	if (copy_insert) {
		// the input is already cast
		auto &insert = planner.Make<MySQLInsert>(op, op.table, copy_insert->unspecified_columns);
		insert.Cast<MySQLInsert>().copy_session = copy_insert->copy_session;
		insert.children.push_back(*plan);
		return insert;
	}
	// the binder moves the default expressions of the columns not specified in the INSERT into the input projection
	unordered_set<idx_t> unspecified_columns;
	for (auto &col : op.table.GetColumns().Physical()) {
		auto storage_idx = col.StorageOid();
		if (storage_idx < op.bound_defaults.size() && !op.bound_defaults[storage_idx]) {
			unspecified_columns.insert(col.Physical().index);
		}
	}
	auto &inner_plan = AddCastToMySQLTypes(context, planner, *plan);
	auto &insert = planner.Make<MySQLInsert>(op, op.table, std::move(unspecified_columns));
	insert.children.push_back(inner_plan);
	return insert;
}

PhysicalOperator &MySQLCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                  LogicalCreateTable &op, PhysicalOperator &plan) {
	MySQLCatalog::MaterializeMySQLScans(plan);
	auto &inner_plan = AddCastToMySQLTypes(context, planner, plan);
	auto &insert = planner.Make<MySQLInsert>(op, op.schema, std::move(op.info));
	insert.children.push_back(inner_plan);
	return insert;
}

} // namespace duckdb
