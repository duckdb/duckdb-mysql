//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/mysql_schema_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/client_context.hpp"

#include "storage/mysql_catalog_set.hpp"
#include "storage/mysql_schema_entry.hpp"

namespace duckdb {
struct CreateSchemaInfo;

class MySQLSchemaSet : public MySQLCatalogSet {
public:
	explicit MySQLSchemaSet(Catalog &catalog, vector<string> schemas_to_load);

public:
	optional_ptr<CatalogEntry> CreateSchema(ClientContext &context, MySQLTransaction &transaction,
	                                        CreateSchemaInfo &info);
	//! Whether the schema is loaded, all schemas are if no list of schemas was specified
	bool IncludesSchema(const string &name) const;

protected:
	void LoadEntries(ClientContext &context, MySQLTransaction &transaction) override;

	vector<string> schemas_to_load;
};

} // namespace duckdb
