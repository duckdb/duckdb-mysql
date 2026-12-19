#include "storage/mysql_catalog.hpp"

#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/storage/database_size.hpp"

#include "mysql_connection.hpp"
#include "mysql_scanner.hpp"
#include "mysql_sql_writer.hpp"
#include "mysql_utils.hpp"
#include "storage/mysql_schema_entry.hpp"
#include "storage/mysql_transaction.hpp"

namespace duckdb {

MySQLCatalog::MySQLCatalog(AttachedDatabase &db_p, string connection_string_p, string attach_path_p,
                           AccessMode access_mode, vector<string> schemas_to_load,
                           shared_ptr<MySQLConnectionPool> pool_p, bool remote_pushdown_enabled_p)
    : Catalog(db_p), catalog_name(db_p.GetName()), connection_string(std::move(connection_string_p)),
      attach_path(std::move(attach_path_p)), access_mode(access_mode), schemas(*this, schemas_to_load),
      connection_pool(std::move(pool_p)), remote_pushdown_enabled(std::move(remote_pushdown_enabled_p)),
      connect_sessions(std::make_shared<dbconnector::connect::ConnectSessions<MySQLConnection>>(
          *connection_pool, "mysql_connect_session")) {
	MySQLConnectionParameters connection_params;
	unordered_set<string> unused;
	std::tie(connection_params, unused) = MySQLUtils::ParseConnectionParameters(connection_string);
	default_schema = schemas_to_load.size() > 0 ? schemas_to_load[0] : connection_params.db;
	connection_database = connection_params.db;

	auto pooled = connection_pool->ForceAcquire();
	auto server_info = pooled->GetServerInfo();
	auto version = MySQLVersion::Parse(server_info);
	this->capabilities = MySQLCapabilities(std::move(version));
}

MySQLCatalog::~MySQLCatalog() = default;

optional<Identifier> MySQLCatalog::GetDefaultSchema() const {
	if (default_schema.empty() || default_schema != connection_database) {
		// "main" is mapped to the default schema in LookupSchema
		return Identifier(DEFAULT_SCHEMA);
	}
	return Identifier(default_schema);
}

bool MySQLCatalog::SupportsPushdown(const QueryNode &node) {
	switch (node.type) {
	case QueryNodeType::UPDATE_QUERY_NODE:
	case QueryNodeType::DELETE_QUERY_NODE:
		// there is no local fallback for UPDATE and DELETE, so they are pushed down regardless of the setting
		break;
	default:
		if (!remote_pushdown_enabled) {
			return false;
		}
		break;
	}
	if (!Settings::Get<DefaultCollationSetting>(GetDatabase()).empty()) {
		// DuckDB compares strings with the default collation, while MySQL uses the collation of the columns
		// and the binary collation of the string literals - only the global setting can be checked here,
		// the session setting is checked in RemoteExecute
		return false;
	}
	return capabilities.SupportsPushdown(node);
}

string EscapeConnectionString(const string &input) {
	string result = "\"";
	for (auto c : input) {
		if (c == '\\') {
			result += "\\\\";
		} else if (c == '"') {
			result += "\\\"";
		} else {
			result += c;
		}
	}
	result += "\"";
	return result;
}

string AddConnectionOption(const KeyValueSecret &kv_secret, const string &name,
                           const unordered_set<string> &existing_params) {
	if (existing_params.find(name) != existing_params.end()) {
		// option already provided in connection string
		return string();
	}
	Value input_val = kv_secret.TryGetValue(Identifier(name));
	if (input_val.IsNull()) {
		// not provided
		return string();
	}
	string result;
	result += name;
	result += "=";
	result += EscapeConnectionString(input_val.ToString());
	result += " ";
	return result;
}

unique_ptr<SecretEntry> GetSecret(ClientContext &context, const string &secret_name) {
	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	// the temporary and the local_file storage first, as before: a name in both still means the temporary one
	auto secret_entry = secret_manager.GetSecretByName(transaction, secret_name, "memory");
	if (secret_entry) {
		return secret_entry;
	}
	secret_entry = secret_manager.GetSecretByName(transaction, secret_name, "local_file");
	if (secret_entry) {
		return secret_entry;
	}
	// then every other registered storage, such as one an extension registers
	return secret_manager.GetSecretByName(transaction, secret_name);
}

struct URIToken {
	string value;
	char delimiter;
};

string UnescapePercentage(const string &input, idx_t start, idx_t end) {
	// url escapes encoded as [ESC][RESULT]
	auto url_escapes = "20 3C<3E>23#25%2B+7B{7D}7C|5C\\5E^7E~5B[5D]60`3B;2F/3F?3A:40@3D=26&24$21!2A*27'22\"28(29)2C,";

	string result;
	for (idx_t i = start; i < end; i++) {
		if (i + 2 < end && input[i] == '%') {
			// find the escape code
			char first_char = StringUtil::CharacterToUpper(input[i + 1]);
			char second_char = StringUtil::CharacterToUpper(input[i + 2]);
			char escape_result = '\0';
			for (idx_t esc_pos = 0; url_escapes[esc_pos]; esc_pos += 3) {
				if (first_char == url_escapes[esc_pos] && second_char == url_escapes[esc_pos + 1]) {
					// found the correct escape
					escape_result = url_escapes[esc_pos + 2];
					break;
				}
			}
			if (escape_result != '\0') {
				// found the escape - skip forward
				result += escape_result;
				i += 2;
				continue;
			}
			// escape not found - just put the % in as normal
		}
		result += input[i];
	}
	return result;
}

vector<URIToken> ParseURITokens(const string &dsn, idx_t start) {
	vector<URIToken> result;
	for (idx_t pos = start; pos < dsn.size(); pos++) {
		switch (dsn[pos]) {
		case ':':
		case '@':
		case '/':
		case '?':
		case '=':
		case '&': {
			// found a delimiter
			URIToken token;
			token.value = UnescapePercentage(dsn, start, pos);
			token.delimiter = dsn[pos];
			start = pos + 1;
			result.push_back(std::move(token));
			break;
		}
		default:
			// include in token
			break;
		}
	}
	URIToken token;
	token.value = UnescapePercentage(dsn, start, dsn.size());
	token.delimiter = '\0';
	result.push_back(std::move(token));
	return result;
}

struct URIValue {
	URIValue(string name_p, string value_p) : name(std::move(name_p)), value(std::move(value_p)) {
	}

	string name;
	string value;
};

vector<string> GetAttributeNames(const vector<URIToken> &tokens, idx_t token_count, ErrorData &error) {
	// [scheme://][user[:[password]]@]host[:port][/schema][?attribute1=value1&attribute2=value2...
	vector<string> result;
	if (token_count == 1) {
		// only one token - always the host
		result.emplace_back("host");
		return result;
	}
	idx_t current_pos = 0;
	if (tokens[0].delimiter == '@') {
		// user@...
		result.emplace_back("user");
		result.emplace_back("host");
		current_pos = 1;
	} else if (tokens[1].delimiter == '@') {
		// user:password@
		if (tokens[0].delimiter != ':') {
			error = ParserException("Invalid URI string - expected user:password");
			return result;
		}
		D_ASSERT(token_count > 2);
		result.emplace_back("user");
		result.emplace_back("passwd");
		result.emplace_back("host");
		current_pos = 2;
	} else {
		// neither user nor password - this MUST be the host
		result.emplace_back("host");
		current_pos = 0;
	}
	if (current_pos + 1 == token_count) {
		// we have parsed the entire string (until the attributes)
		return result;
	}
	// we are at host_pos
	if (tokens[current_pos].delimiter == ':') {
		// host:port
		result.emplace_back("port");
		current_pos++;
		if (current_pos + 1 == token_count) {
			return result;
		}
		// we still have a "/schema"
		if (tokens[current_pos].delimiter != '/') {
			error = ParserException("Invalid URI string - expected host:port/schema");
		}
		result.emplace_back("db");
		current_pos++;
	} else if (tokens[current_pos].delimiter == '/') {
		// host/schema
		result.emplace_back("db");
		current_pos++;
	} else {
		error = ParserException("Invalid URI string - expected host:port or host/schema");
	}
	if (current_pos + 1 != token_count) {
		error = ParserException("Invalid URI string - expected ? after "
		                        "[user[:[password]]@]host[:port][/schema]");
	}
	return result;
}

void ParseMainAttributes(const vector<URIToken> &tokens, idx_t token_count, vector<URIValue> &result,
                         ErrorData &error) {
	auto attribute_names = GetAttributeNames(tokens, token_count, error);
	if (error.HasError()) {
		return;
	}
	D_ASSERT(attribute_names.size() == token_count);
	for (idx_t i = 0; i < token_count; i++) {
		result.emplace_back(attribute_names[i], tokens[i].value);
	}
}

void ParseAttributes(const vector<URIToken> &tokens, idx_t attribute_start, vector<URIValue> &result) {
	unordered_map<string, string> uri_attribute_map;
	uri_attribute_map["socket"] = "socket";
	uri_attribute_map["compression"] = "compression";
	uri_attribute_map["ssl-mode"] = "ssl_mode";
	uri_attribute_map["ssl-ca"] = "ssl_ca";
	uri_attribute_map["ssl-capath"] = "ssl_capath";
	uri_attribute_map["ssl-cert"] = "ssl_cert";
	uri_attribute_map["ssl-cipher"] = "ssl_cipher";
	uri_attribute_map["ssl-crl"] = "ssl_crl";
	uri_attribute_map["ssl-crlpath"] = "ssl_crlpath";
	uri_attribute_map["ssl-key"] = "ssl_key";
	uri_attribute_map["connect-timeout"] = "connect_timeout";

	// parse key=value attributes
	for (idx_t i = attribute_start; i < tokens.size(); i += 2) {
		// check if the format is correct
		if (i + 1 >= tokens.size() || tokens[i].delimiter != '=') {
			throw ParserException("Invalid URI string - expected attribute=value pairs after ?");
		}
		if (tokens[i + 1].delimiter != '\0' && tokens[i + 1].delimiter != '&') {
			throw ParserException("Invalid URI string - attribute=value pairs must be separated by &");
		}
		auto entry = uri_attribute_map.find(tokens[i].value);
		if (entry == uri_attribute_map.end()) {
			string supported_options;
			for (auto &entry : uri_attribute_map) {
				if (!supported_options.empty()) {
					supported_options += ", ";
				}
				supported_options += entry.first;
			}
			throw ParserException("Invalid URI string - unsupported attribute "
			                      "\"%s\"\nSupported options: %s",
			                      tokens[i].value, supported_options);
		}
		result.emplace_back(entry->second, tokens[i + 1].value);
	}
}

vector<URIValue> ExtractURIValues(const vector<URIToken> &tokens, ErrorData &error) {
	// [scheme://][user[:[password]]@]host[:port][/schema][?attribute1=value1&attribute2=value2...
	vector<URIValue> result;

	if (tokens.empty()) {
		return result;
	}

	// If we only have one empty token with no delimiter, don't treat it as a host
	if (tokens.size() == 1 && tokens[0].value.empty() && tokens[0].delimiter == '\0') {
		return result;
	}

	// figure out how many "non-attribute" tokens we have
	idx_t attribute_start = tokens.size();
	for (idx_t i = 0; i < tokens.size(); i++) {
		if (tokens[i].delimiter == '?') {
			// found a question-mark - this is a token
			attribute_start = i + 1;
			break;
		}
	}

	// parse the main attributes in the string
	ParseMainAttributes(tokens, attribute_start, result, error);
	// parse key-value attributes
	ParseAttributes(tokens, attribute_start, result);

	return result;
}

bool TryConvertURIInternal(const string &dsn, idx_t start_pos, string &connection_string, ErrorData &error) {
	// parse tokens from the string
	auto tokens = ParseURITokens(dsn, start_pos);

	auto values = ExtractURIValues(tokens, error);
	if (error.HasError()) {
		return false;
	}

	unordered_set<string> added_params;

	for (auto &val : values) {
		// Skip duplicate parameters
		if (added_params.find(val.name) != added_params.end()) {
			continue;
		}

		added_params.insert(val.name);

		if (!connection_string.empty()) {
			connection_string += " ";
		}
		connection_string += val.name;
		connection_string += "=";
		connection_string += EscapeConnectionString(val.value);
	}

	return true;
}

void TryConvertURI(string &dsn) {
	// Skip empty strings
	if (dsn.empty()) {
		return;
	}

	// [scheme://][user[:[password]]@]host[:port][/schema][?attribute1=value1&attribute2=value2...
	idx_t start_pos = 0;
	// skip the past the scheme (either mysql:// or mysqlx://)
	if (StringUtil::StartsWith(dsn, "mysql://")) {
		start_pos = 8;
	} else if (StringUtil::StartsWith(dsn, "mysqlx://")) {
		start_pos = 9;
	}

	// try to convert this as a URI
	string connection_string;
	ErrorData error;
	if (TryConvertURIInternal(dsn, start_pos, connection_string, error)) {
		// success! this is a URI
		dsn = std::move(connection_string);
		return;
	}

	// not a URI
	if (start_pos > 0) {
		// but it started with mysql:// or mysqlx:// - throw an error
		error.Throw();
	}
}

string MySQLCatalog::GetConnectionString(ClientContext &context, const string &attach_path, string secret_name) {
	// if no secret is specified we default to the unnamed mysql secret, if it
	// exists
	bool explicit_secret = !secret_name.empty();
	if (!explicit_secret) {
		// look up settings from the default unnamed mysql secret if none is
		// provided
		secret_name = "__default_mysql";
	}

	auto secret_entry = GetSecret(context, secret_name);
	string connection_string = attach_path;
	StringUtil::Trim(connection_string);

	// if the connection string is a URI, try and convert it
	TryConvertURI(connection_string);

	if (secret_entry) {
		// secret found - read data
		const auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);

		// Parse the original connection string to find which parameters are already
		// set
		MySQLConnectionParameters unused;
		unordered_set<string> existing_params;
		std::tie(unused, existing_params) = MySQLUtils::ParseConnectionParameters(connection_string);

		// Build a new connection string with parameters from the secret that don't
		// already exist in the original connection string
		string new_connection_info;

		new_connection_info += AddConnectionOption(kv_secret, "user", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "password", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "host", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "port", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "database", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "socket", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "ssl_mode", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "ssl_ca", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "ssl_capath", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "ssl_cert", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "ssl_cipher", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "ssl_crl", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "ssl_crlpath", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "ssl_key", existing_params);
		new_connection_info += AddConnectionOption(kv_secret, "connect_timeout", existing_params);

		// Combine the parameters, putting secret parameters first
		if (!new_connection_info.empty()) {
			if (!connection_string.empty()) {
				// Only add a space if both parts are non-empty
				connection_string = new_connection_info + " " + connection_string;
			} else {
				connection_string = new_connection_info;
			}
		}
	} else if (explicit_secret) {
		// secret not found and one was explicitly provided - throw an error
		throw BinderException("Secret with name \"%s\" not found", secret_name);
	}
	return connection_string;
}

void MySQLCatalog::Initialize(bool load_builtin) {
}

optional_ptr<CatalogEntry> MySQLCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	auto &mysql_transaction = MySQLTransaction::Get(transaction.GetContext(), *this);
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		DropInfo try_drop;
		try_drop.type = CatalogType::SCHEMA_ENTRY;
		try_drop.SetName(info.GetQualifiedName().Schema());
		try_drop.if_not_found = OnEntryNotFound::RETURN_NULL;
		try_drop.cascade = false;
		schemas.DropEntry(transaction.GetContext(), mysql_transaction, try_drop);
	}
	return schemas.CreateSchema(transaction.GetContext(), mysql_transaction, info);
}

void MySQLCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	auto &mysql_transaction = MySQLTransaction::Get(context, *this);
	return schemas.DropEntry(context, mysql_transaction, info);
}

void MySQLCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	auto &mysql_transaction = MySQLTransaction::Get(context, *this);
	schemas.Scan(context, mysql_transaction, [&](CatalogEntry &schema) { callback(schema.Cast<MySQLSchemaEntry>()); });
}

optional_ptr<SchemaCatalogEntry> MySQLCatalog::LookupSchema(CatalogTransaction transaction,
                                                            const EntryLookupInfo &schema_lookup,
                                                            OnEntryNotFound if_not_found) {
	auto schema_name = schema_lookup.GetEntryName();
	if (schema_name == DEFAULT_SCHEMA) {
		if (default_schema.empty()) {
			throw InvalidInputException("Attempting to fetch the default schema - but no database was "
			                            "provided in the connection string");
		}
		schema_name = default_schema;
	}
	auto &mysql_transaction = MySQLTransaction::Get(transaction.GetContext(), *this);
	auto entry = schemas.GetEntry(transaction.GetContext(), mysql_transaction, schema_name);
	if (!entry && if_not_found != OnEntryNotFound::RETURN_NULL) {
		throw BinderException("Schema with name \"%s\" not found", schema_name);
	}
	return reinterpret_cast<SchemaCatalogEntry *>(entry.get());
}

bool MySQLCatalog::InMemory() {
	return false;
}

string MySQLCatalog::GetDBPath() {
	return attach_path;
}

void MySQLCatalog::MaterializeMySQLScans(PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		auto &table_scan = op.Cast<PhysicalTableScan>();
		auto &function_name = table_scan.function.GetName().GetIdentifierName();
		if (MySQLCatalog::IsMySQLScan(function_name)) {
			auto &bind_data = table_scan.bind_data.write().Cast<MySQLBindData>();
			bind_data.optimizer_streaming = MySQLResultStreaming::FORCE_MATERIALIZATION;
		} else if (MySQLCatalog::IsMySQLQuery(function_name)) {
			auto &bind_data = table_scan.bind_data.write().Cast<MySQLQueryBindData>();
			bind_data.optimizer_streaming = MySQLResultStreaming::FORCE_MATERIALIZATION;
		}
	}
	for (auto &child : op.children) {
		MaterializeMySQLScans(child);
	}
}

bool MySQLCatalog::IsMySQLScan(const string &name) {
	return name == "mysql_scan";
}

bool MySQLCatalog::IsMySQLQuery(const string &name) {
	return name == "mysql_query";
}

DatabaseSize MySQLCatalog::GetDatabaseSize(ClientContext &context) {
	if (default_schema.empty()) {
		throw InvalidInputException("Attempting to fetch the database size - but no database was provided "
		                            "in the connection string");
	}
	auto &postgres_transaction = MySQLTransaction::Get(context, *this);
	auto query = StringUtil::Replace(R"(
SELECT SUM(data_length + index_length)
FROM information_schema.tables
WHERE table_schema = ${SCHEMA_NAME};
)",
	                                 "${SCHEMA_NAME}", MySQLUtils::WriteLiteral(default_schema));
	auto result = postgres_transaction.GetConnection(context).Query(context, query);
	DatabaseSize size;
	size.free_blocks = 0;
	size.total_blocks = 0;
	size.used_blocks = 0;
	size.wal_size = 0;
	size.block_size = 0;
	if (!result->Next()) {
		throw InternalException("MySQLCatalog::GetDatabaseSize - No row returned!?");
	}
	size.bytes = result->IsNull(0) ? 0 : result->GetInt64(0);
	return size;
}

static bool MySQLIsDML(const QueryNode &node) {
	switch (node.type) {
	case QueryNodeType::UPDATE_QUERY_NODE:
	case QueryNodeType::DELETE_QUERY_NODE:
	case QueryNodeType::INSERT_QUERY_NODE:
	case QueryNodeType::MERGE_QUERY_NODE:
		return true;
	default:
		return false;
	}
}

static unique_ptr<ParsedExpression> MySQLModifiesDatabaseArg(bool modifies_database) {
	// let DuckDB check that the transaction can read from / write to the database
	return make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
	                                       make_uniq<ColumnRefExpression>("modifies_database"),
	                                       ConstantExpression::Boolean(modifies_database));
}

unique_ptr<TableRef> MySQLCatalog::RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) {
	if (!Settings::Get<DefaultCollationSetting>(context).empty()) {
		throw BinderException("The query cannot be executed in MySQL when the default_collation setting is set only "
		                      "in the session, set it globally (SET GLOBAL default_collation = ...) to execute "
		                      "the query in DuckDB, or ATTACH the database with mysql_enable_remote_pushdown "
		                      "disabled");
	}
	// serialize the query node into MySQL-compatible SQL (identifier quoting, type / function
	// remapping, explicit NULL ordering, ...)
	vector<string> statements = MySQLSQLWriter::ToStatements(context, capabilities.GetVersion(), *this, *node);
	vector<unique_ptr<ParsedExpression>> extra_args;
	extra_args.push_back(MySQLModifiesDatabaseArg(MySQLIsDML(*node)));
	return RemoteExecuteInternal(context, std::move(statements), std::move(extra_args));
}

unique_ptr<TableRef> MySQLCatalog::RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement) {
	vector<string> statements = MySQLSQLWriter::ToStatements(context, capabilities.GetVersion(), *statement);
	vector<unique_ptr<ParsedExpression>> extra_args;
	extra_args.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
	                                                     make_uniq<ColumnRefExpression>("clear_catalog_cache"),
	                                                     ConstantExpression::Boolean(true)));
	extra_args.push_back(MySQLModifiesDatabaseArg(true));
	return RemoteExecuteInternal(context, std::move(statements), std::move(extra_args));
}

uint64_t MySQLCatalog::GetConnectSessionConnection(ClientContext &context) {
	return connect_sessions->GetConnection(context, GetAttached(), [this](ClientContext &client) {
		// like mysql_pin_connection, the session does not wait for a free slot in the pool
		auto connection = connection_pool->ForceAcquire();
		try {
			auto &conn = connection.GetConnection();
			// the session is not run in a MySQLTransaction, which initializes the connections it acquires
			conn.Initialize(client, MySQLTransaction::GetConnectionInitOptions(client.GetContext()));
			if (access_mode == AccessMode::READ_ONLY) {
				// the statements of the session used to run in read-only transactions - keep the transactions of
				// the session read-only, including the autocommit statements (resetting the connection, when it is
				// returned to the pool, resets this)
				conn.Execute(client, "SET SESSION TRANSACTION READ ONLY");
			}
		} catch (...) {
			connection.Invalidate();
			throw;
		}
		return connection;
	});
}

unique_ptr<TableRef> MySQLCatalog::RemoteExecute(ClientContext &context, const string &sql) {
	// the statements issued while CONNECT-ed run on the connection of the CONNECT session as written, outside of the
	// transaction DuckDB runs them in - the client controls the transactions of the session
	auto connection_id = GetConnectSessionConnection(context);
	vector<string> statements;
	statements.push_back(sql);
	vector<unique_ptr<ParsedExpression>> extra_args;
	extra_args.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
	                                                     make_uniq<ColumnRefExpression>("connection"),
	                                                     ConstantExpression::FromValue(Value::UBIGINT(connection_id))));
	if (MySQLUtils::IsTransactionControl(sql)) {
		// MySQL cannot prepare them - run them with the text protocol
		extra_args.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
		                                                     make_uniq<ColumnRefExpression>("prepare"),
		                                                     ConstantExpression::Boolean(false)));
	}
	return RemoteExecuteInternal(context, std::move(statements), std::move(extra_args));
}

unique_ptr<TableRef> MySQLCatalog::RemoteExecuteInternal(ClientContext &context, vector<string> statements,
                                                         vector<unique_ptr<ParsedExpression>> extra_args) {
	if (statements.size() == 0) {
		throw InvalidInputException("Specified statements list must be not empty");
	}
	string query = statements.back();
	statements.pop_back();

	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(GetName().GetIdentifierName()));
	args.push_back(ConstantExpression::String(query));
	args.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
	                                               make_uniq<ColumnRefExpression>("suppress_dml_output"),
	                                               ConstantExpression::Boolean(true)));
	vector<Value> preliminary_query_values;
	for (const string &statement : statements) {
		preliminary_query_values.push_back(Value(statement));
	}
	args.push_back(make_uniq<ComparisonExpression>(
	    ExpressionType::COMPARE_EQUAL, make_uniq<ColumnRefExpression>("preliminary_queries"),
	    ConstantExpression::FromValue(Value::LIST(LogicalType::VARCHAR, std::move(preliminary_query_values)))));

	for (unique_ptr<ParsedExpression> &arg : extra_args) {
		args.push_back(std::move(arg));
	}

	unique_ptr<TableFunctionRef> func_ref = make_uniq<TableFunctionRef>();
	func_ref->function = make_uniq<FunctionExpression>("mysql_query", std::move(args));
	return func_ref;
}

void MySQLCatalog::ClearCache() {
	schemas.ClearEntries();
}

MySQLConnectionPool &MySQLCatalog::GetConnectionPool() {
	return *connection_pool;
}

shared_ptr<MySQLConnectionPool> MySQLCatalog::GetConnectionPoolPtr() {
	return connection_pool;
}

dbconnector::attached::AttachedCatalog MySQLCatalog::Lookup(ClientContext &ctx, const Identifier &name) {
	using namespace dbconnector::attached;

	AttachedCatalog attached_catalog = AttachedCatalog::Lookup(ctx, "mysql", name);
	if (!attached_catalog) {
		throw InvalidInputException("Attached MySQL database not found in the specified client session, name: %s",
		                            name);
	}
	return attached_catalog;
}

} // namespace duckdb
