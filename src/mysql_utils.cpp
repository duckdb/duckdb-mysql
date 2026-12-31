#include "mysql_utils.hpp"

#include <tuple>

#include "duckdb.hpp"
#include "duckdb/common/string_util.hpp"

#include "dbconnector/query/query_writer.hpp"

namespace duckdb {

mutex MySQLUtils::libmariadb_races_lock;
bool MySQLUtils::real_connect_succeeded_at_least_once = false;

static bool ParseValue(const string &dsn, idx_t &pos, string &result) {
	// skip leading spaces
	while (pos < dsn.size() && StringUtil::CharacterIsSpace(dsn[pos])) {
		pos++;
	}
	if (pos >= dsn.size()) {
		return false;
	}
	// check if we are parsing a quoted value or not
	if (dsn[pos] == '"') {
		pos++;
		// scan until we find another quote
		bool found_quote = false;
		for (; pos < dsn.size(); pos++) {
			if (dsn[pos] == '"') {
				found_quote = true;
				pos++;
				break;
			}
			if (dsn[pos] == '\\') {
				// backslash escapes the backslash or double-quote
				if (pos + 1 >= dsn.size()) {
					throw InvalidInputException("Invalid dsn \"%s\" - backslash at end of dsn", dsn);
				}
				if (dsn[pos + 1] != '\\' && dsn[pos + 1] != '"') {
					throw InvalidInputException("Invalid dsn \"%s\" - backslash can only escape \\ or \"", dsn);
				}
				result += dsn[pos + 1];
				pos++;
			} else {
				result += dsn[pos];
			}
		}
		if (!found_quote) {
			throw InvalidInputException("Invalid dsn \"%s\" - unterminated quote", dsn);
		}
	} else {
		// unquoted value, continue until space, equality sign or end of string
		for (; pos < dsn.size(); pos++) {
			if (dsn[pos] == '=') {
				break;
			}
			if (StringUtil::CharacterIsSpace(dsn[pos])) {
				break;
			}
			result += dsn[pos];
		}
	}
	return true;
}

static bool ParseBoolValue(const string &value) {
	return value != "0" && !StringUtil::CIEquals(value, "false");
}

bool ReadOptionFromEnv(const char *env, string &result) {
	auto res = std::getenv(env);
	if (!res) {
		return false;
	}
	result = res;
	return true;
}

uint32_t ParsePort(const string &value) {
	constexpr const static int PORT_MIN = 0;
	constexpr const static int PORT_MAX = 65535;
	int port_val = std::stoi(value);
	if (port_val < PORT_MIN || port_val > PORT_MAX) {
		throw InvalidInputException("Invalid port %d - port must be between %d and %d", port_val, PORT_MIN, PORT_MAX);
	}
	return uint32_t(port_val);
}

std::tuple<MySQLConnectionParameters, unordered_set<string>> MySQLUtils::ParseConnectionParameters(const string &dsn) {
	MySQLConnectionParameters result;

	unordered_set<string> set_options;
	// parse options
	idx_t pos = 0;
	while (pos < dsn.size()) {
		string key;
		string value;
		if (!ParseValue(dsn, pos, key)) {
			break;
		}
		if (pos >= dsn.size() || dsn[pos] != '=') {
			throw InvalidInputException("Invalid dsn \"%s\" - expected key=value pairs separated by spaces", dsn);
		}
		pos++;
		if (!ParseValue(dsn, pos, value)) {
			throw InvalidInputException("Invalid dsn \"%s\" - expected key=value pairs separated by spaces", dsn);
		}
		key = StringUtil::Lower(key);

		if (set_options.find(key) != set_options.end()) {
			throw InvalidInputException("Duplicate '%s' parameter in connection string. Each parameter "
			                            "should only be specified once.",
			                            key);
		}

		// Handle duplicate options (except for aliased options like passwd/password
		// which map to the same option)
		if (key == "host") {
			set_options.insert("host");
			result.host = value;
		} else if (key == "user") {
			set_options.insert("user");
			result.user = value;
		} else if (key == "passwd" || key == "password") {
			set_options.insert("password");
			result.passwd = value;
		} else if (key == "db" || key == "database") {
			set_options.insert("database");
			result.db = value;
		} else if (key == "port") {
			set_options.insert("port");
			result.port = ParsePort(value);
		} else if (key == "socket" || key == "unix_socket") {
			set_options.insert("socket");
			result.unix_socket = value;
		} else if (key == "compress") {
			set_options.insert("compress");
			if (ParseBoolValue(value)) {
				result.client_flag |= CLIENT_COMPRESS;
			} else {
				result.client_flag &= ~CLIENT_COMPRESS;
			}
		} else if (key == "compression") {
			set_options.insert("compress");
			auto val = StringUtil::Lower(value);
			if (val == "required") {
				result.client_flag |= CLIENT_COMPRESS;
			} else if (val == "disabled") {
				result.client_flag &= ~CLIENT_COMPRESS;
			} else if (val == "preferred") {
				// nop
			} else {
				throw InvalidInputException("Invalid dsn - compression mode must be either "
				                            "disabled/required/preferred - got %s",
				                            value);
			}
		} else if (key == "ssl_mode") {
			set_options.insert("ssl_mode");
			auto val = StringUtil::Lower(value);
			if (val == "disabled") {
				result.ssl_mode = SSL_MODE_DISABLED;
			} else if (val == "required") {
				result.ssl_mode = SSL_MODE_REQUIRED;
			} else if (val == "verify_ca") {
				result.ssl_mode = SSL_MODE_VERIFY_CA;
			} else if (val == "verify_identity") {
				result.ssl_mode = SSL_MODE_VERIFY_IDENTITY;
			} else if (val == "preferred") {
				result.ssl_mode = SSL_MODE_PREFERRED;
			} else {
				throw InvalidInputException("Invalid dsn - ssl mode must be either "
				                            "disabled, required, verify_ca, "
				                            "verify_identity or preferred - got %s",
				                            value);
			}
		} else if (key == "ssl_ca") {
			set_options.insert("ssl_ca");
			result.ssl_ca = value;
		} else if (key == "ssl_capath") {
			set_options.insert("ssl_capath");
			result.ssl_ca_path = value;
		} else if (key == "ssl_cert") {
			set_options.insert("ssl_cert");
			result.ssl_cert = value;
		} else if (key == "ssl_cipher") {
			set_options.insert("ssl_cipher");
			result.ssl_cipher = value;
		} else if (key == "ssl_crl") {
			set_options.insert("ssl_crl");
			result.ssl_crl = value;
		} else if (key == "ssl_crlpath") {
			set_options.insert("ssl_crlpath");
			result.ssl_crl_path = value;
		} else if (key == "ssl_key") {
			set_options.insert("ssl_key");
			result.ssl_key = value;
		} else if (key == "connect_timeout") {
			set_options.insert("connect_timeout");
			result.connect_timeout = static_cast<uint32_t>(std::stoul(value));
		} else {
			throw InvalidInputException("Unrecognized configuration parameter \"%s\" "
			                            "- expected options are host, "
			                            "user, passwd, db, port, socket, connect_timeout",
			                            key);
		}
	}
	// read options that are not set from environment variables
	if (set_options.find("host") == set_options.end()) {
		ReadOptionFromEnv("MYSQL_HOST", result.host);
	}
	if (set_options.find("password") == set_options.end()) {
		ReadOptionFromEnv("MYSQL_PWD", result.passwd);
	}
	if (set_options.find("user") == set_options.end()) {
		ReadOptionFromEnv("MYSQL_USER", result.user);
	}
	if (set_options.find("database") == set_options.end()) {
		ReadOptionFromEnv("MYSQL_DATABASE", result.db);
	}
	if (set_options.find("socket") == set_options.end()) {
		ReadOptionFromEnv("MYSQL_UNIX_PORT", result.unix_socket);
	}
	if (set_options.find("port") == set_options.end()) {
		string port_number;
		if (ReadOptionFromEnv("MYSQL_TCP_PORT", port_number)) {
			result.port = ParsePort(port_number);
		}
	}
	if (set_options.find("compress") == set_options.end()) {
		string compress;
		if (ReadOptionFromEnv("MYSQL_COMPRESS", compress)) {
			if (ParseBoolValue(compress)) {
				result.client_flag |= CLIENT_COMPRESS;
			} else {
				result.client_flag &= ~CLIENT_COMPRESS;
			}
		}
	}
	if (set_options.find("connect_timeout") == set_options.end()) {
		string connect_timeout_str;
		if (ReadOptionFromEnv("MYSQL_CONNECT_TIMEOUT", connect_timeout_str)) {
			result.connect_timeout = static_cast<uint32_t>(std::stoul(connect_timeout_str));
		}
	}
	return std::make_tuple(result, set_options);
}

void SetMySQLOption(MYSQL *mysql, enum mysql_option option, const string &value) {
	if (value.empty()) {
		return;
	}
	int rc = mysql_options(mysql, option, value.c_str());
	if (rc != 0) {
		throw InternalException("Failed to set MySQL option");
	}
}

static void SetSSLOptions(MYSQL *mysql, const MySQLConnectionParameters &config) {
	// translate libmysql's ssl_mode option into libmariadb
	my_bool my_false = 0;
	my_bool my_true = 1;
	switch (config.ssl_mode) {
	case SSL_MODE_DISABLED:
		mysql_optionsv(mysql, MYSQL_OPT_SSL_ENFORCE, reinterpret_cast<void *>(&my_false));
		mysql_optionsv(mysql, MYSQL_OPT_SSL_VERIFY_SERVER_CERT, reinterpret_cast<void *>(&my_false));
		break;
	case SSL_MODE_PREFERRED:
		mysql_optionsv(mysql, MYSQL_OPT_SSL_ENFORCE, reinterpret_cast<void *>(&my_true));
		mysql_optionsv(mysql, MYSQL_OPT_SSL_VERIFY_SERVER_CERT, reinterpret_cast<void *>(&my_false));
		break;
	case SSL_MODE_REQUIRED:
	case SSL_MODE_VERIFY_CA:
	case SSL_MODE_VERIFY_IDENTITY:
		mysql_optionsv(mysql, MYSQL_OPT_SSL_ENFORCE, reinterpret_cast<void *>(&my_true));
		mysql_optionsv(mysql, MYSQL_OPT_SSL_VERIFY_SERVER_CERT, reinterpret_cast<void *>(&my_true));
		break;
	default:
		throw IOException("Invalid SSL mode");
	}

	SetMySQLOption(mysql, MYSQL_OPT_SSL_CA, config.ssl_ca);
	SetMySQLOption(mysql, MYSQL_OPT_SSL_CAPATH, config.ssl_ca_path);
	SetMySQLOption(mysql, MYSQL_OPT_SSL_CERT, config.ssl_cert);
	SetMySQLOption(mysql, MYSQL_OPT_SSL_CIPHER, config.ssl_cipher);
	SetMySQLOption(mysql, MYSQL_OPT_SSL_CRL, config.ssl_crl);
	SetMySQLOption(mysql, MYSQL_OPT_SSL_CRLPATH, config.ssl_crl_path);
	SetMySQLOption(mysql, MYSQL_OPT_SSL_KEY, config.ssl_key);
}

MYSQL *MySQLUtils::InitHandle(const MySQLConnectionParameters &config) {
	MYSQL *mysql = CallMySQLInit();
	if (!mysql) {
		throw IOException("Failure in mysql_init");
	}
	SetSSLOptions(mysql, config);
	if (config.connect_timeout > 0) {
		unsigned int timeout = config.connect_timeout;
		mysql_options(mysql, MYSQL_OPT_CONNECT_TIMEOUT, &timeout);
	}
	return mysql;
}

MYSQL *MySQLUtils::Connect(const string &dsn, const string &attach_path) {
	MySQLConnectionParameters config;
	unordered_set<string> unused;
	std::tie(config, unused) = ParseConnectionParameters(dsn);

	MYSQL *mysql = InitHandle(config);
	MYSQL *result;

	// get connection options
	const char *host = config.host.empty() ? nullptr : config.host.c_str();
	const char *user = config.user.empty() ? nullptr : config.user.c_str();
	const char *passwd = config.passwd.empty() ? nullptr : config.passwd.c_str();
	const char *db = config.db.empty() ? nullptr : config.db.c_str();
	const char *unix_socket = config.unix_socket.empty() ? nullptr : config.unix_socket.c_str();
	result = CallMySQLRealConnect(mysql, host, user, passwd, db, config.port, unix_socket, config.client_flag);
	if (!result) {
		string original_error = mysql_error(mysql);
		string attempted_host = host ? host : "nullptr (default)";

		if (config.host.empty() || config.host == "localhost") {
			// a handle is not reusable after a failed mysql_real_connect: libmariadb frees its options
			// and re-allocates options.extension zero-filled (since 3.4.11 this sets max_columns to 0,
			// so every result set is rejected), use a fresh handle for the retry
			mysql_close(mysql);
			mysql = InitHandle(config);
			// re-try to establish connection specifying IP address to avoid using unix sockets
			result = CallMySQLRealConnect(mysql, "127.0.0.1", user, passwd, db, config.port, unix_socket,
			                              config.client_flag);

			if (!result) {
				string second_attempt_error = mysql_error(mysql);
				mysql_close(mysql);
				throw IOException("Failed to connect to MySQL database with parameters "
				                  "\"%s\": %s. First attempted host: %s. "
				                  "Retry with 127.0.0.1 also failed.",
				                  attach_path, second_attempt_error, attempted_host.c_str());
			}
		} else {
			mysql_close(mysql);
			throw IOException("Failed to connect to MySQL database with parameters "
			                  "\"%s\": %s. Attempted host: %s",
			                  attach_path, original_error.c_str(), attempted_host.c_str());
		}
	}
	if (mysql_set_character_set(mysql, "utf8mb4") != 0) {
		mysql_close(mysql);
		throw IOException("Failed to set MySQL character set");
	}
	D_ASSERT(mysql == result);
	return result;
}

string MySQLUtils::WriteIdentifier(const string &identifier) {
	using namespace dbconnector::query;
	// backslashes are regular characters in quoted identifiers, a backtick is escaped by doubling it
	auto config = QueryWriter::CreateConfig('`', QuoteEscapeStyle::DOUBLE_QUOTE);
	return QueryWriter::WriteQuotedAndEscaped(config, identifier);
}

string MySQLUtils::WriteLiteral(const string &identifier) {
	using namespace dbconnector::query;
	auto config = QueryWriter::CreateConfig('\'', QuoteEscapeStyle::BACKSLASH);
	return QueryWriter::WriteQuotedAndEscaped(config, identifier);
}

static string TransformBlobToMySQL(const string &val) {
	char const HEX_DIGITS[] = "0123456789ABCDEF";

	string result = "x'";
	for (idx_t i = 0; i < val.size(); i++) {
		uint8_t byte_val = static_cast<uint8_t>(val[i]);
		result += HEX_DIGITS[(byte_val >> 4) & 0xf];
		result += HEX_DIGITS[byte_val & 0xf];
	}
	result += "'";
	return result;
}

string MySQLUtils::TransformConstant(const Value &val) {
	if (val.type().IsNumeric() || val.type().id() == LogicalTypeId::BOOLEAN) {
		return val.ToSQLString();
	}
	if (val.type().id() == LogicalTypeId::BLOB) {
		return TransformBlobToMySQL(StringValue::Get(val));
	}
	if (val.type().id() == LogicalTypeId::TIMESTAMP_TZ) {
		return val.DefaultCastAs(LogicalType::TIMESTAMP).DefaultCastAs(LogicalType::VARCHAR).ToSQLString();
	}
	return val.DefaultCastAs(LogicalType::VARCHAR).ToSQLString();
}

//! Remove the excerpt of the SQL from the message of a syntax error ("... near '<rest of the query>' at line 1"),
//! it can contain the literal values of the query
static string MySQLStripQueryExcerpt(unsigned int error_code, const char *error_message) {
	// ER_PARSE_ERROR
	static constexpr unsigned int MYSQL_PARSE_ERROR = 1064;
	string message = error_message ? error_message : "";
	if (error_code != MYSQL_PARSE_ERROR) {
		return message;
	}
	auto excerpt_start = message.find(" near '");
	auto excerpt_end = message.rfind("' at line ");
	if (excerpt_start == string::npos || excerpt_end == string::npos || excerpt_end < excerpt_start) {
		return message;
	}
	return message.substr(0, excerpt_start) + message.substr(excerpt_end + 1);
}

string MySQLUtils::GetErrorMessage(MYSQL *con) {
	return MySQLStripQueryExcerpt(mysql_errno(con), mysql_error(con));
}

string MySQLUtils::GetErrorMessage(MYSQL_STMT *stmt) {
	return MySQLStripQueryExcerpt(mysql_stmt_errno(stmt), mysql_stmt_error(stmt));
}

MYSQL *MySQLUtils::CallMySQLInit() {
	lock_guard<mutex> guard(libmariadb_races_lock);
	return mysql_init(nullptr);
}

MYSQL *MySQLUtils::CallMySQLRealConnect(MYSQL *mysql, const char *host, const char *user, const char *passwd,
                                        const char *db, unsigned int port, const char *unix_socket,
                                        unsigned long clientflag) {
	bool lock_needed = true;
	{
		lock_guard<mutex> guard(libmariadb_races_lock);
		if (real_connect_succeeded_at_least_once) {
			lock_needed = false;
		}
	}

	if (lock_needed) {
		lock_guard<mutex> guard(libmariadb_races_lock);
		MYSQL *res = mysql_real_connect(mysql, host, user, passwd, db, port, unix_socket, clientflag);
		if (res) {
			real_connect_succeeded_at_least_once = true;
		}
		return res;
	}

	return mysql_real_connect(mysql, host, user, passwd, db, port, unix_socket, clientflag);
}

string MySQLUtils::FirstKeyword(const string &sql) {
	idx_t pos = 0;
	while (pos < sql.size()) {
		char c = sql[pos];
		if (StringUtil::CharacterIsSpace(c)) {
			pos++;
		} else if (c == '#' || (c == '-' && pos + 2 < sql.size() && sql[pos + 1] == '-' &&
		                        StringUtil::CharacterIsSpace(sql[pos + 2]))) {
			auto end = sql.find('\n', pos);
			pos = end == string::npos ? sql.size() : end + 1;
		} else if (c == '/' && pos + 1 < sql.size() && sql[pos + 1] == '*') {
			auto end = sql.find("*/", pos + 2);
			pos = end == string::npos ? sql.size() : end + 2;
		} else {
			break;
		}
	}
	idx_t start = pos;
	while (pos < sql.size() && StringUtil::CharacterIsAlpha(sql[pos])) {
		pos++;
	}
	return StringUtil::Upper(sql.substr(start, pos - start));
}

bool MySQLUtils::IsTransactionControl(const string &sql) {
	static const unordered_set<string> keywords = {"BEGIN",   "START", "COMMIT", "ROLLBACK", "SAVEPOINT",
	                                               "RELEASE", "LOCK",  "UNLOCK", "XA"};
	return keywords.count(FirstKeyword(sql)) > 0;
}

} // namespace duckdb
