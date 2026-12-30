#include "mysql_sql_translator.hpp"

#include "duckdb.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

namespace {

enum class MySQLTokenType : uint8_t { WORD, NUMBER, IDENTIFIER, STRING, HEX, SYMBOL };

struct MySQLToken {
	MySQLTokenType type;
	//! Words are lower-cased, identifiers and strings are unescaped, hex literals only have the digits
	string text;

	bool IsWord(const char *word) const {
		return type == MySQLTokenType::WORD && text == word;
	}
	bool IsSymbol(const char *symbol) const {
		return type == MySQLTokenType::SYMBOL && text == symbol;
	}
};

class MySQLTokenizer {
public:
	explicit MySQLTokenizer(const string &sql) : sql(sql) {
	}

	vector<MySQLToken> Tokenize() {
		vector<MySQLToken> result;
		while (true) {
			while (pos < sql.size() && StringUtil::CharacterIsSpace(sql[pos])) {
				pos++;
			}
			if (pos >= sql.size()) {
				return result;
			}
			result.push_back(Next());
		}
	}

private:
	static bool IsWordCharacter(char c) {
		// the names of the functions of the user can have non-ASCII characters
		return StringUtil::CharacterIsAlphaNumeric(c) || c == '_' || c == '$' || (static_cast<uint8_t>(c) & 0x80);
	}

	char Peek(idx_t offset = 0) const {
		return pos + offset < sql.size() ? sql[pos + offset] : '\0';
	}

	MySQLToken Next() {
		auto c = Peek();
		if (c == '`') {
			return {MySQLTokenType::IDENTIFIER, ReadQuoted('`', false)};
		}
		if (c == '\'' || c == '"') {
			return {MySQLTokenType::STRING, ReadQuoted(c, true)};
		}
		if (StringUtil::CharacterIsDigit(c) || (c == '.' && StringUtil::CharacterIsDigit(Peek(1)))) {
			return ReadNumber();
		}
		if (IsWordCharacter(c)) {
			auto start = pos;
			while (IsWordCharacter(Peek())) {
				pos++;
			}
			auto word = StringUtil::Lower(sql.substr(start, pos - start));
			if (Peek() == '\'') {
				if (word == "x") {
					return {MySQLTokenType::HEX, ReadQuoted('\'', false)};
				}
				if (word == "b") {
					throw NotImplementedException("bit literals cannot be translated");
				}
				if (word == "_binary") {
					throw NotImplementedException("binary string literals cannot be translated");
				}
				if (word[0] == '_' || word == "n") {
					// the character set of the literal, DuckDB only has UTF-8
					return {MySQLTokenType::STRING, ReadQuoted('\'', true)};
				}
			}
			return {MySQLTokenType::WORD, std::move(word)};
		}
		static const char *const SYMBOLS[] = {"<=>", "->>", "<=", ">=", "<>", "!=", "<<", ">>", "||", "&&", "->", ":="};
		for (auto symbol : SYMBOLS) {
			auto size = strlen(symbol);
			if (sql.compare(pos, size, symbol) == 0) {
				pos += size;
				return {MySQLTokenType::SYMBOL, symbol};
			}
		}
		pos++;
		return {MySQLTokenType::SYMBOL, string(1, c)};
	}

	MySQLToken ReadNumber() {
		auto start = pos;
		if (Peek() == '0' && (Peek(1) == 'x' || Peek(1) == 'X')) {
			pos += 2;
			start = pos;
			while (StringUtil::CharacterIsHex(Peek())) {
				pos++;
			}
			return {MySQLTokenType::HEX, sql.substr(start, pos - start)};
		}
		while (StringUtil::CharacterIsDigit(Peek()) || Peek() == '.') {
			pos++;
		}
		if (Peek() == 'e' || Peek() == 'E') {
			pos++;
			if (Peek() == '+' || Peek() == '-') {
				pos++;
			}
			while (StringUtil::CharacterIsDigit(Peek())) {
				pos++;
			}
		}
		return {MySQLTokenType::NUMBER, sql.substr(start, pos - start)};
	}

	string ReadQuoted(char quote, bool backslash_escapes) {
		string result;
		pos++;
		while (pos < sql.size()) {
			auto c = sql[pos++];
			if (c == quote) {
				if (Peek() != quote) {
					return result;
				}
				pos++;
				result += quote;
				continue;
			}
			if (c != '\\' || !backslash_escapes) {
				result += c;
				continue;
			}
			auto escaped = Peek();
			pos++;
			switch (escaped) {
			case '0':
				result += '\0';
				break;
			case 'b':
				result += '\b';
				break;
			case 'n':
				result += '\n';
				break;
			case 'r':
				result += '\r';
				break;
			case 't':
				result += '\t';
				break;
			case 'Z':
				result += '\x1A';
				break;
			case '%':
			case '_':
				// only an escape sequence in patterns
				result += '\\';
				result += escaped;
				break;
			default:
				result += escaped;
				break;
			}
		}
		throw ParserException("unterminated quoted text");
	}

private:
	const string &sql;
	idx_t pos = 0;
};

class MySQLTokenTranslator {
public:
	MySQLTokenTranslator(vector<MySQLToken> tokens_p, case_insensitive_set_t &ambiguous_functions)
	    : tokens(std::move(tokens_p)), ambiguous_functions(ambiguous_functions) {
	}

	string Translate() {
		while (pos < tokens.size()) {
			TranslateToken();
		}
		return result;
	}

private:
	optional_ptr<const MySQLToken> Peek(idx_t offset = 0) const {
		return pos + offset < tokens.size() ? &tokens[pos + offset] : nullptr;
	}
	bool PeekSymbol(idx_t offset, const char *symbol) const {
		auto token = Peek(offset);
		return token && token->IsSymbol(symbol);
	}
	bool PeekWord(idx_t offset, const char *word) const {
		auto token = Peek(offset);
		return token && token->IsWord(word);
	}

	void Write(const string &text) {
		if (!result.empty()) {
			result += " ";
		}
		result += text;
	}

	static string WriteString(const string &text) {
		if (text.find('\0') != string::npos) {
			throw NotImplementedException("strings with zero bytes cannot be translated");
		}
		return "'" + StringUtil::Replace(text, "'", "''") + "'";
	}

	void TranslateToken() {
		auto &token = tokens[pos];
		switch (token.type) {
		case MySQLTokenType::IDENTIFIER:
			Write("\"" + StringUtil::Replace(token.text, "\"", "\"\"") + "\"");
			break;
		case MySQLTokenType::STRING:
			Write(WriteString(token.text));
			break;
		case MySQLTokenType::HEX: {
			if (token.text.size() % 2 != 0) {
				throw NotImplementedException("hexadecimal literals with an odd number of digits cannot be translated");
			}
			string blob;
			for (idx_t i = 0; i < token.text.size(); i += 2) {
				blob += "\\x" + token.text.substr(i, 2);
			}
			Write("('" + blob + "'::BLOB)");
			break;
		}
		case MySQLTokenType::NUMBER:
			Write(token.text);
			break;
		case MySQLTokenType::SYMBOL:
			TranslateSymbol(token);
			break;
		case MySQLTokenType::WORD:
			TranslateWord(token);
			return;
		}
		pos++;
	}

	void TranslateSymbol(const MySQLToken &token) {
		if (token.text == "^" || token.text == ":=" || token.text == "@" || token.text == "->" || token.text == "->>") {
			// e.g. ^ is a bitwise XOR in MySQL, and a power in DuckDB
			throw NotImplementedException("the operator %s cannot be translated", token.text);
		}
		if (token.text == "<=>") {
			Write("IS NOT DISTINCT FROM");
		} else if (token.text == "&&") {
			Write("AND");
		} else if (token.text == "||") {
			Write("OR");
		} else {
			Write(token.text);
		}
	}

	//! Skips the arguments of a function that has none, or only the precision of its result
	bool TrySkipPrecision() {
		if (!PeekSymbol(1, "(")) {
			return false;
		}
		if (PeekSymbol(2, ")")) {
			pos += 3;
			return true;
		}
		if (Peek(2) && Peek(2)->type == MySQLTokenType::NUMBER && PeekSymbol(3, ")")) {
			pos += 4;
			return true;
		}
		return false;
	}

	//! Whether the join at the current position has a condition. MySQL writes both cross joins and lists of tables
	//! as joins without one, DuckDB requires it
	bool HasJoinCondition() const {
		idx_t depth = 0;
		for (idx_t i = pos + 1; i < tokens.size(); i++) {
			auto &token = tokens[i];
			if (token.IsSymbol("(")) {
				depth++;
			} else if (token.IsSymbol(")")) {
				if (depth == 0) {
					return false;
				}
				depth--;
			} else if (depth == 0 && token.type == MySQLTokenType::WORD) {
				if (token.text == "on" || token.text == "using") {
					return true;
				}
				static const unordered_set<string> CLAUSES = {"join",  "straight_join", "left",  "right",
				                                              "where", "group",         "order", "having",
				                                              "limit", "union",         "window"};
				if (CLAUSES.count(token.text) > 0) {
					return false;
				}
			}
		}
		return false;
	}

	void TranslateWord(const MySQLToken &token) {
		auto &word = token.text;
		bool is_function = PeekSymbol(1, "(");
		if (word == "charset" && Peek(1)) {
			// CAST(... AS char charset utf8mb4)
			pos += 2;
			return;
		}
		if (word == "collate" && Peek(1) && StringUtil::EndsWith(Peek(1)->text, "_bin")) {
			// strings are compared by their bytes, as in DuckDB
			pos += 2;
			return;
		}
		if (word == "signed" || word == "unsigned") {
			Write(word == "signed" ? "BIGINT" : "UBIGINT");
			pos++;
			return;
		}
		if (word == "mod" && !is_function) {
			Write("%");
			pos++;
			return;
		}
		if (word == "now" || word == "current_timestamp") {
			if (TrySkipPrecision()) {
				Write("now()");
				return;
			}
		}
		if (word == "curdate" && TrySkipPrecision()) {
			Write("current_date");
			return;
		}
		if (word == "join" || word == "straight_join") {
			bool is_natural = pos > 0 && (tokens[pos - 1].IsWord("natural") || tokens[pos - 1].IsWord("cross"));
			Write(is_natural || HasJoinCondition() ? "JOIN" : "CROSS JOIN");
			pos++;
			return;
		}
		if (word == "limit" && PeekSymbol(2, ",") && Peek(3)) {
			// LIMIT offset, count
			Write("LIMIT " + Peek(3)->text + " OFFSET " + Peek(1)->text);
			pos += 4;
			return;
		}
		if (word == "like") {
			Write("LIKE");
			pos++;
			auto pattern = Peek();
			if (pattern && pattern->type == MySQLTokenType::STRING && !PeekWord(1, "escape") &&
			    pattern->text.find('\\') != string::npos) {
				// the default escape character of MySQL, DuckDB has none
				Write(WriteString(pattern->text) + " ESCAPE '\\'");
				pos++;
			}
			return;
		}
		if (is_function) {
			if (word == "length" || word == "octet_length") {
				// the number of bytes
				Write("strlen");
				pos++;
				return;
			}
			// e.g. concat returns NULL in MySQL if an argument is NULL, the days of the week have other numbers
			static const unordered_set<string> AMBIGUOUS_FUNCTIONS = {
			    "ascii", "bin",    "bit_and", "bit_or",    "bit_xor",  "concat",      "dayofweek", "format", "greatest",
			    "instr", "least",  "left",    "log",       "lpad",     "microsecond", "repeat",    "right",  "round",
			    "rpad",  "stddev", "substr",  "substring", "variance", "week",        "weekday"};
			if (AMBIGUOUS_FUNCTIONS.count(word) > 0) {
				ambiguous_functions.insert(word);
			}
		}
		Write(word);
		pos++;
	}

private:
	vector<MySQLToken> tokens;
	case_insensitive_set_t &ambiguous_functions;
	idx_t pos = 0;
	string result;
};

} // namespace

string MySQLSQLTranslator::ToDuckDB(const string &sql, case_insensitive_set_t &ambiguous_functions) {
	return MySQLTokenTranslator(MySQLTokenizer(sql).Tokenize(), ambiguous_functions).Translate();
}

string MySQLSQLTranslator::ToDuckDB(const string &sql) {
	case_insensitive_set_t ambiguous_functions;
	return ToDuckDB(sql, ambiguous_functions);
}

string MySQLSQLTranslator::UnescapeExpression(const string &sql) {
	string result;
	for (idx_t i = 0; i < sql.size(); i++) {
		if (sql[i] == '\\' && i + 1 < sql.size() && (sql[i + 1] == '\'' || sql[i + 1] == '\\')) {
			i++;
		}
		result += sql[i];
	}
	return result;
}

} // namespace duckdb
