#include "sql_parser/sql_tools.h"
#include "sql_parser/tokenizer.h"
#include "sql_parser/mysql_procedure_parser.h"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace sql_parser {
namespace {

bool whitespace(char c) {
    return c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == '\v';
}

std::string_view spelling(const Token& token) {
    return {token.source.ptr, token.source.len};
}

bool semantic_comment(const Token& token) {
    auto s = spelling(token);
    return token.type == TokenType::TK_MYSQL_OPTIMIZER_HINT ||
        s.substr(0, 3) == "/*!" || s.substr(0, 4) == "/*M!" || s.substr(0, 3) == "/*+";
}

bool trivia(const Token& token) {
    return token.type == TokenType::TK_WHITESPACE || token.type == TokenType::TK_COMMENT;
}

bool keyword(const Token& token) {
    return token.type >= TokenType::TK_SELECT && token.type <= TokenType::TK_RECURSIVE;
}

bool delimiter_word(const Token& token) {
    return token.source.ptr == token.text.ptr && token.source.equals_ci("DELIMITER", 9);
}

bool keyword_is(const Token& token, const char* text) {
    return token.source.ptr == token.text.ptr &&
        token.source.equals_ci(text, static_cast<uint32_t>(std::strlen(text)));
}

template <Dialect D>
void configure(Tokenizer<D>& tokenizer, const SqlLexOptions& options) {
    tokenizer.set_mysql_backslash_escapes(options.mysql_backslash_escapes);
    tokenizer.set_mysql_ansi_quotes(options.mysql_ansi_quotes);
    tokenizer.set_pg_standard_conforming_strings(options.pg_standard_conforming_strings);
}

template <Dialect D, bool Generic = false>
std::vector<Token> tokenize(std::string_view sql, const SqlLexOptions& options) {
    std::vector<Token> result;
    if (sql.empty()) return result;
    Tokenizer<D> tokenizer;
    configure(tokenizer, options);
    tokenizer.reset(sql.data(), sql.size());
    for (;;) {
        Token token = tokenizer.template next_lossless_token<Generic>();
        if (token.type == TokenType::TK_EOF) break;
        result.push_back(token);
    }
    return result;
}

void append_span(std::vector<StatementSpan>& result, std::string_view sql, size_t start, size_t end,
                 bool terminated, bool lexical_error, bool content, const SqlSplitOptions& options) {
    if (!content && !options.keep_comments && !lexical_error) return;
    if (terminated && !options.keep_semicolon) --end;
    while (start < end && whitespace(sql[start])) ++start;
    while (end > start && whitespace(sql[end - 1])) --end;
    if (start == end || (end == start + 1 && sql[start] == ';' && terminated)) return;
    result.push_back({{sql.data() + start, static_cast<uint32_t>(end - start)},
                      static_cast<uint32_t>(start), terminated, lexical_error});
}

// Reuse the native routine grammar to find its closing END. No AST survives
// the call. If the grammar cannot frame it, the general lexer still splits
// the input without discarding any text.
size_t mysql_routine_end(std::string_view sql, size_t start, const SqlLexOptions& options) {
    Tokenizer<Dialect::MySQL> tokenizer;
    configure(tokenizer, options);
    tokenizer.reset(sql.data() + start, sql.size() - start);
    if (tokenizer.next_token().type != TokenType::TK_CREATE ||
        !MySQLProcedureParser::handles(tokenizer.peek())) return start;
    Arena arena;
    ParseBudget budget;
    budget.arena = &arena;
    budget.start(sql.size() - start);
    arena.zero_on_exhaustion(&budget.bytes_left);
    tokenizer.set_budget(&budget);
    MySQLProcedureParser parser(tokenizer, arena);
    if (!parser.parse() || tokenizer.has_error() || budget.spent()) return start;
    return static_cast<size_t>(tokenizer.consumed_token_end() - sql.data());
}

// Lexical fallback for compound routines and generic BEGIN blocks. CASE
// expressions and END IF/LOOP/CASE must not end the enclosing BEGIN block.
// Track only constructs needed for framing, without building a procedural AST.
size_t compound_end(const std::vector<Token>& tokens, size_t begin, bool generic) {
    const Token& first = tokens[begin];
    bool routine = false;
    size_t body = begin;
    if (first.type == TokenType::TK_CREATE || (generic && first.type == TokenType::TK_WITH)) {
        for (; body < tokens.size(); ++body) {
            const auto& token = tokens[body];
            if (token.type == TokenType::TK_SEMICOLON) return first.offset;
            if (token.type == TokenType::TK_TABLE || token.type == TokenType::TK_VIEW ||
                token.type == TokenType::TK_INDEX || token.type == TokenType::TK_DATABASE ||
                token.type == TokenType::TK_SCHEMA) {
                if (!routine) return first.offset;
            }
            if (token.type == TokenType::TK_PROCEDURE || keyword_is(token, "FUNCTION") ||
                keyword_is(token, "TRIGGER") || keyword_is(token, "EVENT") || keyword_is(token, "TASK")) routine = true;
            if (token.type == TokenType::TK_BEGIN && routine) break;
        }
    } else if (generic && first.type == TokenType::TK_BEGIN) {
        size_t next = begin + 1;
        while (next < tokens.size() && trivia(tokens[next])) ++next;
        if (next == tokens.size() || tokens[next].type == TokenType::TK_SEMICOLON ||
            tokens[next].type == TokenType::TK_TRANSACTION || keyword_is(tokens[next], "WORK") ||
            tokens[next].type == TokenType::TK_READ || tokens[next].type == TokenType::TK_ISOLATION ||
            keyword_is(tokens[next], "DEFERRABLE") || tokens[next].type == TokenType::TK_NOT)
            return first.offset;
    } else return first.offset;
    if (body == tokens.size() || tokens[body].type != TokenType::TK_BEGIN) return first.offset;
    std::vector<TokenType> blocks{TokenType::TK_BEGIN};
    for (size_t i = body + 1; i < tokens.size(); ++i) {
        const auto& token = tokens[i];
        if (token.type == TokenType::TK_BEGIN || token.type == TokenType::TK_CASE) blocks.push_back(token.type);
        else if (token.type == TokenType::TK_END) {
            size_t next = i + 1;
            while (next < tokens.size() && trivia(tokens[next])) ++next;
            const bool end_case = next < tokens.size() && tokens[next].type == TokenType::TK_CASE;
            const bool end_control = next < tokens.size() && (tokens[next].type == TokenType::TK_IF ||
                tokens[next].type == TokenType::TK_FOR || keyword_is(tokens[next], "LOOP") ||
                keyword_is(tokens[next], "WHILE") || keyword_is(tokens[next], "REPEAT"));
            if (end_case) {
                if (blocks.back() == TokenType::TK_CASE) blocks.pop_back();
                i = next;
            }
            else if (end_control) i = next;
            else blocks.pop_back();
            if (blocks.empty()) return static_cast<size_t>(token.offset) + token.source.len;
        }
    }
    // The block began but never closed. Keep its tail together and report
    // the unfinished frame rather than splitting at its internal semicolons.
    const Token& last = tokens.back();
    return static_cast<size_t>(last.offset) + last.source.len + 1;
}

void append_case(std::string& out, std::string_view text, SqlCase casing) {
    const size_t start = out.size();
    out.append(text);
    if (casing == SqlCase::Preserve) return;
    for (size_t i = start; i < out.size(); ++i) {
        char& c = out[i];
        if (casing == SqlCase::Upper && c >= 'a' && c <= 'z') c -= 'a' - 'A';
        else if (casing == SqlCase::Lower && c >= 'A' && c <= 'Z') c += 'a' - 'A';
    }
}

bool line_comment(const Token& token) {
    return token.type == TokenType::TK_COMMENT &&
        (spelling(token).substr(0, 2) == "--" || spelling(token).front() == '#');
}

bool clause(TokenType type) {
    switch (type) {
        case TokenType::TK_FROM: case TokenType::TK_WHERE: case TokenType::TK_GROUP:
        case TokenType::TK_ORDER: case TokenType::TK_HAVING: case TokenType::TK_LIMIT:
        case TokenType::TK_OFFSET: case TokenType::TK_JOIN: case TokenType::TK_UNION:
        case TokenType::TK_INTERSECT: case TokenType::TK_EXCEPT: case TokenType::TK_RETURNING:
        case TokenType::TK_VALUES: case TokenType::TK_SET: return true;
        default: return false;
    }
}

bool join_modifier(TokenType type) {
    return type == TokenType::TK_LEFT || type == TokenType::TK_RIGHT || type == TokenType::TK_INNER ||
        type == TokenType::TK_OUTER || type == TokenType::TK_FULL || type == TokenType::TK_CROSS ||
        type == TokenType::TK_NATURAL;
}

// Only change a separator already present in the input (or a comma/statement
// boundary). This avoids merging or inventing operators and literal prefixes.
void newline(std::string& out, unsigned depth, const SqlFormatOptions& options) {
    if (out.empty()) return;
    if (out.back() != '\n') out += '\n';
    const unsigned bounded_depth = std::min(depth, 128u);
    if (options.indent_tabs) out.append(bounded_depth, '\t');
    else out.append(static_cast<size_t>(bounded_depth) * options.indent_width, ' ');
}

} // namespace

std::vector<Token> tokenize_sql(std::string_view sql, const SqlLexOptions& options) {
    if (sql.size() > std::numeric_limits<uint32_t>::max()) throw std::length_error("SQL input exceeds 32-bit source span limit");
    switch (options.dialect) {
        case SqlDialect::MySQL: return tokenize<Dialect::MySQL>(sql, options);
        case SqlDialect::PostgreSQL: return tokenize<Dialect::PostgreSQL>(sql, options);
        case SqlDialect::Generic: return tokenize<Dialect::PostgreSQL, true>(sql, options);
    }
    throw std::invalid_argument("Unknown SQL dialect");
}

std::vector<StatementSpan> split_sql(std::string_view sql, const SqlSplitOptions& options) {
    const auto tokens = tokenize_sql(sql, options.lexer);
    std::vector<StatementSpan> result;
    size_t start = 0, routine_end = 0, depth = 0;
    bool content = false, framing_started = false, lexical_error = false;
    size_t line_begin = 0, line_end = 0, line_first = 0;
    for (size_t i = 0; i < tokens.size(); ++i) {
        const auto& token = tokens[i];
        const auto type = token.type;
        if (options.lexer.dialect == SqlDialect::Generic && depth == 0 && token.offset >= routine_end &&
            keyword_is(token, "GO")) {
            const size_t offset = token.offset;
            // GO is a batch separator only when it is alone on a line,
            // optionally followed by a repeat count and a line comment.
            if (offset >= line_end) {
                const size_t prior_newline = offset ? sql.rfind('\n', offset - 1) : std::string_view::npos;
                line_begin = prior_newline == std::string_view::npos ? 0 : prior_newline + 1;
                const size_t next_newline = sql.find('\n', offset);
                line_end = next_newline == std::string_view::npos ? sql.size() : next_newline;
                line_first = line_begin;
                while (line_first < line_end && whitespace(sql[line_first])) ++line_first;
            }
            const size_t end = line_end;
            size_t tail = offset + token.source.len;
            if (offset == line_first) {
                while (tail < end && whitespace(sql[tail])) ++tail;
                while (tail < end && sql[tail] >= '0' && sql[tail] <= '9') ++tail;
                while (tail < end && whitespace(sql[tail])) ++tail;
            }
            if (offset == line_first && (tail == end || sql.substr(tail, 2) == "--")) {
                append_span(result, sql, start, offset, false, lexical_error, content, options);
                append_span(result, sql, offset, end, false, false, true, options);
                result.back().client_command = true;
                while (i + 1 < tokens.size() && tokens[i + 1].offset < end) ++i;
                start = end;
                content = framing_started = lexical_error = false;
                continue;
            }
        }
        if (!framing_started && !trivia(token) && type != TokenType::TK_SEMICOLON &&
            type != TokenType::TK_MYSQL_OPTIMIZER_HINT) {
            if (options.lexer.dialect == SqlDialect::MySQL && type == TokenType::TK_CREATE)
                routine_end = mysql_routine_end(sql, token.offset, options.lexer);
            if (options.lexer.dialect != SqlDialect::PostgreSQL && routine_end <= token.offset)
                routine_end = compound_end(tokens, i, options.lexer.dialect == SqlDialect::Generic);
            content = framing_started = true;
        }
        if (semantic_comment(token)) content = true;
        if (type == TokenType::TK_ERROR) lexical_error = true;
        if (type == TokenType::TK_LPAREN || type == TokenType::TK_LBRACKET) ++depth;
        else if ((type == TokenType::TK_RPAREN || type == TokenType::TK_RBRACKET) && depth) --depth;
        if (type == TokenType::TK_SEMICOLON && depth == 0 && token.offset >= routine_end) {
            const size_t end = static_cast<size_t>(token.offset) + token.source.len;
            append_span(result, sql, start, end, true, lexical_error, content, options);
            start = end;
            routine_end = 0;
            content = framing_started = lexical_error = false;
        }
    }
    append_span(result, sql, start, sql.size(), false,
                lexical_error || depth != 0 || routine_end > sql.size(), content, options);
    return result;
}

std::string format_sql(std::string_view sql, const SqlFormatOptions& options) {
    if (options.indent_width > 32) throw std::invalid_argument("SQL indentation exceeds 32 spaces");
    if (!options.reindent && !options.strip_comments && !options.strip_whitespace &&
        options.keyword_case == SqlCase::Preserve && options.identifier_case == SqlCase::Preserve)
        return std::string(sql);
    const auto tokens = tokenize_sql(sql, options.lexer);
    // Client commands and malformed tokens can have dialect-specific meaning.
    // Preserve such input rather than rewriting boundaries that are uncertain.
    if (std::any_of(tokens.begin(), tokens.end(), [](const Token& token) {
        return token.type == TokenType::TK_ERROR || delimiter_word(token) || keyword_is(token, "GO");
    })) return std::string(sql);
    std::string out;
    out.reserve(sql.size());
    std::string pending;
    const Token* previous = nullptr;
    unsigned depth = 0;
    bool removed_comment = false;
    bool removed_newline = false;
    for (const auto& token : tokens) {
        if (token.type == TokenType::TK_WHITESPACE) {
            pending.append(spelling(token));
            continue;
        }
        if (options.strip_comments && token.type == TokenType::TK_COMMENT && !semantic_comment(token)) {
            removed_comment = true;
            removed_newline = removed_newline || spelling(token).find('\n') != std::string_view::npos;
            continue;
        }
        if (token.type == TokenType::TK_RPAREN && depth) --depth;
        if (removed_comment) {
            if (previous && (previous->type == TokenType::TK_STRING || previous->type == TokenType::TK_UNICODE_STRING) &&
                (token.type == TokenType::TK_STRING || token.type == TokenType::TK_UNICODE_STRING) &&
                options.lexer.dialect != SqlDialect::MySQL && removed_newline && pending.find('\n') == std::string::npos) {
                // Preserve adjacent-string separation when a removed comment
                // contained the newline that made the literal continuous.
                out += '\n';
            } else if (previous && pending.empty()) out += ' ';
            else out.append(pending);
        } else if ((options.reindent || options.strip_whitespace) && previous && line_comment(*previous)) {
            // A newline is a semantic separator after a line comment.
            newline(out, options.reindent ? depth : 0, options);
        } else if (options.reindent && previous && (
                   previous->type == TokenType::TK_SEMICOLON ||
                   (!pending.empty() && (clause(token.type) || join_modifier(token.type)) &&
                    !join_modifier(previous->type) && previous->type != TokenType::TK_DOT))) {
            newline(out, depth, options);
        } else if (options.reindent && previous && previous->type == TokenType::TK_COMMA) {
            if (depth == 0) newline(out, 1, options);
            else out += ' ';
        } else if (options.strip_whitespace && !pending.empty()) {
            // PostgreSQL adjacent quoted strings separated by a newline are
            // one literal. Preserve newline-bearing whitespace between them.
            if (previous && (previous->type == TokenType::TK_STRING || previous->type == TokenType::TK_UNICODE_STRING) &&
                (token.type == TokenType::TK_STRING || token.type == TokenType::TK_UNICODE_STRING)) out.append(pending);
            else if (previous) out += ' ';
        } else {
            out.append(pending);
        }
        pending.clear();
        removed_comment = false;
        removed_newline = false;
        SqlCase casing = SqlCase::Preserve;
        if ((!previous || previous->type != TokenType::TK_DOT) && keyword(token)) casing = options.keyword_case;
        else if (token.type == TokenType::TK_IDENTIFIER && token.source.ptr == token.text.ptr)
            casing = options.identifier_case;
        append_case(out, spelling(token), casing);
        if (token.type == TokenType::TK_LPAREN) ++depth;
        previous = &token;
    }
    if (!options.strip_whitespace) out.append(pending);
    return out;
}

} // namespace sql_parser
