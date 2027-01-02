#include "sql_parser/sql_tools.h"
#include "sql_parser/tokenizer.h"
#include "sql_parser/mysql_procedure_parser.h"
#include "sql_parser/mysql_identifier.h"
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

bool keyword_is(const Token& token, const char* text) {
    return token.source.ptr == token.text.ptr &&
        token.source.equals_ci(text, static_cast<uint32_t>(std::strlen(text)));
}

size_t next_significant(const std::vector<Token>& tokens, size_t i) {
    while (++i < tokens.size() && trivia(tokens[i])) {}
    return i;
}

// Reuse cached line bounds for directive checks, even on very long lines.
struct DirectiveLine {
    size_t end = 0;
    size_t first = 0;

    bool at_start(std::string_view sql, size_t offset) {
        if (offset >= end) {
            const size_t prior = offset ? sql.rfind('\n', offset - 1) : std::string_view::npos;
            first = prior == std::string_view::npos ? 0 : prior + 1;
            const size_t next = sql.find('\n', offset);
            end = next == std::string_view::npos ? sql.size() : next;
            while (first < end && whitespace(sql[first])) ++first;
        }
        return offset == first;
    }

    bool go(std::string_view sql, const Token& token) {
        if (!keyword_is(token, "GO") || !at_start(sql, token.offset)) return false;
        size_t tail = static_cast<size_t>(token.offset) + token.source.len;
        while (tail < end && whitespace(sql[tail])) ++tail;
        while (tail < end && sql[tail] >= '0' && sql[tail] <= '9') ++tail;
        while (tail < end && whitespace(sql[tail])) ++tail;
        return tail == end || sql.substr(tail, 2) == "--";
    }
};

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
size_t compound_end(const std::vector<Token>& tokens, size_t begin, SqlDialect dialect) {
    const Token& first = tokens[begin];
    const bool generic = dialect == SqlDialect::Generic;
    const bool pg = dialect == SqlDialect::PostgreSQL;
    bool routine = false;
    size_t body = begin;
    if (pg) {
        if (first.type != TokenType::TK_CREATE) return first.offset;
        body = next_significant(tokens, begin);
        if (body < tokens.size() && tokens[body].type == TokenType::TK_OR) {
            body = next_significant(tokens, body);
            if (body == tokens.size() || !keyword_is(tokens[body], "REPLACE")) return first.offset;
            body = next_significant(tokens, body);
        }
        if (body == tokens.size() || (tokens[body].type != TokenType::TK_PROCEDURE &&
            !keyword_is(tokens[body], "FUNCTION"))) return first.offset;
    }
    if (first.type == TokenType::TK_CREATE || (generic && first.type == TokenType::TK_WITH)) {
        size_t signature_depth = 0;
        for (; body < tokens.size(); ++body) {
            const auto& token = tokens[body];
            if (token.type == TokenType::TK_SEMICOLON) return first.offset;
            if (pg) {
                if (token.type == TokenType::TK_LPAREN || token.type == TokenType::TK_LBRACKET) ++signature_depth;
                else if ((token.type == TokenType::TK_RPAREN || token.type == TokenType::TK_RBRACKET) && signature_depth)
                    --signature_depth;
                if (signature_depth) continue;
                // RETURN introduces the alternate, single-expression SQL body.
                if (routine && keyword_is(token, "RETURN")) return first.offset;
            }
            if (token.type == TokenType::TK_TABLE || token.type == TokenType::TK_VIEW ||
                token.type == TokenType::TK_INDEX || token.type == TokenType::TK_DATABASE ||
                token.type == TokenType::TK_SCHEMA) {
                if (!routine) return first.offset;
            }
            if (token.type == TokenType::TK_PROCEDURE || keyword_is(token, "FUNCTION") ||
                keyword_is(token, "TRIGGER") || keyword_is(token, "EVENT") || keyword_is(token, "TASK")) routine = true;
            if (token.type == TokenType::TK_BEGIN && routine) {
                const size_t next = next_significant(tokens, body);
                if (!pg || (next < tokens.size() && keyword_is(tokens[next], "ATOMIC"))) break;
            }
        }
    } else if (generic && first.type == TokenType::TK_BEGIN) {
        const size_t next = next_significant(tokens, begin);
        if (next == tokens.size() || tokens[next].type == TokenType::TK_SEMICOLON ||
            tokens[next].type == TokenType::TK_TRANSACTION || keyword_is(tokens[next], "WORK") ||
            tokens[next].type == TokenType::TK_READ || tokens[next].type == TokenType::TK_ISOLATION ||
            keyword_is(tokens[next], "DEFERRABLE") || keyword_is(tokens[next], "TRAN") ||
            keyword_is(tokens[next], "DEFERRED") || keyword_is(tokens[next], "IMMEDIATE") ||
            keyword_is(tokens[next], "EXCLUSIVE") || keyword_is(tokens[next], "DISTRIBUTED"))
            return first.offset;
        if (tokens[next].type == TokenType::TK_NOT) {
            const size_t after_not = next_significant(tokens, next);
            if (after_not < tokens.size() && keyword_is(tokens[after_not], "DEFERRABLE")) return first.offset;
        }
    } else return first.offset;
    if (body == tokens.size() || tokens[body].type != TokenType::TK_BEGIN) return first.offset;
    std::vector<TokenType> blocks{TokenType::TK_BEGIN};
    TokenType previous = TokenType::TK_BEGIN;
    bool statement_start = false;
    size_t nested_start = pg ? next_significant(tokens, body) : body;
    for (size_t i = body + 1; i < tokens.size(); ++i) {
        const auto& token = tokens[i];
        if (pg) {
            if (trivia(token)) continue;
            const bool qualified = previous == TokenType::TK_DOT;
            previous = token.type;
            if (qualified) {
                statement_start = false;
                continue;
            }
            // Only a statement boundary can introduce a nested SQL body.
            if (i == nested_start || token.type == TokenType::TK_SEMICOLON) {
                statement_start = true;
                continue;
            }
        }
        if (token.type == TokenType::TK_CASE) blocks.push_back(token.type);
        else if (token.type == TokenType::TK_BEGIN) {
            const size_t next = next_significant(tokens, i);
            if (!pg || (statement_start && next < tokens.size() && keyword_is(tokens[next], "ATOMIC"))) {
                blocks.push_back(token.type);
                if (pg) nested_start = next;
            }
        }
        else if (token.type == TokenType::TK_END) {
            const size_t next = next_significant(tokens, i);
            const bool end_case = !pg && next < tokens.size() && tokens[next].type == TokenType::TK_CASE;
            bool end_control = !pg && next < tokens.size() && (tokens[next].type == TokenType::TK_IF ||
                tokens[next].type == TokenType::TK_FOR || keyword_is(tokens[next], "LOOP") ||
                keyword_is(tokens[next], "WHILE") || keyword_is(tokens[next], "REPEAT"));
            if (blocks.back() == TokenType::TK_CASE && next < tokens.size() && tokens[next].type == TokenType::TK_FOR) {
                const size_t after_for = next_significant(tokens, next);
                if (after_for < tokens.size()) {
                    const Token& following = tokens[after_for];
                    if (following.type == TokenType::TK_UPDATE || following.type == TokenType::TK_SHARE ||
                        following.type == TokenType::TK_KEY || keyword_is(following, "NO") ||
                        keyword_is(following, "XML") || keyword_is(following, "JSON")) end_control = false;
                }
            }
            if (end_case) {
                if (blocks.back() == TokenType::TK_CASE) blocks.pop_back();
                i = next;
            }
            else if (end_control) i = next;
            else blocks.pop_back();
            if (blocks.empty()) return static_cast<size_t>(token.offset) + token.source.len;
        }
        statement_start = false;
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
    DirectiveLine line;
    for (size_t i = 0; i < tokens.size(); ++i) {
        const auto& token = tokens[i];
        const auto type = token.type;
        if (options.lexer.dialect == SqlDialect::Generic && depth == 0 && token.offset >= routine_end &&
            line.go(sql, token)) {
            const size_t offset = token.offset;
            const size_t end = line.end;
            append_span(result, sql, start, offset, false, lexical_error, content, options);
            append_span(result, sql, offset, end, false, false, true, options);
            result.back().client_command = true;
            while (i + 1 < tokens.size() && tokens[i + 1].offset < end) ++i;
            start = end;
            content = framing_started = lexical_error = false;
            continue;
        }
        if (!framing_started && !trivia(token) && type != TokenType::TK_SEMICOLON &&
            type != TokenType::TK_MYSQL_OPTIMIZER_HINT) {
            if (options.lexer.dialect == SqlDialect::MySQL && type == TokenType::TK_CREATE)
                routine_end = mysql_routine_end(sql, token.offset, options.lexer);
            if (routine_end <= token.offset) routine_end = compound_end(tokens, i, options.lexer.dialect);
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
    DirectiveLine line;
    for (const auto& token : tokens) {
        if (token.type == TokenType::TK_ERROR ||
            (options.lexer.dialect == SqlDialect::Generic && line.go(sql, token)) ||
            (options.lexer.dialect != SqlDialect::PostgreSQL && keyword_is(token, "DELIMITER") &&
             line.at_start(sql, token.offset))) return std::string(sql);
    }
    std::string out;
    out.reserve(sql.size());
    std::string pending;
    const Token* previous = nullptr;
    const Token* previous_word = nullptr;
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
            // Separating adjacent minus tokens before a new whitespace
            // separator prevents MySQL from reading them as a line comment.
            if (options.lexer.dialect == SqlDialect::MySQL && previous && previous->type == TokenType::TK_MINUS) {
                size_t start = out.size();
                while (start && out[start - 1] == '-') --start;
                const size_t count = out.size() - start;
                if (count > 1) {
                    out.resize(start);
                    out += '-';
                    for (size_t n = 1; n < count; ++n) out += " -";
                }
            }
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
        const bool qualified = previous_word && previous_word->type == TokenType::TK_DOT;
        if (keyword(token) && !qualified) {
            // MySQL permits nonreserved keywords as case-sensitive table names.
            // Leave ambiguous words alone when changing keyword case.
            if (options.lexer.dialect == SqlDialect::PostgreSQL || !mysql_identifier_token(token))
                casing = options.keyword_case;
        } else if ((token.type == TokenType::TK_IDENTIFIER || (qualified && keyword(token))) &&
                   token.source.ptr == token.text.ptr) casing = options.identifier_case;
        append_case(out, spelling(token), casing);
        if (token.type == TokenType::TK_LPAREN) ++depth;
        previous = &token;
        if (!trivia(token) && token.type != TokenType::TK_MYSQL_OPTIMIZER_HINT) previous_word = &token;
    }
    if (!options.strip_whitespace) out.append(pending);
    else if (options.lexer.dialect == SqlDialect::MySQL && previous && line_comment(*previous) &&
             spelling(*previous) == "--" && !pending.empty()) out += pending.front();
    return out;
}

} // namespace sql_parser
