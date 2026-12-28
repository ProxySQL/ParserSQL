#ifndef SQL_PARSER_TOKENIZER_H
#define SQL_PARSER_TOKENIZER_H

#include "sql_parser/token.h"
#include "sql_parser/keywords_mysql.h"
#include "sql_parser/keywords_pgsql.h"

namespace sql_parser {

template <Dialect D>
class Tokenizer {
public:
    void reset(const char* input, size_t len) {
        start_ = input;
        cursor_ = input;
        consumed_token_end_ = input;
        end_ = input + len;
        has_peeked_ = false;
        has_error_ = false;
        has_fatal_error_ = false;
        has_user_variables_ = false;
        has_executable_comments_ = false;
        has_comments_ = false;
        hint_allowed_ = false;
        after_dot_ = false;
        parse_depth_ = 0;
        parse_depth_exceeded_ = false;
        paren_depth_ = 0;
        first_open_paren_ = nullptr;
        error_source_ = {};
    }

    // Shared by expression and query parsers using this tokenizer. Lookahead
    // copies retain a snapshot; parsing continues on the original tokenizer.
    void set_max_parse_depth(size_t depth) { max_parse_depth_ = depth < 128 ? depth : 128; }
    bool enter_parse() {
        if (parse_depth_ >= max_parse_depth_) {
            parse_depth_exceeded_ = true;
            flag_fatal_error_at(peek().source);
            return false;
        }
        ++parse_depth_;
        return true;
    }
    void leave_parse() { --parse_depth_; }
    bool parse_depth_exceeded() const { return parse_depth_exceeded_; }

    // True iff the tokenizer has emitted at least one TK_ERROR token since
    // the last reset(). Lets callers distinguish "couldn't build an AST"
    // from "the input was syntactically invalid" and surface the latter
    // as ParseResult::ERROR rather than PARTIAL.
    bool has_error() const { return has_error_; }
    bool has_fatal_error() const { return has_fatal_error_; }
    bool has_user_variables() const { return has_user_variables_; }
    bool has_executable_comments() const { return has_executable_comments_; }
    // Sticky since reset, including optimizer hints and executable comments.
    bool has_comments() const { return has_comments_; }
    // End of the last consumed token, or input_begin() before any consumption.
    // Peeking and consuming EOF do not change this boundary.
    const char* consumed_token_end() const { return consumed_token_end_; }
    StringRef error_source() const { return error_source_; }

    void set_mysql_backslash_escapes(bool enabled) { mysql_backslash_escapes_ = enabled; }
    bool mysql_backslash_escapes() const { return mysql_backslash_escapes_; }

    // Hook for parser-level (non-tokenizer) errors -- when the parser
    // detects clearly invalid input (e.g. `SET = X`, `SET x = ;`,
    // `SET x = ,foo`) it can flag the error so the eventual ParseResult
    // is ERROR rather than PARTIAL with a null AST.
    void flag_error() { has_error_ = true; }
    void flag_error_at(StringRef source) {
        has_error_ = true;
        if (error_source_.empty()) error_source_ = source;
    }
    void flag_fatal_error_at(StringRef source) {
        has_fatal_error_ = true;
        flag_error_at(source);
    }

    Token next_token() {
        Token token;
        if (has_peeked_) {
            has_peeked_ = false;
            token = peeked_;
        } else {
            token = scan_token();
        }
        if (token.type != TokenType::TK_EOF)
            consumed_token_end_ = token.source.ptr + token.source.len;
        return token;
    }

    Token peek() {
        if (!has_peeked_) {
            peeked_ = scan_token();
            has_peeked_ = true;
        }
        return peeked_;
    }

    void skip() { (void)next_token(); }

    // Expose start/end of input for remaining-input calculation and for
    // safe lookback (e.g. detecting whether an identifier token was source-
    // delimited via a preceding backtick / double-quote byte).
    const char* input_begin() const { return start_; }
    const char* input_end() const { return end_; }

private:
    const char* start_ = nullptr;
    const char* cursor_ = nullptr;
    const char* consumed_token_end_ = nullptr;
    const char* end_ = nullptr;
    Token peeked_;
    bool has_peeked_ = false;
    bool hint_allowed_ = false;
    bool after_dot_ = false;
    bool has_error_ = false;
    bool has_fatal_error_ = false;
    bool has_user_variables_ = false;
    bool has_executable_comments_ = false;
    bool has_comments_ = false;
    bool parse_depth_exceeded_ = false;
    size_t parse_depth_ = 0;
    size_t max_parse_depth_ = 128;
    bool mysql_backslash_escapes_ = true;
    uint32_t paren_depth_ = 0;
    const char* first_open_paren_ = nullptr;
    StringRef error_source_;

    uint32_t offset() const {
        return static_cast<uint32_t>(cursor_ - start_);
    }

    char current() const { return (cursor_ < end_) ? *cursor_ : '\0'; }
    char advance() {
        char c = current();
        if (cursor_ < end_) ++cursor_;
        return c;
    }
    char peek_char(size_t ahead = 0) const {
        const char* p = cursor_ + ahead;
        return (p < end_) ? *p : '\0';
    }

    void skip_whitespace_and_comments() {
        while (cursor_ < end_) {
            char c = *cursor_;

            // Whitespace
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                ++cursor_;
                continue;
            }

            // PostgreSQL accepts any `--` line comment. MySQL requires the
            // second dash to be followed by whitespace or a control byte.
            const bool dash_comment = c == '-' && peek_char(1) == '-' &&
                (D == Dialect::PostgreSQL ||
                 (cursor_ + 2 < end_ &&
                  (static_cast<unsigned char>(peek_char(2)) <= 0x20 ||
                   static_cast<unsigned char>(peek_char(2)) == 0x7f)));
            if (dash_comment) {
                has_comments_ = true;
                hint_allowed_ = false;
                cursor_ += 2;
                while (cursor_ < end_ && *cursor_ != '\n') ++cursor_;
                continue;
            }

            // # line comment (MySQL only)
            if constexpr (D == Dialect::MySQL) {
                if (c == '#') {
                    has_comments_ = true;
                    hint_allowed_ = false;
                    ++cursor_;
                    while (cursor_ < end_ && *cursor_ != '\n') ++cursor_;
                    continue;
                }
            }

            // /* block comment */
            if (c == '/' && peek_char(1) == '*') {
                has_comments_ = true;
                if constexpr (D == Dialect::MySQL) {
                    if (hint_allowed_ && peek_char(2) == '+') return;
                }
                hint_allowed_ = false;
                const char* comment_start = cursor_;
                cursor_ += 2;
                if constexpr (D == Dialect::PostgreSQL) {
                    // PostgreSQL supports nested block comments
                    int depth = 1;
                    while (cursor_ < end_ && depth > 0) {
                        if (*cursor_ == '/' && peek_char(1) == '*') {
                            ++depth;
                            cursor_ += 2;
                        } else if (*cursor_ == '*' && peek_char(1) == '/') {
                            --depth;
                            cursor_ += 2;
                        } else {
                            ++cursor_;
                        }
                    }
                    if (depth != 0) {
                        flag_fatal_error_at(StringRef{comment_start,
                            static_cast<uint32_t>(end_ - comment_start)});
                    }
                } else {
                    // MySQL: no nesting
                    const bool executable = cursor_ < end_ &&
                        (*cursor_ == '!' ||
                         (cursor_ + 1 < end_ && cursor_[0] == 'M' && cursor_[1] == '!'));
                    if (executable) has_executable_comments_ = true;
                    bool has_user_variable_marker = false;
                    bool closed = false;
                    while (cursor_ < end_) {
                        if (*cursor_ == '*' && peek_char(1) == '/') {
                            cursor_ += 2;
                            closed = true;
                            break;
                        }
                        if (*cursor_ == '@') has_user_variable_marker = true;
                        ++cursor_;
                    }
                    if (!closed) {
                        flag_fatal_error_at(StringRef{comment_start,
                            static_cast<uint32_t>(end_ - comment_start)});
                    }
                    // MySQL and MariaDB executable comments run as SQL. Until
                    // their contents are parsed exactly, preserve any possible
                    // user variable use and force conservative classification.
                    if (executable && has_user_variable_marker) {
                        has_user_variables_ = true;
                        flag_fatal_error_at(StringRef{comment_start,
                            static_cast<uint32_t>(cursor_ - comment_start)});
                    }
                }
                continue;
            }

            break;  // not whitespace or comment
        }
    }

    Token make_token(TokenType type, const char* text_start, uint32_t text_len,
                     const char* source_start = nullptr, uint32_t source_len = 0) {
        if (!source_start) {
            source_start = text_start;
            source_len = text_len;
        }
        if (type == TokenType::TK_ERROR) {
            has_error_ = true;
            if (error_source_.empty()) error_source_ = StringRef{source_start, source_len};
        }
        if (type == TokenType::TK_LPAREN) {
            if (paren_depth_ == 0) first_open_paren_ = source_start;
            ++paren_depth_;
        } else if (type == TokenType::TK_RPAREN && paren_depth_ > 0) {
            if (--paren_depth_ == 0) first_open_paren_ = nullptr;
        } else if (type == TokenType::TK_EOF && paren_depth_ > 0) {
            flag_fatal_error_at(StringRef{first_open_paren_,
                static_cast<uint32_t>(end_ - first_open_paren_)});
        }
        if (type == TokenType::TK_USER_VARIABLE) has_user_variables_ = true;
        if constexpr (D == Dialect::MySQL) {
            // MySQL lexes qualified components as identifiers, even when
            // spelled SELECT/UPDATE/etc.; they do not introduce hints.
            hint_allowed_ = !after_dot_ && (type == TokenType::TK_SELECT || type == TokenType::TK_INSERT ||
                type == TokenType::TK_UPDATE || type == TokenType::TK_DELETE || type == TokenType::TK_REPLACE);
            after_dot_ = type == TokenType::TK_DOT;
        }
        return Token{type, StringRef{text_start, text_len},
                     StringRef{source_start, source_len},
                     static_cast<uint32_t>(source_start - start_)};
    }

    // Validate one UTF-8 scalar without reading past the input. High bytes
    // participate in identifiers; do not split a name into ASCII keyword tokens.
    size_t utf8_identifier_char_length(const char* p) const {
        const size_t left = static_cast<size_t>(end_ - p);
        const auto c = static_cast<unsigned char>(*p);
        size_t n = c >= 0xc2 && c <= 0xdf ? 2 :
                   c >= 0xe0 && c <= 0xef ? 3 :
                   c >= 0xf0 && c <= 0xf4 ? 4 : 0;
        if (n == 0 || left < n) return 0;
        for (size_t i = 1; i < n; ++i) {
            const auto b = static_cast<unsigned char>(p[i]);
            if (b < 0x80 || b > 0xbf) return 0;
        }
        const auto second = static_cast<unsigned char>(p[1]);
        if ((c == 0xe0 && second < 0xa0) || (c == 0xed && second >= 0xa0) ||
            (c == 0xf0 && second < 0x90) || (c == 0xf4 && second >= 0x90)) return 0;
        return n;
    }

    // make_token() for an identifier or keyword: none of the bookkeeping for
    // errors, parentheses, end of input or user variables applies to a word.
    Token make_word_token(TokenType type, const char* start, uint32_t len) {
        if constexpr (D == Dialect::MySQL) {
            hint_allowed_ = !after_dot_ && (type == TokenType::TK_SELECT || type == TokenType::TK_INSERT ||
                type == TokenType::TK_UPDATE || type == TokenType::TK_DELETE || type == TokenType::TK_REPLACE);
            after_dot_ = false;
        }
        return Token{type, StringRef{start, len}, StringRef{start, len},
                     static_cast<uint32_t>(start - start_)};
    }

    // word_char_fold()[c] is c folded to lower case when c is an ASCII word
    // character ([A-Za-z0-9_]) and 0 otherwise. One load classifies the byte
    // and gives what the keyword hash consumes for it.
    static const uint8_t* word_char_fold() {
        struct Table {
            uint8_t fold[256];
            constexpr Table() : fold() {
                for (int c = 0; c < 256; ++c) {
                    if (c >= 'A' && c <= 'Z') fold[c] = static_cast<uint8_t>(c + 32);
                    else if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')
                        fold[c] = static_cast<uint8_t>(c);
                    else fold[c] = 0;
                }
            }
        };
        static constexpr Table table{};
        return table.fold;
    }

    Token scan_identifier_or_keyword() {
        const char* const start = cursor_;
        const char* const end = end_;
        const uint8_t* const fold = word_char_fold();
        const char* p = start;
        // The keyword hash is computed while the word is scanned. A word
        // with a non-ASCII character or a `$` is not a keyword.
        uint32_t hash = keyword_hash::HASH_SEED;
        bool keyword_candidate = true;
        while (p < end) {
            const auto c = static_cast<unsigned char>(*p);
            if (const uint8_t folded = fold[c]) {
                hash = (hash ^ folded) * 0x01000193u;
                ++p;
                continue;
            }
            if (c >= 0x80) {
                const size_t n = utf8_identifier_char_length(p);
                if (n == 0) {
                    cursor_ = p + 1;
                    return make_token(TokenType::TK_ERROR, start,
                                      static_cast<uint32_t>(cursor_ - start));
                }
                p += n;
                keyword_candidate = false;
                continue;
            }
            // PostgreSQL allows `$` as an identifier continuation char (but
            // not as the first char, which is enforced because $ at start
            // is handled by the $$ / $N branches in next_token_impl()).
            // e.g. `SET search_path = schema$1` — `schema$1` is a single
            // identifier, not `schema` followed by the placeholder `$1`.
            if (D == Dialect::PostgreSQL && c == '$' && p > start) {
                ++p;
                keyword_candidate = false;
                continue;
            }
            break;
        }
        cursor_ = p;
        const uint32_t len = static_cast<uint32_t>(p - start);

        // Keyword lookup
        TokenType kw = TokenType::TK_IDENTIFIER;
        if (keyword_candidate) {
            if constexpr (D == Dialect::MySQL) {
                kw = mysql_keywords::lookup_hashed(start, len, hash);
            } else {
                kw = pgsql_keywords::lookup_hashed(start, len, hash);
            }
        }
        return make_word_token(kw, start, len);
    }

    Token scan_number() {
        const char* start = cursor_;
        bool has_dot = false;
        while (cursor_ < end_ && *cursor_ >= '0' && *cursor_ <= '9') ++cursor_;
        if (cursor_ < end_ && *cursor_ == '.') {
            has_dot = true;
            ++cursor_;
            while (cursor_ < end_ && *cursor_ >= '0' && *cursor_ <= '9') ++cursor_;
        }
        bool has_exponent = false;
        if (cursor_ < end_ && (*cursor_ == 'e' || *cursor_ == 'E')) {
            has_exponent = true;
            ++cursor_;
            if (cursor_ < end_ && (*cursor_ == '+' || *cursor_ == '-')) ++cursor_;
            const char* exponent_digits = cursor_;
            while (cursor_ < end_ && *cursor_ >= '0' && *cursor_ <= '9') ++cursor_;
            if (cursor_ == exponent_digits) {
                return make_token(TokenType::TK_ERROR, start,
                    static_cast<uint32_t>(cursor_ - start));
            }
        }
        uint32_t len = static_cast<uint32_t>(cursor_ - start);
        return make_token(has_dot || has_exponent ? TokenType::TK_FLOAT : TokenType::TK_INTEGER,
                          start, len);
    }

    static bool is_hex_digit(char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') ||
               (c >= 'A' && c <= 'F');
    }

    static bool is_token_word_char(char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') ||
               (c >= 'A' && c <= 'Z') || c == '_' || c == '$';
    }

    Token scan_prefixed_base_literal(bool hex) {
        const char* start = cursor_;
        cursor_ += 2;
        const char* digits = cursor_;
        while (cursor_ < end_ && (hex ? is_hex_digit(*cursor_) : (*cursor_ == '0' || *cursor_ == '1'))) {
            ++cursor_;
        }
        bool invalid = cursor_ == digits;
        if (cursor_ < end_ && is_token_word_char(*cursor_)) {
            invalid = true;
            while (cursor_ < end_ && is_token_word_char(*cursor_)) ++cursor_;
        }
        uint32_t len = static_cast<uint32_t>(cursor_ - start);
        return make_token(invalid ? TokenType::TK_ERROR :
                          (hex ? TokenType::TK_HEX_LITERAL : TokenType::TK_BIT_LITERAL),
                          start, len);
    }

    Token scan_quoted_base_literal(bool hex) {
        const char* start = cursor_;
        cursor_ += 2; // prefix and opening quote
        bool invalid = false;
        while (cursor_ < end_ && *cursor_ != '\'') {
            if (hex ? !is_hex_digit(*cursor_) : (*cursor_ != '0' && *cursor_ != '1')) invalid = true;
            ++cursor_;
        }
        if (cursor_ >= end_) {
            return make_token(TokenType::TK_ERROR, start,
                              static_cast<uint32_t>(cursor_ - start));
        }
        ++cursor_;
        uint32_t len = static_cast<uint32_t>(cursor_ - start);
        if (hex && ((len - 3) & 1)) invalid = true; // quoted hex encodes whole bytes
        return make_token(invalid ? TokenType::TK_ERROR :
                          (hex ? TokenType::TK_HEX_LITERAL : TokenType::TK_BIT_LITERAL),
                          start, len);
    }

    Token scan_single_quoted_string(bool escape_prefix = false) {
        const char* source_start = cursor_;
        if (escape_prefix) ++cursor_;
        ++cursor_;  // skip opening quote
        const char* content_start = cursor_;
        while (cursor_ < end_) {
            if (*cursor_ == '\'') {
                // Check for doubled single-quote escape ('')
                if (cursor_ + 1 < end_ && *(cursor_ + 1) == '\'') {
                    cursor_ += 2;  // skip both quotes
                    continue;
                }
                break;  // end of string
            }
            if (*cursor_ == '\\' && ((D == Dialect::MySQL && mysql_backslash_escapes_) || escape_prefix)) {
                ++cursor_;  // skip escaped char
                if (cursor_ < end_) ++cursor_;
            } else {
                ++cursor_;
            }
        }
        uint32_t len = static_cast<uint32_t>(cursor_ - content_start);
        if (cursor_ >= end_) {
            return make_token(TokenType::TK_ERROR, source_start,
                              static_cast<uint32_t>(cursor_ - source_start));
        }
        ++cursor_;  // skip closing quote
        return make_token(TokenType::TK_STRING, content_start, len, source_start,
                          static_cast<uint32_t>(cursor_ - source_start));
    }

    Token scan_double_quoted_string() {
        const char* source_start = cursor_;
        ++cursor_;
        const char* content_start = cursor_;
        while (cursor_ < end_) {
            if (*cursor_ == '"') {
                if (cursor_ + 1 < end_ && cursor_[1] == '"') {
                    cursor_ += 2;
                    continue;
                }
                break;
            }
            if (*cursor_ == '\\' && mysql_backslash_escapes_) {
                ++cursor_;
                if (cursor_ < end_) ++cursor_;
            } else {
                ++cursor_;
            }
        }
        uint32_t len = static_cast<uint32_t>(cursor_ - content_start);
        if (cursor_ >= end_) {
            return make_token(TokenType::TK_ERROR, source_start,
                              static_cast<uint32_t>(cursor_ - source_start));
        }
        ++cursor_;
        return make_token(TokenType::TK_STRING, content_start, len, source_start,
                          static_cast<uint32_t>(cursor_ - source_start));
    }

    Token scan_mysql_user_variable() {
        has_user_variables_ = true;
        const char* source_start = cursor_;
        ++cursor_; // @
        if (cursor_ >= end_) return make_token(TokenType::TK_AT, source_start, 1);

        char delimiter = *cursor_;
        if (delimiter == '\'' || delimiter == '"' || delimiter == '`') {
            ++cursor_;
            const char* content_start = cursor_;
            while (cursor_ < end_) {
                if (*cursor_ == delimiter) {
                    if (cursor_ + 1 < end_ && cursor_[1] == delimiter) {
                        cursor_ += 2;
                        continue;
                    }
                    uint32_t text_len = static_cast<uint32_t>(cursor_ - content_start);
                    ++cursor_;
                    return make_token(TokenType::TK_USER_VARIABLE, content_start, text_len,
                                      source_start,
                                      static_cast<uint32_t>(cursor_ - source_start));
                }
                if (*cursor_ == '\\') {
                    ++cursor_;
                    if (cursor_ < end_) ++cursor_;
                } else {
                    ++cursor_;
                }
            }
            return make_token(TokenType::TK_ERROR, source_start,
                              static_cast<uint32_t>(cursor_ - source_start));
        }

        const char* name_start = cursor_;
        while (cursor_ < end_) {
            char c = *cursor_;
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '$') {
                ++cursor_;
            } else {
                break;
            }
        }
        if (cursor_ == name_start) return make_token(TokenType::TK_AT, source_start, 1);
        return make_token(TokenType::TK_USER_VARIABLE, name_start,
                          static_cast<uint32_t>(cursor_ - name_start), source_start,
                          static_cast<uint32_t>(cursor_ - source_start));
    }

    // MySQL: backtick-quoted identifier
    // Unclosed backticks emit TK_ERROR so the parser can fail cleanly with
    // ParseResult::ERROR -- otherwise the tokenizer would silently swallow
    // the rest of the input as one giant identifier (e.g. `SET x = `foo`
    // would become identifier `foo` followed by an unclosed-backtick scan
    // that consumes everything to EOF as another identifier).
    Token scan_backtick_identifier() {
        const char* open_pos = cursor_;
        ++cursor_;  // skip opening backtick
        const char* content_start = cursor_;
        while (cursor_ < end_) {
            if (*cursor_ == '`') {
                if (cursor_ + 1 < end_ && cursor_[1] == '`') { cursor_ += 2; continue; }
                break;
            }
            ++cursor_;
        }
        if (cursor_ >= end_) {
            return make_token(TokenType::TK_ERROR, open_pos, 1);
        }
        uint32_t len = static_cast<uint32_t>(cursor_ - content_start);
        ++cursor_;  // skip closing backtick
        return make_token(TokenType::TK_IDENTIFIER, content_start, len, open_pos,
                          static_cast<uint32_t>(cursor_ - open_pos));
    }

    // PostgreSQL: double-quoted identifier
    // Unclosed `"` emits TK_ERROR -- same rationale as scan_backtick_identifier
    // above. `SET search_path = "unclosed_quote, public` would otherwise be
    // treated as identifier `unclosed_quote, public` (commas, spaces and all),
    // pass validation, and corrupt search_path with garbage.
    Token scan_double_quoted_identifier() {
        const char* open_pos = cursor_;
        ++cursor_;  // skip opening quote
        const char* content_start = cursor_;
        while (cursor_ < end_) {
            if (*cursor_ == '"') {
                if (cursor_ + 1 < end_ && cursor_[1] == '"') { cursor_ += 2; continue; }
                break;
            }
            ++cursor_;
        }
        if (cursor_ >= end_) {
            return make_token(TokenType::TK_ERROR, open_pos, 1);
        }
        uint32_t len = static_cast<uint32_t>(cursor_ - content_start);
        ++cursor_;  // skip closing quote
        return make_token(TokenType::TK_IDENTIFIER, content_start, len, open_pos,
                          static_cast<uint32_t>(cursor_ - open_pos));
    }

    // PostgreSQL dollar quotes preserve their complete delimiter for emission.
    Token scan_dollar_string(uint32_t delimiter_len = 2) {
        const char* source_start = cursor_;
        cursor_ += delimiter_len;
        const char* content_start = cursor_;
        while (cursor_ < end_) {
            if (*cursor_ == '$' && static_cast<size_t>(end_ - cursor_) >= delimiter_len &&
                std::memcmp(cursor_, source_start, delimiter_len) == 0) {
                uint32_t len = static_cast<uint32_t>(cursor_ - content_start);
                cursor_ += delimiter_len;
                return make_token(TokenType::TK_STRING, content_start, len, source_start,
                                  static_cast<uint32_t>(cursor_ - source_start));
            }
            ++cursor_;
        }
        return make_token(TokenType::TK_ERROR, source_start,
                          static_cast<uint32_t>(cursor_ - source_start));
    }

    static bool pg_operator_char(char c) {
        switch (c) {
            case '~': case '!': case '@': case '#': case '^': case '&': case '|':
            case '`': case '?': case '+': case '-': case '*': case '/': case '%':
            case '<': case '>': case '=': return true;
            default: return false;
        }
    }

    // Token type of a one-character PostgreSQL operator.
    static TokenType pg_single_operator(char c) {
        switch (c) {
            case '+': return TokenType::TK_PLUS;
            case '-': return TokenType::TK_MINUS;
            case '*': return TokenType::TK_ASTERISK;
            case '/': return TokenType::TK_SLASH;
            case '%': return TokenType::TK_PERCENT;
            case '^': return TokenType::TK_CARET;
            case '=': return TokenType::TK_EQUAL;
            case '<': return TokenType::TK_LESS;
            case '>': return TokenType::TK_GREATER;
            default: return TokenType::TK_PG_OPERATOR;
        }
    }

    Token scan_pg_operator() {
        const char* start = cursor_;
        while (cursor_ < end_ && pg_operator_char(*cursor_)) {
            if ((*cursor_ == '/' && peek_char(1) == '*') ||
                (*cursor_ == '-' && peek_char(1) == '-')) break;
            ++cursor_;
        }
        // SQL operators followed by a sign form separate tokens, except when
        // a non-SQL operator character makes the whole name unambiguous.
        if (cursor_ - start > 1 && (cursor_[-1] == '+' || cursor_[-1] == '-')) {
            bool special = false;
            for (const char* p = start; p < cursor_ - 1; ++p)
                if (std::strchr("~!@#^&|`?%", *p)) { special = true; break; }
            if (!special)
                while (cursor_ - start > 1 && (cursor_[-1] == '+' || cursor_[-1] == '-')) --cursor_;
        }
        const uint32_t len = static_cast<uint32_t>(cursor_ - start);
        TokenType type = TokenType::TK_PG_OPERATOR;
        if (len >= 64) type = TokenType::TK_ERROR;
        else if (len == 1) {
            type = pg_single_operator(*start);
        } else if (len == 2) {
            if (start[0] == '<' && start[1] == '=') type = TokenType::TK_LESS_EQUAL;
            else if (start[0] == '>' && start[1] == '=') type = TokenType::TK_GREATER_EQUAL;
            else if ((start[0] == '<' && start[1] == '>') || (start[0] == '!' && start[1] == '='))
                type = TokenType::TK_NOT_EQUAL;
            else if (start[0] == '=' && start[1] == '>') type = TokenType::TK_NAMED_ARGUMENT;
        }
        return make_token(type, start, len);
    }

    Token scan_token() {
        // The usual separator is one space. Beyond it, whitespace is at most
        // ' ' and a comment starts with '-', '/' or '#': any other byte
        // begins a token right here.
        if (cursor_ < end_ && *cursor_ == ' ') ++cursor_;
        if (cursor_ < end_) {
            const auto first = static_cast<unsigned char>(*cursor_);
            if (first <= ' ' || first == '-' || first == '/' || first == '#')
                skip_whitespace_and_comments();
        }

        if (cursor_ >= end_) {
            return make_token(TokenType::TK_EOF, cursor_, 0);
        }

        char c = *cursor_;

        // Punctuation that is a token by itself in both dialects: it starts
        // no literal, comment, hint or longer operator.
        switch (c) {
            case '(': { const char* s = cursor_++; return make_token(TokenType::TK_LPAREN, s, 1); }
            case ')': { const char* s = cursor_++; return make_token(TokenType::TK_RPAREN, s, 1); }
            case '[': { const char* s = cursor_++; return make_token(TokenType::TK_LBRACKET, s, 1); }
            case ']': { const char* s = cursor_++; return make_token(TokenType::TK_RBRACKET, s, 1); }
            case ',': { const char* s = cursor_++; return make_token(TokenType::TK_COMMA, s, 1); }
            case ';': { const char* s = cursor_++; return make_token(TokenType::TK_SEMICOLON, s, 1); }
            default: break;
        }

        if constexpr (D == Dialect::MySQL) {
            if (hint_allowed_ && c == '/' && peek_char(1) == '*' && peek_char(2) == '+') {
                const char* begin = cursor_;
                cursor_ += 3;
                while (cursor_ < end_ && !(*cursor_ == '*' && peek_char(1) == '/')) ++cursor_;
                if (cursor_ == end_) {
                    flag_fatal_error_at({begin, static_cast<uint32_t>(cursor_ - begin)});
                    return make_token(TokenType::TK_ERROR, begin, static_cast<uint32_t>(cursor_ - begin));
                }
                cursor_ += 2;
                return make_token(TokenType::TK_MYSQL_OPTIMIZER_HINT, begin, static_cast<uint32_t>(cursor_ - begin));
            }
            if ((c == 'x' || c == 'X') && peek_char(1) == '\'') {
                return scan_quoted_base_literal(true);
            }
            if ((c == 'b' || c == 'B') && peek_char(1) == '\'') {
                return scan_quoted_base_literal(false);
            }
            if (c == '0' && (peek_char(1) == 'x' || peek_char(1) == 'X')) {
                return scan_prefixed_base_literal(true);
            }
            if (c == '0' && (peek_char(1) == 'b' || peek_char(1) == 'B')) {
                return scan_prefixed_base_literal(false);
            }
        }

        if constexpr (D == Dialect::PostgreSQL) {
            if ((c == 'E' || c == 'e') && peek_char(1) == '\'')
                return scan_single_quoted_string(true);
        }

        // Identifiers and keywords
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' ||
            static_cast<unsigned char>(c) >= 0x80) {
            return scan_identifier_or_keyword();
        }

        // Numbers
        if (c >= '0' && c <= '9') {
            return scan_number();
        }

        // Dot — could be start of .123 float or just dot
        if (c == '.' && cursor_ + 1 < end_ &&
            peek_char(1) >= '0' && peek_char(1) <= '9') {
            return scan_number();
        }

        // String literals
        if (c == '\'') return scan_single_quoted_string();

        // MySQL: double-quoted strings; PostgreSQL: double-quoted identifiers
        if (c == '"') {
            if constexpr (D == Dialect::MySQL) {
                return scan_double_quoted_string();
            } else {
                return scan_double_quoted_identifier();
            }
        }

        // Backtick identifier (MySQL only)
        if constexpr (D == Dialect::MySQL) {
            if (c == '`') return scan_backtick_identifier();
        }

        if constexpr (D == Dialect::PostgreSQL) {
            if (pg_operator_char(c)) {
                // An operator character followed by something else is a
                // one-character operator: no run to scan, and no comment can
                // start here (those were skipped above).
                if (cursor_ + 1 >= end_ || !pg_operator_char(cursor_[1])) {
                    const char* s = cursor_;
                    ++cursor_;
                    return make_token(pg_single_operator(c), s, 1);
                }
                return scan_pg_operator();
            }
        }

        // @ and @@
        if (c == '@') {
            if (peek_char(1) == '@') {
                const char* s = cursor_;
                cursor_ += 2;
                return make_token(TokenType::TK_DOUBLE_AT, s, 2);
            }
            if constexpr (D == Dialect::MySQL) {
                return scan_mysql_user_variable();
            } else {
                const char* s = cursor_;
                ++cursor_;
                return make_token(TokenType::TK_AT, s, 1);
            }
        }

        // $ — PostgreSQL: $N placeholder or $$string$$
        if constexpr (D == Dialect::PostgreSQL) {
            if (c == '$') {
                if (peek_char(1) == '$') {
                    return scan_dollar_string();
                }
                if (peek_char(1) >= '0' && peek_char(1) <= '9') {
                    const char* start = cursor_;
                    ++cursor_;  // skip $
                    while (cursor_ < end_ && *cursor_ >= '0' && *cursor_ <= '9')
                        ++cursor_;
                    uint32_t len = static_cast<uint32_t>(cursor_ - start);
                    return make_token(TokenType::TK_DOLLAR_NUM, start, len);
                }
                const char* tag_end = cursor_ + 1;
                if (tag_end < end_ && ((*tag_end >= 'a' && *tag_end <= 'z') ||
                    (*tag_end >= 'A' && *tag_end <= 'Z') || *tag_end == '_' ||
                    static_cast<unsigned char>(*tag_end) >= 128)) {
                    ++tag_end;
                    while (tag_end < end_ && ((*tag_end >= 'a' && *tag_end <= 'z') ||
                        (*tag_end >= 'A' && *tag_end <= 'Z') ||
                        (*tag_end >= '0' && *tag_end <= '9') || *tag_end == '_' ||
                        static_cast<unsigned char>(*tag_end) >= 128)) ++tag_end;
                    if (tag_end < end_ && *tag_end == '$')
                        return scan_dollar_string(static_cast<uint32_t>(tag_end + 1 - cursor_));
                }
                // A dollar sign outside a quoted delimiter or parameter is invalid.
                {
                    const char* start = cursor_;
                    ++cursor_;  // consume $ so error offset is precise
                    return make_token(TokenType::TK_ERROR, start, 1);
                }
            }
        }

        // Two-character operators
        if (cursor_ + 1 < end_) {
            char c2 = peek_char(1);

            if constexpr (D == Dialect::MySQL) {
                if (c == '<' && c2 == '=' && peek_char(2) == '>') {
                    const char* start = cursor_;
                    cursor_ += 3;
                    return make_token(TokenType::TK_MYSQL_NULL_SAFE_EQUAL, start, 3);
                }
                if (c == '&' && c2 == '&') {
                    const char* start = cursor_;
                    cursor_ += 2;
                    return make_token(TokenType::TK_MYSQL_LOGICAL_AND, start, 2);
                }
                if (c == '-' && c2 == '>') {
                    const char* start = cursor_;
                    cursor_ += 2;
                    if (cursor_ < end_ && *cursor_ == '>') ++cursor_;
                    return make_token(TokenType::TK_MYSQL_JSON_ARROW, start,
                        static_cast<uint32_t>(cursor_ - start));
                }
            }

            if (c == '<' && c2 == '<') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_SHIFT_LEFT, s, 2); }
            if (c == '>' && c2 == '>') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_SHIFT_RIGHT, s, 2); }
            if (c == '<' && c2 == '=') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_LESS_EQUAL, s, 2); }
            if (c == '>' && c2 == '=') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_GREATER_EQUAL, s, 2); }
            if (c == '!' && c2 == '=') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_NOT_EQUAL, s, 2); }
            if (c == '<' && c2 == '>') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_NOT_EQUAL, s, 2); }
            if (c == '|' && c2 == '|') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_DOUBLE_PIPE, s, 2); }

            if (c == ':' && c2 == '=') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_COLON_EQUAL, s, 2); }

            if constexpr (D == Dialect::PostgreSQL) {
                if (c == ':' && c2 == ':') { auto s = cursor_; cursor_ += 2; return make_token(TokenType::TK_DOUBLE_COLON, s, 2); }
            }
        }

        // Single-character operators/punctuation
        const char* s = cursor_;
        ++cursor_;
        switch (c) {
            case '(': return make_token(TokenType::TK_LPAREN, s, 1);
            case ')': return make_token(TokenType::TK_RPAREN, s, 1);
            case '[': return make_token(TokenType::TK_LBRACKET, s, 1);
            case ']': return make_token(TokenType::TK_RBRACKET, s, 1);
            case ',': return make_token(TokenType::TK_COMMA, s, 1);
            case ';': return make_token(TokenType::TK_SEMICOLON, s, 1);
            case '.': return make_token(TokenType::TK_DOT, s, 1);
            case '*': return make_token(TokenType::TK_ASTERISK, s, 1);
            case '+': return make_token(TokenType::TK_PLUS, s, 1);
            case '-': return make_token(TokenType::TK_MINUS, s, 1);
            case '/': return make_token(TokenType::TK_SLASH, s, 1);
            case '%': return make_token(TokenType::TK_PERCENT, s, 1);
            case '=': return make_token(TokenType::TK_EQUAL, s, 1);
            case '<': return make_token(TokenType::TK_LESS, s, 1);
            case '>': return make_token(TokenType::TK_GREATER, s, 1);
            case '&': return make_token(TokenType::TK_AMPERSAND, s, 1);
            case '|': return make_token(TokenType::TK_PIPE, s, 1);
            case '^': return make_token(TokenType::TK_CARET, s, 1);
            case '~': return make_token(TokenType::TK_TILDE, s, 1);
            case '!': return make_token(TokenType::TK_EXCLAIM, s, 1);
            case ':': return make_token(TokenType::TK_COLON, s, 1);
            case '?': return make_token(TokenType::TK_QUESTION, s, 1);
            case '#': return make_token(TokenType::TK_HASH, s, 1);
            default:  return make_token(TokenType::TK_ERROR, s, 1);
        }
    }
};

template <Dialect D>
class ParseDepthGuard {
public:
    explicit ParseDepthGuard(Tokenizer<D>& tokenizer)
        : tokenizer_(tokenizer), entered_(tokenizer.enter_parse()) {}
    ~ParseDepthGuard() { if (entered_) tokenizer_.leave_parse(); }
    explicit operator bool() const { return entered_; }
    ParseDepthGuard(const ParseDepthGuard&) = delete;
    ParseDepthGuard& operator=(const ParseDepthGuard&) = delete;
private:
    Tokenizer<D>& tokenizer_;
    bool entered_;
};

} // namespace sql_parser

#endif // SQL_PARSER_TOKENIZER_H
