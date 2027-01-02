#ifndef SQL_PARSER_TOKENIZER_H
#define SQL_PARSER_TOKENIZER_H

#include "sql_parser/token.h"
#include "sql_parser/detail/byte_scan.h"
#include "sql_parser/arena.h"
#include "sql_parser/keywords_mysql.h"
#include "sql_parser/keywords_pgsql.h"

namespace sql_parser {

// What the lookahead of one parse may spend. The parser's own tokenizer reads
// the input once; copies of it made for lookahead, and rewinds of it to an
// earlier copy, read input again, and a rescan at every level of a deep or
// long construct would make the work grow faster than the input. Those
// rescans are charged here, by the bytes they cover, when a copy is dropped
// or the tokenizer rewinds (nothing is counted per token); the budget is
// proportional to the input, which keeps the work linear. Once spent, a new
// copy or rewind finds the input ended and the parse is refused. The arena
// zeroes `bytes_left` when it refuses an allocation (see
// Arena::zero_on_exhaustion).
struct ParseBudget {
    size_t bytes_left = static_cast<size_t>(-1);
    const Arena* arena = nullptr;
    bool exhausted = false;  // by rescans, not by the arena
    // A run of '(' that starts no query (MySQL): every '(' in [begin, end)
    // opens a run ending at the same token, so its answer is known.
    const char* no_query_run_begin = nullptr;
    const char* no_query_run_end = nullptr;

    // Budget for an input of `len` bytes. The floor covers the lookahead of
    // nesting up to the depth limit.
    static size_t bytes_for(size_t len) { return (1u << 20) + 16 * len; }

    void start(size_t len) {
        bytes_left = bytes_for(len);
        exhausted = false;
        no_query_run_begin = no_query_run_end = nullptr;
    }
    void charge(size_t bytes) {
        // A budget spent to the last byte is exhausted: lookahead already
        // finds the input ended, so the parse must be refused.
        if (bytes < bytes_left) { bytes_left -= bytes; return; }
        bytes_left = 0;
        if (!arena || !arena->exhausted()) exhausted = true;
    }
    bool spent() const { return bytes_left == 0; }
};

// Rare token forms are kept out of line, so the common paths of
// scan_token() stay small enough to inline.
#if defined(__GNUC__) || defined(__clang__)
#define SQL_PARSER_NOINLINE __attribute__((noinline))
#define SQL_PARSER_ALWAYS_INLINE inline __attribute__((always_inline))
#else
#define SQL_PARSER_NOINLINE
#define SQL_PARSER_ALWAYS_INLINE inline
#endif

// The state of a Tokenizer, apart from its copy semantics.
struct TokenizerFields {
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
    bool mysql_backslash_escapes_ = true;
    bool mysql_ansi_quotes_ = false;
    bool pg_standard_conforming_strings_ = true;
    bool has_unicode_names_ = false;
    char unicode_escape_ = '\\';  // of the last U&"..." identifier scanned
    bool has_executable_comments_ = false;
    bool has_comments_ = false;
    bool parse_depth_exceeded_ = false;
    bool allow_mysql_named_placeholders_ = false;
    size_t parse_depth_ = 0;
    size_t chain_depth_ = 0;
    ParseBudget* budget_ = nullptr;
    bool lookahead_copy_ = false;           // a copy, for lookahead
    const char* charged_to_ = nullptr;      // a copy's work is charged up to here
    size_t max_parse_depth_ = 128;
    uint32_t paren_depth_ = 0;
    const char* first_open_paren_ = nullptr;
    StringRef error_source_;
};

template <Dialect D>
class Tokenizer : private TokenizerFields {
public:
    Tokenizer() = default;
    // A copy is lookahead: what it reads is charged to the parse's budget
    // when it is dropped or overwritten. Once the budget is spent, a new copy
    // finds the input ended.
    Tokenizer(const Tokenizer& other) : TokenizerFields(other) {
        lookahead_copy_ = true;
        charged_to_ = cursor_;
        if (budget_ && budget_->spent()) end_input();
    }
    // Assigning a copy back moves this tokenizer: forward over what the copy
    // read (charged with the copy), or back to an earlier copy, a rewind,
    // charged now for the input it will read again.
    Tokenizer& operator=(const Tokenizer& other) {
        if (this == &other) return *this;
        if (lookahead_copy_) charge_reading();
        else if (budget_ && other.start_ == start_ && other.cursor_ < cursor_)
            budget_->charge(static_cast<size_t>(cursor_ - other.cursor_));
        const bool copy = lookahead_copy_;
        TokenizerFields::operator=(other);
        lookahead_copy_ = copy;
        charged_to_ = cursor_;
        if (budget_ && budget_->spent()) end_input();
        return *this;
    }
    ~Tokenizer() { if (lookahead_copy_) charge_reading(); }

    void reset(const char* input, size_t len) {
        start_ = input;
        cursor_ = input;
        consumed_token_end_ = input;
        has_unicode_names_ = false;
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
        chain_depth_ = 0;
        charged_to_ = input;
        parse_depth_exceeded_ = false;
        paren_depth_ = 0;
        first_open_paren_ = nullptr;
        error_source_ = {};
    }

    // Shared by expression and query parsers using this tokenizer. Lookahead
    // copies retain a snapshot; parsing continues on the original tokenizer.
    void set_max_parse_depth(size_t depth) { max_parse_depth_ = depth < 128 ? depth : 128; }
    // The parse's budget (see ParseBudget); copies of this tokenizer share it.
    void set_budget(ParseBudget* budget) { budget_ = budget; }
    ParseBudget* budget() const { return budget_; }
    void set_allow_mysql_named_placeholders(bool allow) { allow_mysql_named_placeholders_ = allow; }
    bool allows_mysql_named_placeholders() const { return allow_mysql_named_placeholders_; }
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
    // Recursion levels still available to the parse.
    size_t depth_left() const { return max_parse_depth_ > parse_depth_ ? max_parse_depth_ - parse_depth_ : 0; }
    // A link of a chain a loop builds left-deep: no stack, but one more tree
    // level. Links and recursion levels together stay within kMaxAstDepth.
    bool enter_chain() {
        if (parse_depth_ + chain_depth_ + 1 >= kMaxAstDepth) {
            parse_depth_exceeded_ = true;
            flag_fatal_error_at(peek().source);
            return false;
        }
        ++chain_depth_;
        return true;
    }
    void leave_chain(size_t links) { chain_depth_ -= links; }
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

    // True when a PostgreSQL U&"..." identifier with escapes was scanned
    // since reset(). Such a token's text is its undecoded body; the parser
    // decodes the names in its tree (see pg_unicode_identifier_name()).
    bool has_unicode_names() const { return has_unicode_names_; }

    // The decoded name, in delimited form (each quote doubled), of the
    // U&"..." identifier whose spelling starts at `spelling`; `out` receives
    // at most `body.len` bytes. Returns the length, or 0 when `spelling`
    // does not start a valid U&"..." identifier with that body.
    static uint32_t pg_unicode_identifier_name(const char* spelling, const char* input_end,
                                               StringRef body, char* out) {
        Tokenizer scanner;
        scanner.reset(spelling, static_cast<size_t>(input_end - spelling));
        const Token token = scanner.next_token();
        if (token.type != TokenType::TK_IDENTIFIER || token.source.ptr != spelling ||
            token.text.ptr != body.ptr || token.text.len != body.len)
            return 0;
        uint32_t length = 0;
        if (!pg_unicode_decode<true>(body.ptr, body.ptr + body.len, scanner.unicode_escape_, '"', out, length))
            return 0;
        return length;
    }

    void set_mysql_backslash_escapes(bool enabled) { mysql_backslash_escapes_ = enabled; }
    bool mysql_backslash_escapes() const { return mysql_backslash_escapes_; }
    void set_mysql_ansi_quotes(bool enabled) { mysql_ansi_quotes_ = enabled; }
    bool mysql_ansi_quotes() const { return mysql_ansi_quotes_; }

    // PostgreSQL standard_conforming_strings. Off, a backslash escapes the
    // next character in '...' strings and a U&'...' string is an error, as
    // on the server. No effect for MySQL.
    void set_pg_standard_conforming_strings(bool enabled) { pg_standard_conforming_strings_ = enabled; }
    bool pg_standard_conforming_strings() const { return pg_standard_conforming_strings_; }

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
        // Built in place from either source: no default-constructed token
        // that is then overwritten.
        Token token = has_peeked_ ? take_peeked() : scan_token();
        if (token.type != TokenType::TK_EOF)
            consumed_token_end_ = token.source.ptr + token.source.len;
        return token;
    }

    // Tooling stream: preserve trivia and all bytes consumed by an error
    // token. Use on a freshly reset tokenizer, without mixing peek/next_token.
    // Generic mode adds common vendor quoting and template forms to the
    // PostgreSQL lexer. It is lexical only, and never enables a new grammar.
    template <bool Generic = false>
    Token next_lossless_token() {
        Token token = scan_token<true, Generic>();
        if (token.type == TokenType::TK_ERROR) {
            token.source.len = static_cast<uint32_t>(cursor_ - token.source.ptr);
            token.text = token.source;
        }
        if constexpr (Generic) {
            if (token.type == TokenType::TK_IDENTIFIER && token.source.ptr == token.text.ptr)
                token.type = mysql_keywords::lookup(token.text.ptr, token.text.len);
        }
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

    Token take_peeked() {
        has_peeked_ = false;
        return peeked_;
    }

    // Expose start/end of input for remaining-input calculation and for
    // safe lookback (e.g. detecting whether an identifier token was source-
    // delimited via a preceding backtick / double-quote byte).
    const char* input_begin() const { return start_; }
    const char* input_end() const { return end_; }

private:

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

    template <bool PreserveTrivia = false>
    TokenType skip_whitespace_and_comments() {
        while (cursor_ < end_) {
            char c = *cursor_;

            // Whitespace (PostgreSQL's form feed and vertical tab below).
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                ++cursor_;
                if constexpr (PreserveTrivia) {
                    while (cursor_ < end_ && (*cursor_ == ' ' || *cursor_ == '\t' ||
                           *cursor_ == '\n' || *cursor_ == '\r' ||
                           (D == Dialect::PostgreSQL && (*cursor_ == '\f' || *cursor_ == '\v')))) ++cursor_;
                    return TokenType::TK_WHITESPACE;
                }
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
                // A PostgreSQL line comment also ends at a carriage return.
                while (cursor_ < end_ && *cursor_ != '\n' &&
                       (D == Dialect::MySQL || *cursor_ != '\r')) ++cursor_;
                if constexpr (PreserveTrivia) return TokenType::TK_COMMENT;
                continue;
            }

            // # line comment (MySQL only)
            if constexpr (D == Dialect::MySQL) {
                if (c == '#') {
                    has_comments_ = true;
                    hint_allowed_ = false;
                    ++cursor_;
                    while (cursor_ < end_ && *cursor_ != '\n') ++cursor_;
                    if constexpr (PreserveTrivia) return TokenType::TK_COMMENT;
                    continue;
                }
            }

            // /* block comment */
            if (c == '/' && peek_char(1) == '*') {
                has_comments_ = true;
                if constexpr (D == Dialect::MySQL) {
                    if (hint_allowed_ && peek_char(2) == '+') return TokenType::TK_EOF;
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
                        if constexpr (PreserveTrivia) return TokenType::TK_ERROR;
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
                        if constexpr (PreserveTrivia) return TokenType::TK_ERROR;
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
                if constexpr (PreserveTrivia) return TokenType::TK_COMMENT;
                continue;
            }

            // PostgreSQL also separates tokens with form feed and vertical
            // tab; tested last to keep the common loop short.
            if (D == Dialect::PostgreSQL && (c == '\f' || c == '\v')) {
                ++cursor_;
                if constexpr (PreserveTrivia) {
                    while (cursor_ < end_ && (*cursor_ == ' ' || *cursor_ == '\t' ||
                           *cursor_ == '\n' || *cursor_ == '\r' || *cursor_ == '\f' || *cursor_ == '\v')) ++cursor_;
                    return TokenType::TK_WHITESPACE;
                }
                continue;
            }
            break;  // not whitespace or comment
        }
        return TokenType::TK_EOF;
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

    static bool pg_ident_start(char c) {
        const auto u = static_cast<unsigned char>(c);
        return (u >= 'a' && u <= 'z') || (u >= 'A' && u <= 'Z') || u == '_' || u >= 0x80;
    }
    static bool pg_ident_char(char c) {
        return pg_ident_start(c) || (c >= '0' && c <= '9') || c == '$';
    }
    static bool pg_digit(char c, unsigned base) {
        if (base == 16) return is_hex_digit(c);
        return c >= '0' && c < static_cast<char>('0' + base);
    }
    // digit (_? digit)*: one underscore may separate two digits.
    const char* pg_digit_run(const char* p, unsigned base) const {
        while (true) {
            while (p < end_ && pg_digit(*p, base)) ++p;
            if (p + 1 < end_ && *p == '_' && pg_digit(p[1], base)) { ++p; continue; }
            return p;
        }
    }
    // A PostgreSQL numeric literal or parameter ends at cursor_. Identifier
    // characters directly after it are trailing junk: the whole run is an
    // error, as `1a`, `0x1g`, `1.x` and `$1a` are on the server.
    Token pg_number_token(const char* start, TokenType type) {
        if (cursor_ < end_ && pg_ident_start(*cursor_)) return pg_number_junk(start);
        return make_token(type, start, static_cast<uint32_t>(cursor_ - start));
    }
    // A copy's reading since it was made (or last charged).
    void charge_reading() {
        if (budget_ && cursor_ > charged_to_) budget_->charge(static_cast<size_t>(cursor_ - charged_to_));
        charged_to_ = cursor_;
    }
    // The budget is spent: the input ends here, an error.
    SQL_PARSER_NOINLINE void end_input() {
        flag_fatal_error_at(StringRef{cursor_, 0});
        cursor_ = end_;
        charged_to_ = end_;
        has_peeked_ = false;
    }

    SQL_PARSER_NOINLINE Token pg_number_junk(const char* start) {
        while (cursor_ < end_ && pg_ident_char(*cursor_)) ++cursor_;
        return make_token(TokenType::TK_ERROR, start, static_cast<uint32_t>(cursor_ - start));
    }

    // PostgreSQL numeric constants: decimal integers with optional `_`
    // separators, 0x/0o/0b integers, decimals and reals. A prefix without
    // digits (`0x`, `0x_`) and an exponent sign without digits (`1e+`) are
    // errors.
    // Bytes after the digits of a numeric literal that end it: everything but
    // [A-Za-z0-9_.] and non-ASCII bytes, which the full rules must see
    // (fractions, exponents, separators, base prefixes, trailing junk).
    static const bool* pg_number_end() {
        struct Table {
            bool end[256];
            constexpr Table() : end() {
                for (int c = 0; c < 256; ++c)
                    end[c] = !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                               (c >= '0' && c <= '9') || c == '_' || c == '.' || c >= 0x80);
            }
        };
        static constexpr Table table{};
        return table.end;
    }

    SQL_PARSER_ALWAYS_INLINE Token scan_pg_number() {
        // Fast path: digits, an optional fraction and exponent, ended by a
        // byte that cannot continue a literal. Separators, base prefixes
        // (`0x1F` stops at the `x`), `1..`, a dangling exponent and trailing
        // junk take the full rules.
        const bool* const ends = pg_number_end();
        const char* const start = cursor_;
        const char* p = start;
        auto digit = [](char c) { return static_cast<unsigned char>(c - '0') < 10; };
        while (p < end_ && digit(*p)) ++p;
        if (p != start) {
            bool is_float = false;
            if (p + 1 < end_ && *p == '.' && digit(p[1])) {
                p += 2;
                while (p < end_ && digit(*p)) ++p;
                is_float = true;
            }
            if (p < end_ && (*p == 'e' || *p == 'E')) {
                const char* q = p + 1;
                if (q < end_ && (*q == '+' || *q == '-')) ++q;
                if (q < end_ && digit(*q)) {
                    p = q + 1;
                    while (p < end_ && digit(*p)) ++p;
                    is_float = true;
                }
            }
            if (p == end_ || ends[static_cast<unsigned char>(*p)]) {
                cursor_ = p;
                return make_token(is_float ? TokenType::TK_FLOAT : TokenType::TK_INTEGER, start,
                                  static_cast<uint32_t>(p - start));
            }
        }
        return scan_pg_number_full();
    }

    SQL_PARSER_NOINLINE Token scan_pg_number_full() {
        const char* start = cursor_;
        const char* p = cursor_;
        if (*p == '0' && p + 1 < end_) {
            const char prefix = p[1];
            const unsigned base = (prefix == 'x' || prefix == 'X') ? 16 :
                                  (prefix == 'o' || prefix == 'O') ? 8 :
                                  (prefix == 'b' || prefix == 'B') ? 2 : 10;
            if (base != 10) {
                p += 2;
                if (p < end_ && *p == '_') ++p;
                if (p < end_ && pg_digit(*p, base)) {
                    cursor_ = pg_digit_run(p, base);
                    return pg_number_token(start, TokenType::TK_INTEGER);
                }
                cursor_ = p;
                while (cursor_ < end_ && pg_ident_char(*cursor_)) ++cursor_;
                return make_token(TokenType::TK_ERROR, start, static_cast<uint32_t>(cursor_ - start));
            }
        }
        bool is_float = false;
        if (*p != '.') p = pg_digit_run(p, 10);
        if (p < end_ && *p == '.') {
            // `1..` is the integer 1 followed by `..`.
            if (p + 1 < end_ && p[1] == '.') {
                cursor_ = p;
                return make_token(TokenType::TK_INTEGER, start, static_cast<uint32_t>(p - start));
            }
            ++p;
            is_float = true;
            if (p < end_ && pg_digit(*p, 10)) p = pg_digit_run(p, 10);
        }
        if (p < end_ && (*p == 'e' || *p == 'E')) {
            const char* exponent = p + 1;
            if (exponent < end_ && (*exponent == '+' || *exponent == '-')) {
                ++exponent;
                if (exponent >= end_ || !pg_digit(*exponent, 10)) {
                    cursor_ = exponent;
                    return make_token(TokenType::TK_ERROR, start, static_cast<uint32_t>(cursor_ - start));
                }
            }
            // Without digits the `e` begins trailing junk.
            if (exponent < end_ && pg_digit(*exponent, 10)) {
                p = pg_digit_run(exponent, 10);
                is_float = true;
            }
        }
        cursor_ = p;
        return pg_number_token(start, is_float ? TokenType::TK_FLOAT : TokenType::TK_INTEGER);
    }

    static bool pg_space(char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v';
    }
    static unsigned hex_value(char c) {
        return c <= '9' ? static_cast<unsigned>(c - '0') :
               c <= 'F' ? static_cast<unsigned>(c - 'A' + 10) : static_cast<unsigned>(c - 'a' + 10);
    }

    // Body of a U&'...' string or U&"..." identifier between its quotes,
    // escape character `escape`: escape escape is the escape character
    // itself, escape XXXX and escape +XXXXXX are code points, a doubled
    // `quote` is one quote. A code point must be 1..10FFFF and a UTF-16
    // surrogate must be a high one followed directly by a low one. When `out`
    // is given, it receives the UTF-8 body with every `quote` doubled again,
    // the form of an ordinary delimited body; out_len is its length either way.
    // Write: false only validates and measures, storing nothing.
    template <bool Write>
    static bool pg_unicode_decode(const char* p, const char* end, char escape, char quote,
                                  char* out, uint32_t& out_len) {
        out_len = 0;
        auto put = [&](char c) { if constexpr (Write) out[out_len] = c; ++out_len; };
        uint32_t high = 0;
        while (p < end) {
            if (*p != escape) {
                if (high) return false;
                if (*p == quote && p + 1 < end) { put(quote); ++p; }  // a doubled quote
                put(*p++);
                continue;
            }
            if (p + 1 < end && p[1] == escape) {
                if (high) return false;
                put(escape);
                p += 2;
                continue;
            }
            const char* digits = p + 1;
            int count = 4;
            if (digits < end && *digits == '+') { ++digits; count = 6; }
            if (end - digits < count) return false;
            uint32_t code = 0;
            for (int i = 0; i < count; ++i) {
                if (!is_hex_digit(digits[i])) return false;
                code = code * 16 + hex_value(digits[i]);
            }
            p = digits + count;
            if (high) {
                if (code < 0xDC00 || code > 0xDFFF) return false;
                code = 0x10000 + ((high - 0xD800) << 10) + (code - 0xDC00);
                high = 0;
            } else if (code >= 0xD800 && code <= 0xDBFF) {
                high = code;
                continue;
            } else if ((code >= 0xDC00 && code <= 0xDFFF) || code == 0 || code > 0x10FFFF) {
                return false;
            }
            if (code < 0x80) {
                put(static_cast<char>(code));
                if (static_cast<char>(code) == quote) put(quote);
            } else if (code < 0x800) {
                put(static_cast<char>(0xC0 | (code >> 6)));
                put(static_cast<char>(0x80 | (code & 0x3F)));
            } else if (code < 0x10000) {
                put(static_cast<char>(0xE0 | (code >> 12)));
                put(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
                put(static_cast<char>(0x80 | (code & 0x3F)));
            } else {
                put(static_cast<char>(0xF0 | (code >> 18)));
                put(static_cast<char>(0x80 | ((code >> 12) & 0x3F)));
                put(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
                put(static_cast<char>(0x80 | (code & 0x3F)));
            }
        }
        return high == 0;
    }

    // Position after spaces and comments from p, without touching the
    // tokenizer's state; end_ when a block comment is unterminated.
    const char* pg_skip_separators(const char* p) const {
        while (p < end_) {
            if (pg_space(*p)) { ++p; continue; }
            if (*p == '-' && p + 1 < end_ && p[1] == '-') {
                p += 2;
                while (p < end_ && *p != '\n' && *p != '\r') ++p;
                continue;
            }
            if (*p == '/' && p + 1 < end_ && p[1] == '*') {
                int depth = 1;
                p += 2;
                while (p < end_ && depth > 0) {
                    if (*p == '/' && p + 1 < end_ && p[1] == '*') { ++depth; p += 2; }
                    else if (*p == '*' && p + 1 < end_ && p[1] == '/') { --depth; p += 2; }
                    else ++p;
                }
                if (depth) return end_;
                continue;
            }
            break;
        }
        return p;
    }

    // The single character an E'...' body stands for, or -1.
    static int pg_escape_string_char(const char* p, const char* end) {
        int result = -1, count = 0;
        while (p < end) {
            int c = static_cast<unsigned char>(*p++);
            if (c == '\'') { ++p; }  // doubled quote
            else if (c == '\\' && p < end) {
                const char e = *p++;
                auto digits = [&](int base, int max) {
                    int value = 0, n = 0;
                    while (n < max && p < end) {
                        const char d = *p;
                        const int v = d >= '0' && d <= '9' ? d - '0' :
                            base == 16 && d >= 'a' && d <= 'f' ? d - 'a' + 10 :
                            base == 16 && d >= 'A' && d <= 'F' ? d - 'A' + 10 : 99;
                        if (v >= base) break;
                        value = value * base + v; ++p; ++n;
                    }
                    return n ? value : -1;
                };
                switch (e) {
                    case 'b': c = '\b'; break;
                    case 'f': c = '\f'; break;
                    case 'n': c = '\n'; break;
                    case 'r': c = '\r'; break;
                    case 't': c = '\t'; break;
                    case 'x': c = digits(16, 2); if (c < 0) c = 'x'; break;
                    case 'u': c = digits(16, 4); if (c < 0 || c >= 0x80) return -1; break;
                    case 'U': c = digits(16, 8); if (c < 0 || c >= 0x80) return -1; break;
                    default:
                        if (e >= '0' && e <= '7') { --p; c = digits(8, 3); }
                        else c = static_cast<unsigned char>(e);
                }
            }
            result = c;
            if (++count > 1) return -1;
        }
        return count == 1 ? result : -1;
    }

    // An optional `UESCAPE '<char>'` after a U& string or identifier: a
    // plain, escape or dollar-quoted string of one character, never another
    // U& string. Consumes the clause when present; false when malformed.
    bool pg_uescape(char& escape) {
        escape = '\\';
        // Look ahead without touching the tokenizer's state.
        const char* word = pg_skip_separators(cursor_);
        if (end_ - word < 7 || !keyword_equals(StringRef{word, 7}, "UESCAPE") ||
            (word + 7 < end_ && pg_ident_char(word[7])))
            return true;
        skip_whitespace_and_comments();  // the separators before UESCAPE
        cursor_ = word + 7;
        skip_whitespace_and_comments();
        const char v = current();
        int c = -1;
        if (v == '\'' || ((v == 'E' || v == 'e') && peek_char(1) == '\'')) {
            const bool escaped = v != '\'';
            const Token value = scan_single_quoted_string(escaped);
            if (value.type != TokenType::TK_STRING) return false;
            if (escaped) {
                c = pg_escape_string_char(value.text.ptr, value.text.ptr + value.text.len);
            } else if (value.text.len == 1) {
                c = static_cast<unsigned char>(value.text.ptr[0]);
            }
        } else if (v == '$') {
            const char* tag = cursor_ + 1;
            while (tag < end_ && *tag != '$' && pg_ident_char(*tag) &&
                   !(tag == cursor_ + 1 && *tag >= '0' && *tag <= '9')) ++tag;
            if (tag >= end_ || *tag != '$') return false;
            const Token value = scan_dollar_string(static_cast<uint32_t>(tag + 1 - cursor_));
            if (value.type != TokenType::TK_STRING || value.text.len != 1) return false;
            c = static_cast<unsigned char>(value.text.ptr[0]);
        }
        if (c < 0 || c >= 0x80 || is_hex_digit(static_cast<char>(c)) || c == '+' || c == '\'' || c == '"' ||
            pg_space(static_cast<char>(c)))
            return false;
        escape = static_cast<char>(c);
        return true;
    }

    // Scans `U&<quote>...<quote>`; cursor_ ends after the closing quote.
    // False when the body is unterminated.
    bool pg_unicode_body(char quote, const char*& content_start, const char*& content_end) {
        cursor_ += 3;  // U&<quote>
        content_start = cursor_;
        while (cursor_ < end_) {
            if (*cursor_ == quote) {
                if (cursor_ + 1 < end_ && cursor_[1] == quote) { cursor_ += 2; continue; }
                break;
            }
            ++cursor_;
        }
        content_end = cursor_;
        if (cursor_ >= end_) return false;
        ++cursor_;
        return true;
    }

    // PostgreSQL U&'...' [UESCAPE '<char>']. The string and its UESCAPE
    // clause form one token, so the escapes are checked against the escape
    // character in effect. With standard_conforming_strings off the server
    // refuses Unicode escape strings, so the token is an error.
    // U&'...' or U&"..." starting at `at`.
    SQL_PARSER_NOINLINE Token scan_pg_unicode_prefixed(const char* at) {
        cursor_ = at;
        return peek_char(2) == '\'' ? scan_pg_unicode_string() : scan_pg_unicode_identifier();
    }

    SQL_PARSER_NOINLINE Token scan_pg_unicode_string() {
        const char* source_start = cursor_;
        const char* content_start;
        const char* content_end;
        char escape = '\\';
        uint32_t decoded = 0;
        if (!pg_unicode_body('\'', content_start, content_end) || !pg_standard_conforming_strings_ ||
            !pg_uescape(escape) ||
            !pg_unicode_decode<false>(content_start, content_end, escape, '\'', nullptr, decoded))
            return make_token(TokenType::TK_ERROR, source_start,
                static_cast<uint32_t>(cursor_ - source_start));
        return make_token(TokenType::TK_UNICODE_STRING, content_start,
            static_cast<uint32_t>(content_end - content_start), source_start,
            static_cast<uint32_t>(cursor_ - source_start));
    }

    // PostgreSQL U&"..." [UESCAPE '<char>'], with either setting of
    // standard_conforming_strings. A delimited identifier whose text is the
    // decoded name in delimited form (quotes doubled), so consumers decode
    // it like any "..." identifier; source covers the whole spelling. When
    // the name has escapes, the text is the undecoded body and
    // has_unicode_names() is set: the scan itself writes nothing outside the
    // tokenizer, which keeps the callers of scan_token() fast.
    SQL_PARSER_NOINLINE Token scan_pg_unicode_identifier() {
        const char* source_start = cursor_;
        const char* content_start;
        const char* content_end;
        char escape = '\\';
        uint32_t length = 0;
        if (!pg_unicode_body('"', content_start, content_end) || !pg_uescape(escape) ||
            !pg_unicode_decode<false>(content_start, content_end, escape, '"', nullptr, length) || length == 0)
            return make_token(TokenType::TK_ERROR, source_start,
                static_cast<uint32_t>(cursor_ - source_start));
        const char* text = content_start;
        const uint32_t raw = static_cast<uint32_t>(content_end - content_start);
        bool same = length == raw;
        for (uint32_t i = 0; same && i < raw; ++i) same = content_start[i] != escape;
        unicode_escape_ = escape;
        if (!same) {
            has_unicode_names_ = true;
            length = raw;
        }
        return make_token(TokenType::TK_IDENTIFIER, text, length, source_start,
            static_cast<uint32_t>(cursor_ - source_start));
    }

    static bool keyword_equals(StringRef word, const char* upper) {
        for (uint32_t i = 0; i < word.len; ++i) {
            char c = word.ptr[i];
            if (c >= 'a' && c <= 'z') c = static_cast<char>(c - 32);
            if (c != upper[i] || upper[i] == '\0') return false;
        }
        return upper[word.len] == '\0';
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
            cursor_ = detail::skip_quoted_bytes(cursor_, end_, '\'');
            if (cursor_ == end_) break;
            if (*cursor_ == '\'') {
                // Check for doubled single-quote escape ('')
                if (cursor_ + 1 < end_ && *(cursor_ + 1) == '\'') {
                    cursor_ += 2;  // skip both quotes
                    continue;
                }
                break;  // end of string
            }
            if (*cursor_ == '\\' && ((D == Dialect::MySQL && mysql_backslash_escapes_) || escape_prefix ||
                                     (D == Dialect::PostgreSQL && !pg_standard_conforming_strings_))) {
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
            cursor_ = detail::skip_quoted_bytes(cursor_, end_, '"');
            if (cursor_ == end_) break;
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
            // Identifier delimiters never take backslash escapes.
            const bool escapes = mysql_backslash_escapes_ &&
                (delimiter == '\'' || (delimiter == '"' && !mysql_ansi_quotes_));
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
                if (*cursor_ == '\\' && escapes) {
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

    // PostgreSQL and MySQL ANSI_QUOTES: double-quoted identifier.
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

    // Opaque template expressions can contain SQL-looking punctuation. Keep
    // the whole fragment together for source tools, including nested quotes.
    Token scan_template() {
        const char* start = cursor_;
        const char closer = cursor_[1] == '{' ? '}' : cursor_[1] == '%' ? '%' : '#';
        cursor_ += 2;
        char quote = 0;
        size_t braces = 0;
        while (cursor_ < end_) {
            const char c = *cursor_++;
            if (closer == '#') {
                if (c != '#' || cursor_ == end_ || *cursor_ != '}') continue;
                ++cursor_;
                return make_token(TokenType::TK_TEMPLATE, start, static_cast<uint32_t>(cursor_ - start));
            } else if (quote) {
                if (c == '\\' && cursor_ < end_) ++cursor_;
                else if (c == quote) quote = 0;
            } else if (c == '\'' || c == '"') {
                quote = c;
            } else if (c == '{') {
                ++braces;
            } else if (c == '}' && braces) {
                --braces;
            } else if (!braces && c == closer && cursor_ < end_ && *cursor_ == '}') {
                ++cursor_;
                return make_token(TokenType::TK_TEMPLATE, start, static_cast<uint32_t>(cursor_ - start));
            }
        }
        return make_token(TokenType::TK_ERROR, start, static_cast<uint32_t>(cursor_ - start));
    }

    Token scan_bracket_identifier() {
        const char* start = cursor_++;
        while (cursor_ < end_) {
            if (*cursor_++ == ']') {
                if (cursor_ < end_ && *cursor_ == ']') { ++cursor_; continue; }
                return make_token(TokenType::TK_IDENTIFIER, start + 1,
                    static_cast<uint32_t>(cursor_ - start - 2), start,
                    static_cast<uint32_t>(cursor_ - start));
            }
        }
        return make_token(TokenType::TK_ERROR, start, static_cast<uint32_t>(cursor_ - start));
    }

    Token scan_alternative_quote() {
        const char* start = cursor_;
        cursor_ += 2;  // q'
        if (cursor_ == end_) return make_token(TokenType::TK_ERROR, start, 2);
        char close = *cursor_++;
        if (close == '[') close = ']';
        else if (close == '(') close = ')';
        else if (close == '{') close = '}';
        else if (close == '<') close = '>';
        const char* content = cursor_;
        while (cursor_ < end_) {
            if (*cursor_ == close && peek_char(1) == '\'') {
                const auto length = static_cast<uint32_t>(cursor_ - content);
                cursor_ += 2;
                return make_token(TokenType::TK_STRING, content, length, start,
                                  static_cast<uint32_t>(cursor_ - start));
            }
            ++cursor_;
        }
        return make_token(TokenType::TK_ERROR, start, static_cast<uint32_t>(cursor_ - start));
    }

    template <bool PreserveTrivia = false, bool Generic = false>
    Token scan_token() {
        // The usual separator is one space. Beyond it, whitespace is at most
        // ' ' and a comment starts with '-', '/' or '#': any other byte
        // begins a token right here.
        if constexpr (!PreserveTrivia) {
            if (cursor_ < end_ && *cursor_ == ' ') ++cursor_;
        }
        if (cursor_ < end_) {
            const auto first = static_cast<unsigned char>(*cursor_);
            if (first <= ' ' || first == '-' || first == '/' || first == '#') {
                if constexpr (PreserveTrivia) {
                    const char* start = cursor_;
                    const TokenType trivia = skip_whitespace_and_comments<true>();
                    if (trivia != TokenType::TK_EOF) {
                        const auto size = static_cast<uint32_t>(cursor_ - start);
                        return Token{trivia, {start, size}, {start, size}, static_cast<uint32_t>(start - start_)};
                    }
                } else {
                    skip_whitespace_and_comments();
                }
            }
        }

        if (cursor_ >= end_) {
            return make_token(TokenType::TK_EOF, cursor_, 0);
        }

        char c = *cursor_;

        if constexpr (Generic) {
            if (c == '[') return scan_bracket_identifier();
            if (c == '`') return scan_backtick_identifier();
            if ((c == 'q' || c == 'Q') && peek_char(1) == '\'') return scan_alternative_quote();
            if (c == '{' && (peek_char(1) == '{' || peek_char(1) == '%' || peek_char(1) == '#'))
                return scan_template();
        }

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
            // PostgreSQL U&'...' strings and U&"..." identifiers start like
            // the word U.
            if (D == Dialect::PostgreSQL && (c == 'U' || c == 'u') && peek_char(1) == '&' &&
                (peek_char(2) == '\'' || peek_char(2) == '"'))
                return scan_pg_unicode_prefixed(cursor_);
            return scan_identifier_or_keyword();
        }

        // Numbers
        if (c >= '0' && c <= '9') {
            if constexpr (D == Dialect::PostgreSQL) return scan_pg_number();
            return scan_number();
        }

        // Dot — could be start of .123 float or just dot
        if (c == '.' && cursor_ + 1 < end_ &&
            peek_char(1) >= '0' && peek_char(1) <= '9') {
            if constexpr (D == Dialect::PostgreSQL) return scan_pg_number_full();
            return scan_number();
        }

        // String literals
        if (c == '\'') return scan_single_quoted_string();

        // MySQL treats double quotes as strings unless ANSI_QUOTES is set.
        if (c == '"') {
            if constexpr (D == Dialect::MySQL) {
                if (!mysql_ansi_quotes_) return scan_double_quoted_string();
            }
            return scan_double_quoted_identifier();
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
                    // Identifier characters right after the digits are trailing junk.
                    if (cursor_ < end_ && !pg_number_end()[static_cast<unsigned char>(*cursor_)] &&
                        *cursor_ != '.')
                        return pg_number_junk(start);
                    return make_token(TokenType::TK_DOLLAR_NUM, start, static_cast<uint32_t>(cursor_ - start));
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
            case ':': {
                if constexpr (D == Dialect::MySQL) {
                    if (allow_mysql_named_placeholders_) {
                        const auto name_char = [](char ch) {
                            return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
                                   (ch >= '0' && ch <= '9') || ch == '_';
                        };
                        while (cursor_ < end_ && name_char(*cursor_)) ++cursor_;
                        if (cursor_ != s + 1)
                            return make_token(TokenType::TK_QUESTION, s, static_cast<uint32_t>(cursor_ - s));
                    }
                }
                return make_token(TokenType::TK_COLON, s, 1);
            }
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

// Depth taken by a chain that a loop builds left-deep (`a + b + c`,
// `a JOIN b JOIN c`, `x::int::int`): each link nests the tree one level
// deeper without using stack, so it counts against kMaxAstDepth together
// with the recursion depth, not against the recursion limit itself.
template <Dialect D>
class ParseChainDepth {
public:
    explicit ParseChainDepth(Tokenizer<D>& tokenizer) : tokenizer_(tokenizer) {}
    ~ParseChainDepth() { if (links_) tokenizer_.leave_chain(links_); }
    // One more link; false (with the depth error flagged) past the limit.
    bool add() {
        if (!tokenizer_.enter_chain()) return false;
        ++links_;
        return true;
    }
    ParseChainDepth(const ParseChainDepth&) = delete;
    ParseChainDepth& operator=(const ParseChainDepth&) = delete;
private:
    Tokenizer<D>& tokenizer_;
    size_t links_ = 0;
};

} // namespace sql_parser

#endif // SQL_PARSER_TOKENIZER_H
