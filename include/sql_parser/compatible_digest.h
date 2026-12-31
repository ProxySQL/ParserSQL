#ifndef SQL_PARSER_COMPATIBLE_DIGEST_H
#define SQL_PARSER_COMPATIBLE_DIGEST_H

#include "sql_parser/common.h"
#include <climits>
#include <cstddef>

namespace sql_parser {

// ProxySQL's digest normalization options. The statistics hash and its
// length limit are caller policy and apply after normalization.
struct CompatibleDigestOptions {
    bool lowercase = false;
    bool replace_null = false;
    bool replace_number = false;
    bool keep_comment = false;
    int grouping_limit = 3;
    int groups_grouping_limit = 10;
    int max_query_length = 65000;
};

// Normalizes the complete supplied SQL using ProxySQL's historical staged
// tokenizer, including its grouping, truncation and first-comment conventions.
// Dialect selection is at compile time. No parser arena or AST is required.
template <Dialect D>
class CompatibleDigest {
public:
    // Upper bound including the NUL terminator, or zero for invalid options.
    static size_t buffer_size(int length, const CompatibleDigestOptions& opts) {
        if (length < 0 || opts.max_query_length < 0 || opts.grouping_limit < 0 ||
            opts.grouping_limit > 2089 || opts.groups_grouping_limit < 0 ||
            opts.groups_grouping_limit > 2089) return 0;
        size_t size = length < opts.max_query_length ? length : opts.max_query_length;
        if constexpr (D == Dialect::PostgreSQL) {
            if (opts.keep_comment) size += size / 4 + 1;
        }
        // The imported stages use signed int lengths and offsets.
        return size < INT_MAX ? size + 1 : 0;
    }

    // Input is a length-delimited byte range, which may be empty. Pass a
    // non-null pointer to a null first_comment. On success it owns any
    // extracted first comment (free with std::free). If buffer is non-null,
    // provide at least buffer_size() bytes, which hold the returned digest.
    // Otherwise the returned digest is allocated and must be freed as well.
    // Returns nullptr for invalid arguments or failure to allocate the digest.
    static char* compute(const char* query, int length, char** first_comment,
                         char* buffer, CompatibleDigestOptions opts);

    // Normalize the entire query. Start with a small buffer and compress
    // complete output before growing it. The historical max_query_length
    // setting does not cap this API. Return the caller buffer if it fits,
    // otherwise a malloc-owned result. The caller buffer may be null.
    static char* compute_full(const char* query, int length, char** first_comment,
                              char* buffer, size_t capacity, CompatibleDigestOptions opts);
};

template <>
char* CompatibleDigest<Dialect::MySQL>::compute(const char*, int, char**, char*, CompatibleDigestOptions);
template <>
char* CompatibleDigest<Dialect::PostgreSQL>::compute(const char*, int, char**, char*, CompatibleDigestOptions);

template <>
char* CompatibleDigest<Dialect::MySQL>::compute_full(const char*, int, char**, char*, size_t, CompatibleDigestOptions);
template <>
char* CompatibleDigest<Dialect::PostgreSQL>::compute_full(const char*, int, char**, char*, size_t, CompatibleDigestOptions);

} // namespace sql_parser
#endif // SQL_PARSER_COMPATIBLE_DIGEST_H
