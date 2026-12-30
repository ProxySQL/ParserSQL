#ifndef SQL_PARSER_EXACT_DIGEST_CACHE_H
#define SQL_PARSER_EXACT_DIGEST_CACHE_H

// Cache machinery from ProxySQL PR #6963, with caller-defined context.
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>

namespace sql_parser {

// Keep only a cheap candidate fingerprint on the first observation. A
// fingerprint collision may cause an extra admission, but every cache hit
// checks full text and all digest options before using the stored result.
//
// Keep one instance per worker. Entries are allocated on the heap lazily,
// so the thread-local object itself stays small.
template <typename CacheContext, size_t BufferSize, size_t Slots = 128>
class ExactDigestCache {
public:
    static constexpr uint32_t default_size = Slots;

private:
    static_assert(Slots && Slots <= (1u << 30) && (Slots & (Slots - 1)) == 0, "Slots must be a power of two");
    static_assert(BufferSize > 0 && BufferSize <= (1u << 30), "Invalid buffer size");
    struct Entry {
        uint64_t candidate = 0;
        unsigned length = 0;
        bool ready = false;
        char query[BufferSize];
        char digest[BufferSize];
        size_t digest_length = 0;
        uint64_t hash = 0;
        CacheContext context {};
    };
    std::unique_ptr<Entry[]> entries;
    uint32_t size = default_size;
    uint32_t mask = 0;
    bool unavailable = false;

public:
    // Changing the size discards existing entries. Zero releases the table
    // immediately; the next enabled lookup allocates it lazily.
    void configure(size_t slots) {
        if (slots > (1u << 30)) slots = 0;
        if (slots == size) return;
        entries.reset();
        size = static_cast<uint32_t>(slots);
        mask = 0;
        unavailable = false;
    }

    // Args provides buf[BufferSize], digest_text, first_comment and digest.
    // Context returns every option that affects normalization or hashing. Compute
    // must not recursively use or reconfigure this cache.
    template <typename ParserArgs, typename Context, typename Compute>
    void get(ParserArgs* qp, const char* text, int length, Context&& current, Compute&& compute) {
        if (size == 0 || unavailable || text == nullptr || length <= 0 || static_cast<size_t>(length) >= BufferSize) {
            compute();
            return;
        }
        if (!entries) {
            size_t slots = 1;
            while (slots < size) slots <<= 1;
            entries.reset(new (std::nothrow) Entry[slots]());
            if (!entries) {
                unavailable = true;
                compute();
                return;
            }
            mask = static_cast<uint32_t>(slots - 1);
        }
        // Prefix, suffix and length are enough to select a candidate. Numeric
        // point selects commonly differ near the end. Use bounded loads even
        // when the query buffer is shorter than one machine word.
        uint64_t first = 0, last = 0;
        if (length >= 8) {
            memcpy(&first, text, 8);
            memcpy(&last, text + length - 8, 8);
        } else {
            memcpy(&first, text, length);
        }
        const uint64_t hash = ((first ^ (last * UINT64_C(0x9e3779b97f4a7c15))) * UINT64_C(0xbf58476d1ce4e5b9)) ^ length;
        const size_t index = (hash ^ (hash >> 32)) & mask;
        Entry& entry = entries[index];
        const bool match = entry.length == static_cast<unsigned>(length) && entry.candidate == hash;
        if (match && entry.ready && memcmp(entry.query, text, length) == 0 && entry.context == current()) {
            memcpy(qp->buf, entry.digest, entry.digest_length + 1);
            qp->digest_text = qp->buf;
            qp->digest = entry.hash;
            return;
        }
        compute();
        if (!match) {
            entry.candidate = hash;
            entry.length = length;
            entry.ready = false;
            return;
        }
        // An opening block-comment marker may have failed to allocate its
        // extracted comment. Keep those queries on the tokenizer path.
        bool potential_comment = false;
        const char* end = text + length;
        for (const char* p = text; p < end; ) {
            p = static_cast<const char*>(memchr(p, '/', end - p));
            if (!p) break;
            if (++p < end && *p == '*') {
                potential_comment = true;
                break;
            }
        }
        if (qp->digest_text != qp->buf || qp->first_comment != nullptr ||
            potential_comment || memchr(text, 0, length)) {
            entry.ready = false;
            return;
        }
        memcpy(entry.query, text, length);
        entry.digest_length = strnlen(qp->buf, BufferSize);
        if (entry.digest_length == BufferSize) {
            entry.ready = false;
            return;
        }
        memcpy(entry.digest, qp->buf, entry.digest_length + 1);
        entry.hash = qp->digest;
        entry.context = current();
        entry.ready = true;
    }
};

} // namespace sql_parser
#endif // SQL_PARSER_EXACT_DIGEST_CACHE_H
