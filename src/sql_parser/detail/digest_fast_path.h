// Port of ProxySQL PR #6963 digest acceleration.
// SPDX-License-Identifier: GPL-3.0-only
#ifndef SQL_PARSER_COMPATIBLE_DIGEST_FAST_PATH_H
#define SQL_PARSER_COMPATIBLE_DIGEST_FAST_PATH_H

/**
 * @file digest_fast_path.h
 * @brief Shortcuts shared by the MySQL and PostgreSQL compatibility digest tokenizers.
 *
 * A shortcut never decides what a digest looks like: it only covers input for which the regular code of a stage
 * is known to copy bytes (or to skip them, inside a string literal), and leaves everything else to that code. The
 * digest text and hash are visible to users (query rules, stats), so they must be the same with and without the
 * shortcuts. Compile with COMPATIBLE_DIGEST_FAST_PATH=0 to exercise the scalar reference paths.
 */

#include <cctype>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "sql_parser/detail/byte_scan.h"

#ifndef COMPATIBLE_DIGEST_FAST_PATH
#define COMPATIBLE_DIGEST_FAST_PATH 1
#endif

// The tokenizer's lexical tests normally see ASCII. Preserve the existing
// libc conversion for other byte values, including signed char inputs.
static __attribute__((always_inline)) inline int digest_tolower(char c) {
    if (COMPATIBLE_DIGEST_FAST_PATH && static_cast<unsigned char>(c) < 128) {
        return c >= 'A' && c <= 'Z' ? c | 0x20 : c;
    }
    return tolower(static_cast<unsigned char>(c));
}

/** @brief What the shortcuts of 'stage 1' and 'stage 2' can do with a character. No bit: nothing. */
enum digest_char_class : uint8_t {
    DIGEST_CH_PLAIN = 1,  /**< 'stage 1' copies it, whatever the previous character is */
    DIGEST_CH_WORD = 2,   /**< 'stage 1' copies it inside a word; after any other character it may start a literal */
    DIGEST_CH_SPACE = 4,  /**< is_space_char() */
    DIGEST_CH_NORMAL = 8, /**< is_normal_char(): the next character is inside the same word */
    DIGEST_CH_STAGE2 = 16,/**< 'stage 2' looks at it */
    DIGEST_CH_DIGIT = 32
};

struct digest_char_table {
    uint8_t cls[256];
};

/**
 * @brief Builds the table of one dialect.
 * @param special Characters that can start a literal, a comment or a cast wherever they are.
 * @param literal_start Letters that can start a literal (or a literal prefix) at the beginning of a word.
 * @details Bytes >= 0x80 get no 'stage 1' class: tolower() decides about them.
 */
constexpr digest_char_table make_digest_char_table(const char* special, const char* literal_start) {
    digest_char_table t {};
    for (int c = 0; c < 128; c++) {
        const bool digit = c >= '0' && c <= '9';
        const bool letter = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
        uint8_t cls = digit ? DIGEST_CH_WORD : DIGEST_CH_PLAIN;
        for (const char* p = literal_start; *p; p++) {
            if (letter && (c | 0x20) == *p) cls = DIGEST_CH_WORD;
        }
        for (const char* p = special; *p; p++) {
            if (c == *p) cls = 0;
        }
        if (c == ' ' || c == '\t' || c == '\n' || c == '\r') cls = DIGEST_CH_SPACE;
        if (digit || letter || c == '$' || c == '_') cls |= DIGEST_CH_NORMAL;
        if (c == ' ' || c == '+' || c == '-') cls |= DIGEST_CH_STAGE2;
        if (digit) cls |= DIGEST_CH_DIGIT;
        t.cls[c] = cls;
    }
    return t;
}

#if SQL_PARSER_HAVE_AVX2
// A complete decimal run needs neither exponent handling nor hex detection.
static __attribute__((target("avx2"))) inline bool digest_decimal_avx2(const char* p, size_t count) {
    const __m256i low = _mm256_set1_epi8('0' - 1);
    const __m256i high = _mm256_set1_epi8('9' + 1);
    while (count >= 32) {
        const __m256i bytes = _mm256_loadu_si256((const __m256i*)p);
        if (sql_parser::detail::byte_mask(_mm256_and_si256(_mm256_cmpgt_epi8(bytes, low), _mm256_cmpgt_epi8(high, bytes))) != UINT32_MAX) return false;
        p += 32;
        count -= 32;
    }
    while (count--) {
        if (*p < '0' || *p > '9') return false;
        ++p;
    }
    return true;
}

static __attribute__((target("avx2"))) inline size_t digest_lower_word_avx2(const char* q, char* r, size_t count) {
    const char* const begin = q;
    while (count >= 32) {
        const __m256i bytes = _mm256_loadu_si256((const __m256i*)q);
        const __m256i folded = _mm256_or_si256(bytes, _mm256_set1_epi8(0x20));
        const __m256i letters = _mm256_and_si256(_mm256_cmpgt_epi8(folded, _mm256_set1_epi8('a' - 1)), _mm256_cmpgt_epi8(_mm256_set1_epi8('z' + 1), folded));
        const __m256i digits = _mm256_and_si256(_mm256_cmpgt_epi8(bytes, _mm256_set1_epi8('0' - 1)), _mm256_cmpgt_epi8(_mm256_set1_epi8('9' + 1), bytes));
        // '$' can start a PostgreSQL dollar-quoted literal even inside a word.
        const __m256i other = _mm256_cmpeq_epi8(bytes, _mm256_set1_epi8('_'));
        if (sql_parser::detail::byte_mask(_mm256_or_si256(letters, _mm256_or_si256(digits, other))) != UINT32_MAX) break;
        _mm256_storeu_si256((__m256i*)r, _mm256_or_si256(bytes, _mm256_and_si256(letters, _mm256_set1_epi8(0x20))));
        q += 32;
        r += 32;
        count -= 32;
    }
    return q - begin;
}

#endif

#if SQL_PARSER_HAVE_NEON
static __attribute__((noinline)) bool digest_decimal_neon(const char* p, size_t count) {
    const uint8x16_t zero = vdupq_n_u8('0');
    const uint8x16_t nine = vdupq_n_u8('9');
    while (count >= 16) {
        const uint8x16_t bytes = vld1q_u8(reinterpret_cast<const uint8_t*>(p));
        if (vminvq_u8(vandq_u8(vcgeq_u8(bytes, zero), vcleq_u8(bytes, nine))) != UINT8_MAX) return false;
        p += 16;
        count -= 16;
    }
    while (count--) {
        if (*p < '0' || *p > '9') return false;
        ++p;
    }
    return true;
}

static inline size_t digest_lower_word_neon(const char* q, char* r, size_t count) {
    const char* const begin = q;
    const uint8x16_t case_bit = vdupq_n_u8(0x20);
    while (count >= 16) {
        const uint8x16_t bytes = vld1q_u8(reinterpret_cast<const uint8_t*>(q));
        const uint8x16_t folded = vorrq_u8(bytes, case_bit);
        const uint8x16_t letters = vandq_u8(vcgeq_u8(folded, vdupq_n_u8('a')), vcleq_u8(folded, vdupq_n_u8('z')));
        const uint8x16_t digits = vandq_u8(vcgeq_u8(bytes, vdupq_n_u8('0')), vcleq_u8(bytes, vdupq_n_u8('9')));
        const uint8x16_t other = vceqq_u8(bytes, vdupq_n_u8('_'));
        // Leave '$' and all non-ASCII or punctuation bytes to the lexer.
        if (vminvq_u8(vorrq_u8(letters, vorrq_u8(digits, other))) != UINT8_MAX) break;
        vst1q_u8(reinterpret_cast<uint8_t*>(r), vorrq_u8(bytes, vandq_u8(letters, case_bit)));
        q += 16;
        r += 16;
        count -= 16;
    }
    return q - begin;
}
#endif

// Only the common all-decimal case returns early. For any other input the
// original numeric state machine still decides the result.
static inline bool digest_decimal_span(const char* p, size_t count) {
#if SQL_PARSER_HAVE_AVX2
    if (count >= 32 && sql_parser::detail::avx2_available) return digest_decimal_avx2(p, count);
#elif SQL_PARSER_HAVE_NEON
    if (count >= 16) return digest_decimal_neon(p, count);
#endif
    // Short decimal literals are common in point selects. The legacy state
    // machine handles exponent and hexadecimal syntax, so bypass it only
    // when every byte of this span is a decimal digit.
    for (size_t i = 0; i < count; ++i) {
        if (static_cast<unsigned char>(p[i] - '0') > 9) return false;
    }
    return true;
}

/**
 * @brief 'stage 1', state 'st_no_mark_found': copies the characters that get_next_st() would leave in that state
 *   and that are copied as they are (a single space included).
 * @param room Bytes that can still be written to the result.
 * @return True if anything was copied. The caller then checks its loop conditions again.
 */
template <typename SHARED_ST, bool Vectorize = false>
static __attribute__((always_inline)) inline
bool digest_copy_plain_impl(SHARED_ST* st, const digest_char_table& table, bool lowercase, ptrdiff_t room) {
    const uint8_t* const cls = table.cls;
    const char* q = st->q;
    char* r = st->res_cur_pos;
    const ptrdiff_t left = st->q_len - st->q_cur_pos;
    const char* const q_end = q + (left < room ? left : room);
    uint8_t prev = cls[(uint8_t)st->prev_char];

#if SQL_PARSER_HAVE_AVX2
    // Only try vector conversion for sufficiently long spans. A failed
    // attempt stays on the scalar path for the rest of this span.
    const char* vector_start = q + ((q_end - q >= 48) ? 16 : q_end - q);
#endif
    while (q < q_end) {
#if SQL_PARSER_HAVE_AVX2
        if (lowercase && q == vector_start && q_end - q >= 32 &&
            (prev & DIGEST_CH_NORMAL) && sql_parser::detail::avx2_available) {
            const size_t copied = digest_lower_word_avx2(q, r, q_end - q);
            q += copied;
            r += copied;
            if (copied) prev = cls[(uint8_t)q[-1]];
            if (q == q_end) break;
        }
#elif SQL_PARSER_HAVE_NEON
        if constexpr (Vectorize) {
            if (q == st->q + 16 && (prev & DIGEST_CH_NORMAL)) {
                const size_t copied = digest_lower_word_neon(q, r, q_end - q);
                q += copied;
                r += copied;
                if (copied) prev = cls[(uint8_t)q[-1]];
                if (q == q_end) break;
            }
        }
#endif
        const char c = *q;
        const uint8_t cur = cls[(uint8_t)c];
        if ((cur & DIGEST_CH_PLAIN) || ((cur & DIGEST_CH_WORD) && (prev & DIGEST_CH_NORMAL))) {
            *r++ = (lowercase && c >= 'A' && c <= 'Z') ? (char)(c | 0x20) : c;
        } else if ((cur & DIGEST_CH_SPACE) && !(prev & DIGEST_CH_SPACE) && r != st->res_init_pos) {
            // Leading and repeated spaces are dropped by the regular code.
            *r++ = ' ';
        } else {
            break;
        }
        prev = cur;
        q++;
    }

    const ptrdiff_t copied = q - st->q;
    if (copied == 0) return false;
    st->prev_char = q[-1];
    st->q = q;
    st->q_cur_pos += (int)copied;
    st->res_cur_pos = r;
    st->res_pre_pos = r - 1; // the regular code sets it before each character
    return true;
}

#if SQL_PARSER_HAVE_NEON
template <typename SHARED_ST>
static __attribute__((noinline)) bool digest_copy_plain_vectorized(
    SHARED_ST* st, const digest_char_table& table, ptrdiff_t room) {
    return digest_copy_plain_impl<SHARED_ST, true>(st, table, true, room);
}
#endif

template <typename SHARED_ST>
static __attribute__((always_inline)) inline
bool digest_copy_plain(SHARED_ST* st, const digest_char_table& table, bool lowercase, ptrdiff_t room) {
#if SQL_PARSER_HAVE_NEON
    // Keep the vector dispatch out of the hot scalar loop for short queries
    // and when case folding is disabled.
    if (lowercase && st->q_len - st->q_cur_pos >= 32 && room >= 32) {
        return digest_copy_plain_vectorized(st, table, room);
    }
#endif
    return digest_copy_plain_impl(st, table, lowercase, room);
}

/**
 * @brief 'stage 1', state 'st_literal_string', after the opening delimiter: skips the characters that neither end
 *   the literal nor take part in an escape.
 * @return True if anything was skipped. The caller then checks its loop conditions again.
 */
template <typename SHARED_ST>
static __attribute__((always_inline)) inline
bool digest_skip_literal(SHARED_ST* st, char delim) {
    const char* q = st->q;
    const char* const q_end = q + (st->q_len - st->q_cur_pos);
    q = sql_parser::detail::skip_quoted_bytes(q, q_end, delim);
    const ptrdiff_t skipped = q - st->q;
    if (skipped == 0) return false;
    st->prev_char = q[-1];
    st->q = q;
    st->q_cur_pos += (int)skipped;
    return true;
}

/**
 * @brief 'stage 2': copies the characters up to the next one that the stage looks at.
 * @param end Last character of the digest (inclusive).
 */
template <typename SHARED_ST>
static __attribute__((always_inline)) inline
void digest_stage_2_copy(SHARED_ST* st, const digest_char_table& table, const char* end, bool replace_number) {
    const uint8_t stop = DIGEST_CH_STAGE2 | (replace_number ? DIGEST_CH_DIGIT : 0);
    char* cur = st->res_cur_pos;
    char* pre = st->res_pre_pos;
    while (cur <= end && !(table.cls[(uint8_t)*cur] & stop)) *pre++ = *cur++;
    st->res_cur_pos = cur;
    st->res_pre_pos = pre;
}

/** @brief First "..." that ends at or before 'end' (inclusive), from 'p' on; NULL if there is none. */
static inline const char* digest_find_dots(const char* p, const char* end) {
    while (end - p >= 2) {
        p = (const char*)memchr(p, '.', (end - p) - 1);
        if (p == NULL) return NULL;
        if (p[1] == '.' && p[2] == '.') return p;
        p++;
    }
    return NULL;
}

/**
 * @brief Where 'stage 3' has to start: it copies everything before that position unchanged.
 *
 * @details The stage changes the digest only
 *   - at a run of more than 'grouping_limit' "?," pairs;
 *   - right after a ",...", which can come from a previous iteration (so before 'start') or from the query.
 *   Its only state is whether the last parenthesis was a '(': starting at the last one before the first of
 *   those places sets it again.
 *
 * @param init Start of the result buffer.
 * @param start Position chosen by set_stage_next_start_pos().
 * @param end Last character of the digest (inclusive).
 * @return A position in [start, end + 1]; 'end + 1' when the stage has nothing to do.
 */
static inline char* digest_stage_3_start(char* init, char* start, char* end, int grouping_limit) {
    if (start > end) return start;

    const char* first = NULL;
    for (const char* p = start; (p = (const char*)memchr(p, '?', end - p + 1)) != NULL;) {
        const char* const run = p;
        int pairs = 0;
        while (p < end && p[0] == '?' && p[1] == ',') {
            p += 2;
            pairs++;
        }
        if (pairs > grouping_limit) {
            first = run;
            break;
        }
        if (pairs == 0) p++;
        if (p > end) break;
    }

    const char* const last = first ? first : end;
    for (const char* p = (start - init > 4) ? start - 4 : init; (p = digest_find_dots(p, last)) != NULL; p++) {
        if (p > init && p[-1] == ',') {
            first = p;
            break;
        }
    }

    if (first == NULL) return end + 1;
    if (first <= start) return start;
    char* p = start + (first - start);
    while (p > start && *p != '(' && *p != ')') p--;
    return p;
}

/**
 * @brief Where 'stage 4' has to start: it copies everything before that position unchanged.
 *
 * @details The stage has no state, and changes the digest only at a chain of "(?,?,...)" groups or right after a
 *   "),...": there is nothing to do before the group that holds the first "...".
 *
 * Same parameters and result as digest_stage_3_start().
 */
static inline char* digest_stage_4_start(char* init, char* start, char* end, int grouping_limit) {
    if (start > end) return start;
    const char* const dots = digest_find_dots((start - init > 5) ? start - 5 : init, end);
    if (dots == NULL) return end + 1;
    const ptrdiff_t group_start = (dots - start) - (ptrdiff_t(grouping_limit) * 2 + 1);
    return group_start > 0 ? start + group_start : start;
}

#endif /* SQL_PARSER_COMPATIBLE_DIGEST_FAST_PATH_H */
