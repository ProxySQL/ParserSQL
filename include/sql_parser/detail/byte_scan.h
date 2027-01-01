#ifndef SQL_PARSER_DETAIL_BYTE_SCAN_H
#define SQL_PARSER_DETAIL_BYTE_SCAN_H

#include <cstddef>
#include <cstdint>

#if (defined(__x86_64__) || defined(__i386__)) && (defined(__GNUC__) || defined(__clang__))
#include <immintrin.h>
#define SQL_PARSER_HAVE_AVX2 1
#else
#define SQL_PARSER_HAVE_AVX2 0
#endif

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#define SQL_PARSER_HAVE_NEON 1
#else
#define SQL_PARSER_HAVE_NEON 0
#endif

namespace sql_parser::detail {

#if SQL_PARSER_HAVE_AVX2
// GCC/Clang check both the CPU and OS support for AVX2. Keep the rest of the
// tokenizer on the baseline ISA, including the short-query path.
inline const bool avx2_available = __builtin_cpu_supports("avx2");

__attribute__((target("avx2"))) inline uint32_t byte_mask(__m256i bytes) {
    return static_cast<uint32_t>(_mm256_movemask_epi8(bytes));
}

__attribute__((target("avx2"))) inline size_t skip_quoted_avx2(
    const char* q, size_t count, char delim) {
    const char* const begin = q;
    const __m256i delimiter = _mm256_set1_epi8(delim);
    const __m256i escape = _mm256_set1_epi8('\\');
    while (count >= 32) {
        const __m256i bytes = _mm256_loadu_si256((const __m256i*)q);
        const uint32_t stop = byte_mask(_mm256_or_si256(_mm256_cmpeq_epi8(bytes, delimiter),
            _mm256_cmpeq_epi8(bytes, escape)));
        if (stop) return q - begin + __builtin_ctz(stop);
        q += 32;
        count -= 32;
    }
    return q - begin;
}

#endif

#if SQL_PARSER_HAVE_NEON
// AArch64 Advanced SIMD is available in the normal ARM64 build. Respect
// -mgeneral-regs-only and other builds that disable NEON through the compiler.
__attribute__((noinline)) inline size_t skip_quoted_neon(const char* q, size_t count, char delim) {
    const char* const begin = q;
    const uint8x16_t delimiter = vdupq_n_u8(static_cast<uint8_t>(delim));
    const uint8x16_t escape = vdupq_n_u8('\\');
    while (count >= 16) {
        const uint8x16_t bytes = vld1q_u8(reinterpret_cast<const uint8_t*>(q));
        const uint8x16_t stop = vorrq_u8(vceqq_u8(bytes, delimiter), vceqq_u8(bytes, escape));
        // If a block contains a special byte, the caller's scalar scan
        // locates its exact position and handles dialect-specific escapes.
        if (vmaxvq_u8(stop)) break;
        q += 16;
        count -= 16;
    }
    return q - begin;
}
#endif

// Skip only ordinary bytes inside a quoted string. Stop at a delimiter,
// backslash or the end; callers decide the dialect-specific escape semantics.
inline const char* skip_quoted_bytes(const char* p, const char* end, char delim) {
#if SQL_PARSER_HAVE_AVX2
    if (end - p >= 48 && avx2_available) {
        const char* prefix_end = p + 16;
        while (p < prefix_end && *p != delim && *p != '\\') ++p;
        if (p == prefix_end) p += skip_quoted_avx2(p, end - p, delim);
    }
#elif SQL_PARSER_HAVE_NEON
    if (end - p >= 32) {
        const char* prefix_end = p + 16;
        while (p < prefix_end && *p != delim && *p != '\\') ++p;
        if (p == prefix_end) p += skip_quoted_neon(p, end - p, delim);
    }
#endif
    while (p < end && *p != delim && *p != '\\') ++p;
    return p;
}

} // namespace sql_parser::detail
#endif // SQL_PARSER_DETAIL_BYTE_SCAN_H
