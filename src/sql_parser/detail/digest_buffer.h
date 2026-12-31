#ifndef SQL_PARSER_DIGEST_BUFFER_H
#define SQL_PARSER_DIGEST_BUFFER_H

#include <algorithm>
#include <cstddef>
#include <cstdlib>
#include <cstring>

namespace sql_parser::detail {

// Owns only the storage allocated by the digester. The caller's inline
// buffer remains valid when growth moves the result to the heap.
class DigestBuffer {
public:
    DigestBuffer(char* buffer, size_t capacity, size_t limit)
        : data_(buffer), capacity_(buffer ? capacity : 0), limit_(limit) {}
    ~DigestBuffer() { if (owned_) std::free(data_); }

    char* data() const { return data_; }
    size_t capacity() const { return capacity_; }

    bool grow(size_t required, size_t used) {
        if (required <= capacity_) return true;
        if (required > limit_) return false;
        size_t next = std::min(limit_, std::max(required, std::max(size_t(1024), capacity_ * 2)));
        char* replacement = static_cast<char*>(std::malloc(next));
        if (!replacement) return false;
        if (used) std::memcpy(replacement, data_, used);
        // The compatibility stages use a NUL sentinel during lookahead.
        std::memset(replacement + used, 0, next - used);
        if (owned_) std::free(data_);
        data_ = replacement;
        capacity_ = next;
        owned_ = true;
        return true;
    }

    char* release() {
        owned_ = false;
        return data_;
    }

private:
    char* data_;
    size_t capacity_;
    size_t limit_;
    bool owned_ = false;
};

// Every saved result-buffer position must be converted to an offset before
// allocation, since growth can release the original storage.
template <typename... Positions>
bool grow_digest_buffer(DigestBuffer& buffer, size_t required, char*& base,
                        char* end, Positions&... positions) {
    const size_t used = end - base + 1; // include the stage-one terminator
    const ptrdiff_t offsets[] = {(positions ? positions - base : -1)...};
    if (!buffer.grow(required, used)) return false;
    base = buffer.data();
    size_t i = 0;
    ((positions = offsets[i] < 0 ? nullptr : base + offsets[i], ++i), ...);
    return true;
}

// At an output-buffer boundary, retain enough copies of a homogeneous
// placeholder run to trigger the existing grouping passes. This leaves their
// ellipsis formatting and threshold semantics unchanged. Only remove complete
// repeated units, preserving the prefix, suffix and any partial final unit.
inline void compact_digest_tail(char* base, char*& end, int grouping, int groups) {
    char* tail = end;
    if (tail == base) return;
    // Recognize a suffix of comma-separated placeholders (possibly ending
    // in the comma or a following space), starting immediately after '('.
    char* p = tail;
    if (p > base && p[-1] == ' ') --p;
    if (p > base && p[-1] == ',') --p;
    char* last = p;
    size_t pairs = 0;
    while (p > base && p[-1] == '?') {
        --p;
        ++pairs;
        if (p > base && p[-1] == ' ') --p;
        if (p > base && p[-1] == ',') --p;
        else break;
    }
    if (p > base && p[-1] == '(' && pairs > static_cast<size_t>(grouping + 3)) {
        // Keep a threshold-sized prefix and the exact final delimiter.
        char* keep = p;
        for (int i = 0; i < grouping + 3; ++i) {
            ++keep; // '?'
            if (*keep == ',') ++keep;
            if (*keep == ' ') ++keep;
        }
        char* suffix = last;
        while (suffix > keep && suffix[-1] != '?') --suffix;
        // Leave the last placeholder and its delimiter unchanged.
        if (suffix > keep) --suffix;
        if (suffix > keep) {
            std::memmove(keep, suffix, tail - suffix);
            end = keep + (tail - suffix);
            *end = 0;
            return;
        }
    }
    if (!groups) return;
    // A partial next row can follow a series of complete identical rows.
    // Match rows that contain enough plain placeholders for stage three
    // to produce its grouped form, with no intervening expressions.
    char* row_end = tail;
    while (row_end > base && (row_end[-1] == '?' || row_end[-1] == ',' || row_end[-1] == ' ' || row_end[-1] == '(')) --row_end;
    if (row_end == base || row_end[-1] != ')') return;
    char* row_start = row_end - 1;
    size_t values = 0;
    while (row_start > base) {
        if (row_start[-1] == ' ') --row_start;
        if (row_start == base || row_start[-1] != '?') return;
        --row_start;
        ++values;
        if (row_start > base && row_start[-1] == ' ') --row_start;
        if (row_start > base && row_start[-1] == '(') { --row_start; break; }
        if (row_start == base || row_start[-1] != ',') return;
        --row_start;
    }
    if (values < static_cast<size_t>(grouping + 2) || row_start == row_end) return;
    // Determine separator and compare complete rows backwards.
    char* previous_end = row_start;
    if (previous_end > base && previous_end[-1] == ' ') --previous_end;
    if (previous_end == base || previous_end[-1] != ',') return;
    --previous_end;
    const size_t width = row_end - previous_end;
    if (width > static_cast<size_t>(row_end - base)) return;
    char* unit = previous_end;
    size_t count = 1;
    while (static_cast<size_t>(unit - base) >= width && std::memcmp(unit - width, unit, width) == 0) {
        unit -= width;
        ++count;
    }
    const size_t retain = static_cast<size_t>(groups) + 2;
    if (count > retain) {
        char* keep = unit + retain * width;
        std::memmove(keep, row_end, tail - row_end);
        end = keep + (tail - row_end);
        *end = 0;
    }
}

} // namespace sql_parser::detail
#endif
