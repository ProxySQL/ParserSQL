#ifndef SQL_PARSER_ARENA_H
#define SQL_PARSER_ARENA_H

#include "sql_parser/common.h"
#include <cstddef>
#include <stdexcept>
#include <cstdint>
#include <cstring>
#include <new>

namespace sql_parser {

// Thrown by an Arena set to throw_on_exhaustion() when it refuses.
class ArenaExhausted : public std::runtime_error {
public:
    ArenaExhausted() : std::runtime_error("memory limit exceeded (arena)") {}
};

class Arena {
public:
    explicit Arena(size_t block_size = 65536, size_t max_size = 1048576);
    ~Arena();

    Arena(const Arena&) = delete;
    Arena& operator=(const Arena&) = delete;
    Arena(Arena&&) = delete;
    Arena& operator=(Arena&&) = delete;

    void* allocate(size_t bytes);

    template <typename T>
    T* allocate_typed() {
        void* mem = allocate(sizeof(T));
        if (!mem) return nullptr;
        return new (mem) T{};
    }

    StringRef allocate_string(const char* src, uint32_t len);

    // ASCII case folding: reuse canonical input; return empty on allocation failure.
    StringRef allocate_upper(StringRef text);

    StringRef allocate_lower(StringRef text);

    void reset();

    size_t bytes_used() const;
    size_t bytes_allocated() const { return total_allocated_; }

    // True once an allocation was refused, until reset().
    bool exhausted() const { return exhausted_; }

    // From now until reset(), a refused allocation throws ArenaExhausted
    // instead of returning null. The engine plans and executes in arenas the
    // parser filled: there a refusal is an error, never a null pointer
    // dereferenced or a value silently turned NULL.
    void throw_on_exhaustion() { throw_ = true; }

    // A counter set to zero whenever an allocation is refused: the parse's
    // token budget, so that scanning stops without a check of its own.
    void zero_on_exhaustion(size_t* counter) { exhaustion_counter_ = counter; }

private:
    struct Block {
        Block* next;
        size_t capacity;
        size_t used;
        char* data() { return reinterpret_cast<char*>(this) + sizeof(Block); }
    };

    Block* allocate_block(size_t capacity);

    Block* primary_;
    Block* current_;
    size_t block_size_;
    size_t max_size_;
    size_t total_allocated_;
    size_t retired_used_ = 0;  // bytes used in the blocks before current_
    bool exhausted_ = false;
    bool throw_ = false;
    size_t* exhaustion_counter_ = nullptr;

    void refuse();
};

} // namespace sql_parser

#endif // SQL_PARSER_ARENA_H
