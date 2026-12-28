#include "sql_parser/arena.h"
#include <cstdlib>
#include <limits>

namespace sql_parser {

Arena::Block* Arena::allocate_block(size_t capacity) {
    if (capacity > std::numeric_limits<size_t>::max() - sizeof(Block)) return nullptr;
    void* mem = std::malloc(sizeof(Block) + capacity);
    if (!mem) return nullptr;
    Block* block = static_cast<Block*>(mem);
    block->next = nullptr;
    block->capacity = capacity;
    block->used = 0;
    return block;
}

Arena::Arena(size_t block_size, size_t max_size)
    : primary_(nullptr), current_(nullptr), block_size_(block_size),
      max_size_(max_size), total_allocated_(0) {
    const size_t initial_capacity = block_size_ < max_size_ ? block_size_ : max_size_;
    if (initial_capacity == 0) return;
    primary_ = allocate_block(initial_capacity);
    if (!primary_) throw std::bad_alloc();
    current_ = primary_;
    total_allocated_ = initial_capacity;
}

Arena::~Arena() {
    Block* b = primary_;
    while (b) {
        Block* next = b->next;
        std::free(b);
        b = next;
    }
}

void* Arena::allocate(size_t bytes) {
    if (bytes > std::numeric_limits<size_t>::max() - 7) { refuse(); return nullptr; }
    bytes = (bytes + 7) & ~size_t(7);

    if (current_ && bytes <= current_->capacity - current_->used) {
        void* ptr = current_->data() + current_->used;
        current_->used += bytes;
        return ptr;
    }

    size_t new_cap = (bytes > block_size_) ? bytes : block_size_;
    if (new_cap == 0 || new_cap > max_size_ - total_allocated_) {
        refuse();
        return nullptr;
    }

    Block* new_block = allocate_block(new_cap);
    if (!new_block) { refuse(); return nullptr; }

    if (current_) { current_->next = new_block; retired_used_ += current_->used; }
    else primary_ = new_block;
    current_ = new_block;
    total_allocated_ += new_cap;

    void* ptr = current_->data() + current_->used;
    current_->used += bytes;
    return ptr;
}

StringRef Arena::allocate_string(const char* src, uint32_t len) {
    void* mem = allocate(len);
    if (!mem) return StringRef{nullptr, 0};
    std::memcpy(mem, src, len);
    return StringRef{static_cast<const char*>(mem), len};
}

StringRef Arena::allocate_upper(StringRef text) {
    if (!text.ptr || text.len == 0) return text;
    uint32_t first = 0;
    while (first < text.len && !(text.ptr[first] >= 'a' && text.ptr[first] <= 'z')) ++first;
    if (first == text.len) return text;
    char* buf = static_cast<char*>(allocate(text.len));
    if (!buf) return {};
    for (uint32_t i = 0; i < text.len; ++i) {
        const char c = text.ptr[i];
        buf[i] = (c >= 'a' && c <= 'z') ? static_cast<char>(c - 32) : c;
    }
    return StringRef{buf, text.len};
}

StringRef Arena::allocate_lower(StringRef text) {
    if (!text.ptr || text.len == 0) return text;
    uint32_t first = 0;
    while (first < text.len && !(text.ptr[first] >= 'A' && text.ptr[first] <= 'Z')) ++first;
    if (first == text.len) return text;
    char* buf = static_cast<char*>(allocate(text.len));
    if (!buf) return {};
    for (uint32_t i = 0; i < text.len; ++i) {
        const char c = text.ptr[i];
        buf[i] = (c >= 'A' && c <= 'Z') ? static_cast<char>(c + 32) : c;
    }
    return StringRef{buf, text.len};
}

void Arena::refuse() {
    exhausted_ = true;
    if (exhaustion_counter_) *exhaustion_counter_ = 0;
    if (throw_) throw ArenaExhausted();
}

void Arena::reset() {
    exhausted_ = false;
    throw_ = false;
    retired_used_ = 0;
    if (!primary_) return;
    Block* b = primary_->next;
    while (b) {
        Block* next = b->next;
        std::free(b);
        b = next;
    }
    primary_->next = nullptr;
    primary_->used = 0;
    current_ = primary_;
    total_allocated_ = primary_->capacity;
}

size_t Arena::bytes_used() const {
    return retired_used_ + (current_ ? current_->used : 0);
}

} // namespace sql_parser
