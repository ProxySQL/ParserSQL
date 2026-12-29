#ifndef SQL_PARSER_AST_H
#define SQL_PARSER_AST_H

#include "sql_parser/common.h"
#include "sql_parser/arena.h"
#include "sql_parser/token.h"
#include <cstdint>
#include <type_traits>
#include <new>

namespace sql_parser {

struct AstNode {
    AstNode* first_child;
    AstNode* next_sibling;
    const char* value_ptr;
    const char* source_ptr;
    uint32_t value_len;
    uint32_t source_len;
    NodeType type;
    uint16_t flags;

    StringRef value() const { return StringRef{value_ptr, value_len}; }
    StringRef source() const { return StringRef{source_ptr, source_len}; }

    void set_value(StringRef ref) {
        value_ptr = ref.ptr;
        value_len = ref.len;
    }

    void set_source(StringRef ref) {
        source_ptr = ref.ptr;
        source_len = ref.len;
    }

    void add_child(AstNode* child) {
        if (!child) return;
        if (!first_child) {
            first_child = child;
            return;
        }
        AstNode* last = first_child;
        while (last->next_sibling) last = last->next_sibling;
        last->next_sibling = child;
    }
};
static_assert(sizeof(AstNode) == 48, "AstNode layout changed unexpectedly");

// The ancestors of the node an iterative walk is at: inline for ordinary
// trees, on the heap past 64 levels, so that a walk does not reserve the
// worst case (kMaxAstDepth) on the stack. push() fails only when the heap
// refuses, and the walk then fails as for too deep a tree.
class AstPath {
public:
    AstPath() = default;
    AstPath(const AstPath&) = delete;
    AstPath& operator=(const AstPath&) = delete;
    ~AstPath() { if (data_ != inline_) delete[] data_; }
    size_t size() const { return size_; }
    const AstNode* back() const { return data_[size_ - 1]; }
    const AstNode* pop() { return data_[--size_]; }
    bool push(const AstNode* node) {
        if (size_ == capacity_ && !grow()) return false;
        data_[size_++] = node;
        return true;
    }
private:
    bool grow() {
        const size_t capacity = capacity_ * 4;
        auto** data = new (std::nothrow) const AstNode*[capacity];
        if (!data) return false;
        for (size_t i = 0; i < size_; ++i) data[i] = data_[i];
        if (data_ != inline_) delete[] data_;
        data_ = data;
        capacity_ = capacity;
        return true;
    }
    const AstNode* inline_[64];
    const AstNode** data_ = inline_;
    size_t size_ = 0;
    size_t capacity_ = 64;
};

// True when the tree under `root` (its siblings excluded) is deeper than
// `limit` levels. Iterative.
inline bool ast_deeper_than(const AstNode* root, size_t limit = kMaxAstDepth) {
    if (!root) return false;
    if (limit == 0) return true;
    AstPath path;
    const AstNode* node = root;
    size_t depth = 1;
    while (true) {
        if (node->first_child) {
            if (depth == limit || !path.push(node)) return true;
            node = node->first_child;
            ++depth;
            continue;
        }
        while (true) {
            if (depth == 1) return false;
            if (node->next_sibling) { node = node->next_sibling; break; }
            node = path.pop();
            --depth;
        }
    }
}
static_assert(std::is_trivially_copyable_v<AstNode>);

// What walk_subtree() does after visiting a node.
enum class WalkStep { Into, Over, Stop };

// Visits the subtree of `root` (its siblings excluded) in pre-order without
// recursing: `visit(node, parent)` returns Into to visit the node's children,
// Over to skip them, Stop to end the walk. False when stopped or when the
// subtree is deeper than kMaxAstDepth. For checks the parser runs from inside
// its own recursion, over chains as long as kMaxAstDepth.
template <class Visit>
inline bool walk_subtree(const AstNode* root, Visit&& visit) {
    if (!root) return true;
    if (!root->first_child) return visit(root, nullptr) != WalkStep::Stop;  // the usual operand
    AstPath path;  // ancestors of `node`
    const AstNode* node = root;
    while (true) {
        const WalkStep step = visit(node, path.size() ? path.back() : nullptr);
        if (step == WalkStep::Stop) return false;
        if (step == WalkStep::Into && node->first_child) {
            if (path.size() + 1 >= kMaxAstDepth || !path.push(node)) return false;
            node = node->first_child;
            continue;
        }
        while (true) {
            if (!path.size()) return true;
            if (node->next_sibling) { node = node->next_sibling; break; }
            node = path.pop();
        }
    }
}

// Appends children to one parent in amortized constant time, for lists whose
// length the input decides (AstNode::add_child walks the whole list each
// time). Children appended to the parent by other means meanwhile are kept;
// the parent's list must only grow while the appender is in use.
class ChildList {
public:
    explicit ChildList(AstNode* parent) : parent_(parent) {}
    void add(AstNode* child) {
        if (!child || !parent_) return;
        if (!parent_->first_child) {
            parent_->first_child = child;
        } else {
            if (!last_) last_ = parent_->first_child;
            while (last_->next_sibling) last_ = last_->next_sibling;
            last_->next_sibling = child;
        }
        last_ = child;
    }
private:
    AstNode* parent_;
    AstNode* last_ = nullptr;
};

// Constant-time appends for parsers that append to many parents through one
// helper (`add(parent, child)` of the DDL, session, admin, partition and
// SQL/JSON parsers), where a ChildList per loop does not fit: remembers the
// last child of every parent it appended to, in an open-addressing table in
// the parse arena. A parent's list must only grow (as everywhere in those
// parsers); children appended to it by other means are found by walking on
// from the remembered one. When the arena refuses the table, appends walk the
// list, and the parse is refused anyway (the arena reports its exhaustion).
class ChildAppendIndex {
public:
    void append(Arena& arena, AstNode* parent, AstNode* child) {
        if (!parent || !child) return;
        AstNode** remembered = slot(arena, parent);
        AstNode* last = parent->first_child ? (remembered && *remembered ? *remembered : parent->first_child)
                                            : nullptr;
        if (!last) {
            parent->first_child = child;
        } else {
            while (last->next_sibling) last = last->next_sibling;
            last->next_sibling = child;
        }
        if (remembered) *remembered = child;
    }
private:
    struct Entry { AstNode* parent; AstNode* last; };
    static size_t hash(const AstNode* node) {
        return static_cast<size_t>((reinterpret_cast<uintptr_t>(node) >> 4) * 0x9E3779B97F4A7C15ull);
    }
    // The last-child slot of `parent`, inserted when absent. When the arena
    // refuses a larger table the current one keeps serving the parents it
    // holds (the long list's parent among them, so its appends stay constant
    // time while the refused parse runs to its end) and takes new ones while
    // at most three quarters full; null when neither is possible.
    AstNode** slot(Arena& arena, AstNode* parent) {
        if ((used_ + 1) * 2 > capacity_ && !grow(arena) && (used_ + 1) * 4 > capacity_ * 3) {
            if (!capacity_) return nullptr;
            for (size_t i = hash(parent) & (capacity_ - 1); entries_[i].parent; i = (i + 1) & (capacity_ - 1))
                if (entries_[i].parent == parent) return &entries_[i].last;
            return nullptr;
        }
        for (size_t i = hash(parent) & (capacity_ - 1);; i = (i + 1) & (capacity_ - 1)) {
            if (entries_[i].parent == parent) return &entries_[i].last;
            if (!entries_[i].parent) {
                entries_[i] = {parent, nullptr};
                ++used_;
                return &entries_[i].last;
            }
        }
    }
    bool grow(Arena& arena) {
        const size_t capacity = capacity_ ? capacity_ * 2 : 64;
        auto* entries = static_cast<Entry*>(arena.allocate(capacity * sizeof(Entry)));
        if (!entries) return false;
        for (size_t i = 0; i < capacity; ++i) entries[i] = {nullptr, nullptr};
        for (size_t i = 0; i < capacity_; ++i) {
            if (!entries_[i].parent) continue;
            size_t j = hash(entries_[i].parent) & (capacity - 1);
            while (entries[j].parent) j = (j + 1) & (capacity - 1);
            entries[j] = entries_[i];
        }
        entries_ = entries;  // the old table stays in the arena until its reset
        capacity_ = capacity;
        return true;
    }
    Entry* entries_ = nullptr;
    size_t capacity_ = 0;
    size_t used_ = 0;
};

// Longest run of one associative operator kept left-deep, as written
// (`a AND b AND c`, `x UNION ALL y UNION ALL z`). A longer run (an ORM's
// thousands of OR terms) is rebuilt as a balanced tree by balance_run(), so
// that its depth grows with the logarithm of its length: tree walkers recurse
// once per level, and a left-deep chain of n terms is n levels deep. Chains
// of other operators (+, -, *, PostgreSQL ||) stay left-deep, one level a
// link, within kMaxAstDepth.
inline constexpr size_t kMaxLeftDeepRun = 16;

// Rebuilds the left-deep run of `links` nodes topped by `top` (each node has
// exactly two children, and the first child of each but the last is the next
// node) as a balanced tree of the same nodes over the same operands, in the
// same order. For associative operators only: the grouping changes, the
// operand sequence and every node's value and flags do not, so the emitted
// text is unchanged. Iterative. Returns the new root; `top` unchanged when the
// arena cannot hold the work arrays (the parse is then refused anyway).
inline AstNode* balance_run(AstNode* top, size_t links, Arena& arena) {
    if (links < 2) return top;
    auto** nodes = static_cast<AstNode**>(arena.allocate(links * sizeof(AstNode*)));
    auto** operands = static_cast<AstNode**>(arena.allocate((links + 1) * sizeof(AstNode*)));
    if (!nodes || !operands) return top;
    AstNode* const after = top->next_sibling;
    AstNode* node = top;
    for (size_t i = links; i-- > 0;) {  // operands right to left
        nodes[i] = node;
        operands[i + 1] = node->first_child->next_sibling;
        node = node->first_child;
    }
    operands[0] = node;
    // Pair neighbours level by level: in-order sequence preserved.
    size_t count = links + 1, used = 0;
    while (count > 1) {
        size_t out = 0;
        for (size_t i = 0; i < count; i += 2) {
            if (i + 1 == count) { operands[out++] = operands[i]; continue; }
            AstNode* parent = nodes[used++];
            parent->first_child = operands[i];
            operands[i]->next_sibling = operands[i + 1];
            operands[i + 1]->next_sibling = nullptr;
            operands[out++] = parent;
        }
        count = out;
    }
    operands[0]->next_sibling = after;
    return operands[0];
}

// Rebuilds the same kind of run (see balance_run) as one node over all its
// operands, for a left-associative operator that does not associate (a long
// EXCEPT chain): `top` keeps its value and flags and takes the operands in
// order, meaning the left fold ((o0 op o1) op o2) ... Iterative.
inline AstNode* flatten_run(AstNode* top, size_t links) {
    if (links < 2) return top;
    AstNode* first = top;
    for (size_t i = 0; i < links; ++i) first = first->first_child;  // leftmost operand
    // Walk the spine from the top, prepending each right operand.
    AstNode* operands = nullptr;
    AstNode* node = top;
    for (size_t i = 0; i < links; ++i) {
        AstNode* right = node->first_child->next_sibling;
        AstNode* below = node->first_child;
        right->next_sibling = operands;
        operands = right;
        node = below;
    }
    first->next_sibling = operands;
    top->first_child = first;
    return top;
}

inline AstNode* make_node(Arena& arena, NodeType type, StringRef value = {},
                          uint16_t flags = 0) {
    AstNode* node = arena.allocate_typed<AstNode>();
    if (!node) return nullptr;
    node->type = type;
    node->flags = flags;
    node->value_ptr = value.ptr;
    node->value_len = value.len;
    return node;
}

inline AstNode* make_node_from_token(Arena& arena, NodeType type,
                                     const Token& token, uint16_t flags = 0) {
    AstNode* node = make_node(arena, type, token.text, flags);
    if (node) node->set_source(token.source);
    return node;
}

} // namespace sql_parser

#endif // SQL_PARSER_AST_H
