#ifndef SQL_ENGINE_ENGINE_DEPTH_H
#define SQL_ENGINE_ENGINE_DEPTH_H

// engine_depth.h -- how deeply nested a statement the engine accepts.
//
// The parser returns trees up to sql_parser::kMaxAstDepth (2,048) levels
// deep, most of it possibly a left-deep chain (`a + b - c ...`). The engine
// walks expressions and plans recursively, and its frames are large (the
// evaluator's is about 3 KB), so it accepts less: at most kMaxEngineDepth
// levels of nesting, counted so that the links of a chain of binary
// operators are free (the evaluator follows such a chain in a loop, and the
// other walkers' frames are small), and a plan of at most kMaxEnginePlanDepth
// operators. Beyond, it raises an error instead of overflowing the stack.
// Measured: a statement at the limit runs in well under 512 KiB of stack.

#include "sql_parser/ast.h"
#include "sql_engine/plan_node.h"

#include <stdexcept>
#include <utility>
#include <vector>

namespace sql_engine {

inline constexpr size_t kMaxEngineDepth = 64;
// A plan may be deeper: a MySQL join of up to 61 tables (the server's limit)
// is one operator a table, under which DISTINCT, WHERE, GROUP BY, HAVING,
// ORDER BY, LIMIT and the projection add one each.
inline constexpr size_t kMaxEnginePlanDepth = 80;

[[noreturn]] inline void engine_too_deep() {
    throw std::runtime_error("statement nested too deeply for the engine (limit 64 levels)");
}
[[noreturn]] inline void engine_plan_too_deep() {
    throw std::runtime_error("statement has too many operators for the engine (limit 80 levels of plan)");
}

// True when the expression nesting of `root` exceeds `limit`, a binary
// operator's left operand that is itself a binary operator costing nothing.
inline bool ast_engine_depth_exceeds(const sql_parser::AstNode* root, size_t limit = kMaxEngineDepth) {
    if (!root) return false;
    std::vector<std::pair<const sql_parser::AstNode*, size_t>> pending{{root, 1}};
    while (!pending.empty()) {
        const auto [node, depth] = pending.back();
        pending.pop_back();
        if (depth > limit) return true;
        for (const sql_parser::AstNode* child = node->first_child; child; child = child->next_sibling) {
            const bool chain = node->type == sql_parser::NodeType::NODE_BINARY_OP &&
                child == node->first_child && child->type == sql_parser::NodeType::NODE_BINARY_OP;
            pending.emplace_back(child, chain ? depth : depth + 1);
        }
    }
    return false;
}

// True when the plan under `root` is deeper than `limit` operators.
inline bool plan_depth_exceeds(const PlanNode* root, size_t limit = kMaxEnginePlanDepth) {
    if (!root) return false;
    std::vector<std::pair<const PlanNode*, size_t>> pending{{root, 1}};
    while (!pending.empty()) {
        // Plain variables: a lambda cannot capture a structured binding in C++17.
        const PlanNode* const node = pending.back().first;
        const size_t depth = pending.back().second;
        pending.pop_back();
        if (depth > limit) return true;
        const auto add = [&](const PlanNode* child) { if (child) pending.emplace_back(child, depth + 1); };
        add(node->left);
        add(node->right);
        switch (node->type) {
            case PlanNodeType::DERIVED_SCAN: add(node->derived_scan.inner_plan); break;
            case PlanNodeType::MERGE_AGGREGATE:
                for (uint16_t i = 0; node->merge_aggregate.children && i < node->merge_aggregate.child_count; ++i)
                    add(node->merge_aggregate.children[i]);
                break;
            case PlanNodeType::MERGE_SORT:
                for (uint16_t i = 0; node->merge_sort.children && i < node->merge_sort.child_count; ++i)
                    add(node->merge_sort.children[i]);
                break;
            case PlanNodeType::INSERT_PLAN: add(node->insert_plan.select_source); break;
            default: break;
        }
    }
    return false;
}

} // namespace sql_engine

#endif // SQL_ENGINE_ENGINE_DEPTH_H
