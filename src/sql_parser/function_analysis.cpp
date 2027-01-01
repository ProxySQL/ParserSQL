#include "sql_parser/function_analysis.h"
#include <string_view>
#include <unordered_set>

namespace sql_parser {
namespace {

std::string fold_name(std::string_view name, Dialect dialect) {
    std::string result(name);
    // Quoted names retain their spelling, including quoted dots.
    if (!name.empty() && (name.front() == '"' || name.front() == '`' ||
        (name.size() >= 3 && (name[0] == 'U' || name[0] == 'u') && name[1] == '&'))) return result;
    for (char& ch : result) {
        if (dialect == Dialect::PostgreSQL && ch >= 'A' && ch <= 'Z') ch += 'a' - 'A';
        if (dialect == Dialect::MySQL && ch >= 'a' && ch <= 'z') ch -= 'a' - 'A';
    }
    return result;
}

std::string_view view(StringRef ref) {
    return ref.empty() ? std::string_view{} : std::string_view(ref.ptr, ref.len);
}

std::string identifier_name(const AstNode& node, Dialect dialect) {
    if ((node.flags & FLAG_IDENT_DELIMITED) && !node.source().empty()) {
        return std::string(view(node.source()));
    }
    return fold_name(view(node.value()), dialect);
}

std::string structured_name(const AstNode* node, Dialect dialect) {
    if (!node) return {};
    if (node->type != NodeType::NODE_QUALIFIED_NAME) return identifier_name(*node, dialect);
    std::string result;
    for (const AstNode* part = node->first_child; part; part = part->next_sibling) {
        if (!result.empty()) result += '.';
        result += identifier_name(*part, dialect);
    }
    return result;
}

std::string function_name(const AstNode& node, Dialect dialect) {
    switch (node.type) {
        case NodeType::NODE_FUNCTION_CALL:
            if (node.flags & FLAG_FUNCTION_TABLE) return structured_name(node.first_child, dialect);
            if (node.flags & FLAG_FUNCTION_QUALIFIED) return std::string(view(node.value()));
            return fold_name(view(node.value()), dialect);
        case NodeType::NODE_COLUMN_REF: {
            if (node.flags & FLAG_IDENT_DELIMITED) return {};
            const std::string name = fold_name(view(node.value()), dialect);
            if (dialect == Dialect::MySQL) {
                for (std::string_view value : {"CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
                    "CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP", "UTC_DATE", "UTC_TIME", "UTC_TIMESTAMP"}) {
                    if (name == value) return name;
                }
            } else {
                for (std::string_view value : {"current_catalog", "current_date", "current_role",
                    "current_schema", "current_time", "current_timestamp", "current_user",
                    "localtime", "localtimestamp", "session_user", "system_user", "user"}) {
                    if (name == value) return name;
                }
            }
            return {};
        }
        case NodeType::NODE_MYSQL_DDL_SYNTAX: {
            for (std::string_view value : {"CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP"}) {
                if (node.value().equals_ci(value.data(), value.size())) return std::string(value);
            }
            return {};
        }
        case NodeType::NODE_MYSQL_GROUP_CONCAT:
        case NodeType::NODE_MYSQL_SUBSTRING:
        case NodeType::NODE_MYSQL_JSON_AGGREGATE:
            return fold_name(view(node.value()), dialect);
        case NodeType::NODE_MYSQL_CONVERT: return "CONVERT";
        case NodeType::NODE_TYPE_CAST:
            // MySQL creates this node for CAST; PostgreSQL also uses it for
            // postfix casts and typed literals, which have no source span.
            if (dialect == Dialect::MySQL) return "CAST";
            if (node.source().len >= 4 && StringRef{node.source().ptr, 4}.equals_ci("CAST", 4)) return "cast";
            return {};
        case NodeType::NODE_MYSQL_TRIM: return "TRIM";
        case NodeType::NODE_MYSQL_POSITION: return "POSITION";
        case NodeType::NODE_MYSQL_CHAR_USING: return "CHAR";
        case NodeType::NODE_MYSQL_JSON_VALUE: return "JSON_VALUE";
        case NodeType::NODE_PG_COLLATION_FOR: return "pg_collation_for";
        case NodeType::NODE_MYSQL_EXTRACT: return "EXTRACT";
        case NodeType::NODE_MYSQL_MATCH: return "MATCH";
        case NodeType::NODE_MYSQL_JSON_TABLE: return "JSON_TABLE";
        case NodeType::NODE_PG_EXTRACT: return "extract";
        case NodeType::NODE_PG_SUBSTRING: return "substring";
        case NodeType::NODE_PG_TRIM: return "trim";
        case NodeType::NODE_PG_POSITION: return "position";
        case NodeType::NODE_PG_OVERLAY: return "overlay";
        case NodeType::NODE_PG_NORMALIZE: return "normalize";
        case NodeType::NODE_PG_JSON_XML: {
            // JSON/XML use the same node type for calls and their grammar clauses.
            const std::string name = fold_name(view(node.value()), dialect);
            for (std::string_view call : {"json", "json_scalar", "json_serialize", "json_array",
                "json_object", "json_query", "json_value", "json_exists", "json_arrayagg",
                "json_objectagg", "json_table", "xmlparse", "xmlserialize", "xmlconcat",
                "xmlelement", "xmlforest", "xmlpi", "xmlroot", "xmlexists", "xmltable"}) {
                if (name == call) return name;
            }
            return {};
        }
        default: return {};
    }
}

void collect(Dialect dialect, const ParseResult& parsed, AstWalkLimits& limits,
             FunctionAnalysis& result, std::unordered_set<std::string>& seen) {
    if (!parsed.ok() || !parsed.full_input || !parsed.ast || parsed.has_executable_comments ||
        parsed.stmt_type == StmtType::UNKNOWN || parsed.stmt_type == StmtType::EXECUTE ||
        parsed.stmt_type == StmtType::PREPARE ||
        (dialect == Dialect::PostgreSQL && parsed.stmt_type == StmtType::DO_STMT)) {
        result.complete = false;
    }
    const auto walked = walk_ast(parsed.ast, [&](const AstNode& node, const AstVisitContext& context) {
        // Calling a procedure or defining a procedural body can hide further calls.
        if (node.type == NodeType::NODE_CALL_STMT || node.type == NodeType::NODE_MYSQL_CREATE_PROCEDURE ||
            (node.type == NodeType::NODE_PG_COMMAND_STMT && node.value().equals_ci("EXECUTE", 7)))
            result.complete = false;
        if (node.type == NodeType::NODE_PG_DDL_STMT && node.value().equals_ci("CREATE", 6)) {
            for (const AstNode* child = node.first_child; child; child = child->next_sibling) {
                if (child->type == NodeType::NODE_PG_DDL_SYNTAX &&
                    (child->value().equals_ci("FUNCTION", 8) || child->value().equals_ci("PROCEDURE", 9))) {
                    result.complete = false;
                }
            }
        }
        // LOAD DATA column targets and PostgreSQL SET operands are names,
        // even when their spelling resembles a bare value function.
        if (node.type == NodeType::NODE_COLUMN_REF &&
            ((context.parent && context.parent->type == NodeType::NODE_LOAD_DATA_STMT) ||
             (dialect == Dialect::PostgreSQL && parsed.stmt_type == StmtType::SET)))
            return AstVisitAction::Continue;
        std::string name = function_name(node, dialect);
        if (!name.empty() && seen.insert(name).second) result.names.push_back(std::move(name));
        return AstVisitAction::Continue;
    }, limits);
    limits.max_nodes -= walked.visited;
    if (walked.status != AstWalkStatus::Completed) result.complete = false;
}

} // namespace

FunctionAnalysis analyze_functions(Dialect dialect, const ParseResult& parsed, AstWalkLimits limits) {
    FunctionAnalysis result;
    std::unordered_set<std::string> seen;
    collect(dialect, parsed, limits, result, seen);
    return result;
}

FunctionAnalysis analyze_functions(Dialect dialect, const BatchParseResult& parsed, AstWalkLimits limits) {
    FunctionAnalysis result;
    std::unordered_set<std::string> seen;
    for (const auto& stmt : parsed.statements) {
        collect(dialect, stmt.result, limits, result, seen);
    }
    return result;
}

} // namespace sql_parser
