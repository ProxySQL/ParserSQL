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
                    "CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP"}) {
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
        case NodeType::NODE_MYSQL_GROUP_CONCAT:
        case NodeType::NODE_MYSQL_SUBSTRING:
        case NodeType::NODE_MYSQL_JSON_AGGREGATE:
            return fold_name(view(node.value()), dialect);
        case NodeType::NODE_MYSQL_CONVERT: return "CONVERT";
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
    const auto walked = walk_ast(parsed.ast, [&](const AstNode& node, const AstVisitContext&) {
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

const std::vector<std::string_view>& common_builtin_function_names(Dialect dialect) {
    // Native names checked against MySQL 8.4.8 item_create.cc and lex.h,
    // and PostgreSQL 19 pg_proc.dat. Special SQL forms come from the grammar.
    static const std::vector<std::string_view> mysql = {
        "ABS", "ACOS", "ADDDATE", "ADDTIME", "ASIN", "ATAN", "AVG", "BIN", "BIT_AND", "BIT_COUNT",
        "BIT_LENGTH", "BIT_OR", "BIT_XOR", "CAST", "CEIL", "CEILING", "CHAR", "CHARACTER_LENGTH",
        "CHAR_LENGTH", "COALESCE", "CONCAT", "CONCAT_WS", "CONNECTION_ID", "CONVERT", "COS",
        "COUNT", "CRC32", "CURDATE", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
        "CURRENT_USER", "CURTIME", "DATABASE", "DATE", "DATEDIFF", "DATE_ADD", "DATE_FORMAT",
        "DATE_SUB", "DAY", "DAYOFMONTH", "DAYOFWEEK", "DAYOFYEAR", "DEGREES", "EXP", "EXTRACT",
        "FLOOR", "FORMAT", "FOUND_ROWS", "FROM_UNIXTIME", "GET_LOCK", "GREATEST", "GROUP_CONCAT",
        "HEX", "HOUR", "IF", "IFNULL", "INSTR", "JSON_ARRAY", "JSON_ARRAYAGG", "JSON_CONTAINS",
        "JSON_EXTRACT", "JSON_LENGTH", "JSON_OBJECT", "JSON_OBJECTAGG", "JSON_TABLE",
        "JSON_UNQUOTE", "LAG", "LAST_INSERT_ID", "LCASE", "LEAD", "LEAST", "LEFT", "LENGTH", "LN",
        "LOCALTIME", "LOCALTIMESTAMP", "LOCATE", "LOG", "LOG10", "LOG2", "LOWER", "LPAD", "LTRIM",
        "MATCH", "MAX", "MD5", "MIN", "MINUTE", "MOD", "MONTH", "NOW", "NULLIF", "OCTET_LENGTH",
        "PI", "POW", "POWER", "RAND", "RANK", "REGEXP_LIKE", "REGEXP_REPLACE", "RELEASE_LOCK",
        "REPEAT", "REPLACE", "REVERSE", "RIGHT", "ROUND", "ROW_COUNT", "ROW_NUMBER", "RPAD",
        "RTRIM", "SECOND", "SHA1", "SHA2", "SIGN", "SIN", "SPACE", "SQRT", "STDDEV_POP",
        "STR_TO_DATE", "SUBSTR", "SUBSTRING", "SUM", "TAN", "TIME", "TIMESTAMP", "TIMESTAMPDIFF",
        "TRIM", "TRUNCATE", "UCASE", "UNHEX", "UNIX_TIMESTAMP", "UPPER", "USER", "UTC_TIMESTAMP",
        "UUID", "VERSION", "YEAR",
    };
    static const std::vector<std::string_view> pgsql = {
        "abs", "acos", "age", "array_agg", "array_append", "array_length", "array_position",
        "array_to_string", "ascii", "asin", "atan", "atan2", "avg", "bit_length", "btrim",
        "cardinality", "cast", "ceil", "ceiling", "char_length", "character_length", "chr",
        "coalesce", "concat", "concat_ws", "cos", "count", "current_catalog", "current_database",
        "current_date", "current_role", "current_schema", "current_setting", "current_time",
        "current_timestamp", "current_user", "date_part", "date_trunc", "degrees", "dense_rank",
        "encode", "exp", "extract", "floor", "format", "generate_series", "greatest", "initcap",
        "json_agg", "json_array_length", "json_build_array", "json_build_object",
        "json_object_agg", "json_table", "jsonb_agg", "jsonb_array_length", "jsonb_build_array",
        "jsonb_build_object", "jsonb_extract_path_text", "lag", "lead", "least", "left", "length",
        "ln", "localtime", "localtimestamp", "log", "lower", "lpad", "ltrim", "max", "md5", "min",
        "mod", "normalize", "now", "nullif", "octet_length", "overlay", "pg_advisory_lock",
        "pg_advisory_unlock", "pg_backend_pid", "pg_typeof", "pi", "position", "pow", "power",
        "quote_ident", "quote_literal", "quote_nullable", "radians", "random", "rank",
        "regexp_like", "regexp_match", "regexp_replace", "repeat", "replace", "reverse", "right",
        "round", "row_number", "rpad", "rtrim", "session_user", "set_config", "sign", "sin",
        "split_part", "sqrt", "stddev_pop", "strpos", "substr", "substring", "sum", "system_user",
        "tan", "to_char", "to_date", "to_json", "to_jsonb", "to_number", "to_timestamp",
        "translate", "trim", "trunc", "unnest", "upper", "user", "version",
    };
    return dialect == Dialect::MySQL ? mysql : pgsql;
}

} // namespace sql_parser
