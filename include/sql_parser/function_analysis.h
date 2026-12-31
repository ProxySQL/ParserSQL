#ifndef SQL_PARSER_FUNCTION_ANALYSIS_H
#define SQL_PARSER_FUNCTION_ANALYSIS_H

#include "sql_parser/ast_walk.h"
#include "sql_parser/parse_result.h"
#include <string>
#include <string_view>
#include <vector>

namespace sql_parser {

struct FunctionAnalysis {
    // Unique names in AST traversal order, retaining qualification and
    // identifier quoting. The strings remain valid after the arena is reset.
    std::vector<std::string> names;
    bool complete = true;
};

// Collect function calls from parsed SQL, including nested and table calls.
// A partial parse, opaque procedural body or dynamic execution is incomplete.
FunctionAnalysis analyze_functions(Dialect dialect, const ParseResult& parsed,
                                   AstWalkLimits limits = {});
FunctionAnalysis analyze_functions(Dialect dialect, const BatchParseResult& parsed,
                                   AstWalkLimits limits = {});

// Curated, sorted catalog of common built-in function names, including SQL
// value functions and aliases. MySQL names are uppercase and PostgreSQL names
// lowercase, matching the ordinary unqualified names in FunctionAnalysis.
// This catalog is intentionally incomplete and does not resolve SQL names,
// overloads, search paths or server-version differences.
const std::vector<std::string_view>& common_builtin_function_names(Dialect dialect);

} // namespace sql_parser
#endif // SQL_PARSER_FUNCTION_ANALYSIS_H
