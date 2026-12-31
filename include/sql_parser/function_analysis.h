#ifndef SQL_PARSER_FUNCTION_ANALYSIS_H
#define SQL_PARSER_FUNCTION_ANALYSIS_H

#include "sql_parser/ast_walk.h"
#include "sql_parser/parse_result.h"
#include <string>
#include <vector>

namespace sql_parser {

struct FunctionAnalysis {
    // Unique names in first occurrence order, retaining qualification and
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

} // namespace sql_parser
#endif // SQL_PARSER_FUNCTION_ANALYSIS_H
