# M03: SQL workload analysis

Offline Spark SQL AST extraction using SQLGlot 28.6.0. Inputs are explicit JSONL statements with unique query IDs and an externally verified schema declaration. The analyzer accepts one fully qualified table and conjunctions of simple typed integer/date comparisons. No SQL is executed. Unknown or unsupported constructs return no constraints; an unfiltered query is not a measured full scan. Contradictory intervals indicate no matching values under the declared schema, not zero billed bytes.

Date values are restricted to explicit valid ISO date casts/literals; integers are signed 64-bit. Case-sensitive exact matching deliberately abstains on unresolved identifiers. No joins, CTEs, subqueries, arbitrary expressions, IN, OR, historical references, or implicit coercion. This is not a general SQL validator: projections and runtime validity are not proven. Does not resolve Iceberg partition transforms or link execution metrics. Raw SQL is not retained in reports, but predicate literals and query IDs can be sensitive. Store reports locally.

Run all unit tests and the CLI fixture, expecting 4 supported, 1 empty, 1 unfiltered, 6 unsupported. SQLGlot dependency must be installed before running AST tests. No modifications to existing modules.
