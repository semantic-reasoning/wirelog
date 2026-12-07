# Aggregate qualification for O06.1 and O06.2

The serial executor reduces each rule on each recursive round. It applies a
second MIN or MAX per group only after the fixed point, before a downstream
stratum sees the head. Lowering suppresses that second operation when rules
disagree on the function, key layout or ordering domain. Applying an arbitrary
last rule's ordering there discards legitimate rows.

## Result and recovery oracles

| Destination | Partition and independent assertion | Meson test |
| --- | --- | --- |
| Physical REDUCE | Literal numeric COUNT, SUM, MIN, MAX and FLOAT AVG, empty input, aggregate position, signed source metadata, collision chains and final owned relation. The primitive also checks repeated and reordered keys with native lane types. | `evaluation_numeric_operators` (`reduce_literal_matrix`, `reduce_collisions`, `reduce_group_native_types`) |
| Generated REDUCE through both public entry points | 105 parsed programs cover 15 function/operand pairs, global results, and integer, FLOAT and symbol groups in both column orders. Fresh sessions check literal tuples and physical column types after STEP and evaluating SNAPSHOT. Distinct tags keep duplicate input values in the aggregate. | `generated_reduce_domains` |
| Parser to session | STRING reductions, intern rank and unresolved IDs, ignored COUNT operands and evaluated expression errors. Type and expression errors are checked separately from cancellation and quota exhaustion. | `evaluation_numeric_operators` (`reduce_string_compiler_cases`, `reduce_string_rank_matrix`, `reduce_public_operand_error`), `evaluation_expression_reduce` |
| Recursive STEP and evaluating SNAPSHOT | Two grouping columns, three value positions, MIN and MAX over integer, finite negative FLOAT and symbol. Two paths compete for the same group. Symbol IDs are assigned in reverse lexical order. Check each expected tuple once and every published column type. | `recursive_extrema_types`, `recursive_agg_conformance` |
| Per-rule reductions without a shared final operation | Ordinary and fused mixed MIN/MAX retain ten literal tuples. Competing operand domains retain three tuples. Mixed symbol rules retain both first-group values and correctly propagate the lexical minimum. | `recursive_extrema_types`, `recursive_agg_contract` |
| Private terminal winner selection | Cancel or exhaust work at each observed action of adjacent-key comparison, hash grouping/compaction, and scalar retirement. Verify no public tuple, reset, successful retry and checked destruction. Exercise a foreign STEP while the writer holds an acquisition or release. | `recursive_extrema_retry`, `recursive_extrema_group_cancel`, `recursive_extrema_group_work`, `recursive_extrema_retire_cancel`, `recursive_extrema_retire_work` |
| Recursive head followed by projection | Remove a winning seed. A terminal stop preserves the preceding three public rows and emits zero changes. Retry reveals the other winner. Reinsertion restores the original and a subsequent empty generation emits no changes. Check both signs and multiplicity exactly. | `recursive_extrema_signed_retry` |
| Inferred cold head | Empty recursive inputs keep an undeclared head absent. Stop during disposal of its private descriptor, retry, then insert a seed. Integer input materializes the head. Incompatible nonempty FLOAT input returns the raw append error. | `recursive_extrema_undeclared_empty` |
| Finite storage | A real peer reservation exhausts the governor at terminal map allocation. Check ENOSPC, zero deliveries, successful retry after releasing the peer, and zero reserved bytes after all session/program owners close. | `recursive_extrema_memory_retry` |
| Failed private constructors | Cancel after allocation of multiple real lanes and again after all nine output lanes exist. Exercise both the recursive bottom and per-rule capture. Retry checks both output rows and final governor balance. The retained constructor releases partial Arrow children and reserved storage incrementally. | `recursive_extrema_created_owner`, `cache_scalar_copy_failures` |
| Non-strict batch | The audited recursive plan requests the configured child transport for numeric and lexical winners. The same literal row and type checks run at an 8192-byte batch setting. | `recursive_extrema_batch` |

## Terminal work

For a candidate with `n` rows and width `w`, the trailing numeric value is
already ordered within its group. One action compares an adjacent key lane or
copies a single winning lane. The other layouts use a governed two-column hash
table with capacity at least `2n`. The table stores a winning ordinal plus
one and a keep bit by original ordinal. Hashing and collision resolution advance
one column or slot at a time. For `g` groups a row can visit at most `g+1`
slots. A separate pass compacts the winning rows in original order and copies
their timestamps. Cancellation always leaves a private owner for cleanup.

Original polls bound work inside lexical comparisons. For valid lengths
`a,b` and `k` prefix byte pairs examined, the length and comparison helpers
visit at most `a+b+2k` data bytes and two terminators. These counts describe
the algorithm. The containing certificate must also cover the host dispatcher,
both gate acquisitions/releases, partial construction, scratch retirement,
and the public successor/return on each supported atomic and mutex profile.
