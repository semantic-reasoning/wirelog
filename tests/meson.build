# tests/meson.build
# Test configuration for wirelog

linux_asan_ubsan = (
  _b_sanitize.contains('address') and _b_sanitize.contains('undefined') and
  host_machine.system() == 'linux'
)
linux_x64_asan_ubsan = linux_asan_ubsan and host_machine.cpu_family() == 'x86_64'

# ============================================================================
# Parser source files (compiled directly into test executables)
# ============================================================================

parser_src = files(
  '../wirelog/parser/lexer.c',
  '../wirelog/parser/ast.c',
  '../wirelog/parser/parser.c',
)

ir_src = files(
  '../wirelog/ir/ir.c',
  '../wirelog/ir/program.c',
  '../wirelog/ir/stratify.c',
  '../wirelog/ir/api.c',
  '../wirelog/intern.c',
  '../wirelog/session.c', '../wirelog/session_delta_callback.c',
  '../wirelog/evaluation_control.c',
  '../wirelog/exec_plan_gen.c',
  '../wirelog/session_facts.c',
  '../wirelog/extension_registry.c',
  # program.c uses WL_LOG (Issue #539 observability); bundle the logger so
  # every test executable that links ir_src resolves the symbols.
  '../wirelog/util/log.c',
  '../wirelog/util/log_emit.c',
)

optimizer_src = files(
  '../wirelog/passes/fusion.c',
  '../wirelog/passes/jpp.c',
  '../wirelog/passes/sip.c',
  '../wirelog/passes/subsumption.c',
  '../wirelog/passes/magic_sets.c',
)

# intern.c takes the writer mutex from wirelog/thread.h (Issue #958), so
# every target that compiles it must also link the threading backend.
# Meson deduplicates against targets that already list thread_src.
intern_src = [
  files('../wirelog/intern.c'),
  files('../wirelog/columnar/memory_governor.c', '../wirelog/evaluation_control.c'),
  wirelog_thread_src,
]

string_ops_src = files(
  '../wirelog/string_ops.c',
)

csv_src = files(
  '../wirelog/io/csv_reader.c',
  '../wirelog/columnar/memory_governor.c',
  '../wirelog/evaluation_control.c',
)

io_src = files(
  '../wirelog/io/csv_reader.c',
  '../wirelog/columnar/memory_governor.c',
  '../wirelog/evaluation_control.c',
  '../wirelog/io/io_adapter.c',
  '../wirelog/io/csv_adapter.c',
  '../wirelog/io/io_ctx.c',
)

# Select threading backend based on platform
# Reuse the same threading backend selected by wirelog/meson.build
# (C11 threads.h > POSIX pthreads > Windows MSVC).
# wirelog_thread_src is defined in wirelog/meson.build and propagated
# to subdir builds via the parent scope.
thread_src = wirelog_thread_src

if host_machine.system() == 'windows'
  # On Windows, tests link statically against testlib_prod or production bundles.
  # Define WIRELOG_STATIC so public API symbols in wirelog headers expand with
  # plain static linkage rather than __declspec(dllimport), avoiding unresolved
  # external symbol errors on __imp_* symbols.
  threads_dep = declare_dependency(
    dependencies: threads_dep,
    compile_args: ['-DWIRELOG_STATIC'],
  )
endif
# ============================================================================
# Shared production source library for equivalent test targets (Issue #1572)
#
# Many test executables link the same production translation units (via
# the *_src bundles above), so each target recompiled every production .c
# file.  testlib_prod compiles each production TU exactly once; targets
# that were build-configuration equivalent (same production sources,
# include directories, and dependencies, and no target-specific c_args /
# override_options) now link this static library instead of recompiling
# the bundles.  Static archives only extract referenced members, so each
# test binary still resolves the same symbol set as before.  Targets
# with per-target compile flags (ENABLE_K_FUSION, WL_SESSION_TEST_HOOKS,
# crc32 architecture flags, sanitizer/LTO overrides) keep compiling the
# bundles directly and are listed as retained in
# docs/test-compilation-inventory.md.
# ============================================================================
testlib_prod_src = files(
    '../wirelog/api_facade.c',
    '../wirelog/arena/arena.c',
    '../wirelog/arena/arena_admission.c',
    '../wirelog/arena/compound_arena.c',
    '../wirelog/arena/compound_arena_admission.c',
    '../wirelog/cli/driver.c',
    '../wirelog/columnar/arithmetic.c',
    '../wirelog/columnar/arrangement.c',
    '../wirelog/columnar/cache.c',
    '../wirelog/columnar/compound_side.c',
    '../wirelog/columnar/continuation.c',
    '../wirelog/columnar/spill.c',
    '../wirelog/columnar/delta_pool.c',
    '../wirelog/columnar/delta_pool_admission.c',
    '../wirelog/columnar/diff.c',
    '../wirelog/columnar/diff_arrangement.c',
    '../wirelog/columnar/diff_bridge.c',
    '../wirelog/columnar/diff_trace.c',
    '../wirelog/columnar/diff_vtable.c',
    '../wirelog/columnar/eval.c',
    '../wirelog/columnar/eval_dedup.c',
    '../wirelog/columnar/eval_delta.c',
    '../wirelog/columnar/eval_plan.c',
    '../wirelog/columnar/eval_serial.c',
    '../wirelog/columnar/eval_stack.c',
    '../wirelog/columnar/eval_tdd_insert.c',
    '../wirelog/columnar/eval_tdd_plan.c',
    '../wirelog/columnar/tdd_channel.c',
    '../wirelog/columnar/eval_tdd_channel.c',
    '../wirelog/columnar/expr.c',
    '../wirelog/columnar/expr_hash.c',
    '../wirelog/columnar/expr_crypto.c',
    '../wirelog/extension_control.c',
    '../wirelog/intern_control.c',
    '../wirelog/columnar/filter.c',
    '../wirelog/columnar/frontier.c',
    '../wirelog/columnar/frontier_epoch.c',
    '../wirelog/columnar/handle_remap.c',
    '../wirelog/columnar/handle_remap_apply.c',
    '../wirelog/columnar/handle_remap_apply_side.c',
    '../wirelog/columnar/inline.c',
    '../wirelog/columnar/join.c',
    '../wirelog/columnar/join_batch.c',
    '../wirelog/columnar/batch_payload.c',
    '../wirelog/columnar/trace_store.c',
    '../wirelog/columnar/payload_join.c',
    '../wirelog/columnar/join_pipeline.c',
    '../wirelog/columnar/diff_join_batch.c',
    '../wirelog/columnar/kfusion.c',
    '../wirelog/columnar/kfusion_adaptive.c',
    '../wirelog/columnar/lftj.c',
    '../wirelog/columnar/mem_ledger.c',
    '../wirelog/columnar/mem_ledger_publication.c',
    '../wirelog/columnar/memory_governor.c',
    '../wirelog/columnar/merge.c',
    '../wirelog/columnar/mobius.c',
    '../wirelog/columnar/ops.c',
    '../wirelog/columnar/partition.c',
    '../wirelog/columnar/progress.c',
    '../wirelog/columnar/relation.c',
    '../wirelog/columnar/rotation_pinned.c',
    '../wirelog/columnar/rotation_standard.c',
    '../wirelog/columnar/session.c',
    '../wirelog/session_delta_callback.c',
    '../wirelog/columnar/session_hash.c',
    '../wirelog/crc32.c',
    '../wirelog/exec_plan_gen.c',
    '../wirelog/exec_plan_scalar_view.c',
    '../wirelog/extension_registry.c',
    '../wirelog/intern.c',
    '../wirelog/io/csv_adapter.c',
    '../wirelog/io/csv_reader.c',
    '../wirelog/io/io_adapter.c',
    '../wirelog/io/io_ctx.c',
    '../wirelog/ir/api.c',
    '../wirelog/ir/ir.c',
    '../wirelog/ir/program.c',
    '../wirelog/ir/stratify.c',
    '../wirelog/parser/ast.c',
    '../wirelog/parser/lexer.c',
    '../wirelog/parser/parser.c',
    '../wirelog/passes/fusion.c',
    '../wirelog/passes/jpp.c',
    '../wirelog/passes/magic_sets.c',
    '../wirelog/passes/sip.c',
    '../wirelog/passes/subsumption.c',
    '../wirelog/session.c', '../wirelog/evaluation_control.c',
    '../wirelog/session_facts.c',
    '../wirelog/string_ops.c',
    '../wirelog/util/lockfree_queue.c',
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
    '../wirelog/workqueue.c',
    '../wirelog/wirelog-easy.c',
    '../wirelog/wirelog_advanced.c',
  ) + thread_src
testlib_prod_c_args = ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_TDD_CHANNEL_TEST_HOOKS=1',
                       '-DWL_SESSION_RETAINED_TEST_HOOKS=1',
                       '-DWL_TEST_RELATION_RESIZE_HOOK=1',
                       '-DWL_COLUMNAR_MEM_LEDGER_PUBLICATION_TEST_HOOKS=1',
                       '-DWL_TEST_JOIN_CACHE_HOOK=1',
                       '-DWL_TEST_JOIN_BATCH_DESCRIPTOR_HOOKS=1',
                       '-DWL_TEST_LFTJ_ADMISSION_HOOKS=1']

testlib_prod = static_library(
  'testlib_prod',
  testlib_prod_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: testlib_prod_c_args,
  # Native hook objects avoid repeating whole-engine LTO in every test link.
  # The MEMORY-hook variant below extracts a strict subset of these objects.
  override_options: ['unity=off', 'b_lto=false'],
)

# Hook-heavy fixtures need one governor/control implementation per executable.
# Reuse the unchanged common objects, replacing only the pair compiled with
# MEMORY hooks; linking the original archive as well can duplicate ASan globals
# under LTO even when the final visible symbols appear unique.
testlib_prod_memory_hook_src = files(
  '../wirelog/columnar/memory_governor.c', '../wirelog/evaluation_control.c',
)
testlib_prod_memory_common_src = []
foreach source : testlib_prod_src
  if not testlib_prod_memory_hook_src.contains(source)
    testlib_prod_memory_common_src += source
  endif
endforeach
assert(testlib_prod_memory_common_src.length() + 2 == testlib_prod_src.length(),
       'MEMORY-hook archive must replace exactly the governor/control pair')
testlib_prod_memory_hooks = static_library(
  'testlib_prod_memory_hooks',
  testlib_prod_memory_hook_src,
  objects: testlib_prod.extract_objects(testlib_prod_memory_common_src),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: testlib_prod_c_args + ['-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1'],
  override_options: ['unity=off', 'b_lto=false'],
)

# Hook archives contain native engine objects: hundreds of test links must not
# re-optimize the full engine with LTO. Production libraries retain project LTO.
# Allocation wrappers use the same sources, hooks and dependencies, so this
# alias also preserves their native-object interposition guarantee.
testlib_prod_no_lto = testlib_prod

source_access_exe = executable(
  'test_source_access',
  files('test_source_access.c', '../wirelog/evaluation_control.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)
test('source_access', source_access_exe, suite: ['unit', 'tsan'], timeout: 60)

source_access_shell = find_program('bash', required: false)
if source_access_shell.found()
  test('source_access_contract', source_access_shell,
       args: [meson.project_source_root() /
              'scripts/ci/check-source-access-contract.sh'],
       suite: 'abi', timeout: 60)
  test('source_access_contract_selftest', source_access_shell,
       args: [meson.project_source_root() /
              'scripts/ci/test-source-access-contract.sh'],
       suite: 'abi', timeout: 60)
endif

# ============================================================================
# Test Executables
# ============================================================================

test_lexer_exe = executable(
  'test_lexer',
  files('test_lexer.c'),
  parser_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test_parser_exe = executable(
  'test_parser',
  files('test_parser.c'),
  parser_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test_ir_exe = executable(
  'test_ir',
  files('test_ir.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
  link_args: host_machine.system() == 'linux' ? ['-Wl,--wrap=realloc'] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
)

test_program_exe = executable(
  'test_program',
  files('test_program.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

if host_machine.system() == 'linux'
  test_parser_arithmetic_oom_exe = executable(
    'test_parser_arithmetic_oom',
    files('test_parser_arithmetic_oom.c'),
    parser_src,
    include_directories: [wirelog_inc, wirelog_src_inc],
    link_args: [
      '-Wl,--wrap=wl_parser_ast_node_create',
      '-Wl,--wrap=wl_parser_ast_node_add_child',
    ],
    override_options: ['b_lto=false'],
  )
  test('parser_arithmetic_oom', test_parser_arithmetic_oom_exe, suite: 'unit')

  test_column_names_oom_exe = executable(
    'test_column_names_oom',
    files('test_column_names_oom.c'),
    parser_src,
    ir_src,
    io_src,
    thread_src,
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [threads_dep],
    link_args: ['-Wl,--wrap=malloc'],
    override_options: ['b_lto=false'],
  )

  test_program_oom_exe = executable(
    'test_program_oom',
    files('test_program_oom.c'),
    parser_src,
    ir_src,
    io_src,
    thread_src,
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [threads_dep],
    link_args: ['-Wl,--wrap=malloc', '-Wl,--wrap=calloc', '-Wl,--wrap=realloc'],
    override_options: ['b_lto=false'],
  )
endif

test_stratify_exe = executable(
  'test_stratify',
  files('test_stratify.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
  link_args: host_machine.system() == 'linux' ? ['-Wl,--wrap=realloc'] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
)

test_stratify_scc_bounds_exe = executable(
  'test_stratify_scc_bounds',
  files('test_stratify_scc_bounds.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test_parse_duplicate_decl_no_leak_exe = executable(
  'test_parse_duplicate_decl_no_leak',
  files('test_parse_duplicate_decl_no_leak.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

# ============================================================================
# Register Tests
# ============================================================================

test('lexer', test_lexer_exe)
test('parser', test_parser_exe)
test('ir', test_ir_exe)
test('program', test_program_exe)
if host_machine.system() == 'linux'
  test('column_names_oom', test_column_names_oom_exe)
  test('program_oom', test_program_oom_exe)
endif
test('stratify', test_stratify_exe)
test('stratify_scc_bounds', test_stratify_scc_bounds_exe)
test('parse_duplicate_decl_no_leak', test_parse_duplicate_decl_no_leak_exe)

# ============================================================================
# Fuzz scaffolds (Issue #743). Build only with -Denable_fuzz=true.
# ============================================================================

if get_option('enable_fuzz')
  if cc.get_id() == 'clang'
    bash = find_program('bash', required: false)
    fuzz_smoke_helper = meson.current_source_dir() / 'fuzz/run_fuzz_smoke.sh'
    fuzz_work_root = meson.current_build_dir() / 'fuzz-smoke'

    if not bash.found()
      warning('enable_fuzz=true was requested, but bash was not found. '
        + 'Skipping parser_fuzz, csv_reader_fuzz, intern_fuzz, and '
        + 'compound_arena_fuzz smoke tests.')
    else
      parser_fuzz_smoke_workdir = fuzz_work_root / 'parser'
      csv_reader_fuzz_smoke_workdir = fuzz_work_root / 'csv_reader'
      intern_fuzz_smoke_workdir = fuzz_work_root / 'intern'
      compound_arena_fuzz_smoke_workdir = fuzz_work_root / 'compound_arena'

      parser_fuzz_corpus = meson.current_source_dir() / 'fuzz/corpus/parser'
      parser_fuzz = executable(
        'parser_fuzz',
        files('fuzz/parser_fuzz.c'),
        parser_src,
        c_args: ['-fsanitize=fuzzer'],
        link_args: ['-fsanitize=fuzzer'],
        include_directories: [wirelog_inc, wirelog_src_inc],
        install: false,
      )

      test(
        'parser_fuzz_smoke',
        bash,
        args: [
          fuzz_smoke_helper,
          parser_fuzz.full_path(),
          parser_fuzz_corpus,
          parser_fuzz_smoke_workdir,
          '-runs=1',
          '-max_total_time=1',
        ],
        suite: 'fuzz',
        # -runs=1 -max_total_time=1 smoke; 60 is ample and not Meson's
        # default, which the shell-gate timeout rule forbids (#1464).
        timeout: 60,
      )

      csv_reader_fuzz_corpus = meson.current_source_dir() / 'fuzz/corpus/csv_reader'
      csv_reader_fuzz = executable(
        'csv_reader_fuzz',
        files('fuzz/csv_reader_fuzz.c'),
        files(
          '../wirelog/io/csv_reader.c',
          '../wirelog/columnar/memory_governor.c',
          '../wirelog/evaluation_control.c',
          '../wirelog/intern.c',
        ),
        wirelog_thread_src,
        c_args: ['-fsanitize=fuzzer'],
        link_args: ['-fsanitize=fuzzer'],
        include_directories: [wirelog_inc, wirelog_src_inc],
        dependencies: [threads_dep],
        install: false,
      )

      test(
        'csv_reader_fuzz_smoke',
        bash,
        args: [
          fuzz_smoke_helper,
          csv_reader_fuzz.full_path(),
          csv_reader_fuzz_corpus,
          csv_reader_fuzz_smoke_workdir,
          '-runs=1',
          '-max_total_time=1',
        ],
        suite: 'fuzz',
        # -runs=1 -max_total_time=1 smoke; 60 is ample and not Meson's
        # default, which the shell-gate timeout rule forbids (#1464).
        timeout: 60,
      )

      intern_fuzz_corpus = meson.current_source_dir() / 'fuzz/corpus/intern'
      intern_fuzz = executable(
        'intern_fuzz',
        files('fuzz/intern_fuzz.c'),
        intern_src,
        include_directories: [wirelog_inc, wirelog_src_inc],
        c_args: ['-fsanitize=fuzzer'],
        link_args: ['-fsanitize=fuzzer'],
        dependencies: [threads_dep],
        install: false,
      )

      test(
        'intern_fuzz_smoke',
        bash,
        args: [
          fuzz_smoke_helper,
          intern_fuzz.full_path(),
          intern_fuzz_corpus,
          intern_fuzz_smoke_workdir,
          '-runs=1',
          '-max_total_time=1',
        ],
        suite: 'fuzz',
        # -runs=1 -max_total_time=1 smoke; 60 is ample and not Meson's
        # default, which the shell-gate timeout rule forbids (#1464).
        timeout: 60,
      )

      compound_arena_fuzz_corpus = meson.current_source_dir() / 'fuzz/corpus/compound_arena'
      compound_arena_fuzz = executable(
        'compound_arena_fuzz',
        files('fuzz/compound_arena_fuzz.c',
          '../wirelog/arena/compound_arena.c',
          '../wirelog/evaluation_control.c',
          '../wirelog/util/log.c',
          '../wirelog/util/log_emit.c'),
        wirelog_thread_src,
        include_directories: [wirelog_inc, wirelog_src_inc],
        dependencies: [threads_dep],
        c_args: ['-fsanitize=fuzzer'],
        link_args: ['-fsanitize=fuzzer'],
        install: false,
      )

      test(
        'compound_arena_fuzz_smoke',
        bash,
        args: [
          fuzz_smoke_helper,
          compound_arena_fuzz.full_path(),
          compound_arena_fuzz_corpus,
          compound_arena_fuzz_smoke_workdir,
          '-runs=1',
          '-max_total_time=1',
        ],
        suite: 'fuzz',
        # -runs=1 -max_total_time=1 smoke; 60 is ample and not Meson's
        # default, which the shell-gate timeout rule forbids (#1464).
        timeout: 60,
      )
    endif
  else
    warning('enable_fuzz=true was requested, but libFuzzer builds require clang. '
      + 'Skipping parser_fuzz, csv_reader_fuzz, intern_fuzz, and '
      + 'compound_arena_fuzz targets.')
  endif
endif

test_fusion_exe = executable(
  'test_fusion',
  files('test_fusion.c'),
  parser_src,
  ir_src,
  optimizer_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('fusion', test_fusion_exe)

test_jpp_exe = executable(
  'test_jpp',
  files('test_jpp.c'),
  parser_src,
  ir_src,
  optimizer_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
  # Issue #1111: the allocation-failure sweeps need calloc AND malloc
  # interposition -- jpp.c allocates its key arrays with calloc and the key
  # strings through strdup_safe(), which uses malloc.
  #
  # Issue #1119: realloc as well.  insert_projections() reaches realloc only
  # through wl_ir_node_add_child(), and that is the ONLY route to the
  # accumulator desynchronisation fixed in the same commit that added this
  # wrap -- neither the calloc nor the malloc sweep can reach it.
  #
  # b_lto=false is kept because it is the PORTABLE guarantee that --wrap is
  # applied before the linker can resolve these calls internally, and the
  # project default is b_lto=true.  Keep the two ternaries on the SAME
  # predicate so the pairing cannot drift apart.
  #
  # Do not read more into it than that.  Measured on gcc 16.2.1 with this
  # binutils, forcing b_lto=true on this target alone did NOT break the
  # interposition: the objects were genuinely LTO (gnu.lto ELF sections
  # present, zero calloc@plt), yet every allocation still routed through
  # __wrap_calloc, the baseline counts were unchanged, and with the
  # insert_projections() goto reverted the LTO build still reported
  # "realloc #0 ... zero keys (cross product)".  So --wrap surviving -flto is
  # toolchain-dependent, and on at least one mainstream toolchain it survives.
  #
  # Consequently the build does NOT enforce the pairing, and neither does the
  # test: run_jpp_oom_sweep()'s "allocator interposition inert" assertion
  # detects one specific condition, ZERO recorded wrapper calls in the unarmed
  # baseline.  Dropping override_options here is not guaranteed to reach that
  # condition -- done on gcc 16.2.1 it yields a green 30/30 with a fully live
  # sweep, not a failure.
  #
  # The error direction is at least safe: where LTO genuinely does defeat the
  # wrap the counts fall to zero and the assertion fires, and where it does
  # not the sweep is live.  Neither branch leaves a quietly vacuous sweep.
  #
  # Threading precondition: the wrap state is process-global and non-atomic.
  # It is sound because arming is scoped to the wl_jpp_apply() call and that
  # pass spawns nothing.  If program construction ever leaves an allocating
  # background thread live, the sweep goes flaky rather than wrong; TSan is
  # the guard, and the counters would then need to be _Atomic.
  link_args: host_machine.system() == 'linux' ? ['-Wl,--wrap=calloc', '-Wl,--wrap=malloc', '-Wl,--wrap=realloc'] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
)

test('jpp', test_jpp_exe)

test_sip_exe = executable(
  'test_sip',
  files('test_sip.c'),
  parser_src,
  ir_src,
  optimizer_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('sip', test_sip_exe)

# ============================================================================
# Rust FFI Tests (deferred to Phase 2A columnar backend)
# ============================================================================
#
# The following tests require the Rust Differential Dataflow executor:
# - test_dd_ffi
# - test_dd_execute
# - test_cli
# - test_session
# - test_recursive_agg_baseline
# - test_recursive_agg
# - test_recursive_agg_cc_min
# - test_recursive_agg_sssp_max
#
# These are deferred to Phase 2A when the columnar backend is implemented.

# ============================================================================
# Columnar Backend Session Tests (no Rust required)
# ============================================================================

# Columnar backend tests disabled in Phase 2C
# test_session_columnar and test_delta_callback depend on deleted DD backend
# These will be re-enabled when columnar backend provides equivalent functionality

test_csv_exe = executable(
  'test_csv',
  files('test_csv.c'),
  csv_src,
  intern_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('csv', test_csv_exe)

test_csv_streaming_exe = executable(
  'test_csv_streaming',
  files('test_csv_streaming.c'),
  io_src,
  intern_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('csv_streaming', test_csv_streaming_exe)

# Issue #1454: executable-only fake protocol contract.  This deliberately does
# not enter wirelog_backend_src: it is a harness for handoff points #1373,
# #1372, #1369, and #1451, not a production transport implementation.
test_tdd_multi_batch_protocol_exe = executable(
  'test_tdd_multi_batch_protocol',
  files('test_tdd_multi_batch_protocol.c'),
  files('../wirelog/columnar/tdd_protocol.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)
test('tdd_multi_batch_protocol', test_tdd_multi_batch_protocol_exe,
     suite: 'unit')

# Issue #1373: byte-bounded TDD batch channel.  The unit test compiles the
# channel with its test hooks; the library copy has none.
test_tdd_channel_exe = executable(
  'test_tdd_channel',
  files('test_tdd_channel.c', '../wirelog/columnar/tdd_channel.c',
        '../wirelog/columnar/memory_governor.c',
        '../wirelog/evaluation_control.c') + thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
  c_args: ['-DWL_TDD_CHANNEL_TEST_HOOKS=1'],
)
test('tdd_channel', test_tdd_channel_exe, suite: 'unit', timeout: 60)

# Issue #1373: relation adapters for the channel (consumer spill, rehydrate,
# coalesce, discard) against a real spill store under the build tree.
test_tdd_channel_spill_exe = executable(
  'test_tdd_channel_spill', files('test_tdd_channel_spill.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  c_args: ['-DWL_TDD_CHANNEL_TEST_HOOKS=1'],
)
test('tdd_channel_spill', test_tdd_channel_spill_exe,
     env: ['WL_TDD_CHANNEL_SPILL_DIR=' + meson.current_build_dir()],
     suite: 'unit', timeout: 120)

# Issue #1373: a test hook splits every worker delta into several channel
# batches; recursive results at W=2 and W=8 must equal the serial result.
test_tdd_channel_split_exe = executable(
  'test_tdd_channel_split', files('test_tdd_channel_split.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
)
test('tdd_channel_split', test_tdd_channel_split_exe, suite: 'unit',
     timeout: 120)

# Issue #1373: TDD rounds at session level -- the channel capacity table,
# backpressure and skew under a tiny capacity, cancellation with waiting
# producers, rc selection, and the teardown cancel of a round the driver
# left open (I1).  The channel's test hooks give the hooks a
# condition-based wait.
test_tdd_channel_round_exe = executable(
  'test_tdd_channel_round', files('test_tdd_channel_round.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_TDD_CHANNEL_TEST_HOOKS=1'],
)
test('tdd_channel_round', test_tdd_channel_round_exe, suite: 'unit',
     timeout: 180)

# Issue #1373: the consumer-held cap.  Public sessions with an enforcing
# governor and a spill store under the build tree spill the batches they
# hold beyond WIRELOG_TDD_HELD_BYTES and read them back when they stage.
test_tdd_channel_held_exe = executable(
  'test_tdd_channel_held', files('test_tdd_channel_held.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_TDD_CHANNEL_TEST_HOOKS=1'],
)
test('tdd_channel_held', test_tdd_channel_held_exe,
     env: ['WL_TDD_CHANNEL_SPILL_DIR=' + meson.current_build_dir()],
     suite: 'unit', timeout: 180)

# Issue #508: bench_argv shim unit tests. Header-only, portable by
# construction; runs on every platform including MSVC.
test_bench_argv_exe = executable(
  'test_bench_argv',
  files('test_bench_argv.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)
test('bench_argv', test_bench_argv_exe,
     suite: 'bench')

# The GCC ASan/UBSan runner reported a 20 s benchmark watchdog at 72 s.
# Give these functional smoke checks room for runner stalls.
gcc_sanitizer_bench = linux_x64_asan_ubsan and cc.get_id() == 'gcc'
bench_smoke_timeout = gcc_sanitizer_bench ? 90 : 30
bench_flowlog_run_timeout = gcc_sanitizer_bench ? '75' : '20'

test('bench_flowlog_tdd_bdx_smoke', bench_flowlog,
     args: [
       '--workload', 'tdd-bdx',
       '--data', meson.project_source_root() / 'bench/data/graph_10.csv',
       '--workers', '4',
       '--repeat', '1',
       '--format', 'json',
     ],
     suite: 'bench',
     timeout: bench_smoke_timeout)

bench_flowlog_json_py3 = find_program('python3', 'python', required: true)
bench_flowlog_tdd_json_validator = files('validate_bench_flowlog_tdd_json.py')
test('bench_flowlog_tdd_json_validator', bench_flowlog_json_py3,
     args: [files('test_validate_bench_flowlog_tdd_json.py')[0]],
     suite: ['unit', 'bench'], timeout: 30)
test('bench_flowlog_tdd_bdx_json', bench_flowlog_json_py3,
     args: [
       bench_flowlog_tdd_json_validator[0],
       bench_flowlog.full_path(),
       meson.project_source_root() / 'bench/data/graph_100.csv',
       '--timeout', bench_flowlog_run_timeout,
     ],
     depends: bench_flowlog,
     suite: 'bench',
     timeout: gcc_sanitizer_bench ? 240 : 120)

test('bench_flowlog_tdd_bdx_json_nofusion', bench_flowlog_json_py3,
     args: [bench_flowlog_tdd_json_validator[0], bench_flowlog_seq.full_path(),
            meson.project_source_root() / 'bench/data/graph_100.csv',
            '--timeout', bench_flowlog_run_timeout],
     depends: bench_flowlog_seq,
     suite: 'bench',
     timeout: gcc_sanitizer_bench ? 240 : 90)

# Issue #2114: a snapshot after an incremental insert must equal a fresh
# full evaluation on CSPA, for disjoint and for overlapping inserts.  One
# run evaluates CSPA several times, and the sanitizer legs run it in a
# debug build beside other tests, hence the long timeout.
test('bench_flowlog_cspa_incremental_model', bench_flowlog_json_py3,
     args: [files('check_bench_cspa_incremental.py')[0],
            bench_flowlog.full_path(),
            meson.project_source_root() / 'bench/data/cspa', '4'],
     depends: bench_flowlog,
     suite: 'bench',
     timeout: 900)

# Issue #287: logger env parser tests (pure function; no env mutation).
test_log_parse_exe = executable(
  'test_log_parse',
  files('test_log_parse.c'),
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
  ),
  include_directories: [wirelog_inc, wirelog_src_inc],
)
test('log_parse', test_log_parse_exe,
     suite: 'log')

# Issue #287: logger gating tests (compile-time ceiling + runtime threshold).
# Links log.c + log_testhook.c (test emit capture); log_emit.c is deliberately
# omitted to avoid duplicate wl_log_emit definitions. The ceiling-override TU
# is built with its own -DWL_LOG_COMPILE_MAX_LEVEL=1 to exercise the
# compile-time short-circuit (Case A). Per-target c_args are appended after
# add_project_arguments, so the narrower ceiling wins in that TU.
test_log_gating_ceiling_lib = static_library(
  'test_log_gating_ceiling',
  files('test_log_gating_ceiling.c'),
  c_args: ['-UWL_LOG_COMPILE_MAX_LEVEL', '-DWL_LOG_COMPILE_MAX_LEVEL=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test_log_gating_exe = executable(
  'test_log_gating',
  files('test_log_gating.c'),
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_testhook.c',
  ),
  link_with: test_log_gating_ceiling_lib,
  include_directories: [wirelog_inc, wirelog_src_inc],
)
test('log_gating', test_log_gating_exe,
     suite: 'log')

# Issue #287: TSan sanity test - readers spin on wl_log_thresholds while one
# writer flips it. No torn reads, TSan clean under the sanitizer build.
# Skipped on Windows/MSVC: uses <pthread.h> and __atomic_* GCC/Clang
# builtins; TSan is a Linux-only sanitizer, so the test has no reason to
# build on MSVC.
if not is_windows
  test_log_threshold_race_exe = executable(
    'test_log_threshold_race',
    files('test_log_threshold_race.c'),
    files(
      '../wirelog/util/log.c',
      '../wirelog/util/log_emit.c',
    ),
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [threads_dep],
  )
  test('log_threshold_race', test_log_threshold_race_exe,
       suite: 'log',
       timeout: 30)
endif

# Issue #287: release-mode perf gate (suite 'perf').  Note suite membership
# does not exclude anything -- there is no add_test_setup in this project, so
# every perf entry runs in a default `meson test` and opts out at runtime via
# WIRELOG_PERF_GATE.
# Requires WIRELOG_PERF_GATE=1 and a stable timing host. The authoritative CI
# job uses separate trace and error build directories: log_perf_gate runs in
# the trace build, while the three evaluator timing gates run in the error
# build. Linux requires a 'performance' cpufreq governor except in the
# perf-nightly suite, which records the observed value; Windows uses thread
# affinity + HIGH_PRIORITY_CLASS via bench_stability_prep() (issue #508 Phase 2).
# A baseline coefficient-of-variation self-check converts noisy runs to SKIP
# instead of FAIL so shared CI runners never flag a false regression.
#   Linux:   env WIRELOG_PERF_GATE=1 taskset -c 0 meson test -C build --suite perf
#   Windows: set WIRELOG_PERF_GATE=1 & meson test -C build --suite perf
# math_dep supplies sqrt() for the variance self-check.
test_log_perf_gate_exe = executable(
  'test_log_perf_gate',
  files('test_log_perf_gate.c'),
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
  ),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [math_dep],
)
test('log_perf_gate', test_log_perf_gate_exe,
     suite: 'perf',
     timeout: 120)

# Issue #287: end-to-end integration - WL_LOG=JOIN:5 + WL_LOG_FILE captures
# one "[TRACE][JOIN] ... hello 42" line; unset produces zero output.
test_log_integration_exe = executable(
  'test_log_integration',
  files('test_log_integration.c'),
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
  ),
  include_directories: [wirelog_inc, wirelog_src_inc],
)
test('log_integration', test_log_integration_exe,
     suite: 'log')

# Issue #287: legacy WL_DEBUG_JOIN/WL_CONSOLIDATION_LOG presence-check shim.
# Asserts WL_DEBUG_JOIN=0 still enables JOIN at TRACE; WL_LOG overrides shim.
test_log_legacy_shim_exe = executable(
  'test_log_legacy_shim',
  files('test_log_legacy_shim.c'),
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
  ),
  include_directories: [wirelog_inc, wirelog_src_inc],
)
test('log_legacy_shim', test_log_legacy_shim_exe,
     suite: 'log')

# Issue #287: ABI lints for the logger. These are POSIX shell scripts that
# shell out to nm/objdump/awk; no Windows equivalent exists, and MSVC CI
# does not ship bash. Linux/macOS coverage is sufficient for the invariants
# they check (compile-erasure, header non-leakage, testhook symbol absence).
if not is_windows
  # Compile-erasure: in one isolated build dir, compile libwirelog at
  # -Dwirelog_log_max_level=trace and assert the TRACE-level WL_LOG()
  # sentinels ARE present, then reconfigure to =error and assert they are
  # gone.  Issue #1808: the first phase is a positive control.  Without it
  # "erased" and "never emitted" were indistinguishable, and the sentinel is
  # unreferenced in a b_lto=true, hidden-visibility library, so LTO dropped
  # it at both ceilings and the gate passed while asserting nothing.
  #
  # #1808 doubled the work -- a second full configure, compile and LTO
  # link -- so the timeout was re-derived rather than assumed.  Measured on
  # the #1799 run 35717520140, single-phase, across all ten CI legs: 7.69 s
  # (TSan gcc) to 19.94 s (ubuntu clang sanitizers), macOS second-worst at
  # 17.31 s.  Twice the worst leg is ~40 s, which is 22% of 180, so 180
  # still holds and is KEPT.  Raising it would have cost something:
  # the #1487 walltime gate fails a shell test that exceeds 50% of its Meson
  # timeout, so 180 keeps that alarm at 90 s where 300 would move it to
  # 150 s.
  #
  # Issue #1651: it builds libwirelog from scratch in an isolated build dir,
  # so -- like candidate_consumer_contract (#1615) -- it must not run in
  # parallel with the rest of the suite: a nested parallel ninja inside the
  # ncpu-wide test scheduler contends for CPU and starves neighbours (the
  # #1615 mechanism).  is_parallel: false serialises it.  The timeout stays
  # 180 (see the walltime argument above); serialised the gate is faster --
  # measured ~14 s on a dev box and ~40 s on the worst CI leg, both well
  # under the 90 s budget.
  test('log_abi_compile_erasure',
       find_program(meson.project_source_root() / 'scripts/ci/check-log-erasure.sh'),
       suite: 'abi',
       is_parallel: false,
       timeout: 180)

  # Issue #1799: the gate's selftest.  60 rather than the gate's 180 because
  # meson is stubbed on PATH, so no compiler runs and the whole file is under
  # two seconds; explicit and not Meson's 30s default, per the #1464 rule.
  # It drives the acceptance criterion directly -- N concurrent invocations
  # must record N distinct scratch directories -- plus a rejection case per
  # exit path, and it fails seven ways against the pre-#1799 gate.
  #
  # Issue #1808 made the stubs phase-aware: they parse the ceiling out of the
  # actual -Dwirelog_log_max_level= argument, refuse a setup or configure
  # that carries none, and record the sequence, so the suite asserts the gate
  # asks for trace and then error BY NAME.  Without that, dropping the flag
  # or a whole phase would leave every case green while asserting nothing --
  # the defect #1808 fixed, reproduced one level up.  A stub cannot observe a
  # build flag's EFFECT, so the arguments themselves are what it asserts on.
  # The rule is an allowlist: on both setup and configure it accepts only a
  # positional, --buildtype=release or -Dbuildtype=release, and
  # -Dwirelog_log_max_level=<lvl>, each in the joined and the two-token
  # spelling; every other option is refused by name -- so -Db_lto= (that is
  # option (A), which the gate header rejects) is refused however it is
  # spelled, and so is -Doptimization= or a native file.  Setup must name
  # exactly one buildtype and configure none; compile must name the wirelog
  # target.  It is a tripwire against an accidental edit, not a proof -- the
  # environment is not an argument.
  test('log_abi_compile_erasure_selftest',
       find_program(meson.project_source_root() / 'scripts/ci/test-check-log-erasure.sh'),
       suite: 'abi',
       timeout: 60)

  # Issue #1663: source-root discovery must follow each gate's script path,
  # including linked worktrees and callers outside the source checkout.
  test('log_abi_source_root_selftest',
       find_program(meson.project_source_root() / 'scripts/ci/test-log-abi-source-root.sh'),
       suite: 'abi',
       timeout: 120)

  # Header must not leak into public surface; testhook symbols must not
  # appear in libwirelog.
  # Issue #1301: meson reads exit 0 as a pass, so a gate that prints "SKIP:"
  # and exits 0 is recorded as having asserted something it never checked.
  # This is shared rather than per-gate so a gate added later cannot quietly
  # reintroduce it: the test fails if a meson-registered check script is
  # neither covered nor explicitly exempted with a reason.
  test('gate_skip_exit_codes',
       find_program(meson.project_source_root() / 'scripts/ci/test-gate-skip-exit-codes.sh'),
       suite: 'abi',
       timeout: 120)
  test('log_abi_header_not_public',
       find_program(meson.project_source_root() / 'scripts/check_log_header_not_public.sh'),
       suite: 'abi',
       timeout: 120)

  # Issue #1302: the two claims are registered separately.  A provenance skip
  # (stripped or non-debug build, or a BSD nm with no --line-numbers) must not
  # be reported as the verdict for the symbol-leak check, which is unaffected by
  # either.  One test for both meant the weaker outcome spoke for the stronger.
  test('log_abi_no_testhook_in_libwirelog',
       find_program(meson.project_source_root() / 'scripts/ci/check-no-testhook-in-libwirelog.sh'),
       args: ['--check=leak', meson.project_build_root()],
       suite: 'abi',
       timeout: 120)
  test('log_abi_testhook_provenance',
       find_program(meson.project_source_root() / 'scripts/ci/check-no-testhook-in-libwirelog.sh'),
       args: ['--check=provenance', meson.project_build_root()],
       suite: 'abi',
       timeout: 120)
  # Its awk predicate was unsatisfiable, so the provenance claim above had never
  # once been evaluated; this drives both checks from stubbed nm output.
  test('testhook_gate_selftest',
       find_program(meson.project_source_root() / 'scripts/ci/test-check-no-testhook.sh'),
       args: [meson.project_build_root()],
       suite: 'abi',
       timeout: 120)
  test('wirelog_easy_abi_opts_symbol',
       find_program(meson.project_source_root() / 'scripts/ci/check-wl-easy-opts-symbol.sh'),
       args: [meson.project_build_root()],
       suite: 'abi',
       timeout: 120)
  # Issue #717 / #703: wirelog/wirelog-advanced.h must not leak any
  # internal header (session.h, backend.h, exec_plan*.h, intern.h,
  # session_facts.h, wirelog-internal.h) into the installed surface.
  test('advanced_abi_header',
       find_program(meson.project_source_root() / 'scripts/ci/check-advanced-header.sh'),
       suite: 'abi',
       timeout: 120)
endif

# Issue #688 / #704: meson.build version, the generated wirelog-version.h,
# and the template's @-placeholders must agree.  Python so it runs on
# Windows runners too.  Pass the build directory that actually contains
# the generated header (see wirelog/meson.build's configure_file()).
py3 = find_program('python3', 'python', required: true)

# Issue #694: keep the hosted fuzz evidence verifier and its fail-closed
# fixtures in the normal test graph so schema or handoff regressions cannot
# be bypassed by only running the workflow manually.
test('verify_hosted_campaign', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-verify-hosted-campaign.py'],
     suite: 'abi', timeout: 120)

test('arm_asan_strict_align_selection', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-arm-asan-strict-align-selection.py'],
     suite: 'abi', timeout: 120)

test('asan_profile_policy', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-asan-profile-policy.py'],
     suite: 'abi', timeout: 60)

test('ci_build_cap', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-ci-build-cap.py'],
     suite: 'abi', timeout: 60)

# The nightly MSVC job must not silently select MinGW when hosted images
# change Visual Studio versions. Native Windows CI verifies execution.
test('perf_nightly_windows_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-perf-nightly-windows.py'],
     suite: 'abi')

# Issue #2510: each job's runs-on must resolve to a label set of its runner
# pool.  Release, hosted-only and write-permission jobs request hosted labels.
# In a workflow a fork can trigger, or one such a workflow calls, no job
# requests a perf runner, and each job on the self-hosted CI runners carries
# the same-repository guard and is needed by a hosted collector whose job and
# steps have the fail-closed shape the test checks.
test('runner_pool_partition', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-runner-pool-partition.py'],
     suite: 'abi', timeout: 60)

# Protected-main trust boundary for the non-gating campaign-v1 shadow runner.
# Nested Bash subprocesses need an explicit hang-detection timeout.
test('perf_paired_shadow_workflow', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-perf-paired-shadow-workflow.py'],
     suite: 'abi', timeout: 60)

test('perf_nightly_governor_policy', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-perf-nightly-governor-policy.py'],
     suite: 'abi')

test('hosted_perf_calibration_contract', py3,
     args: [meson.project_source_root() / 'scripts/perf/test-hosted-perf-calibration.py'],
     suite: 'abi', timeout: 60)

if host_machine.system() == 'linux'
  # Keep the original watchdog per slice. Each slice builds independent
  # verified source templates and every case still gets private checkouts.
  foreach part : ['1', '2']
    test('perf_batch_append_plan_contract_' + part, py3,
         args: [meson.project_source_root() / 'scripts/perf/test-prepare-batch-append-campaign.py',
                '--part', part],
         suite: 'abi', timeout: 120, is_parallel: false)
  endforeach
  test('perf_batch_append_source_materializer_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-materialize-batch-append-sources.py'],
       suite: 'abi', timeout: 180, is_parallel: false)
  test('perf_batch_append_execution_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-prepare-batch-append-execution.py'],
       suite: 'abi', timeout: 240, is_parallel: false)
  test('perf_batch_append_calibration_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-calibrate-batch-append.py'],
       suite: 'abi', timeout: 120)
  test('perf_batch_append_command_freeze_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-freeze-batch-append-execution.py'],
       suite: 'abi', timeout: 180)
  test('perf_batch_append_collection_admission_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-collect-batch-append-campaign.py'],
       suite: 'abi', timeout: 180)
  test('perf_batch_append_campaign_runner_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-run-batch-append-campaign.py'],
       suite: 'abi', timeout: 600)
  test('perf_batch_append_paired_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-run-batch-append-paired.py'],
       suite: 'abi', timeout: 300)
  test('perf_paired_benchmark_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-paired-benchmark.py'],
       suite: 'abi')
  test('perf_paired_build_contract', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-verify-paired-builds.py'],
       suite: 'abi')
  test('perf_paired_aa_host_evidence', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-paired-aa-host.py'],
       suite: 'abi')
  test('perf_paired_aa_affinity_launcher', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-paired-aa-affinity-launcher.py'],
       suite: 'abi', timeout: 60)
  test('perf_paired_collector_v1', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-paired-collector-v1.py'],
       suite: 'abi', timeout: 120)
  test('perf_paired_aa_qualification', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-qualify-paired-aa.py'],
       suite: 'abi', timeout: 120)
  test('perf_paired_bm_qualification', py3,
       args: [meson.project_source_root() / 'scripts/perf/test-qualify-paired-bm.py'],
       suite: 'abi', timeout: 120)
endif

# Keep the longer Windows/MSVC build budget platform-specific and the Linux
# Clang lane sharded under its own budgets (#2397); a global timeout increase
# would hide Linux/macOS regressions in the PR gate.  The same contract keeps
# clang_tidy_ratchet non-parallel (#2397).
test('ci_pr_build_timeout_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-ci-pr-build-timeouts.py'],
     suite: 'abi')

# Use the real production and hooked Clang commands from this build.
if host_machine.system() == 'linux' and cc.get_id() == 'clang'
  test('ci_k3_call_bounds', py3,
       args: [meson.project_source_root() / 'scripts/ci/check-k3-call-bounds.py',
              meson.project_build_root()],
       suite: 'abi', timeout: 180)
  test('ci_k3_upper', py3,
       args: [meson.project_source_root() / 'scripts/ci/test-k3-upper.py',
              meson.project_build_root()],
       suite: 'abi', timeout: 60)
  test('ci_k3_issuers', py3,
       args: [meson.project_source_root() / 'scripts/ci/check-k3-issuers.py',
              meson.project_build_root()],
       suite: 'abi', timeout: 180)
endif

test('ci_k3_msvc_c11_toolset', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-k3-msvc-toolset.py'],
     suite: 'abi')

# Every pull_request-triggered workflow cancels the runs a newer push to the
# same PR supersedes, without ever cancelling push/dispatch runs.
test('ci_pr_concurrency_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-pr-concurrency.py'],
     suite: 'abi')

# Issue #2397: the Linux Clang PR lane runs `meson test --slice K/N` in N
# jobs; check-test-shards.py is the evidence that the slices ran every test
# exactly once.  Its selftest rejects each way a shard could drop or repeat
# suite work.
test('ci_test_shard_coverage_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-check-test-shards.py'],
     suite: 'abi', timeout: 120)

test('ci_main_tsan_evidence_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-main-tsan-evidence.py'],
     suite: 'abi', timeout: 120)

# The PR TSan lanes skip suite tsan-pr-exempt (#2473); check-tsan-exemptions.py
# proves in the plain build that those tests create no thread.  Its selftest
# rejects each way a skipped test could hide a thread or a blind probe.
test('ci_tsan_exemption_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-check-tsan-exemptions.py'],
     suite: 'abi', timeout: 120)

# Sanitizer legs must not build the examples/ demos: each one re-compiles the
# full wirelog_sources under instrumentation, and the example suites (golden
# diff + demo smoke) are already covered by the non-sanitized build legs.  The
# sanitizer `meson setup` blocks therefore pass -Dexamples=false (the
# `examples` meson option, default true); plain legs must keep examples on.
# Bidirectional structural guard, same convention as
# test-ci-pr-build-timeouts.py (ci_pr_build_timeout_contract).
test('ci_pr_sanitizer_examples_disabled', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-ci-pr-sanitizer-examples.py'],
     suite: 'abi')

# Sanitizer builds must keep the bundled subprojects (nanoarrow and the
# bundled xxHash fallback) as plain builds: they need no instrumentation,
# are covered by the plain build legs, and instrumenting them only adds
# compile time and third-party sanitizer noise.  The plain options are
# derived from the existing b_sanitize option in meson.build (no new
# project option: the early binary-size gate requires a base-identical
# production profile).  MSan (b_sanitize=memory) stays instrumented
# because MSan requires every linked module instrumented.  Structural
# guard, same convention as test-ci-pr-sanitizer-examples.py.
test('ci_pr_plain_subprojects', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-ci-pr-plain-subprojects.py'],
     suite: 'abi')

# Issue #1728: every runtime POSIX TSan leg runs `meson test -t 3`, and the
# tsan-native compile smoke deliberately does not.  The multiplier only helps
# if no workflow drifts, so pin the literal command text and keep the number
# in docs/THREADING.md tied to the number in the workflows.
test('tsan_timeout_policy', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-tsan-timeout-policy.py'],
     suite: 'abi')

# The release Tier 1 sanitizer lanes run as `meson test --slice K/N` shard
# jobs and a coverage job; pin the lanes, shard counts, multipliers, budgets
# and the evidence each lane's aggregate must prove.
test('tier1_sanitizers_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-tier1-sanitizers-contract.py'],
     suite: 'abi')

test('branch_protection_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-branch-protection-contract.py'],
     suite: 'abi')

# Issue #1464: every shell-seeded test registered in this file must carry an
# explicit positive timeout that is not Meson's 30s default (see the rule
# above `sh = find_program('bash', ...)`).  Registered outside `if sh.found()`
# on purpose: the gate needs only python3 and the build introspection, so on a
# runner without bash it still reports its SKIP instead of vanishing.  It
# runs on Linux, macOS, and Windows; the timeout gate classifies POSIX shell,
# PowerShell, and Python registrations whose source makes a real process call.
# Pure in-process Python tests, including this one, remain outside the rule.
# Being a .py gate it is outside
# test-gate-skip-exit-codes.sh's coverage scan (which lists .sh basenames),
# by design.
test('shell_gate_timeouts', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-shell-gate-timeouts.py',
            meson.project_build_root()],
     suite: 'abi')
test('shell_gate_timeouts_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-check-shell-gate-timeouts.py'],
     env: ['WIRELOG_SHELL_GATE_BUILD=' + meson.project_build_root()],
     suite: 'abi')

# Issue #1953: the publication-cutoff state map in docs/SEMANTICS.md names
# fields and functions rather than line numbers, because a line citation rots
# within days.  The gate checks both columns of every row in both directions:
# a cell may not credit a function that never touches the field, and may not
# omit one the gate can attribute it to -- functions under wirelog/ with a
# single definition, reaching a qualified field through a declared pointer to
# that struct.  Both defects were in earlier drafts, and the second is why
# emptying a cell fails here instead of passing with less to check.  The
# verdict column is deliberately not checked -- PRESERVE and COMMIT are
# judgements, not facts about the present code.  The self-test's budget is
# generous because it forces several full symbol-index rebuilds to reach guards
# no document fixture can; measured at ~18 s here, ~40-60 s projected on a
# 2-vCPU runner under a parallel suite.
test('state_map_anchors', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-state-map-anchors.py'],
     suite: 'abi', timeout: 60)
test('state_map_anchors_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-check-state-map-anchors.py'],
     suite: 'abi', timeout: 300)

# Issue #1570: self-test for scripts/ci/ci-run-telemetry.py, the offline
# analyzer that separates CI queue delay from execution time.  Only the
# self-test is registered: the analyzer itself is a measurement instrument, not
# a gate, and never runs in CI.  It drives committed fixtures, so it needs no
# network, no `gh`, no token and no build directory.  Python-seeded, so outside
# the #1464 shell-gate timeout rule by construction; the explicit timeout
# anticipates #1488 and costs nothing.
test('ci_run_telemetry_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-ci-run-telemetry.py'],
     suite: 'abi',
     timeout: 60)
# Issue #1487: the shell-gate walltime budget is a POST-SUITE gate -- it reads
# meson-logs/testlog.json, which exists only after `meson test` -- so it runs
# as a CI step in ci-pr.yml and release-tag.yml, not as a suite member.  Only
# its self-test lives in the suite: pure Python over synthetic testlog +
# introspection, so it asserts on every matrix OS (Linux/macOS/Windows) with no
# bash and no prior `meson test`.
test('shell_gate_walltime_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-check-shell-gate-walltime.py'],
     suite: 'abi')

# Issue #1464: the pre-commit hook installer must never leave an empty,
# non-executable hook behind on a console whose locale cannot encode its
# output; meson.build runs it with check: false, so only a test can see that.
test('uncrustify_hook_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-setup-uncrustify-hook.py'],
     suite: 'abi', timeout: 120)
test('uncrustify_hook_transaction_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-run-uncrustify-pre-commit.py'],
     suite: 'abi', timeout: 120)

# The PR uncrustify gate must fail on a formatter crash or parse error on any
# changed file, not only the last, and its summary must count only findings.
test('uncrustify_gate_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-uncrustify-gate.py'],
     suite: 'abi', timeout: 60)

# Both lint workflows check formatting with the one uncrustify release pinned
# (version and tarball sha256) in .github/actions/setup-uncrustify.
test('uncrustify_pin_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-uncrustify-pin.py'],
     suite: 'abi', timeout: 60)

test('version_sync', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-version-sync.py',
            meson.project_build_root() / 'wirelog'],
     suite: 'abi')

# Issue #705 / Blocker B2: every in-tree mirror of the public header
# surface must agree with `wirelog_public_headers` (plus the standalone
# `install_headers('wirelog/io/io_adapter.h', ...)` call) in
# meson.build. Static parse only — no build-tree input required.
test('public_header_surface', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-public-header-surface.py',
            meson.project_source_root()],
     suite: 'abi')

# Issue #753: PSIRT response targets and the supported-version policy must
# remain present and internally linked. Static text scan; no build-tree input.
test('support_policy', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-support-policy.py'],
     suite: 'abi')

# Issue #761: backstop CI lint preventing wl_*/WL_* prefixes from leaking
# back onto public installed headers after the v0.40 API audit closes its
# sibling rename issues (#762 / #756 / #757 / #758 / #759 / #760).
# Static text scan; no build-tree input required.
test('public_prefix', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-public-prefix.py'],
     suite: 'abi')

# Issue #782 backstop: WIRELOG_PUBLIC must not re-appear on the 8
# prototype headers after the v0.40-cycle adoption sweep to WIRELOG_API.
# The macro itself lives in wirelog/wirelog-export.h (exempt).
test('public_api_macro', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-public-api-macro.py'],
     suite: 'abi')

# Issue #841: every installed public WIRELOG_API function declaration
# must be present in the ABI dynamic-symbol allowlist.
test('public_api_exports', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-public-api-exports.py'],
     suite: 'abi')

test('error_model', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-error-model.py'],
     suite: 'abi')

# Issue #785: cross-facade test parity.  Every test_* function in
# tests/test_wirelog_easy.c must either pair with a same-named
# function in tests/test_wirelog_advanced.c or carry a
# `/* PARITY: ... */` annotation on the line(s) above its
# declaration.  Static text scan.
test('test_parity', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-test-parity.py'],
     suite: 'abi')

# Issue #780 / Epic #680 exit gate: every public header must carry
# `@file` and `@brief` inside a `/** ... */` Doxygen block.  Header
# list is sourced from `parse_meson_sot` in check-public-header-surface.py
# (which authoritatively parses meson.build), so the lint adapts
# automatically to surface additions/removals.  Static text scan; no
# build-tree input required.
test('public_doxygen_headers', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-public-doxygen-headers.py'],
     suite: 'abi')

# Issue #471: CHANGELOG format gate.  Asserts the [Unreleased] section
# follows Keep-a-Changelog conventions documented in CONTRIBUTING.md
# (categories, PR/issue refs, dated versioned sections).  Static text
# scan; no build-tree input required.
test('changelog_format', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-changelog-format.py',
            meson.project_source_root() / 'CHANGELOG.md'],
     suite: 'abi')

# Issue #1471: plan-building helpers under tests/ and bench/ must keep the
# program alive (plan_fixture_hold) instead of freeing it while the plan is
# still live; a text scan, no build-tree input.  Python gates are outside
# the #1462 shell timeout rule.
test('program_lifetime', py3,
     args: [meson.project_source_root() / 'scripts/ci/check-program-lifetime.py',
            meson.project_source_root()],
     suite: 'abi')
test('program_lifetime_selftest', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-check-program-lifetime.py'],
     suite: 'abi')

# Shell interpreter for the abi-suite shell scripts below.  Resolved
# once and reused; tests that depend on `sh.found()` are gated on
# the same handle so platforms without bash (e.g. some Windows
# runners) silently skip both gates instead of failing
# inconsistently.
#
# Issue #1462: every shell-script gate registered in this file, whatever its
# suite, carries an explicit timeout, here and in the `if not is_windows`
# block above.  Without one they inherit meson's 30s default, which had
# become an unowned performance budget rather than a hang detector: these
# gates are process-spawn bound, Windows process creation costs far more than
# Linux, and threading_doc timed out at 30.09s on the Windows msvc runner
# while downstream_matrix_contract sat at 27.24s in the same job.  A timeout
# is a hang detector, so these are set well clear of the worst measured
# runtime and are deliberately useless for detecting performance drift.
# Nothing measures shell-gate wall time today; that gap is tracked separately
# and is not what this kwarg is for.
#
# Every shell gate carries a timeout, but not all carry the same one:
# log_abi_compile_erasure keeps 180 because it rebuilds libwirelog, and
# doop_validation keeps the 90 chosen under #1410.  The rule is that the value
# is explicit and justified, not that it is uniform.  Gates that never run on
# Windows are included anyway, so a reviewer checks the rule once instead of
# re-deriving per-gate platform exposure -- which is how the 30s default
# became invisible in the first place.
#
# Issue #1464/#1488: the rule is enforced by shell_gate_timeouts below over Meson's
# introspection.  Introspection exposes only the effective value and cannot
# tell an inherited 30 from a written one, so the gate asserts a bright line:
# never write `timeout: 30` on a shell gate (pick another value and justify
# it) and never disable the timeout with a non-positive value.  Suite
# membership is not a proxy for platform exposure -- sbom_wrap_pin runs on
# the Windows runner -- so the rule covers every suite.
sh = find_program('bash', required: false)
if sh.found()
  # Windows measured 31.57s; 120s leaves a 60s budget under the 50% walltime gate.
  test('nightly_crdt_cspa_evidence_contract', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-nightly-crdt-cspa.sh'],
       suite: 'abi', timeout: 120)
endif

if sh.found() and host_machine.system() != 'windows'
  # Issue #694: deterministic shell self-test for the hosted fuzz shard helper.
  # It drives the fake target through success, failure, timeout, crash artifact,
  # path-confinement, and two-shard corpus handoff cases.
  # The hosted fuzz workflow is Ubuntu-only; Windows native execution is not
  # covered by this Bash fixture.
  test('run_hosted_fuzz_shard_selftest', sh,
       args: [meson.project_source_root() /
              'scripts/ci/test-run-hosted-fuzz-shard.sh'],
       suite: ['abi', 'unit'],
       timeout: 60)
endif

# Issue #772: release-template gate.  Asserts that the GitHub Releases
# body for the current tag matches the corresponding CHANGELOG section.
# SKIPs everywhere in CI today: on PR and main builds HEAD is not a tag,
# and release-tag.yml's Tag / ABI job both supplies no GH_TOKEN and runs
# before the release is published.  No open PR changes either; see the
# script header.  Until then this gate enforces nothing anywhere.
if sh.found()
  # Issue #1327: maintain a zero-violation Bash-4 construct ratchet over the
  # comment-stripped transitive closure of Meson's introspected shell tests.
  test('bash_construct_ratchet', py3,
       args: [meson.project_source_root() / 'scripts/ci/check-bash-constructs.py',
              meson.project_build_root(), meson.project_source_root()],
       suite: 'abi', timeout: 120)
  test('bash_construct_ratchet_selftest', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-check-bash-constructs.sh'],
       suite: 'abi',
       # Mutation subprocesses need headroom under macOS sanitizer scheduling.
       timeout: 120)

  test('release_template', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-release-template.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1288: the gate above exited 0 on all four of its skip paths, so meson
# reported it OK on every run while it asserted nothing.  Those paths now exit
# 77.  This self-test drives the real gate through all seven of its terminal
# outcomes from a fixture repository, including the mismatch it exists to catch
# -- which, because the gate enforces nowhere in CI today, had never run.
if sh.found()
  # Issue #1374: reusable external-limit evidence infrastructure.  This
  # contract test does not claim that any workload or allocation class is
  # bounded.
  test('memory_pressure_contract', sh,
       args: [meson.project_source_root() /
              'scripts/ci/test-run-memory-pressure.sh'],
       suite: 'abi',
       timeout: 120)

  test('release_template_selftest', sh,
       args: [meson.project_source_root() /
              'scripts/ci/test-check-release-template.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1312: make-tarball.sh read the project version through a pipe whose
# consumer exits early, so once sed crossed its first stdout flush it took
# SIGPIPE and pipefail turned the release build into a bare exit 141.  The
# fixture is sized past both that threshold (~14 KB) and the 64 KiB pipe buffer,
# because the two rejected forms fail at different ones.
if sh.found()
  test('version_extraction', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-version-extraction.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1290: the release job attested the archive and downloaded the bundle
# back to back with no retry.  Those are separate API operations, so replication
# lag killed the job on a bare `test -n` -- after every verification job had
# passed, on a tag that cannot be rebuilt.  The retry now lives in a script so
# it can be exercised without cutting a release, which is the point: the path it
# guards runs for the first time on a real one.
if sh.found()
  test('attestation_download', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-attestation-download.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1287: cosign matches --certificate-identity-regexp unanchored, and the
# pattern was a bare prefix, so it accepted a SAN from any workflow in this
# repository.  The signer, the verifier and the docs each carried a copy and
# nothing checked they agreed.  Candidates in the test are literal SAN strings:
# building one by concatenating the pattern is a tautology that passes even for
# a pattern rejecting nothing.
if sh.found()
  test('identity_pattern', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-identity-pattern.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #747 B18: RC changelog selftest for changelog-freeze checker.
# Shell gate uses the same shared `sh` handle to keep skip behavior
# consistent on platforms without bash.
if sh.found()
  test('changelog_rc_selftest', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-check-changelog-rc.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1295: make-tarball.sh and verify-release.sh had no coverage at all.
# verify-release.sh is the only script here that third parties run -- docs
# publish it as the release-verification recipe -- so a break in it is found by
# consumers rather than by CI.  A round-trip (build, verify, corrupt, verify
# again) covers the core of both, and pins #1292's `sha256sum is required`
# guard, which landed untested because there was no harness for it.
#
# Needs b3sum, which the hosted ubuntu-26.04 image does not ship.  It is
# installed alongside abigail-tools in the jobs that run this suite (ci-pr.yml's
# build matrix and release-tag.yml's Tag / ABI job); without it the test SKIPs
# rather than fails, but then it asserts nothing, which is the state #1295
# exists to end.
if sh.found()
  test('release_roundtrip', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-release-roundtrip.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #734/#1173: docs/THREADING.md atomics audit rows must resolve to
# logical atomic_* source lines, and the count must match production sources.
# Static shell checks; no build-tree input required.
if sh.found()
  test('threading_doc', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-threading-doc.sh'],
       suite: 'abi',
       timeout: 120)
  test('threading_doc_selftest', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-threading-doc.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1384: the ownership matrix in docs/MEMORY.md cites call sites by
# symbol, and every symbol must resolve uniquely against a definition index.
# Registered with an explicit timeout because the gate spawns python3 and so
# falls under the #1464 rule; 120 matches the threading pair above and is set
# well clear of the measured runtime as a hang detector.  The selftest drives a
# rejection case per check and one control, and prints its own tally; a gate
# for a table that starts out small is worthless unless it is shown to fail on
# purpose.  The enumeration lives in the selftest rather than here because a
# copy of it in this comment drifted behind the suite twice.
if sh.found()
  test('ownership_matrix', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-ownership-matrix.sh'],
       suite: 'abi',
       timeout: 120)
  test('ownership_matrix_selftest', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-ownership-matrix.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #715: release dependency wraps must be reproducible.  Git wraps
# must pin immutable 40-hex commits; wrap-file archive URLs must have
# matching source_hash/patch_hash entries.
if sh.found()
  test('wrap_revisions', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-wrap-revisions.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1814: .gitignore and the wrap files must agree about subprojects/.
# The rule named subprojects/xxHash-0.8.3/ while xxhash.wrap pinned
# directory = xxHash-0.8.4, so every configure left 104 untracked files behind,
# on every machine, for several releases; nothing compared the two.  The gate
# asserts that no tracked path under subprojects/ is ignored, that every
# directory meson creates there IS ignored, and -- the assertion that rejects
# the rule this issue removed -- that a name meson has never created is ignored
# too, i.e. the rule covers any extraction directory rather than today's.
if sh.found()
  test('subprojects_ignored', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-subprojects-ignored.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)

  # Its self-test, which drives each assertion against a throwaway repository.
  # 120 rather than Meson's 30s default per the #1464 rule.  It makes at
  # least 25 assertions -- the floor the script itself enforces, so that
  # number cannot drift out of this comment silently -- against a throwaway
  # git repository per case, in under a second.  The budget is for a loaded
  # CI runner, not for this workload; the #1487 walltime alarm at 50% of the
  # timeout is nowhere near.  A fixture count is deliberately not quoted
  # here: nothing pins it, and it went stale three times in review.
  test('subprojects_ignored_selftest', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-check-subprojects-ignored.sh'],
       suite: 'abi',
       timeout: 120)

  # Issue #1899: the same bump left two build-tree library paths naming
  # subprojects/xxHash-0.8.3, which .gitignore checks cannot reach.  Every
  # versioned subprojects/[packagefiles/]NAME-VERSION spelled in a tracked file
  # must be a directory some wrap declares (comment lines, CHANGELOG.md and the
  # two fixture-writing selftests aside; names assembled from parts are not
  # seen).
  test('wrap_directory_references', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-wrap-directory-references.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)
  test('wrap_directory_references_selftest', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-check-wrap-directory-references.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1343: the two wrap-reading gates must agree on what a section header
# is. They did not -- `[wrap-git]  # the pin` is legal (configparser matches
# headers by prefix, so meson builds it), and check-wrap-revisions.sh reported
# OK having never found the section while check-sbom-wrap-pin.sh hard-failed on
# the same input. A silent pass and a false failure from one disagreement.
if sh.found()
  test('wrap_section_syntax', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-wrap-section-syntax.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)
endif

# Issue #737: forbid new unanchored "Phase NX" labels in wirelog/ source.
# Each Phase NX label must either carry an explicit issue cross-reference
# on the same line ("#N", "Issue N", "US-N-NNN"), or be present in the
# historical allowlist at scripts/ci/phase-label-allowlist.txt.  Static
# text scan; no build-tree input required.
if sh.found()
  test('phase_labels', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-phase-labels.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #742: every `Status: Future` entry in docs/SEMANTICS.md must
# cite a milestone or issue link within an 8-line window of the
# heading.  Prevents the doc from accruing unbounded "Future" entries
# with no schedule.  Static text scan; no build-tree input required.
if sh.found()
  test('semantics_future', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-semantics-future.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #952 (follow-up to #950): the DOOP .facts catalogue is written down
# in four places -- download.sh, doop_edbs[], doop_fact_files[], and the
# fact-file count in run_doop_validation.sh.  They drifted apart silently
# once already, and the test that should have caught it skipped itself
# instead.  Static text scan; needs no dataset, so it runs on hosts that
# will never fetch the 740 MB archive.
if sh.found()
  test('doop_catalogue', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-doop-catalogue.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1163: the GA downstream matrix must contain exactly six pinned
# workloads, and the mutable DOOP source must fail its checksum negative case.
if sh.found()
  test('downstream_matrix_contract', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-downstream-matrix.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)
endif

# Issue #752: release validation must smoke the supported public consumers
# against the exact candidate installation, without reviving historical
# unsupported-version comparisons.
if sh.found()
  # The self-test performs a full from-scratch release build, install, and
  # consumer link/run.  Run it alone: a nested parallel ninja inside an
  # ncpu-wide test scheduler measured 21.42 s .. >120.10 s for identical work
  # across the legs of CI run 35064688453, and starved col_rel_deep_copy
  # (28.83 s on the sibling TSan/clang leg of that run, against Meson's 30 s
  # default) into a 30 s timeout.  600 s is ~5x the worst leg observed there,
  # and keeps the 50% budget in scripts/ci/check-shell-gate-walltime.py
  # satisfied up to 300 s.
  test('candidate_consumer_contract', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-candidate-consumer-smoke.sh',
              meson.project_source_root()],
       suite: 'abi',
       is_parallel: false,
       timeout: 600)
endif

# Issue #1303: the WIRELOG_*_REQUIRED escalation. Half of this asserts gate
# behaviour, half asserts the workflows still set the variable -- without the
# second half the escalation can be deleted from a workflow while every
# behavioural assertion keeps passing, which is the silent downgrade the issue
# exists to close.
if sh.found()
  test('required_gates', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-required-gates.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)
  test('release_perf_evidence', sh,
       args: [meson.project_source_root() /
              'scripts/ci/test-check-release-perf-evidence.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1573: the early binary-size gate and the scoped CI builds are pinned
# by a self-test with the same two halves as #1303: the gate script's own
# fail/pass paths are driven with real fixture libraries, and the workflow
# wiring (step order + explicit target lines) is asserted, so a silent revert
# of the workflow cannot leave the suite green.
if sh.found()
  test('early_size_gate', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-early-size-gate.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1646: exact-base size admission, production-profile identity,
# authenticated baseline provenance, and always-run main monitoring.
if sh.found()
  test('text_size_policy', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-text-size-policy.sh',
              meson.project_source_root()],
       suite: 'abi', timeout: 120)
endif
if py3.found()
  test('python_encoding', py3,
       args: [meson.project_source_root() / 'scripts/ci/test-check-python-encoding.py'],
       suite: 'abi', timeout: 120)
  test('size_baseline_provenance', py3,
       args: [meson.project_source_root() / 'scripts/ci/test-size-baseline-provenance.py'],
       suite: 'abi', timeout: 120)
endif
if py3.found() and host_machine.system() == 'linux'
  test('main_size_monitor', py3,
       args: [meson.project_source_root() / 'scripts/ci/test-main-size-monitor.py',
              meson.project_source_root(), meson.project_build_root()],
       suite: 'abi', timeout: 120)
  test('size_comparison_merge', py3,
       args: [meson.project_source_root() / 'scripts/ci/test-size-comparison.py',
              meson.project_source_root()],
       suite: 'abi', timeout: 300)
endif

# Issue #750: the release workflow's signing and publication steps and the
# published verifier must agree on identity, issuer and artifact naming, and
# the signing step must stay behind the verification gate. The release workflow
# only runs on a tag, so without this the contract is first exercised on tag
# day.
if sh.found()
  test('release_signing_contract', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-release-signing.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)
endif

# Hosted fuzz evidence is a 24-stage corpus-continuous campaign.  The static
# workflow contract and the verifier fixtures run without a hosted campaign,
# dataset, or libFuzzer binary, so regressions in handoff and fail-closed
# validation are caught in the ordinary ABI suite.
if py3.found()
  test('hosted_fuzz_evidence_contract', py3,
       args: [meson.project_source_root() /
              'scripts/ci/test-hosted-fuzz-evidence.py'],
       suite: 'abi',
       timeout: 120)
  test('fuzz_campaign_verifier', py3,
       args: [meson.project_source_root() /
              'scripts/ci/test-fuzz-campaign-verifier.py'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #913: keep the weighted/semiring design proposal explicit about its
# current Z-set baseline, future-only ABI, retraction contract, and links.
test('weighted_semiring_design', py3,
     args: [meson.project_source_root() /
            'scripts/ci/check-weighted-semiring-design.py'],
     suite: 'abi')

# Issue #912: keep the future scalar-function addon boundary, callback
# contract, and cross-document links explicit without adding runtime API.
test('scalar_function_addon_design', py3,
     args: [meson.project_source_root() /
            'scripts/ci/check-scalar-function-addon-design.py'],
     suite: 'abi')
test('scalar_function_addon_design_fixtures', py3,
     args: [meson.project_source_root() /
            'tests/test_scalar_function_addon_design.py'],
     suite: 'abi')

# Issue #733 K2 (cross-link #690 B3): pin the dynamic-symbol table of
# libwirelog.so against `abi/libwirelog-1.0.symbols`.  Any new public
# symbol must update the allowlist in the same PR; any accidental loss
# of an exported symbol fails the gate.  Linux/ELF-focused; SKIPs with
# exit 77 on platforms without `libwirelog.so` (Windows, static-only),
# so meson records those runs as skipped rather than passed (#1301).
if sh.found()
  test('abi_symbols', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-abi-symbols.sh',
              meson.project_build_root()],
       suite: 'abi',
       timeout: 120)
endif

if host_machine.system() == 'linux' and sh.found()
  test('abi_symbols_locale', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-abi-symbols-locale.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1291: sbom/snapshot.txt is a committed artifact, so its order must not
# depend on the locale of whoever regenerates it.  Same bug class as #886 and
# the same shape of guard: a pin without a regression test is a pin that gets
# deleted later.  SKIPs without an en_US locale or jq; needs no syft.
if host_machine.system() == 'linux' and sh.found()
  test('sbom_snapshot_locale', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-sbom-snapshot-locale.sh'],
       suite: 'sbom',
       timeout: 120)
endif

# Issue #1293: generate-sbom.sh hardcoded its output to repo_root/sbom, so the
# real generator could not be run from a test without clobbering the committed
# baseline -- which is why the locale guard above can only string-match the pin.
# With an output directory parameter it runs into a temp tree, so a pipeline
# that reorders AFTER a correctly pinned sort is now caught behaviourally.
if host_machine.system() == 'linux' and sh.found()
  test('generate_sbom_selftest', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-generate-sbom.sh'],
       suite: 'sbom',
       timeout: 120)
endif

# Issue #1919: the repository-root uv environment AGENTS.md asks for is not a
# wirelog dependency. Runs the real gate and real syft against a fixture tree
# with and without a populated root .venv; skips (77) without syft or jq.
if sh.found()
  test('sbom_venv_exclusion', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-sbom-venv-exclusion.sh'],
       suite: 'sbom',
       timeout: 120)
endif

# Issue #788: warning-only platform ABI surface advisory checks.
# Linux remains the hard v1.0 ABI gate.  These checks run on every
# default `meson test` invocation but only emit GitHub warning
# annotations when macOS/Windows export surfaces drift.
if host_machine.system() == 'darwin' and sh.found()
  test('abi_symbols_macos', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-abi-symbols-macos.sh',
              meson.project_build_root()],
       suite: 'abi_advisory',
       timeout: 120)
endif

# Issue #1489: PowerShell-seeded, and registered only on Windows -- the one
# runner where process creation is expensive enough that the 30s default is
# the #1462 exposure class. The timeout gate classifies it (a `.ps1` behind
# `-File`) and reports it from the Windows introspection, so the 120 below is
# enforced, not advisory.
powershell = find_program('pwsh', 'powershell', required: false)
if host_machine.system() == 'windows' and powershell.found()
  test('abi_symbols_windows', powershell,
       args: ['-NoProfile',
              '-ExecutionPolicy', 'Bypass',
              '-File', meson.project_source_root() / 'scripts/ci/check-abi-symbols-windows.ps1',
              meson.project_build_root()],
       suite: 'abi_advisory', timeout: 120)
endif

# Issue #786 (cross-link #690 libabigail half): libabigail manifest gate.
# Where abi_symbols only checks the dynamic-symbol set, abi_manifest uses
# `abidiff` to catch struct member offsets, function signature changes,
# and visibility/linkage drift that nm -D cannot see.  Linux/ELF-focused;
# SKIPs with exit 77 when libwirelog.so is missing (Windows,
# static-only), when abidiff is not on PATH, or on a non-x86_64 host.
# A missing committed baseline is a FAILURE, not a skip: it is tracked,
# so its absence means deletion (#1301); run
# scripts/release/regenerate-abi-manifest.sh to seed a new one.  Per
# issue #824, the committed v1.0 libabigail baseline is x86_64-only;
# Linux arm64 v1.0 ABI coverage is symbol-only via abi_symbols.
if sh.found()
  test('abi_manifest', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-abi-manifest.sh',
              meson.project_build_root()],
       suite: 'abi',
       timeout: 120)
endif

# Issue #744: SBOM snapshot gate.  Diffs the detected dependency list
# (packages + versions) against the committed baseline (sbom/snapshot.txt).
# SKIPs with exit 77 when syft is not on PATH (#1301).  A missing committed
# baseline is a FAILURE, not a skip -- it is tracked, so its absence means
# deletion; run scripts/release/generate-sbom.sh to seed.  Fails when dependencies
# change without a baseline update (enforces explicit review of dependency drift).
if sh.found()
  # Allow 360 s for Syft on busy self-hosted runners under the 50%
  # shell gate walltime budget. The scan took 117.77 s in run 52471267657.
  test('sbom_snapshot', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-sbom-snapshot.sh',
              meson.project_build_root()],
       suite: 'sbom',
       timeout: 720)
endif

# Issue #1339: the snapshot records which nanoarrow commit it described, and
# the wrap declares which one the build resolves. Nothing compared them, and the
# snapshot's own diff structurally cannot -- nanoarrow@0.9.0.9000 is a
# development version constant across the window, so a wrap bump leaves the
# package line byte-identical. Registered separately from sbom_snapshot because
# it needs no syft: folding it in would make it skip whenever syft is absent,
# for a reason that does not apply to comparing two committed files.
if sh.found()
  test('sbom_wrap_pin', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-sbom-wrap-pin.sh',
              meson.project_source_root()],
       suite: 'sbom',
       timeout: 120)
endif

# Issue #1297: the perf gate's dataset manifest embedded the directory the
# operator passed, so relative, absolute and trailing-slash spellings of one
# directory produced three different hashes -- reported as if the dataset had
# been substituted.  It also asserts that the perf gate and
# run-downstream-matrix's manifest_for_doop agree ON A CANONICAL PATH, and pins
# the shapes where they do not (trailing slash, dotfiles, symlinks), so a
# shared-helper refactor has to address those deliberately.
# linux-gated for the same reason as manifest_collation below: the fixture
# relies on glibc's en_US collation ordering Method-Modifier.facts differently
# from C, and on macOS/BSD/musl that collation is codepoint order, so the
# fixture check would fail on a correct tree.
if host_machine.system() == 'linux' and sh.found()
  test('doop_manifest', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-doop-manifest.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1161: the W=2 perf gate consumes the schema 2 downstream DOOP row
# for tuple, iteration, and extracted-files manifest oracles.  This fixture
# uses a fake 35-file dataset and benchmark, so it proves the contract without
# downloading zxing or requiring a physical performance governor.
if host_machine.system() == 'linux' and sh.found()
  test('doop_perf_gate_oracle', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-doop-perf-gate-oracle.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1410: calibration repetition progress, bounded process-group cleanup,
# and preservation of partial evidence are tested without the DOOP dataset.
if host_machine.system() == 'linux' and sh.found()
  test('doop_validation', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-doop-validation.sh',
              meson.project_source_root()],
       suite: 'abi',
       timeout: 90)
endif

# Issue #1294: two release gates hash a sorted file list and compare it against
# a pinned or committed value.  Unpinned collation made a non-C runner produce a
# different manifest, failing with a message that accuses the dataset.
if host_machine.system() == 'linux' and sh.found()
  test('manifest_collation', sh,
       args: [meson.project_source_root() / 'scripts/ci/check-manifest-collation.sh'],
       suite: 'abi',
       timeout: 120)
endif

# Issue #1100: clang-tidy ratchet (suite 'tidy').  Before it, no CI job had
# run clang-tidy since efbde27 removed it, and wirelog/ir/program.c regressed
# after f1d2a2c with nothing failing. The gate re-analyses every active file
# in scripts/ci/clang-tidy-allowlist.txt; backlog files are excluded. Both
# thread backend alternatives are registered, while the compile database
# selects exactly one active backend. The inactive backend is excluded from
# scans and counts, and the two lists partition the configured source set.
# Neither count is recorded here: promoting a file moves both.
#
# As with the perf gate above, suite membership excludes nothing (there is
# no add_test_setup in this project), so these run in a default
# `meson test`.  The block below is not defined on Windows, so the MSVC job
# never runs it.  Elsewhere opting out is a runtime decision: the ratchet
# SKIPs unless clang-tidy is present at a supported major
# (scripts/ci/clang-tidy-supported-majors.txt), the host is Linux on
# x86_64, and the database is free of -fsanitize= / MSVC command lines --
# so sanitizer-matrix, both tsan legs, the macOS jobs and build-arm skip it
# rather than reporting an uncalibrated verdict.  The arch guard is what
# covers build-arm: it is Linux, uninstrumented and not MSVC, so only the
# target check distinguishes it.  WIRELOG_TIDY_REQUIRED=1 (set by
# build-primary's "clang-tidy ratchet gate" step) turns those skips into
# failures; WIRELOG_TIDY_SKIP=1 forces a skip.
#
# Cost: about 12-16 s wall at 8 jobs and about 113 s summed CPU when it was
# added (#1100); the hosted Linux Clang ratchet durations recorded in
# docs/CI_TELEMETRY.md ("Linux Clang PR lane (#2397)") include 196, 332, 353,
# 358 and 461 s.  It scans with min(8, ncpu) clang-tidy processes by default
# (WIRELOG_TIDY_JOBS overrides), so is_parallel: false keeps other tests off
# those CPUs: Meson waits for every running test before it starts a
# non-parallel test, and waits for that test before it starts the next.
# priority: 100, shared only with clang_tidy_sensitivity, which is defined
# after it (the sort is stable), puts it first in the test list, so it starts
# while nothing else runs and lands in slice 1 of `meson test --slice K/N`.
# The price is that nothing else in the run starts until it finishes; a SKIP
# returns before the scan starts.  Before this, shard 1 of the five-shard run
# 45172454684 ran 138 tests beside it; wirelog_advanced_spill overlapped it
# for its whole duration on both attempts and hit its 120 s timeout on the
# second.  The 900 s timeout is generous against the 12.7 s worst single file
# (exec_plan_gen.c) on a loaded runner.
if not is_windows
  test('clang_tidy_ratchet', py3,
       args: [meson.project_source_root() / 'scripts/ci/check-clang-tidy-ratchet.py',
              '--build-dir', meson.project_build_root(),
              '--mode', 'ratchet'],
       suite: 'tidy',
       timeout: 900,
       priority: 100,
       is_parallel: false)

  # Sensitivity control: a fixture that no meson target compiles and that
  # appears in neither list, carrying one deliberate bugprone-integer-
  # division.  Without it a ratchet that silently analysed the wrong file
  # (issue #1079's symlinked build dir) would report everything clean.
  test('clang_tidy_sensitivity', py3,
       args: [meson.project_source_root() / 'scripts/ci/check-clang-tidy-ratchet.py',
              '--build-dir', meson.project_build_root(),
              '--mode', 'sensitivity'],
       suite: 'tidy',
       timeout: 300,
       priority: 100)

  test('clang_tidy_guard_unit', py3,
       args: [meson.project_source_root() / 'tests/test_clang_tidy_ratchet_guards.py'],
       suite: 'tidy')

  # Demotion guard: the partition assertion above catches a DELETED
  # allowlist line, but moving one to the backlog keeps the partition exact.
  # Compares against the merge base with the base branch, so a backlog line
  # that main removes while a branch is open is not misread as an addition.
  # SKIPs when no merge base is available (shallow clone, tarball).
  if sh.found()
    test('clang_tidy_backlog_monotonic', sh,
         args: [meson.project_source_root() / 'scripts/ci/check-clang-tidy-backlog-monotonic.sh'],
         suite: 'tidy',
         timeout: 120)
  endif
endif

# Issue #689 / Blocker B2: standalone-include compile matrix for the
# public-headers SSoT.  One executable per public header, each
# compiled in isolation against tests/standalone/test_standalone_<H>.c
# whose body is `#include "wirelog/<H>.h"; int main(void) { return 0; }`.
# Failure = the header has a hidden dependency on another header being
# included first.  The cross-compiler matrix (GCC / Clang / MSVC) is
# realised at the GitHub Actions level: each platform compiles every
# stub via its native CC.
public_standalone_headers = [
  ['wirelog',           'test_standalone_wirelog.c'],
  ['wirelog_types',     'test_standalone_wirelog_types.c'],
  ['wirelog_ir',        'test_standalone_wirelog_ir.c'],
  ['wirelog_parser',    'test_standalone_wirelog_parser.c'],
  ['wirelog_optimizer', 'test_standalone_wirelog_optimizer.c'],
  ['wirelog_export',    'test_standalone_wirelog_export.c'],
  ['wirelog_easy',      'test_standalone_wirelog_easy.c'],
  ['wirelog_advanced',  'test_standalone_wirelog_advanced.c'],
  ['io_adapter',        'test_standalone_io_adapter.c'],
  ['wirelog_extension', 'test_standalone_wirelog_extension.c'],
]
foreach hdr : public_standalone_headers
  exe = executable(
    'test_standalone_' + hdr[0],
    files('standalone/' + hdr[1]),
    include_directories: [wirelog_inc, wirelog_src_inc],
  )
  test('standalone_include_' + hdr[0], exe, suite: 'abi')
endforeach

# Issue #782: compile-only smoke test for WIRELOG_DEPRECATED_SINCE.
# The macro is defined in wirelog/wirelog-export.h but has zero
# in-tree adopters at the time of v0.40.0 release; this stub
# annotates a static probe function with WIRELOG_DEPRECATED_SINCE(99,99)
# so the compiler exercises the attribute's expansion path
# (GCC/Clang __attribute__((deprecated)); MSVC __declspec(deprecated);
# no-op fallback elsewhere).  The deprecation diagnostic at the call
# site is suppressed per-target so it does not break -Werror CI.
deprecated_macro_smoke_warning_flags = cc.get_supported_arguments([
  '-Wno-deprecated-declarations',
  '/wd4996',
])
test_standalone_wirelog_deprecated_macro_exe = executable(
  'test_standalone_wirelog_deprecated_macro',
  files('standalone/test_standalone_wirelog_deprecated_macro.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: deprecated_macro_smoke_warning_flags,
)
test('standalone_include_wirelog_deprecated_macro',
     test_standalone_wirelog_deprecated_macro_exe,
     suite: 'abi')

test_intern_exe = executable(
  'test_intern',
  files('test_intern.c'),
  intern_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('intern', test_intern_exe)

test_memory_admission_intern_exe = executable(
  'test_memory_admission_intern',
  files('test_memory_admission_intern.c'),
  intern_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('memory_admission_intern', test_memory_admission_intern_exe,
     suite: 'unit')

# Issue #1381: execute the memory-ledger arithmetic contract.  This remains
# accounting-only; reservation/admission is owned by the #1368/#1369 units.
test_mem_ledger_exe = executable(
  'test_mem_ledger',
  files('test_mem_ledger.c', '../wirelog/columnar/mem_ledger.c') + thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)
test('mem_ledger_contract', test_mem_ledger_exe, suite: 'unit')

test_memory_governor_exe = executable(
  'test_memory_governor',
  files('test_memory_governor.c', '../wirelog/columnar/memory_governor.c', '../wirelog/evaluation_control.c')
    + thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
  c_args: ['-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1'],
)
test('memory_governor', test_memory_governor_exe, suite: 'unit')

test_memory_admission_arena_exe = executable(
  'test_memory_admission_arena',
  files('test_memory_admission_arena.c',
        '../wirelog/arena/arena.c',
        '../wirelog/arena/arena_admission.c',
        '../wirelog/columnar/memory_governor.c',
        '../wirelog/evaluation_control.c',
        '../wirelog/util/log.c',
        '../wirelog/util/log_emit.c') + thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)
test('memory_admission_arena', test_memory_admission_arena_exe, suite: 'unit')

test_memory_admission_delta_exe = executable(
  'test_memory_admission_delta',
  files('test_memory_admission_delta.c',
        '../wirelog/columnar/delta_pool.c',
        '../wirelog/columnar/delta_pool_admission.c',
        '../wirelog/columnar/memory_governor.c', '../wirelog/evaluation_control.c') + thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)
test('memory_admission_delta', test_memory_admission_delta_exe, suite: 'unit')

test_memory_admission_compound_exe = executable(
  'test_memory_admission_compound',
  files('test_memory_admission_compound.c',
        '../wirelog/arena/compound_arena.c',
        '../wirelog/arena/compound_arena_admission.c',
        '../wirelog/columnar/memory_governor.c',
        '../wirelog/evaluation_control.c',
        '../wirelog/util/log.c',
        '../wirelog/util/log_emit.c') + thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)
test('memory_admission_compound', test_memory_admission_compound_exe,
     suite: 'unit')

# ============================================================================
# Plan Generator + Session Facts Tests (Phase 2C columnar backend)
# ============================================================================

backend_src = files(
  '../wirelog/exec_plan_scalar_view.c',
  '../wirelog/columnar/relation.c',
  '../wirelog/columnar/cache.c',
  '../wirelog/columnar/ops.c',
  '../wirelog/columnar/arithmetic.c',
  '../wirelog/columnar/expr.c',
  '../wirelog/columnar/expr_hash.c',
    '../wirelog/columnar/expr_crypto.c',
    '../wirelog/extension_control.c',
    '../wirelog/intern_control.c',
  '../wirelog/columnar/filter.c',
  '../wirelog/columnar/join.c',
  '../wirelog/columnar/merge.c',
  '../wirelog/columnar/kfusion.c',
  '../wirelog/columnar/kfusion_adaptive.c',
  '../wirelog/columnar/diff.c',
  '../wirelog/columnar/inline.c',
  '../wirelog/columnar/eval_dedup.c',
  '../wirelog/columnar/eval_delta.c',
  '../wirelog/columnar/tdd_channel.c',
  '../wirelog/columnar/eval_tdd_channel.c',
  '../wirelog/columnar/eval_tdd_plan.c',
  '../wirelog/columnar/eval_tdd_insert.c',
  '../wirelog/columnar/eval_plan.c',
  '../wirelog/columnar/eval_stack.c',
  '../wirelog/columnar/eval_serial.c',
  '../wirelog/columnar/eval.c',
  '../wirelog/columnar/arrangement.c',
  '../wirelog/columnar/frontier.c',
  '../wirelog/columnar/frontier_epoch.c',
  '../wirelog/columnar/mobius.c',
  '../wirelog/columnar/session.c',
  '../wirelog/session_delta_callback.c',
  '../wirelog/columnar/spill.c',
  '../wirelog/columnar/session_hash.c',
  '../wirelog/columnar/delta_pool.c',
  '../wirelog/columnar/delta_pool_admission.c',
  '../wirelog/columnar/continuation.c',
  '../wirelog/columnar/join_batch.c',
  '../wirelog/columnar/batch_payload.c',
    '../wirelog/columnar/trace_store.c',
  '../wirelog/columnar/payload_join.c',
  '../wirelog/columnar/join_pipeline.c',
  '../wirelog/columnar/diff_join_batch.c',
  '../wirelog/columnar/lftj.c',
  '../wirelog/columnar/mem_ledger.c',
  '../wirelog/columnar/mem_ledger_publication.c',
  '../wirelog/columnar/memory_governor.c',
  '../wirelog/evaluation_control.c',
  '../wirelog/columnar/diff_trace.c',
  '../wirelog/columnar/diff_arrangement.c',
  '../wirelog/columnar/diff_vtable.c',
  '../wirelog/columnar/diff_bridge.c',
  '../wirelog/columnar/partition.c',
  '../wirelog/columnar/progress.c',
  '../wirelog/columnar/rotation_standard.c',
  '../wirelog/columnar/rotation_pinned.c',
  '../wirelog/columnar/compound_side.c',
  '../wirelog/columnar/handle_remap.c',
  '../wirelog/columnar/handle_remap_apply.c',
  '../wirelog/columnar/handle_remap_apply_side.c',
  '../wirelog/util/lockfree_queue.c',
  '../wirelog/util/log.c',
  '../wirelog/util/log_emit.c',
  '../wirelog/string_ops.c',
  # Issue #884: the columnar evaluator's WL_PLAN_EXPR_ARITH_CRC32_*
  # cases call ethernet_crc32()/castagnoli_crc32() from this TU.  Pull
  # the engine in so every backend-test binary has the symbols at
  # link time.
  '../wirelog/crc32.c',
  '../wirelog/extension_registry.c',
)

arena_src = files(
  '../wirelog/arena/arena.c',
  '../wirelog/arena/arena_admission.c',
  '../wirelog/arena/compound_arena.c',
  '../wirelog/arena/compound_arena_admission.c',
  '../wirelog/columnar/memory_governor.c',
  '../wirelog/evaluation_control.c',
)

workqueue_src = files(
  '../wirelog/workqueue.c',
)

# Issue #1450: internal continuation/publication contract.  This test uses
# fake producer/sink callbacks only; complete-relation execution remains the
# default and no join producer is wired to this contract yet.
test_eval_continuation_publication_exe = executable(
  'test_eval_continuation_publication',
  files('test_eval_continuation_publication.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('eval_continuation_publication', test_eval_continuation_publication_exe,
     suite: 'unit')

test_join_pipeline_exe = executable(
  'test_join_pipeline',
  files('test_join_pipeline.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('join_pipeline', test_join_pipeline_exe, suite: 'unit')

test_optimizer_equivalence_exe = executable(
  'test_optimizer_equivalence',
  files('test_optimizer_equivalence.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('optimizer_equivalence', test_optimizer_equivalence_exe, suite: 'optimizer',
     timeout: 120)

test_plan_gen_exe = executable(
  'test_plan_gen',
  files('test_plan_gen.c', '../wirelog/api_facade.c',
        '../wirelog/extension_registry.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWIRELOG_TEST_DELTA_NAME',
           '-DWIRELOG_TEST_DELTA_LINEARITY',
           '-DWIRELOG_TEST_EXTENSION_SERIALIZATION'],
)

test('plan_gen', test_plan_gen_exe)

if host_machine.system() == 'linux'
  test_plan_gen_oom_exe = executable(
    'test_plan_gen_oom',
    files('test_plan_gen_oom.c'),
    parser_src,
    ir_src,
    optimizer_src,
    backend_src,
    io_src,
    arena_src,
    thread_src,
    workqueue_src,
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
    link_args: ['-Wl,--wrap=malloc', '-Wl,--wrap=calloc', '-Wl,--wrap=realloc'],
    override_options: ['b_lto=false'],
  )
  test('plan_gen_oom', test_plan_gen_oom_exe, suite: 'unit')
endif

test_recursive_agg_conformance_exe = executable(
  'test_recursive_agg_conformance',
  files('test_recursive_agg_conformance.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('recursive_agg_conformance', test_recursive_agg_conformance_exe,
     suite: 'semantics')

test_recursive_extrema_retry_exe = executable(
  'test_recursive_extrema_retry',
  files('test_recursive_extrema_retry.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

foreach stop : ['cancel', 'work']
  name = stop == 'cancel' ? 'recursive_extrema_retry' : 'recursive_extrema_retry_work'
  foreach shard : range(3)
    suffix = shard == 0 ? '' : '_' + shard.to_string()
    test(name + suffix, test_recursive_extrema_retry_exe,
         args: ['trailing', stop, shard.to_string(), '3'], suite: 'semantics', timeout: 120)
  endforeach
endforeach

test('recursive_extrema_memory_retry', test_recursive_extrema_retry_exe,
     args: ['memory', 'deny'], suite: 'semantics')

test('recursive_extrema_singleton_retry', test_recursive_extrema_retry_exe,
     args: ['singleton', 'retry'], suite: 'semantics')

foreach phase : ['group', 'retire']
  # Every ordinal starts a fresh session, interrupts one transition and retries.
  # Interleave the ordinals so each registered test has a bounded run time: a
  # release shard takes about 4 s locally, leaving room for the MSVC leg's 120 s
  # timeout. The test accepts at most 32 shards.
  shards = phase == 'retire' ? 24 : 8
  foreach stop : ['cancel', 'work']
    foreach shard : range(shards)
      suffix = shard == 0 ? '' : '_' + shard.to_string()
      extrema_suites = ['semantics'] + ((phase == 'retire' or stop == 'work' or shard != 0) ? ['tsan-pr-exempt'] : [])
      test('recursive_extrema_' + phase + '_' + stop + suffix, test_recursive_extrema_retry_exe,
           args: [phase, stop, shard.to_string(), shards.to_string()], suite: extrema_suites, timeout: 120)
    endforeach
  endforeach
endforeach

test_generated_reduce_domains_exe = executable(
  'test_generated_reduce_domains',
  files('test_generated_reduce_domains.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)

foreach domain : ['int64', 'int32', 'uint32', 'uint64', 'bool', 'float', 'symbol']
  suffix = domain == 'int64' ? '' : '_' + domain
  test('generated_reduce_domains' + suffix, test_generated_reduce_domains_exe,
       args: [domain], suite: ['semantics'] + (domain == 'int64' ? [] : ['tsan-pr-exempt']), timeout: 120)
endforeach

test_recursive_extrema_observation_exe = executable(
  'test_recursive_extrema_observation',
  files('test_recursive_extrema_observation.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# Both aggregate matrices exercise independent sessions and cancellation histories.
# Serial sanitizer runs take up to 68 seconds on the local GCC/Clang build host.
test('recursive_extrema_observation', test_recursive_extrema_observation_exe,
     timeout: 120, suite: ['semantics', 'tsan-pr-exempt'])

test_recursive_extrema_types_exe = executable(
  'test_recursive_extrema_types',
  files('test_recursive_extrema_types.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1'],
  link_with: [testlib_prod_memory_hooks],
)

foreach domain : ['int64', 'float', 'symbol', 'mixed']
  suffix = domain == 'int64' ? '' : '_' + domain
  test('recursive_extrema_types' + suffix, test_recursive_extrema_types_exe,
       args: [domain], timeout: 120, suite: ['semantics'] + (domain == 'int64' ? [] : ['tsan-pr-exempt']))
endforeach

test('recursive_extrema_undeclared_empty', test_recursive_extrema_types_exe,
     args: ['empty'], suite: ['semantics', 'tsan-pr-exempt'])

test('recursive_extrema_signed_retry', test_recursive_extrema_types_exe,
     args: ['history'], suite: ['semantics', 'tsan-pr-exempt'])

test('recursive_extrema_created_owner', test_recursive_extrema_types_exe,
     args: ['owner'], suite: ['semantics', 'tsan-pr-exempt'])

test('recursive_extrema_cap_retry', test_recursive_extrema_types_exe,
     args: ['cap'], env: ['WIRELOG_JOIN_OUTPUT_LIMIT=1'], suite: ['semantics', 'tsan-pr-exempt'])

test('recursive_extrema_strict_retry', test_recursive_extrema_types_exe,
     args: ['strict'], env: ['WIRELOG_JOIN_BATCH_BYTES=8192', 'WIRELOG_JOIN_BATCH_STRICT=1'],
     suite: ['semantics', 'tsan-pr-exempt'])

test('recursive_extrema_batch', test_recursive_extrema_types_exe,
     args: ['batch'], env: ['WIRELOG_JOIN_BATCH_BYTES=8192'], suite: ['semantics', 'tsan-pr-exempt'])

# ============================================================================
# Plan Exchange Insertion Tests (Issue #319)
# ============================================================================

test_plan_exchange_exe = executable(
  'test_plan_exchange',
  files('test_plan_exchange.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('plan_exchange', test_plan_exchange_exe)

# Issue #2118: recursive strata keep their model at every worker count,
# with and without the planning passes.
test_tdd_partition_metadata_exe = executable(
  'test_tdd_partition_metadata',
  files('test_tdd_partition_metadata.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_partition_metadata', test_tdd_partition_metadata_exe)

# Issue #2127: recursive strata return the same model at every worker count
test_recursive_model_parity_exe = executable(
  'test_recursive_model_parity',
  files('test_recursive_model_parity.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# This matrix runs several optimizer and worker configurations; its CPU time
# can exceed Meson's default when the full suite is heavily parallelized.
test('recursive_model_parity', test_recursive_model_parity_exe, timeout: 120)

# ============================================================================
# RDF Named-Graph Integration Tests (Issue #535)
# ============================================================================

test_rdf_named_graph_exe = executable(
  'test_rdf_named_graph',
  files('test_rdf_named_graph.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('rdf_named_graph', test_rdf_named_graph_exe)

# ============================================================================
# Workqueue Tests (Phase B-lite)
# ============================================================================

test_workqueue_exe = executable(
  'test_workqueue',
  files('test_workqueue.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('workqueue', test_workqueue_exe)

# Whitebox regression: test source includes workqueue.c exactly once.
test_workqueue_drain_exe = executable(
  'test_workqueue_drain',
  files('test_workqueue_drain.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('workqueue_drain', test_workqueue_drain_exe, timeout: 30)

# ============================================================================
# Workqueue Capacity Tests (Issue #414)
# ============================================================================

test_workqueue_capacity_exe = executable(
  'test_workqueue_capacity',
  files('test_workqueue_capacity.c'),
  thread_src,
  workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('workqueue_capacity', test_workqueue_capacity_exe)

# ============================================================================
# FPGA Stub Backend Tests (Issue #496)
# ============================================================================

test_fpga_backend_exe = executable(
  'test_fpga_backend',
  files('test_fpga_backend.c', 'fpga_backend.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  # Keep this test non-LTO alongside testlib_prod: Clang ASan/UBSan LTO
  # linking otherwise fails with discarded sanitizer ctor/dtor sections.
  override_options: ['b_lto=false'],
)

test('fpga_backend', test_fpga_backend_exe)

# ============================================================================
# Lock-Free MPSC Queue Tests (Issue #401)
# ============================================================================

lockfree_queue_src = files(
  '../wirelog/util/lockfree_queue.c',
)

test_lockfree_queue_exe = executable(
  'test_lockfree_queue',
  files('test_lockfree_queue.c'),
  lockfree_queue_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('lockfree_queue', test_lockfree_queue_exe)

# ============================================================================
# Option 2 CSE Plan Rewriting Tests
# ============================================================================

test_option2_cse_exe = executable(
  'test_option2_cse',
  files('test_option2_cse.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DENABLE_K_FUSION=1'],
)

test('option2_cse', test_option2_cse_exe)

# ============================================================================
# DOOP Validation Tests (US-009/US-010)
# ============================================================================
#
# Infrastructure tests (file checks, parse, synthetic 8-way join) run without
# the ~740MB DOOP dataset.  Data-dependent tests auto-skip when bench/data/doop
# is absent.  Full DOOP execution uses scripts/run_doop_validation.sh.

test_option2_doop_exe = executable(
  'test_option2_doop',
  files('test_option2_doop.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# Issue #950: pins what each DOOP rule constant MEANS, on a hand-written
# miniature dataset.  The real 68 MB archive cannot be fetched in CI (and has
# already disappeared once), so these semantics have to be fixed independently
# of it.  Each case carries the negative that makes it non-vacuous.
test_doop_strings_exe = executable(
  'test_doop_strings',
  files('test_doop_strings.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('doop_strings', test_doop_strings_exe)

# Issue #962: `<`, `>`, `<=`, `>=` on symbol columns used to compare intern
# ids, so the answer depended on the order strings happened to be interned.
# Asserts exact tuples in both directions, across all four operators and both
# the `a op b` and `a op "literal"` forms, and pins that integer comparisons
# are untouched.
test_symbol_ordering_exe = executable(
  'test_symbol_ordering',
  files('test_symbol_ordering.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('symbol_ordering', test_symbol_ordering_exe)

# Issue #963: hash() and the CRC-32 built-ins digested the intern id of a
# symbol column rather than the string's bytes, so hash("abc") matched no
# external tool and the answer depended on what was interned first.  Every
# expected value here was derived outside wirelog (xxhsum -H3, zlib.crc32).
# The mbedTLS-backed half lives in test_cryptographic_hashes.c so that this
# binary runs in every build configuration.
test_symbol_digests_exe = executable(
  'test_symbol_digests',
  files('test_symbol_digests.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('symbol_digests', test_symbol_digests_exe)

# Issue #965: min()/max() over a symbol column reduced by intern id rather
# than lexicographically, so prepending one unrelated fact flipped the
# answer.  Every case is framed as intern-order independence.
test_symbol_aggregates_exe = executable(
  'test_symbol_aggregates',
  files('test_symbol_aggregates.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# The mistyped-column case is recursive on purpose: a comparator whose
# verdicts depend on an intern table that grows during evaluation has no
# termination argument, so that failure mode is a hang, not a wrong answer.
# The whole binary runs in well under a second; the timeout bounds the hang.
test('symbol_aggregates', test_symbol_aggregates_exe, timeout: 60)

# Issue #975: recursive min()/max() canonicalisation never ran on a relation
# rewrite_multiway_delta() had fused, because the decision to run was taken
# by scanning the relation's operator list for a REDUCE and the rewrite had
# moved it into the K_FUSION operator's opaque_data.  Adding a rule that
# derives nothing changed the answer.
test_recursive_agg_contract_exe = executable(
  'test_recursive_agg_contract',
  files('test_recursive_agg_contract.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# Every case runs at W = 1, 4, 8 and 16; the 16-worker recursive cases are
# the slow ones.  The timeout also bounds the failure mode where a relation
# reduced under a comparator that is not a total order never converges.
test('recursive_agg_contract', test_recursive_agg_contract_exe,
     suite: 'semantics', timeout: 120)

test_recursive_agg_contract_nofusion_exe = executable(
  'test_recursive_agg_contract_nofusion',
  files('test_recursive_agg_contract.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  c_args: ['-DENABLE_K_FUSION=0'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

test('recursive_agg_contract_nofusion', test_recursive_agg_contract_nofusion_exe,
     suite: 'semantics', timeout: 120)

# Issue #1376: the same multi-relation SCC must reach its complete fixpoint
# with and without K-Fusion. Compile the planner AND evaluator in each mode.
foreach configuration : ['default', 'nofusion']
  scc_args = configuration == 'nofusion' ? ['-DENABLE_K_FUSION=0'] : []
  scc_test = executable(
    'test_recursive_scc_' + configuration,
    files('test_recursive_scc.c'),
    parser_src, ir_src, optimizer_src, backend_src, io_src,
    arena_src, thread_src, workqueue_src,
    c_args: scc_args,
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  )
  test('recursive_scc_' + configuration, scc_test,
       suite: 'semantics', timeout: 120)
endforeach

# Issue #1382: bounded JOIN through the public session API, with the planner
# and evaluator compiled in both K-Fusion configurations.
foreach configuration : ['default', 'nofusion']
  jbp_args = ['-DWL_SESSION_TEST_HOOKS=1']
  if configuration == 'nofusion'
    jbp_args += ['-DENABLE_K_FUSION=0']
  endif
  jbp_test = executable(
    'test_join_batch_program_' + configuration,
    files('test_join_batch_program.c'),
    parser_src, ir_src, optimizer_src, backend_src, io_src,
    arena_src, thread_src, workqueue_src,
    c_args: jbp_args,
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  )
  test('join_batch_program_' + configuration, jbp_test,
       suite: 'semantics', timeout: 120)
endforeach

# Issue #978: average() was never implemented -- col_op_reduce() had no AVG
# arm, so each group kept the first operand the scan happened to reach.  The
# legacy int64 executor has no float lane to return a mean in, so it is
# rejected at lowering instead.
test_average_rejected_exe = executable(
  'test_average_rejected',
  files('test_average_rejected.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# One case evaluates a recursive stratum; the timeout bounds a non-terminating
# fixpoint rather than a slow one.
test('average_rejected', test_average_rejected_exe, timeout: 60)

test('option2_doop', test_option2_doop_exe,
  env: ['DOOP_DATA_DIR=' + meson.project_source_root() / 'bench/data/doop'],
)

# Differential test for the column-native filter kernel: the AVX2 body and
# the scalar body must select identical rows, including all 256 left-pack
# LUT entries.  Drives col_filter_select_rows() directly.
test_filter_select_rows_exe = executable(
  'test_filter_select_rows',
  files('test_filter_select_rows.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('filter_select_rows', test_filter_select_rows_exe)


# Differential test for the arrangement batch hash. The kernel runs the
# arrangement's 64-bit FNV chain in 32-bit arithmetic; the oracle here is the
# 64-bit form, so a mistake in that width argument surfaces as a mismatch.
test_arr_hash_rows_batch_exe = executable(
  'test_arr_hash_rows_batch',
  files('test_arr_hash_rows_batch.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arr_hash_rows_batch', test_arr_hash_rows_batch_exe)

# Issue #807: validate the scalar kc <= 2 join-hash probe chain using the
# actual structured CRDT and CSPA fixtures.  This is a standalone model so
# candidate hash functions can be compared without changing production code.
test_join_hash_probe_exe = executable(
  'test_join_hash_probe',
  files('test_join_hash_probe.c'),
)
test('join_hash_probe', test_join_hash_probe_exe,
     timeout: 120,
     env: [
       'WIRELOG_JOIN_HASH_CRDT_DIR=' + meson.project_source_root() / 'bench/data/crdt',
       'WIRELOG_JOIN_HASH_CSPA_DIR=' + meson.project_source_root() / 'bench/data/cspa',
     ])

# ============================================================================
# CRDT W=1 perf-suite gate.
#
# Drives the same Datalog source as bench_flowlog --workload crdt and
# asserts the corrected result relation cardinality before enforcing the
# full-snapshot median wall-time target (currently 38,120 ms) documented
# in docs/CRDT_PERF_BASELINE.md.  Default-suite invocation skips this
# entry (suite is 'perf').  Registered here, after backend_src/arena_src/
# workqueue_src are defined, so it can link the full evaluator.
#
#   Linux:   echo performance | sudo tee /sys/.../scaling_governor
#            WIRELOG_PERF_GATE=1 WIRELOG_PERF_REQUIRE=1 \
#                meson test -C build --suite perf
#
# WIRELOG_PERF_GATE=1 must be set or the test SKIPs.  Without
# WIRELOG_PERF_REQUIRE=1 the test SKIPs on a non-performance cpufreq
# governor; with WIRELOG_PERF_REQUIRE=1 it FAILs loud (the merge
# runner asserts the host is configured for stable timing).
# ============================================================================

test_crdt_perf_gate_exe = executable(
  'test_crdt_perf_gate',
  files('test_crdt_perf_gate.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('crdt_perf_gate', test_crdt_perf_gate_exe,
     suite: 'perf',
     timeout: 600,
     env: [
       'WIRELOG_CRDT_DATA_DIR=' + meson.project_source_root() / 'bench/data/crdt',
     ])

# Issue #948: the authoritative stable CI job uses two build directories
# because log_perf_gate measures the trace-enabled logger while the evaluator
# timing gates are measured with inner-loop log sites stripped at ERROR. Its
# scripts/ci/check-perf-gate-execution.sh check consumes both Meson logs and
# rejects missing, skipped, or correctness-only test records.
#
# Issue #947: the result-count sentinel inside the gate above never executed,
# because the perf-host skips (WIRELOG_PERF_GATE, log ceiling, cpufreq
# governor) are evaluated before it.  Output validation is deterministic and
# needs none of them, so it gets its own registrations.
#
# The default-suite entry uses the closure-derived subset
# (scripts/perf/make_crdt_subset.py); the full fixture takes ~23s, which is
# ~8x worse in the -O0 sanitizer legs and far too slow to run on every
# `meson test`.  The full-fixture entry stays in suite 'perf' but no longer
# requires a pinned governor or a stripped log ceiling, so the nightly and
# the perf PR job -- which set WIRELOG_PERF_GATE=1 and previously produced
# nothing but exit 77 -- now actually validate 104,851.
test('crdt_correctness_small', test_crdt_perf_gate_exe,
     timeout: 120,
     env: [
       'WIRELOG_GATE_CORRECTNESS_ONLY=1',
       'WIRELOG_CRDT_SMALL=1',
       'WIRELOG_CRDT_DATA_DIR=' + meson.project_source_root() / 'bench/data/crdt-small',
     ])

test('crdt_correctness_full', test_crdt_perf_gate_exe,
     suite: 'perf',
     timeout: 600,
     env: [
       'WIRELOG_GATE_CORRECTNESS_ONLY=1',
       'WIRELOG_CRDT_DATA_DIR=' + meson.project_source_root() / 'bench/data/crdt',
     ])

# Issue #1351: keep the authoritative hosted DOOP evidence checker under test.
# This deterministic fixture ensures that removing DOOP, allowing a SKIP, or
# changing W=2/repeat=5 cannot silently restore a green required gate.
if host_machine.system() == 'linux' and sh.found()
  test('check_doop_perf_gate_execution', sh,
       args: [meson.project_source_root() / 'scripts/ci/test-check-doop-perf-gate-execution.sh'],
       suite: 'abi',
       timeout: 120)
endif

test('perf_nightly_doop_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-perf-nightly-doop.py'],
     suite: 'abi')

# Four sequential 30s child limits total 120s; allow setup and cleanup headroom.
test('perf_nightly_docker_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-perf-nightly-docker-contract.py'],
     suite: 'abi', timeout: 180)

# ubuntu-latest is served by a pool without a `python` command; jobs call
# python3 unless a step provides `python` first.
test('workflow_python_command', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-workflow-python-command.py'],
     suite: 'abi')

test('release_perf_rss_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-release-perf-rss-contract.py'],
     suite: 'abi', timeout: 60)

# Self-hosted runners also answer the labels the release jobs request, so the
# jobs that sign or record hosted evidence must refuse any other runner.
test('release_hosted_runners', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-release-hosted-runners.py'],
     suite: 'abi', timeout: 60)

# ============================================================================
# CSPA W=1 perf-suite gate.
#
# Uses the same static-cspa-fast inline-fact assembly as
# `bench_flowlog --workload cspa-fast` and asserts median wall <= TARGET_MS
# (currently 2,050 ms = baseline 1,950 ms x 1.05).  Registered in suite 'perf'
# so a default invocation skips it at runtime via WIRELOG_PERF_GATE.
# ============================================================================

test_cspa_perf_gate_sources = files('test_cspa_perf_gate.c') + parser_src + ir_src + optimizer_src + backend_src + io_src + arena_src + thread_src + workqueue_src

test_cspa_perf_gate_exe = executable(
  'test_cspa_perf_gate',
  test_cspa_perf_gate_sources,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)
test_cspa_correctness_exe = executable(
  'test_cspa_correctness',
  test_cspa_perf_gate_sources,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  override_options: ['optimization=3'],
)
test('cspa_w1_gate', test_cspa_perf_gate_exe,
     suite: 'perf',
     timeout: 180,
     env: [
       'WIRELOG_CSPA_DATA_DIR=' + meson.project_source_root() / 'bench/data/cspa',
     ])

# Issue #947: gold tuple and iteration counts, without a perf host.  Measured
# at ~1.35s release on the dev host, so it is affordable in the default suite
# even at the sanitizer legs' ~8x.
test('cspa_correctness', test_cspa_correctness_exe,
     timeout: 300,
     env: [
       'WIRELOG_GATE_CORRECTNESS_ONLY=1',
       'WIRELOG_CSPA_DATA_DIR=' + meson.project_source_root() / 'bench/data/cspa',
     ])

# DOOP W=2 perf gate (Issue #748).  The runner delegates execution to the
# already-built benchmark driver so its 35-file catalogue and rules remain a
# single source of truth.  It is intentionally opt-in: the zxing fixture is
# large and the gate is for a provisioned performance runner.
#
# Registered through the shared `sh` handle above rather than find_program()
# on the script itself.  Meson rewrites a `#!/usr/bin/env bash` shebang into a
# bare, unresolved `bash` argv[0] on Windows, and CreateProcess resolves a bare
# name from the system directory before PATH -- so it lands on
# System32\bash.exe, the WSL launcher, which exits 1 before the script can
# reach its own non-Linux skip.  The handle is resolved once at configure time
# instead, and on the CI images that resolves to Git for Windows' native MSYS2
# bash; no WSL is involved.  The script then self-skips on every non-Linux
# host, which is what keeps the Windows leg of perf-nightly.yml green when it
# runs this suite with WIRELOG_PERF_GATE=1.
if sh.found()
  # Five W=2 repetitions of the full zxing workload.  README records about
  # 78 minutes for one W=1 run, so the budget allows ten hours.
  test('doop_w2_gate', sh,
       args: [meson.project_source_root() / 'scripts/ci/run-doop-perf-gate.sh'],
       suite: 'perf',
       timeout: 36000,
       env: [
         'WIRELOG_DOOP_DATA_DIR=' + meson.project_source_root() / 'bench/data/doop',
         'WIRELOG_DOOP_BENCH_BIN=' + meson.project_build_root() / 'bench/bench_flowlog',
         'WIRELOG_PERF_LOG_COMPILE_MAX_LEVEL=' +
           _log_level_map[_log_opt].to_string(),
       ],
       depends: bench_flowlog)
endif

# ============================================================================
# Sub-ms graph W=1 perf-suite gate.
#
# Batches small graph workloads so the suite can enforce timing stability
# without yet setting absolute median regression targets.
# ============================================================================

test_sub_ms_graph_perf_gate_exe = executable(
  'test_sub_ms_graph_perf_gate',
  files('test_sub_ms_graph_perf_gate.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('sub_ms_graph_perf_gate', test_sub_ms_graph_perf_gate_exe,
     suite: 'perf',
     timeout: 180,
     env: [
       'WIRELOG_GRAPH_WORKLOAD_DIR=' + meson.project_source_root() / 'bench/workloads',
       'WIRELOG_GRAPH_DATA_DIR=' + meson.project_source_root() / 'bench/data',
     ])

# Issue #947: gold tuple/iteration/per-relation counts, without a perf host.
test('sub_ms_graph_correctness', test_sub_ms_graph_perf_gate_exe,
     timeout: 120,
     env: [
       'WIRELOG_GATE_CORRECTNESS_ONLY=1',
       'WIRELOG_GRAPH_WORKLOAD_DIR=' + meson.project_source_root() / 'bench/workloads',
       'WIRELOG_GRAPH_DATA_DIR=' + meson.project_source_root() / 'bench/data',
     ])

# ============================================================================
# Consolidation Function Tests (US-003 TDD RED Phase)
# ============================================================================

test_consolidate_incremental_delta_exe = executable(
  'test_consolidate_incremental_delta',
  files('test_consolidate_incremental_delta.c', '../wirelog/evaluation_control.c',
        '../wirelog/session.c'),
  backend_src,
  intern_src,
  arena_src,
  thread_src,
  workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_TEST_CONSOLIDATE_HOOK=1', '-DWL_SESSION_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
)

test('consolidate_incremental_delta', test_consolidate_incremental_delta_exe)

# ============================================================================
# CSE Cache Hit Rate Tests (US-001 TDD)
# ============================================================================

test_cse_cache_hit_rate_exe = executable(
  'test_cse_cache_hit_rate',
  files('test_cse_cache_hit_rate.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('cse_cache_hit_rate', test_cse_cache_hit_rate_exe)

# ============================================================================
# Materialization Cache Lifetime Tests (Issue #1435)
# ============================================================================

test_mat_cache_lifetime_exe = executable(
  'test_mat_cache_lifetime',
  files('test_mat_cache_lifetime.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('mat_cache_lifetime', test_mat_cache_lifetime_exe)

test_cache_digest_exe = executable(
  'test_cache_digest', files('test_cache_digest.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
foreach cache_digest_case : ['domains', 'failures', 'authority']
  test('cache_digest_' + cache_digest_case, test_cache_digest_exe,
       args: [cache_digest_case], suite: ['unit', 'tsan', 'cache_digest'], timeout: 60)
endforeach

test_cache_scalar_copy_exe = executable(
  'test_cache_scalar_copy', files('test_cache_scalar_copy.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
foreach cache_copy_case : ['domains', 'failures', 'authority']
  test('cache_scalar_copy_' + cache_copy_case, test_cache_scalar_copy_exe,
       args: [cache_copy_case], suite: ['unit', 'tsan', 'cache_scalar_copy'], timeout: 60)
endforeach

# ============================================================================
# K-way Merge CONSOLIDATE Tests (US-002 TDD RED Phase)
# ============================================================================

test_consolidate_kway_merge_exe = executable(
  'test_consolidate_kway_merge',
  files('test_consolidate_kway_merge.c', '../wirelog/evaluation_control.c',
        '../wirelog/session.c'),
  backend_src,
  intern_src,
  arena_src,
  thread_src,
  workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_TEST_CONSOLIDATE_ALLOC_HOOK'],
)

test('consolidate_kway_merge', test_consolidate_kway_merge_exe)

# ============================================================================
# SIMD Row Comparison Tests (Issue #197)
# ============================================================================

test_simd_row_cmp_exe = executable(
  'test_simd_row_cmp',
  files('test_simd_row_cmp.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('simd_row_cmp', test_simd_row_cmp_exe)

# ============================================================================
# K-Fusion Merge Function Tests
# ============================================================================

test_k_fusion_merge_exe = executable(
  'test_k_fusion_merge',
  files('test_k_fusion_merge.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('k_fusion_merge', test_k_fusion_merge_exe)

# ============================================================================
# K-Fusion Dispatch Integration Tests
# ============================================================================

test_k_fusion_dispatch_exe = executable(
  'test_k_fusion_dispatch',
  files('test_k_fusion_dispatch.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('k_fusion_dispatch', test_k_fusion_dispatch_exe)

# ============================================================================
# R9 Self-Join Delta Permutation Tests
# ============================================================================

test_r9_self_join_delta_exe = executable(
  'test_r9_self_join_delta',
  files('test_r9_self_join_delta.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('r9_self_join_delta', test_r9_self_join_delta_exe)

# ============================================================================
# Empty-Delta Skip Tests (US-006/US-007)
# ============================================================================

test_empty_delta_skip_exe = executable(
  'test_empty_delta_skip',
  files('test_empty_delta_skip.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('empty_delta_skip', test_empty_delta_skip_exe)

# ============================================================================
# Delta Factoring E2E Tests (Issue #85)
# ============================================================================

test_delta_factoring_e2e_exe = executable(
  'test_delta_factoring_e2e',
  files('test_delta_factoring_e2e.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('delta_factoring_e2e', test_delta_factoring_e2e_exe)

# ============================================================================
# K-Fusion End-to-End Integration Tests (Phase 3A)
# ============================================================================

test_k_fusion_e2e_exe = executable(
  'test_k_fusion_e2e',
  files('test_k_fusion_e2e.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('k_fusion_e2e', test_k_fusion_e2e_exe)

test_k_fusion_adaptive_exe = executable(
  'test_k_fusion_adaptive',
  files('test_k_fusion_adaptive.c'),
  files('../wirelog/columnar/kfusion_adaptive.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)
test('k_fusion_adaptive', test_k_fusion_adaptive_exe)

# ============================================================================
# K-Fusion Memory Isolation Tests (Issue #196)
# ============================================================================

test_k_fusion_memory_exe = executable(
  'test_k_fusion_memory',
  files('test_k_fusion_memory.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('k_fusion_memory', test_k_fusion_memory_exe)

test_k_fusion_memory_nofusion_exe = executable(
  'test_k_fusion_memory_nofusion',
  files('test_k_fusion_memory.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  c_args: ['-DENABLE_K_FUSION=0'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

test('k_fusion_memory_nofusion', test_k_fusion_memory_nofusion_exe)

# ============================================================================
# Delta Timestamp Tests (Phase 3B - 3B-001)
# ============================================================================

test_delta_timestamp_exe = executable(
  'test_delta_timestamp',
  files('test_delta_timestamp.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('delta_timestamp', test_delta_timestamp_exe)

# ============================================================================
# Arrangement Layer Tests (Phase 3C - 3C-001)
# ============================================================================

test_arrangement_exe = executable(
  'test_arrangement',
  files('test_arrangement.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arrangement', test_arrangement_exe)

# ============================================================================
# Arrangement next-pow2 Overflow Tests (Issue #1074)
# ============================================================================

test_arrangement_pow2_overflow_exe = executable(
  'test_arrangement_pow2_overflow',
  files('test_arrangement_pow2_overflow.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arrangement_pow2_overflow', test_arrangement_pow2_overflow_exe)

# ============================================================================
# Delta Arrangement Cache Tests (Phase 3C - 3C-001-Ext)
# ============================================================================

test_delta_arrangement_exe = executable(
  'test_delta_arrangement',
  files('test_delta_arrangement.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('delta_arrangement', test_delta_arrangement_exe)

# ============================================================================
# Join Arrangement Integration Tests (Phase 3C - 3C-002)
# ============================================================================

test_join_arrangement_exe = executable(
  'test_join_arrangement',
  files('test_join_arrangement.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('join_arrangement', test_join_arrangement_exe)

# ============================================================================
# Leapfrog Triejoin Tests (Issue #194)
# ============================================================================

test_lftj_exe = executable(
  'test_lftj',
  files('test_lftj.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  c_args: ['-DWL_TEST_LFTJ_ADMISSION_HOOKS=1'],
)

test('lftj', test_lftj_exe)

# ============================================================================
# Arrangement Cache Reuse Tests (Phase 3C - cache reuse across rules)
# ============================================================================

test_arrangement_cache_reuse_exe = executable(
  'test_arrangement_cache_reuse',
  files('test_arrangement_cache_reuse.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arrangement_cache_reuse', test_arrangement_cache_reuse_exe)

# Generation-token consumer regressions (Issue #1438)
test_generation_cache_exe = executable(
  'test_generation_cache',
  files('test_generation_cache.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('generation_cache', test_generation_cache_exe)

# ============================================================================
# Arrangement LRU Eviction Tests (Issue #216)
# ============================================================================

test_arrangement_lru_eviction_exe = executable(
  'test_arrangement_lru_eviction',
  files('test_arrangement_lru_eviction.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arrangement_lru_eviction', test_arrangement_lru_eviction_exe)

# Bound primary-arrangement probe lease (Issue #1496, atomic unit 1)
test_arrangement_probe_exe = executable(
  'test_arrangement_probe',
  files('test_arrangement_probe.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arrangement_probe', test_arrangement_probe_exe)

# Public source-reader lifetime qualification (Issue #1497).  The test uses
# the pthread-capable public session path with two workers and is also part of
# the canonical TSan suite; it does not claim coverage for delegated #1435.
test_arrangement_source_lifetime_tsan_exe = executable(
  'test_arrangement_source_lifetime_tsan',
  files('test_arrangement_source_lifetime_tsan.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arrangement_source_lifetime_tsan',
     test_arrangement_source_lifetime_tsan_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# ============================================================================
# Pin-safe Materialization Cache Reclaimer Tests (Issue #1371)
# ============================================================================

test_cache_reclaimer_exe = executable(
  'test_cache_reclaimer',
  files('test_cache_reclaimer.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('cache_reclaimer', test_cache_reclaimer_exe, suite: 'unit')

# ============================================================================
# Filtered Relation Cache Tests (Issue #386)
# ============================================================================

test_filt_cache_exe = executable(
  'test_filt_cache',
  files('test_filt_cache.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('filt_cache', test_filt_cache_exe)

# ============================================================================
# Frontier Tracking Tests (Phase 3B)
# ============================================================================

test_frontier_exe = executable(
  'test_frontier',
  files('test_frontier.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('frontier', test_frontier_exe)

# ============================================================================
# Frontier Vtable Tests (Issue #261)
# ============================================================================

test_frontier_vtable_exe = executable(
  'test_frontier_vtable',
  files('test_frontier_vtable.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('frontier_vtable', test_frontier_vtable_exe)

# ============================================================================
# Differential Frontier Vtable Tests (Issue #262)
# ============================================================================

test_diff_vtable_exe = executable(
  'test_diff_vtable',
  files('test_diff_vtable.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('diff_vtable', test_diff_vtable_exe)

# ============================================================================
# Frontier Integration Tests (Phase 3B-005)
# ============================================================================

test_frontier_integration_exe = executable(
  'test_frontier_integration',
  files('test_frontier_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('frontier_integration', test_frontier_integration_exe)

# ============================================================================
# Frontier Filtering Tests (Phase 3D - 3D-001)
# ============================================================================

test_frontier_filtering_exe = executable(
  'test_frontier_filtering',
  files('test_frontier_filtering.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('frontier_filtering', test_frontier_filtering_exe)

# ============================================================================
# Frontier Skip Tests (Phase 3D-Ext - 3D-Ext-001)
# ============================================================================

test_frontier_skip_exe = executable(
  'test_frontier_skip',
  files('test_frontier_skip.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('frontier_skip', test_frontier_skip_exe)

# ============================================================================
# Frontier Skip Integration Tests (Phase 3D-Ext-FU - 3D-Ext-FU-002)
# ============================================================================

test_frontier_skip_integration_exe = executable(
  'test_frontier_skip_integration',
  files('test_frontier_skip_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('frontier_skip_integration', test_frontier_skip_integration_exe)

# ============================================================================
# Phase 4: Per-Stratum Frontier Array Tests (US-4-001)
# ============================================================================

test_phase4_frontier_array_exe = executable(
  'test_phase4_frontier_array',
  files('test_phase4_frontier_array.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('phase4_frontier_array', test_phase4_frontier_array_exe)

# ============================================================================
# Phase 4: Incremental Fact Insertion Tests (US-4-002)
# ============================================================================

test_incremental_insertion_exe = executable(
  'incremental_insertion',
  files('test_incremental_insertion.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('incremental_insertion', test_incremental_insertion_exe)

test_incremental_snapshot_full_exe = executable(
  'test_incremental_snapshot_full',
  files('test_incremental_snapshot_full.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('incremental_snapshot_full', test_incremental_snapshot_full_exe)

test_snapshot_delta_cb_insert_route_exe = executable(
  'test_snapshot_delta_cb_insert_route',
  files('test_snapshot_delta_cb_insert_route.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('snapshot_delta_cb_insert_route', test_snapshot_delta_cb_insert_route_exe,
  timeout: 120)

test_incremental_snapshot_recursive_exe = executable(
  'test_incremental_snapshot_recursive',
  files('test_incremental_snapshot_recursive.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('incremental_snapshot_recursive', test_incremental_snapshot_recursive_exe)

test_plan_body_ops_exe = executable(
  'test_plan_body_ops',
  files('test_plan_body_ops.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('plan_body_ops', test_plan_body_ops_exe)

test_evaluation_join_inline_policy_exe = executable(
  'test_evaluation_join_inline_policy', files('test_evaluation_join_inline_policy.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod], install: false,
)
test('evaluation_join_inline_policy', test_evaluation_join_inline_policy_exe,
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT=',
           'WIRELOG_JOIN_OUTPUT_LIMIT='],
     suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)

test_evaluation_join_inline_exe = executable(
  'test_evaluation_join_inline', files('test_evaluation_join_inline.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
foreach join_inline_mode : ['observed', 'plain', 'snapshot',
                            'configured-observed', 'configured-plain', 'configured-snapshot']
  test('evaluation_join_inline_' + join_inline_mode,
       test_evaluation_join_inline_exe, args: [join_inline_mode],
       env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT=',
             'WIRELOG_JOIN_OUTPUT_LIMIT='],
       suite: ['unit', 'tsan', 'evaluation_join_hosts']
         + (join_inline_mode == 'observed' ? [] : ['tsan-pr-exempt']), timeout: 120)
endforeach

foreach join_stream_family : ['streamed', 'pressure', 'cap']
  foreach join_stream_route : ['observed', 'plain', 'snapshot']
    foreach join_stream_kind : ['0', '1', '2']
      foreach join_stream_strict : ['0', '1']
        join_inline_rep = (join_stream_family == 'streamed' and join_stream_route == 'observed'
                           and join_stream_kind == '0' and join_stream_strict == '0')
        test('evaluation_join_inline_' + join_stream_family + '_' + join_stream_route + '_kind' +
             join_stream_kind + '_strict' + join_stream_strict,
             test_evaluation_join_inline_exe,
             args: [join_stream_family + '-' + join_stream_route, join_stream_kind, join_stream_strict],
             env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT=',
                   'WIRELOG_JOIN_OUTPUT_LIMIT='],
             suite: ['unit', 'tsan', 'evaluation_join_hosts']
               + (join_inline_rep ? [] : ['tsan-pr-exempt']), timeout: 120)
      endforeach
    endforeach
  endforeach
endforeach

# Production batch BEGIN, repeated CAPTURE denial and cancellation or
# exhaustion before and after the private COMMIT, followed by a retry.
foreach join_prepared_route : ['plain', 'snapshot']
  foreach join_prepared_kind : ['0', '1']
    test('evaluation_join_inline_prepared_' + join_prepared_route + '_kind' +
         join_prepared_kind,
         test_evaluation_join_inline_exe,
         args: ['prepared-' + join_prepared_route, join_prepared_kind, '0'],
         env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT=',
               'WIRELOG_JOIN_OUTPUT_LIMIT='],
         suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'],
         timeout: 120)
  endforeach
endforeach

test_evaluation_join_domains_exe = executable(
  'test_evaluation_join_domains', files('test_evaluation_join_domains.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
foreach join_domain_mode : ['plain', 'batch']
  test('evaluation_join_domains_' + join_domain_mode,
       test_evaluation_join_domains_exe, args: [join_domain_mode],
       suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)
endforeach

test_evaluation_join_cache_exe = executable(
  'test_evaluation_join_cache', files('test_evaluation_join_cache.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
foreach site : ['begin', 'entry', 'op', 'join', 'extent', 'work-op', 'roll-join']
  test('evaluation_join_parent_index_' + site, test_evaluation_join_cache_exe,
       args: ['ordinary-index', site],
       suite: ['eval-control'] + (site == 'begin' ? [] : ['tsan-pr-exempt']))
endforeach
# Each process exhausts the real global identity counter permanently.
foreach caller : ['cold', 'plain', 'observed', 'snapshot']
  foreach site : ['first', 'status', 'ack', 'native-first', 'native-status', 'native-ack',
                  'proof-cancel-native-first', 'proof-cancel-native-status', 'proof-cancel-native-ack']
    test('evaluation_join_permanent_' + caller + '_' + site,
         test_evaluation_join_cache_exe, args: ['ordinary-exhaust', caller, site],
         suite: ['eval-control', 'tsan-pr-exempt'])
  endforeach
  foreach site : ['first', 'status', 'ack', 'roll-first', 'roll-status', 'roll-ack',
                  'out-first', 'out-status', 'out-terminal', 'out-ack', 'out-roll-ack', 'out-work-ack',
                  'out-roll-terminal', 'out-work-terminal', 'out-roll-status', 'out-work-status',
                  'birth-first', 'birth-status', 'birth-ack', 'birth-work-first', 'birth-work-status', 'birth-work-ack',
                  'ended-first', 'ended-status', 'ended-ack']
    test('evaluation_join_parent_stop_' + caller + '_' + site,
         test_evaluation_join_cache_exe, args: ['ordinary-exhaust', caller, 'parent-' + site],
         suite: ['eval-control', 'tsan-pr-exempt'])
  endforeach
endforeach
foreach cache_representation : ['scalar', 'inline']
  foreach cache_route : ['observed', 'plain', 'snapshot']
    cache_rep = cache_representation == 'scalar' and cache_route == 'observed'
    test('evaluation_join_cache_' + cache_representation + '_' + cache_route,
         test_evaluation_join_cache_exe, args: [cache_representation, cache_route],
         suite: ['unit', 'tsan', 'evaluation_join_hosts']
           + (cache_rep ? [] : ['tsan-pr-exempt']), timeout: 120)
    test('evaluation_join_cache_' + cache_representation + '_' + cache_route + '_empty-cycle',
         test_evaluation_join_cache_exe, args: [cache_representation, cache_route, 'empty-cycle'],
         suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
    foreach cache_fault : ['reuse-cancel', 'reuse-work', 'rebuild-cancel',
                           'rebuild-work', 'probe-cancel', 'probe-work', 'leases']
      test('evaluation_join_cache_' + cache_representation + '_' + cache_route + '_' + cache_fault,
           test_evaluation_join_cache_exe,
           args: [cache_representation, cache_route, cache_fault],
           suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
    endforeach
  endforeach
endforeach

foreach cache_pair : [['scalar', 'observed'], ['scalar', 'plain'],
                       ['scalar', 'snapshot'], ['inline', 'observed']]
  foreach cache_cap : ['cap4', 'cap5', 'cap6']
    test('evaluation_join_cache_' + cache_pair[0] + '_' + cache_pair[1] + '_' + cache_cap,
         test_evaluation_join_cache_exe, args: cache_pair + [cache_cap],
         suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

foreach cache_pair : [['scalar', 'observed'], ['scalar', 'plain'],
                       ['scalar', 'snapshot'], ['inline', 'observed'],
                       ['inline', 'snapshot']]
  foreach cache_resource : ['image-denied', 'build-denied', 'key-nomem']
    test('evaluation_join_cache_' + cache_pair[0] + '_' + cache_pair[1] + '_' + cache_resource,
         test_evaluation_join_cache_exe, args: cache_pair + [cache_resource],
         suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
  test('evaluation_join_cache_' + cache_pair[0] + '_' + cache_pair[1] + '_pin-held',
       test_evaluation_join_cache_exe, args: cache_pair + ['pin-held'],
       suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach

foreach cache_pair : [['scalar', 'observed'], ['scalar', 'plain'],
                       ['scalar', 'snapshot'], ['inline', 'observed']]
  foreach cache_cycle_fault : ['empty-right-cancel', 'empty-right-work',
                               'rejected-cancel', 'rejected-work',
                               'refill-cancel', 'refill-work']
    test('evaluation_join_cache_' + cache_pair[0] + '_' + cache_pair[1] + '_' + cache_cycle_fault,
         test_evaluation_join_cache_exe, args: cache_pair + [cache_cycle_fault],
         suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

test_evaluation_materialized_body_exe = executable(
  'test_evaluation_materialized_body', files('test_evaluation_materialized_body.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
foreach materialized_body_mode : ['plain', 'batch', 'strict', 'limit', 'limit-denied', 'batch-cancel', 'batch-work', 'batch-ended', 'batch-successor', 'batch-error-ended', 'batch-memory-first', 'batch-memory-successor']
  test('evaluation_materialized_body_' + materialized_body_mode,
       test_evaluation_materialized_body_exe, args: [materialized_body_mode],
       suite: ['unit', 'tsan', 'evaluation_join_hosts']
         + (materialized_body_mode == 'plain' ? [] : ['tsan-pr-exempt']), timeout: 60)
endforeach

foreach body_inline_side : ['left', 'middle', 'right']
  foreach body_inline_route : ['observed', 'plain', 'snapshot']
    foreach body_inline_mode : ['plain', 'batch', 'strict', 'limit-denied', 'batch-cancel', 'batch-work']
      body_inline_rep = (body_inline_side == 'left' and body_inline_route == 'observed'
                         and body_inline_mode == 'batch')
      test('evaluation_materialized_body_inline_' + body_inline_side + '_' +
           body_inline_route + '_' + body_inline_mode,
           test_evaluation_materialized_body_exe,
           args: [body_inline_mode, body_inline_side, body_inline_route],
           env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT=',
                 'WIRELOG_JOIN_OUTPUT_LIMIT='],
           suite: ['unit', 'tsan', 'evaluation_join_hosts']
             + (body_inline_rep ? [] : ['tsan-pr-exempt']), timeout: 120)
    endforeach
  endforeach
endforeach

foreach cut : ['cancel', 'work']
  test('evaluation_materialized_body_configured_source_' + cut, test_evaluation_materialized_body_exe,
       args: ['batch-source-' + cut, 'middle', 'plain'],
       env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT=', 'WIRELOG_JOIN_OUTPUT_LIMIT='],
       suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach

test('evaluation_materialized_body_inline_right_observed_batch_delivery',
     test_evaluation_materialized_body_exe,
     args: ['batch-delivery', 'right', 'observed'],
     suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)

foreach suffix : ['ended', 'successor', 'clamped', 'create', 'create-native-first', 'create-native-second', 'create-native-metadata', 'create-recovery-body', 'create-recovery-spare', 'create-failure-spare', 'bank-settle-before', 'bank-settle-after', 'bank-finish-before', 'bank-finish-after', 'bank-ack-before', 'bank-ack-after']
  test('evaluation_materialized_body_observed_batch-finance-exhaust-' + suffix,
       test_evaluation_materialized_body_exe,
       args: ['batch-finance-exhaust-' + suffix, 'left', 'observed'],
       suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach

foreach body_birth_route : ['observed', 'snapshot']
  foreach body_birth_fault : ['batch-finance-alloc', 'batch-finance-mutex', 'batch-finance-overflow', 'batch-finance-race', 'batch-finance-exhaust', 'batch-seal', 'batch-seal-borrow']
    test('evaluation_materialized_body_' + body_birth_route + '_' + body_birth_fault,
         test_evaluation_materialized_body_exe,
         args: [body_birth_fault, 'left', body_birth_route],
         suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

foreach body_inline_route : ['observed', 'plain', 'snapshot']
  foreach body_inline_failure : ['batch-memory-first', 'batch-memory-successor',
                                 'batch-alloc-first', 'batch-alloc-successor']
    test('evaluation_materialized_body_inline_right_' + body_inline_route + '_' + body_inline_failure,
         test_evaluation_materialized_body_exe,
         args: [body_inline_failure, 'right', body_inline_route],
         env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT=',
               'WIRELOG_JOIN_OUTPUT_LIMIT='],
         suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

test_tdd_insert_manifest_exe = executable(
  'test_tdd_insert_manifest',
  files('test_tdd_insert_manifest.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_insert_manifest', test_tdd_insert_manifest_exe)

test_tdd_insert_run_exe = executable(
  'test_tdd_insert_run',
  files('test_tdd_insert_run.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_insert_run', test_tdd_insert_run_exe)

test_tdd_insert_stratum_exe = executable(
  'test_tdd_insert_stratum',
  files('test_tdd_insert_stratum.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# Repeated session/worker cases exceeded the default 30s in CI with allocator
# perturbation enabled. Match the bounded budget of the adjacent oracle test.
test('tdd_insert_stratum', test_tdd_insert_stratum_exe, timeout: 120)

test_tdd_insert_oracle_exe = executable(
  'test_tdd_insert_oracle',
  files('test_tdd_insert_oracle.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# 166 runs, each creating its own sessions.  Measured on the dev host at
# 2.1s run directly and 21s under `meson test` (35s with address,undefined):
# MALLOC_PERTURB_, which meson sets, makes glibc scrub every session's
# arenas.  Take an explicit override, as the other allocation-heavy cases
# here do, rather than the 30s default.
test('tdd_insert_oracle', test_tdd_insert_oracle_exe,
     env: ['WIRELOG_TEST_BENCH_DIR=' + meson.project_source_root() / 'bench'],
     timeout: 120)

bench_incremental_frontier_exe = executable(
  'bench_incremental_frontier',
  files('bench_incremental_frontier.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)


# ============================================================================
# Phase 4: Affected Strata Detection Tests (US-4-affected_strata)
# ============================================================================

test_affected_strata_exe = executable(
  'test_affected_strata',
  files('test_affected_strata.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('affected_strata', test_affected_strata_exe)

# ============================================================================
# Phase 4: Affected Rule Detection Tests (US-4-003)
# ============================================================================

test_affected_rules_exe = executable(
  'test_affected_rules',
  files('test_affected_rules.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('affected_rules', test_affected_rules_exe)

# ============================================================================
# Issue #1140: Base-Case Skip NULL Template
# ============================================================================

test_base_skip_null_template_exe = executable(
  'test_base_skip_null_template',
  files('test_base_skip_null_template.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('base_skip_null_template', test_base_skip_null_template_exe)

# ============================================================================
# Phase 4: Per-Stratum Frontier Integration Tests (US-4-005)
# ============================================================================

test_phase4_frontier_integration_exe = executable(
  'test_phase4_frontier_integration',
  files('test_phase4_frontier_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('phase4_frontier_integration', test_phase4_frontier_integration_exe)

# ============================================================================
# Rule-Level Frontier Integration Tests (Phase 4, US-4-006)
# ============================================================================

test_rule_level_frontier_exe = executable(
  'test_rule_level_frontier',
  files('test_rule_level_frontier.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('rule_level_frontier', test_rule_level_frontier_exe)

# ============================================================================
# Mobius COUNT Signed Multiplicity Tests (US-3B-002 TDD RED Phase)
# ============================================================================

test_mobius_count_signed_exe = executable(
  'test_mobius_count_signed',
  files('test_mobius_count_signed.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('mobius_count_signed', test_mobius_count_signed_exe)

# ============================================================================
# Mobius JOIN Weighted Multiplicity Tests (US-3B-004 TDD RED Phase)
# ============================================================================

test_mobius_join_weighted_exe = executable(
  'test_mobius_join_weighted',
  files('test_mobius_join_weighted.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('mobius_join_weighted', test_mobius_join_weighted_exe)

# ============================================================================
# Mobius Delta Formula Tests (US-3B-006 TDD RED Phase)
# ============================================================================

test_mobius_delta_formula_exe = executable(
  'test_mobius_delta_formula',
  files('test_mobius_delta_formula.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('mobius_delta_formula', test_mobius_delta_formula_exe)

# ============================================================================
# Phase 3B End-to-End Integration Tests (US-3B-008)
# ============================================================================

test_phase3b_integration_exe = executable(
  'test_phase3b_integration',
  files('test_phase3b_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('phase3b_integration', test_phase3b_integration_exe)

# ============================================================================
# Phase 3C JOIN Integration Tests (US-3C-001 TDD RED)
# ============================================================================

test_phase3c_join_integration_exe = executable(
  'test_phase3c_join_integration',
  files('test_phase3c_join_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('phase3c_join_integration', test_phase3c_join_integration_exe)

# ============================================================================
# Phase 3C REDUCE Integration Tests (US-3C-003 TDD)
# ============================================================================
#
# Tests 1 and 2 (COUNT with multiplicities) call col_op_reduce_weighted directly
# and pass.  Test 3 (SUM weighted) declares col_op_reduce_weighted_sum which is
# not yet implemented; the executable is expected to fail at link time until the
# function is added to columnar_nanoarrow.c.

test_phase3c_reduce_integration_exe = executable(
  'test_phase3c_reduce_integration',
  files('test_phase3c_reduce_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('phase3c_reduce_integration', test_phase3c_reduce_integration_exe)

# ============================================================================
# Phase 3C Full Integration Tests (US-3C-005)
# ============================================================================

test_phase3c_full_integration_exe = executable(
  'test_phase3c_full_integration',
  files('test_phase3c_full_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('phase3c_full_integration', test_phase3c_full_integration_exe)

# ============================================================================
# Phase 3D Frontier Skip Tests (US-3D-001 TDD)
# ============================================================================

test_frontier_skip_mobius_exe = executable(
  'test_frontier_skip_mobius',
  files('test_frontier_skip_mobius.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('frontier_skip_mobius', test_frontier_skip_mobius_exe)

# ============================================================================
# Phase 3D Frontier Skip Integration Tests (US-3D-003)
# ============================================================================

test_phase3d_frontier_skip_integration_exe = executable(
  'test_phase3d_frontier_skip_integration',
  files('test_phase3d_frontier_skip_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('phase3d_frontier_skip_integration', test_phase3d_frontier_skip_integration_exe)

# ============================================================================
# Consolidation CoW Tests (Issue #94)
# ============================================================================

test_consolidation_cow_exe = executable(
  'test_consolidation_cow',
  files('test_consolidation_cow.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('consolidation_cow', test_consolidation_cow_exe)

# ============================================================================
# Arrangement Incremental Invalidation Tests (Issue #92)
# ============================================================================

test_arrangement_incr_invalidation_exe = executable(
  'test_arrangement_incremental_invalidation',
  files('test_arrangement_incremental_invalidation.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arrangement_incr_invalidation', test_arrangement_incr_invalidation_exe)

# ============================================================================
# Delta Propagation Tests (Issue #83)
# ============================================================================

test_delta_propagation_exe = executable(
  'test_delta_propagation',
  files('test_delta_propagation.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('delta_propagation', test_delta_propagation_exe)

# Issue #914: non-recursive stratum after a recursive one
test_issue914_nonrec_exe = executable(
  'test_issue914_nonrec_after_recursive',
  files('test_issue914_nonrec_after_recursive.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('issue914_nonrec_after_recursive', test_issue914_nonrec_exe)

# Issue #105: Monotone stratum detection
test_monotone_detection_exe = executable(
  'test_monotone_detection',
  files('test_monotone_detection.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('monotone_detection', test_monotone_detection_exe)

# Issue #99: Multi-worker task dispatch
test_multi_worker_exe = executable(
  'test_multi_worker',
  files('test_multi_worker.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('multi_worker', test_multi_worker_exe)

# Issue #103: 2D Frontier Epoch Tracking Tests
test_2d_frontier_init_exe = executable(
  'test_2d_frontier_init',
  files('test_2d_frontier_init.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('2d_frontier_init', test_2d_frontier_init_exe)

# Issue #104: 2D Frontier Skip Condition Tests
test_2d_frontier_skip_exe = executable(
  'test_2d_frontier_skip',
  files('test_2d_frontier_skip.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('2d_frontier_skip', test_2d_frontier_skip_exe)

test_selective_frontier_reset_exe = executable(
  'test_selective_frontier_reset',
  files('test_selective_frontier_reset.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('selective_frontier_reset', test_selective_frontier_reset_exe)

# Issue #106: Multi-Stratum Rule Frontier Tracking Tests
test_multi_stratum_rule_frontier_exe = executable(
  'test_multi_stratum_rule_frontier',
  files('test_multi_stratum_rule_frontier.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('multi_stratum_rule_frontier', test_multi_stratum_rule_frontier_exe)

# ============================================================================
# CLI Driver Tests (Issue #137 - .output filename parameter support)
# ============================================================================

driver_src = files(
  '../wirelog/cli/driver.c',
  '../wirelog/api_facade.c',
)

test_cli_exe = executable(
  'test_cli',
  files('test_cli.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('cli', test_cli_exe)

test_cli_watch_exe = executable(
  'test_cli_watch',
  files('test_cli_watch.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('cli_watch', test_cli_watch_exe)

# ============================================================================
# Affected Strata Across Plan Rewrites (Issue #1019)
# ============================================================================

test_affected_strata_rewrites_exe = executable(
  'test_affected_strata_rewrites',
  files('test_affected_strata_rewrites.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# Issue #1019: allocation-heavy -- ten plan builds plus four end-to-end
# incremental runs at W in {1,2,4,8}, each stepping the session once per
# inserted edge.  Measured under `meson test` on the dev host at 1.67s
# (release) and 0.33s (address,undefined); the release figure is dominated by
# MALLOC_PERTURB_, which meson sets for every test and which makes glibc
# scrub every one of those allocations.  That leaves little margin on a
# loaded or slower CI runner, so take the same explicit override the other
# allocation-heavy cases here use rather than riding the 30s default.
test('affected_strata_rewrites', test_affected_strata_rewrites_exe,
     timeout: 120)

# ============================================================================
# Mixed insert/remove affected-strata mask (Issue #1031)
# ============================================================================

test_mixed_insert_remove_mask_exe = executable(
  'test_mixed_insert_remove_mask',
  files('test_mixed_insert_remove_mask.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('mixed_insert_remove_mask', test_mixed_insert_remove_mask_exe)

test_cli_delta_exe = executable(
  'test_cli_delta',
  files('test_cli_delta.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('cli_delta', test_cli_delta_exe)

# ============================================================================
# Bitwise Operator Tests (Issue #72)
# ============================================================================

test_bitwise_types_exe = executable(
  'test_bitwise_types',
  files('test_bitwise_types.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep],
)

test('bitwise_types', test_bitwise_types_exe)

test_bitwise_parser_exe = executable(
  'test_bitwise_parser',
  files('test_bitwise_parser.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep],
)

test('bitwise_parser', test_bitwise_parser_exe)

test_bitwise_eval_exe = executable(
  'test_bitwise_eval',
  files('test_bitwise_eval.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('bitwise_eval', test_bitwise_eval_exe)

test_bitwise_integration_exe = executable(
  'test_bitwise_integration',
  files('test_bitwise_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('bitwise_integration', test_bitwise_integration_exe)

# ============================================================================
# Hash Function Tests (Issue #144)
# ============================================================================

test_hash_types_exe = executable(
  'test_hash_types',
  files('test_hash_types.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep],
)

test('hash_types', test_hash_types_exe)

test_hash_parser_exe = executable(
  'test_hash_parser',
  files('test_hash_parser.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep],
)

test('hash_parser', test_hash_parser_exe)

# CRC-32 parser tests (Issue #884): verify the lexer/parser accept
# crc32_ethernet(...) and crc32_castagnoli(...) as built-in keywords.
test_crc32_parser_exe = executable(
  'test_crc32_parser',
  files('test_crc32_parser.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep],
)

test('crc32_parser', test_crc32_parser_exe)

test_hash_eval_exe = executable(
  'test_hash_eval',
  files('test_hash_eval.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('hash_eval', test_hash_eval_exe)

test_hash_integration_exe = executable(
  'test_hash_integration',
  files('test_hash_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('hash_integration', test_hash_integration_exe)

# ============================================================================
# Cryptographic Hash Function Tests (Issue #73)
# ============================================================================
#
# Tests for md5(), sha1(), sha256(), sha512(), hmac_sha256(), uuid4(), and
# uuid5() built-in functions.  When mbedTLS is enabled
# (-DWL_MBEDTLS_ENABLED=1), runs determinism, sensitivity, UUID, and
# integration tests.  When disabled, runs fallback tests verifying that each
# function fails gracefully at runtime.

test_cryptographic_hashes_exe = executable(
  'test_cryptographic_hashes',
  files('test_cryptographic_hashes.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('cryptographic_hashes', test_cryptographic_hashes_exe, suite: 'crypto')

# ============================================================================
# CRC-32 Tests (Issue #145)
# ============================================================================

crc32_src = files(
  '../wirelog/crc32.c',
)

# Architecture-specific flags to enable hardware CRC32 instructions.
# Add GNU-style target feature flags only for compilers using GCC/Clang
# argument syntax. MSVC-syntax builds, including clang-cl, rely on
# crc32.c's compiler-specific paths and portable fallback.
crc32_arch_c_args = []
if cc.get_argument_syntax() != 'msvc'
  if host_machine.cpu_family() == 'x86_64'
    crc32_arch_c_args = ['-msse4.2']
  elif host_machine.cpu_family() == 'aarch64'
    crc32_arch_c_args = ['-march=armv8-a+crc']
  endif
endif

test_crc32_windows_fallback_exe = executable(
  'test_crc32_windows_fallback',
  files('test_crc32_windows_fallback.c'),
  crc32_src,
  c_args: crc32_arch_c_args,
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('crc32_windows_fallback', test_crc32_windows_fallback_exe)

# CRC-32 tests (Issue #145)
# These broader legacy CRC tests are still skipped under MSVC, but the
# smoke test above keeps known-vector coverage on MSVC/clang-cl paths.
if cc.get_id() != 'msvc'
  test_crc32_ethernet_exe = executable(
    'test_crc32_ethernet',
    files('test_crc32_ethernet.c'),
    crc32_src,
    c_args: crc32_arch_c_args,
    include_directories: [wirelog_inc, wirelog_src_inc],
  )

  test('crc32_ethernet', test_crc32_ethernet_exe)

  test_crc32_castagnoli_exe = executable(
    'test_crc32_castagnoli',
    files('test_crc32_castagnoli.c'),
    crc32_src,
    c_args: crc32_arch_c_args,
    include_directories: [wirelog_inc, wirelog_src_inc],
  )

  test('crc32_castagnoli', test_crc32_castagnoli_exe)

  # CRC-32 hardware/software equivalence test (Issue #145, US-145-004)
  # Reuses crc32_arch_c_args defined above for the same architecture flags.
  test_crc32_hw_equivalence_exe = executable(
    'test_crc32_hw_equivalence',
    files('test_crc32_hw_equivalence.c'),
    crc32_src,
    c_args: crc32_arch_c_args,
    include_directories: [wirelog_inc, wirelog_src_inc],
  )

  test('crc32_hw_equivalence', test_crc32_hw_equivalence_exe)

  # CRC-32 evaluator tests (Issue #884): drive the columnar evaluator end
  # to end and verify it matches the engine functions in wirelog/crc32.c.
  # Reuses crc32_arch_c_args / crc32_src defined above.
  test_crc32_eval_exe = executable(
    'test_crc32_eval',
    files('test_crc32_eval.c'),
    parser_src,
    ir_src,
    optimizer_src,
    backend_src,
    io_src,
    arena_src,
    thread_src,
    workqueue_src,
    crc32_src,
    c_args: crc32_arch_c_args,
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  )

  test('crc32_eval', test_crc32_eval_exe)
endif

# ============================================================================
# Delta Callback Tests (Issue #153 - Re-enable session tests)
# ============================================================================

test_delta_callback_exe = executable(
  'test_delta_callback',
  files('test_delta_callback.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('delta_callback', test_delta_callback_exe)

test_side_compound_delta_exe = executable(
  'test_side_compound_delta',
  files('test_side_compound_delta.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('side_compound_delta', test_side_compound_delta_exe)

# ============================================================================
# Delta Retraction Tests (Issue #158)
# ============================================================================

test_delta_retraction_exe = executable(
  'test_delta_retraction',
  files('test_delta_retraction.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('delta_retraction', test_delta_retraction_exe)

# ============================================================================
# Session Tests (Issue #153 - Persistent columnar session deltas)
# ============================================================================

test_session_exe = executable(
  'test_session',
  files('test_session.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  # b_lto=false is the portable guarantee that --wrap is applied before the
  # linker resolves these calls internally; the project default is
  # b_lto=true.  Keep all three ternaries on the SAME predicate so the
  # pairing cannot drift apart.
  #
  # The pairing matters more here than for the jpp sweep, whose error
  # direction is safe.  test_session_remove_wide_alias_before_allocation
  # asserts that the arming flag was NOT consumed, so a wrap defeated by LTO
  # leaves the flag set and the assertion passes vacuously instead of firing.
  link_args: host_machine.system() == 'linux' ? [
    '-Wl,--wrap=malloc', '-Wl,--wrap=calloc', '-Wl,--wrap=realloc',
  ] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
  c_args: host_machine.system() == 'linux' ?
    ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_TEST_ALLOC_WRAP=1',
     '-DWL_TEST_RELATION_RESIZE_HOOK=1',
     '-DWL_TEST_CONSOLIDATE_ALLOC_HOOK=1'] :
    ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_TEST_RELATION_RESIZE_HOOK=1',
     '-DWL_TEST_CONSOLIDATE_ALLOC_HOOK=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

# Expanded multiworker ownership/retry coverage takes about 225s under TSan.
# Keep a bounded per-test budget with headroom for sanitizer/runner overhead.
test('session', test_session_exe, timeout: 300)

# ============================================================================
# Rotation Strategy Vtable (Issue #600)
# ============================================================================

test_rotation_strategy_exe = executable(
  'test_rotation_strategy',
  files('test_rotation_strategy.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('rotation_strategy', test_rotation_strategy_exe)

# ============================================================================
# Session Compound Arena Lifecycle (Issue #559) - Phase 0 gateway
# ============================================================================

test_session_compound_arena_lifecycle_exe = executable(
  'test_session_compound_arena_lifecycle',
  files('test_session_compound_arena_lifecycle.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('session_compound_arena_lifecycle',
     test_session_compound_arena_lifecycle_exe)

# ============================================================================
# GC Epoch Boundary Integration (Issue #560)
# ============================================================================

test_gc_epoch_boundary_exe = executable(
  'test_gc_epoch_boundary',
  files('test_gc_epoch_boundary.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('gc_epoch_boundary', test_gc_epoch_boundary_exe)

# ============================================================================
# GC Freeze Guard Unit Tests (Issue #561)
# ============================================================================

test_gc_freeze_guard_exe = executable(
  'test_gc_freeze_guard',
  files('test_gc_freeze_guard.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('gc_freeze_guard', test_gc_freeze_guard_exe)

# ============================================================================
# Recursive Aggregation Plan Tests - DISABLED in Phase 2C
# ============================================================================
#
# test_recursive_agg_plan depends on deleted DD backend (dd_plan.h)
# This test is disabled until columnar backend provides equivalent plan generation

# ============================================================================
# Magic Sets Optimization Pass Tests (Issue #206)
# ============================================================================

test_magic_sets_exe = executable(
  'test_magic_sets',
  files('test_magic_sets.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('magic_sets', test_magic_sets_exe)

# ============================================================================
# LFTJ Integration Tests (Issue #195)
# ============================================================================

test_lftj_integration_exe = executable(
  'test_lftj_integration',
  files('test_lftj_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  c_args: ['-DWL_TEST_LFTJ_ADMISSION_HOOKS=1'],
)

test('lftj_integration', test_lftj_integration_exe)

# ============================================================================
# SIMD Filter Fast-Path Tests (Issue #214)
# ============================================================================

test_simd_filter_exe = executable(
  'test_simd_filter',
  files('test_simd_filter.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('simd_filter', test_simd_filter_exe)

# ============================================================================
# Relation Compaction Tests (Issue #217)
# ============================================================================

test_compaction_exe = executable(
  'test_compaction',
  files('test_compaction.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [testlib_prod],
)

test('compaction', test_compaction_exe)

# ============================================================================
# Dynamic Join Output Limit Tests (Issue #221)
# ============================================================================

test_join_limit_exe = executable(
  'test_join_limit',
  files('test_join_limit.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('join_limit', test_join_limit_exe)

test_join_overflow_exe = executable(
  'test_join_overflow',
  files('test_join_overflow.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('join_overflow', test_join_overflow_exe)
test('join_overflow_batched', test_join_overflow_exe,
  env: ['WIRELOG_JOIN_BATCH_BYTES=224'])

# ============================================================================
# WL_MAX_WORKERS Clamping Tests (Issue #398)
# ============================================================================

test_max_workers_exe = executable(
  'test_max_workers',
  files('test_max_workers.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('max_workers', test_max_workers_exe)

# ============================================================================
# SIMD JOIN Hash and Key-Match Tests (Issue #231)
# ============================================================================

test_simd_join_exe = executable(
  'test_simd_join',
  files('test_simd_join.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('simd_join', test_simd_join_exe)

# ============================================================================
# ARM NEON SIMD Hash and Key-Match Tests
# ============================================================================

test_simd_neon_exe = executable(
  'test_simd_neon',
  files('test_simd_neon.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('simd_neon', test_simd_neon_exe)

# ============================================================================
# Differential Trace & Arrangement Tests (Issue #259)
# ============================================================================

test_diff_trace_exe = executable(
  'test_diff_trace',
  files('test_diff_trace.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('diff_trace', test_diff_trace_exe)

test_diff_arrangement_exe = executable(
  'test_diff_arrangement',
  files('test_diff_arrangement.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('diff_arrangement', test_diff_arrangement_exe)

test_diff_arrangement_deep_copy_buckets_exe = executable(
  'test_diff_arrangement_deep_copy_buckets',
  files('test_diff_arrangement_deep_copy_buckets.c'),
  '../wirelog/columnar/diff_arrangement.c',
  '../wirelog/columnar/mem_ledger.c',
  '../wirelog/columnar/memory_governor.c',
  '../wirelog/evaluation_control.c',
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('diff_arrangement_deep_copy_buckets', test_diff_arrangement_deep_copy_buckets_exe)

# ============================================================================
# Multi-Worker K-Fusion Validation Tests (Issue #260)
# ============================================================================

test_diff_multiworker_exe = executable(
  'test_diff_multiworker',
  files('test_diff_multiworker.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('diff_multiworker', test_diff_multiworker_exe)

# ============================================================================
# Differential Bridge Tests (Issue #262)
# ============================================================================

test_diff_bridge_exe = executable(
  'test_diff_bridge',
  files('test_diff_bridge.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('diff_bridge', test_diff_bridge_exe)

# ============================================================================
# Differential Join Operator Tests (Issue #263)
# ============================================================================

test_diff_join_exe = executable(
  'test_diff_join',
  files('test_diff_join.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('diff_join', test_diff_join_exe)

test_eval_cleanup_exe = executable(
  'test_eval_cleanup',
  files('test_eval_cleanup.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod_memory_hooks],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1'],
)
test('eval_cleanup', test_eval_cleanup_exe, suite: ['unit', 'tsan'])

# Issue #1446: bounded keyed-join sub-batches over persistent arrangements.
# This target needs an arrangement-probe fault seam.  Recompile only the
# arrangement TU with the test define; keeping the rest of testlib_prod shared
# prevents the hook from entering production test-library or installed ABI.
test_join_batch_resume_arrangement = static_library(
  'test_join_batch_resume_arrangement',
  files('../wirelog/columnar/arrangement.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_COLUMNAR_ARRANGEMENT_PROBE_TEST_HOOKS=1'],
  # Keep the hook and its consumer non-LTO alongside testlib_prod to avoid
  # the observed Clang ASan/UBSan discarded-section link failure.
  override_options: ['b_lto=false'],
)

test_join_batch_resume_exe = executable(
  'test_join_batch_resume',
  files('test_join_batch_resume.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_COLUMNAR_ARRANGEMENT_PROBE_TEST_HOOKS=1',
    '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [test_join_batch_resume_arrangement, testlib_prod],
  override_options: ['b_lto=false'],
)

test('join_batch_resume', test_join_batch_resume_exe)

test_join_batch_controlled_domains_exe = executable(
  'test_join_batch_controlled_domains', files('test_join_batch_controlled_domains.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('join_batch_controlled_domains', test_join_batch_controlled_domains_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_join_batch_controlled_setup_exe = executable(
  'test_join_batch_controlled_setup', files('test_join_batch_controlled_setup.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('join_batch_controlled_setup', test_join_batch_controlled_setup_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# Issue #1505: owned right-filter cleanup on early join exits.
# Issue #1720: the Linux allocation-failure cases need -Wl,--wrap=calloc, and
# a b_lto=false target cannot link the LTO'd libtestlib_prod.a under clang --
# "libtestlib_prod.a: error adding symbols: file format not recognized".  gcc
# only survives because its driver always loads the LTO plugin.  Compile the
# bundles directly on Linux instead, the same way test_program_oom and
# test_plan_gen_oom do (see the note above testlib_prod).  Every ternary below
# is on the SAME predicate so the pairing cannot drift: off Linux the target
# keeps linking the shared archive and is unchanged.
test_join_right_filter_cleanup_exe = executable(
  'test_join_right_filter_cleanup',
  files('test_join_right_filter_cleanup.c'),
  host_machine.system() == 'linux' ? [backend_src, parser_src, ir_src,
    optimizer_src, arena_src, io_src, thread_src, workqueue_src] : [],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: host_machine.system() == 'linux' ? [
    '-DWL_TEST_ALLOC_WRAP=1',
    '-DWL_TEST_JOIN_TIMESTAMP_HOOK=1',
  ] : [],
  link_args: host_machine.system() == 'linux' ? [
    '-Wl,--wrap=malloc', '-Wl,--wrap=calloc',
  ] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
  link_with: host_machine.system() == 'linux' ? [] : [testlib_prod],
)

test('join_right_filter_cleanup', test_join_right_filter_cleanup_exe)

# ============================================================================
# Differential Consolidate Operator Tests (Issue #263)
# ============================================================================

test_diff_consolidate_exe = executable(
  'test_diff_consolidate',
  files('test_diff_consolidate.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_args: host_machine.system() == 'linux'
    ? ['-Wl,--wrap=calloc', '-Wl,--wrap=malloc'] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
  link_with: host_machine.system() == 'linux' ? [testlib_prod_no_lto] : [testlib_prod],
)

test('diff_consolidate', test_diff_consolidate_exe)

# ============================================================================
# Differential Integration Tests (Issue #264)
# ============================================================================

test_diff_integration_exe = executable(
  'test_diff_integration',
  files('test_diff_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('diff_integration', test_diff_integration_exe, timeout: 120)

test_diff_recursive_arrangement_exe = executable(
  'test_diff_recursive_arrangement',
  files('test_diff_recursive_arrangement.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('diff_recursive_arrangement', test_diff_recursive_arrangement_exe)

# ============================================================================
# Pre-compiled Expression Evaluator Tests (Issue #298)
# ============================================================================

test_expr_compile_exe = executable(
  'test_expr_compile',
  files('test_expr_compile.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('expr_compile', test_expr_compile_exe)

test_arithmetic_overflow_exe = executable(
  'test_arithmetic_overflow',
  files('test_arithmetic_overflow.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('arithmetic_overflow', test_arithmetic_overflow_exe)

test_expr_stack_limit_exe = executable(
  'test_expr_stack_limit',
  files('test_expr_stack_limit.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('expr_stack_limit', test_expr_stack_limit_exe)

test_body_eq_binding_exe = executable(
  'test_body_eq_binding',
  files('test_body_eq_binding.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('body_eq_binding', test_body_eq_binding_exe)

test_range_restriction_exe = executable(
  'test_range_restriction',
  files('test_range_restriction.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('range_restriction', test_range_restriction_exe)

test_plan_unresolved_var_exe = executable(
  'test_plan_unresolved_var',
  files('test_plan_unresolved_var.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('plan_unresolved_var', test_plan_unresolved_var_exe)

# ============================================================================
# Pointer Swap Tests (Issue #300)
# ============================================================================

test_pointer_swap_exe = executable(
  'test_pointer_swap',
  files('test_pointer_swap.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('pointer_swap', test_pointer_swap_exe)

# ============================================================================
# Malloc Optimization Tests (Arena Allocation)
# ============================================================================

test_malloc_optimization_exe = executable(
  'test_malloc_optimization',
  files('test_malloc_optimization.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('malloc_optimization', test_malloc_optimization_exe)

# ============================================================================
# Radix Sort Tests (Issue #308)
# ============================================================================

test_radix_sort_exe = executable(
  'test_radix_sort',
  files('test_radix_sort.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('radix_sort', test_radix_sort_exe)

# ============================================================================
# Hash-Partitioned Relation Storage (Issue #314)
# ============================================================================

test_partition_exe = executable(
  'test_partition',
  files('test_partition.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('partition', test_partition_exe)

# Newly allocated partition/merge results must be discarded on every
# partially completed multi-column realloc failure.
if host_machine.system() == 'linux'
  test_partition_realloc_failure_exe = executable(
    'test_partition_realloc_failure',
    files('test_partition_realloc_failure.c'),
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
    link_with: [testlib_prod_no_lto],
    link_args: ['-Wl,--wrap=realloc'],
    override_options: ['b_lto=false'],
  )
  test('partition_realloc_failure', test_partition_realloc_failure_exe)
endif

# ============================================================================
# col_rel_t compound metadata fields (Issue #532 Task 1)
# ============================================================================

test_col_rel_compound_schema_exe = executable(
  'test_col_rel_compound_schema',
  files('test_col_rel_compound_schema.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('col_rel_compound_schema', test_col_rel_compound_schema_exe)

# ============================================================================
# col_rel_deep_copy (Issue #553)
# ============================================================================

test_col_rel_deep_copy_exe = executable(
  'test_col_rel_deep_copy',
  files('test_col_rel_deep_copy.c', 'col_rel_deep_copy_fixture.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  override_options: ['b_lto=false'],
)

test('col_rel_deep_copy', test_col_rel_deep_copy_exe, timeout: 120)

# Relation identity/generation contract and mutation instrumentation (Issue #1441)
relation_mutation_set_exe = executable(
  'test_relation_mutation_set',
  files('test_relation_mutation_set.c', '../wirelog/evaluation_control.c',
        '../wirelog/session.c'),
  backend_src, intern_src, arena_src, thread_src, workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_TEST_MUTATION_SET_HOOK=1', '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
)
test('relation_mutation_set', relation_mutation_set_exe,
  suite: ['unit', 'tsan'], timeout: 60)

test_relation_generations_exe = executable(
  'test_relation_generations',
  files('test_relation_generations.c', '../wirelog/evaluation_control.c',
        '../wirelog/session.c'),
  backend_src,
  intern_src,
  arena_src,
  thread_src,
  workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_TEST_APPEND_HOOK=1', '-DWL_TEST_SET_HOOK=1',
    '-DWL_TEST_RELATION_RESIZE_HOOK=1', '-DWL_TEST_CONSOLIDATE_ALLOC_HOOK=1',
    '-DWL_SESSION_TEST_HOOKS=1'],
)

test('relation_generations', test_relation_generations_exe)

if host_machine.system() == 'linux'
  test_relation_generations_oom_exe = executable(
    'test_relation_generations_oom',
    files('test_relation_generations.c', '../wirelog/evaluation_control.c',
        '../wirelog/session.c'),
    backend_src,
    intern_src,
    arena_src,
    thread_src,
    workqueue_src,
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
    c_args: ['-DWL_TEST_ALLOC_WRAP=1', '-DWL_TEST_APPEND_HOOK=1',
      '-DWL_TEST_SET_HOOK=1', '-DWL_TEST_RELATION_RESIZE_HOOK=1', '-DWL_TEST_CONSOLIDATE_ALLOC_HOOK=1',
    '-DWL_SESSION_TEST_HOOKS=1'],
    link_args: [
      '-Wl,--wrap=malloc', '-Wl,--wrap=calloc', '-Wl,--wrap=realloc', '-Wl,--wrap=free',
    ],
    override_options: ['b_lto=false'],
  )

  test('relation_generations_oom', test_relation_generations_oom_exe)
endif

# ============================================================================
# Inline compound store/retrieve/retract ops (Issue #532 Task 3)
# ============================================================================

test_col_rel_inline_storage_exe = executable(
  'test_col_rel_inline_storage',
  files('test_col_rel_inline_storage.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('col_rel_inline_storage', test_col_rel_inline_storage_exe)

# ============================================================================
# Compound logging + error observability (Issue #532 Task 6)
# ============================================================================

test_compound_logging_exe = executable(
  'test_compound_logging',
  files('test_compound_logging.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('compound_logging', test_compound_logging_exe, suite: 'log')

# ============================================================================
# Arena observability (Issue #558)
# ============================================================================

test_arena_observability_exe = executable(
  'test_arena_observability',
  files('test_arena_observability.c'),
  arena_src,
  files('../wirelog/arena/compound_arena.c'),
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
  ),
  thread_src,
  dependencies: [threads_dep],
  include_directories: [wirelog_inc, wirelog_src_inc],
)

test('arena_observability', test_arena_observability_exe, suite: 'log')

# ============================================================================
# Inline-tier integration battery (Issue #532 Task 5)
# ============================================================================

test_columnar_inline_exe = executable(
  'test_columnar_inline',
  files('test_columnar_inline.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('columnar_inline', test_columnar_inline_exe)

# ============================================================================
# FILTER/PROJECT/LFTJ inline wiring unit tests (Issue #534 Task #1)
# ============================================================================

test_inline_compound_wiring_exe = executable(
  'test_inline_compound_wiring',
  files('test_inline_compound_wiring.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('inline_compound_wiring', test_inline_compound_wiring_exe)

# ============================================================================
# Side-relation auto-creation (Issue #533, with #580 arena precondition)
# ============================================================================

test_compound_side_relation_exe = executable(
  'test_compound_side_relation',
  files('test_compound_side_relation.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('compound_side_relation', test_compound_side_relation_exe)

# ============================================================================
# Compound arena freeze-cycle stress (Issue #582)
# Concurrent workers + many freeze/unfreeze cycles on a borrowed arena.
# Heavy under TSan; timeout extended.  Note: this is the in-arena freeze
# cycle, not public daemon rotation. #550 Option C was declined; public
# daemon rotation is covered by the caller-owned replay example.
# ============================================================================

test_compound_arena_freeze_cycle_stress_exe = executable(
  'test_compound_arena_freeze_cycle_stress',
  files('test_compound_arena_freeze_cycle_stress.c'),
  arena_src,
  thread_src,
  workqueue_src,
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
  ),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep, math_dep],
)

test('compound_arena_freeze_cycle_stress',
     test_compound_arena_freeze_cycle_stress_exe,
     timeout: 120)

# ============================================================================
# Compound arena GC freeze-guard alloc race (Issue #584)
# W=2 TSan: alloc and gc_epoch_boundary concurrently observe arena->frozen.
# ============================================================================

test_gc_freeze_alloc_race_exe = executable(
  'test_gc_freeze_alloc_race',
  files('test_gc_freeze_alloc_race.c'),
  arena_src,
  thread_src,
  workqueue_src,
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
  ),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep, math_dep],
)

test('gc_freeze_alloc_race', test_gc_freeze_alloc_race_exe, timeout: 60)

# ============================================================================
# Handle remap EDB apply pass (Issue #589)
# 10K rows x 3 compound columns acceptance harness, plus negative paths.
# ============================================================================

test_handle_remap_apply_exe = executable(
  'test_handle_remap_apply',
  files('test_handle_remap_apply.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('handle_remap_apply', test_handle_remap_apply_exe, timeout: 60)

# ============================================================================
# Side-relation handle remap pass (Issue #590)
# 100 side-relations x 2-level nested acceptance harness.
# ============================================================================

test_handle_remap_side_apply_exe = executable(
  'test_handle_remap_side_apply',
  files('test_handle_remap_side_apply.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('handle_remap_side_apply', test_handle_remap_side_apply_exe, timeout: 60)

# ============================================================================
# Post-remap cache invalidation (Issue #591)
# Arrangements + dedup_slots reset for __compound_* relations.
# ============================================================================

test_post_remap_invalidate_exe = executable(
  'test_post_remap_invalidate',
  files('test_post_remap_invalidate.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('post_remap_invalidate', test_post_remap_invalidate_exe, timeout: 60)

# ============================================================================
# Worker borrow + W=2 + TSan (Issue #592)
# Pins the R-5 borrow path under explicit two-thread workqueue concurrency,
# closing a gap that #581 (single-threaded) and #582/#584 (standalone arena
# at W=4/W=8/W=2) only cover via race-surface-equivalence reasoning.
# ============================================================================

test_worker_borrow_w2_tsan_exe = executable(
  'test_worker_borrow_w2_tsan',
  files('test_worker_borrow_w2_tsan.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('worker_borrow_w2_tsan', test_worker_borrow_w2_tsan_exe, timeout: 60)

# ============================================================================
# Parameterizable freeze-cycle stress harness (Issue #594)
# Same binary registered three times with WL_STRESS_W / WL_STRESS_R env
# overrides; suite tags route W=4 to nightly and W=8 to release.
# ============================================================================

test_stress_harness_exe = executable(
  'test_stress_harness',
  files('test_stress_harness.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# Freeze-cycle workload (default).
# PR tier (default suite -> picked up by ci-pr.yml's meson test).
test('stress_harness_w2', test_stress_harness_exe,
     timeout: 60,
     env: {'WL_STRESS_W': '2', 'WL_STRESS_R': '200',
           'WL_STRESS_WORKLOAD': 'freeze-cycle'})

# Nightly tier (suite: stress-nightly).  Wired into perf-nightly.yml.
test('stress_harness_w4', test_stress_harness_exe,
     suite: 'stress-nightly',
     timeout: 120,
     env: {'WL_STRESS_W': '4', 'WL_STRESS_R': '500',
           'WL_STRESS_WORKLOAD': 'freeze-cycle'})

# Release tier (suite: stress-release).  Run manually per
# docs/STRESS_BASELINE.md; no release.yml workflow exists yet.
test('stress_harness_w8', test_stress_harness_exe,
     suite: 'stress-release',
     timeout: 300,
     env: {'WL_STRESS_W': '8', 'WL_STRESS_R': '1000',
           'WL_STRESS_WORKLOAD': 'freeze-cycle'})

# Apply-roundtrip workload (#594 acceptance: pre-rotation handles
# valid post-apply).  Single-mutator by contract -- W is accepted
# but ignored by the workload; PR/nightly/release tiers vary R.
test('stress_harness_apply_roundtrip_pr', test_stress_harness_exe,
     timeout: 60,
     env: {'WL_STRESS_W': '2', 'WL_STRESS_R': '500',
           'WL_STRESS_WORKLOAD': 'apply-roundtrip'})

test('stress_harness_apply_roundtrip_nightly', test_stress_harness_exe,
     suite: 'stress-nightly',
     timeout: 120,
     env: {'WL_STRESS_W': '4', 'WL_STRESS_R': '5000',
           'WL_STRESS_WORKLOAD': 'apply-roundtrip'})

test('stress_harness_apply_roundtrip_release', test_stress_harness_exe,
     suite: 'stress-release',
     timeout: 300,
     env: {'WL_STRESS_W': '8', 'WL_STRESS_R': '50000',
           'WL_STRESS_WORKLOAD': 'apply-roundtrip'})

# Nested-asan workload (#595): session-level register/apply/invalidate/GC
# churn over 100 __compound_ side-relations.  Suite 'asan' so it runs
# every PR via builddir-san (ci-pr.yml:158).  Single-mutator -- W is
# accepted but ignored by the workload; R=50 default keeps wall time
# under 1s without ASan and well under the 120s timeout under ASan.
test('stress_harness_nested_asan', test_stress_harness_exe,
     suite: 'asan',
     timeout: 120,
     env: {'WL_STRESS_R': '50',
           'WL_STRESS_WORKLOAD': 'nested-asan'})

# Rotation-vtable workload (#596): drives the #600 rotation strategy
# vtable (sess->rotation_ops->rotate_eval_arena and ->gc_epoch_boundary)
# under W/R stress.  Both strategy variants (WIRELOG_ROTATION=standard
# and =pinned) must be exercised because #596's contract is the
# dispatch path, not the strategy semantics; PR-tier registers both at
# small R to keep cost down, nightly/release tiers scale R for soak
# coverage.  Single-mutator -- W is accepted but ignored by the workload.
test('stress_harness_rotation_pr', test_stress_harness_exe,
     timeout: 60,
     env: {'WL_STRESS_W': '2', 'WL_STRESS_R': '50',
           'WL_STRESS_WORKLOAD': 'rotation-vtable',
           'WIRELOG_ROTATION': 'standard'})

test('stress_harness_rotation_pr_pinned', test_stress_harness_exe,
     timeout: 60,
     env: {'WL_STRESS_W': '2', 'WL_STRESS_R': '50',
           'WL_STRESS_WORKLOAD': 'rotation-vtable',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

test('stress_harness_rotation_nightly', test_stress_harness_exe,
     suite: 'stress-nightly',
     timeout: 240,
     env: {'WL_STRESS_W': '4', 'WL_STRESS_R': '500',
           'WL_STRESS_WORKLOAD': 'rotation-vtable',
           'WIRELOG_ROTATION': 'standard'})

test('stress_harness_rotation_nightly_pinned', test_stress_harness_exe,
     suite: 'stress-nightly',
     timeout: 240,
     env: {'WL_STRESS_W': '4', 'WL_STRESS_R': '500',
           'WL_STRESS_WORKLOAD': 'rotation-vtable',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

test('stress_harness_rotation_release', test_stress_harness_exe,
     suite: 'stress-release',
     timeout: 600,
     env: {'WL_STRESS_W': '8', 'WL_STRESS_R': '1000',
           'WL_STRESS_WORKLOAD': 'rotation-vtable',
           'WIRELOG_ROTATION': 'standard'})

test('stress_harness_rotation_release_pinned', test_stress_harness_exe,
     suite: 'stress-release',
     timeout: 600,
     env: {'WL_STRESS_W': '8', 'WL_STRESS_R': '1000',
           'WL_STRESS_WORKLOAD': 'rotation-vtable',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

# Daemon-soak workload (#597): long-running soak proving bounded-RSS
# behavior under saturation-driven rotation cadence + cumulative
# handle survival across many gc_epoch_boundary calls within a
# rotation window.  Both strategy variants (WIRELOG_ROTATION=standard
# and =pinned) are registered at PR/nightly/release tiers because #596's
# contract is the dispatch path; the ASan tier is single-strategy to
# keep cost down (both ASan slowdown and a long soak per run).
# WL_STRESS_R for this workload is the step count (not cycle count),
# K=1000 handles per step is fixed, hard-cap is 10000 steps.  Single-
# mutator -- W is accepted but ignored.
test('stress_harness_daemon_pr', test_stress_harness_exe,
     timeout: 60,
     env: {'WL_STRESS_W': '2', 'WL_STRESS_R': '100',
           'WL_STRESS_WORKLOAD': 'daemon-soak',
           'WIRELOG_ROTATION': 'standard'})

test('stress_harness_daemon_pr_pinned', test_stress_harness_exe,
     timeout: 60,
     env: {'WL_STRESS_W': '2', 'WL_STRESS_R': '100',
           'WL_STRESS_WORKLOAD': 'daemon-soak',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

test('stress_harness_daemon_asan', test_stress_harness_exe,
     suite: 'asan',
     timeout: 240,
     env: {'WL_STRESS_W': '2', 'WL_STRESS_R': '200',
           'WL_STRESS_WORKLOAD': 'daemon-soak',
           'WIRELOG_ROTATION': 'standard'})

test('stress_harness_daemon_nightly', test_stress_harness_exe,
     suite: 'stress-nightly',
     timeout: 600,
     env: {'WL_STRESS_W': '4', 'WL_STRESS_R': '2000',
           'WL_STRESS_WORKLOAD': 'daemon-soak',
           'WIRELOG_ROTATION': 'standard'})

test('stress_harness_daemon_nightly_pinned', test_stress_harness_exe,
     suite: 'stress-nightly',
     timeout: 600,
     env: {'WL_STRESS_W': '4', 'WL_STRESS_R': '2000',
           'WL_STRESS_WORKLOAD': 'daemon-soak',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

test('stress_harness_daemon_release', test_stress_harness_exe,
     suite: 'stress-release',
     timeout: 1800,
     env: {'WL_STRESS_W': '8', 'WL_STRESS_R': '10000',
           'WL_STRESS_WORKLOAD': 'daemon-soak',
           'WIRELOG_ROTATION': 'standard'})

test('stress_harness_daemon_release_pinned', test_stress_harness_exe,
     suite: 'stress-release',
     timeout: 1800,
     env: {'WL_STRESS_W': '8', 'WL_STRESS_R': '10000',
           'WL_STRESS_WORKLOAD': 'daemon-soak',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

# ============================================================================
# Per-rotation RSS-bounded + ledger-stability gates (Issue #598)
# ============================================================================
# Residual scope on top of #597's daemon-soak end-of-run gate:
#   - per-rotation VmRSS sampling (not monotonic VmHWM peak)
#   - cumulative cap with no 4 MB floor (10% or 1 MB, whichever larger)
#   - ledger.current_bytes stability across each rotation
# Strict per-rotation delta gate is opt-in via WL_RSS_BOUNDED_STRICT=1.

test_rss_bounded_exe = executable(
  'test_rss_bounded',
  files('test_rss_bounded.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('rss_bounded_pr', test_rss_bounded_exe, timeout: 60)

# Nightly tier: strict per-rotation delta gate at R=500.  Skipped via
# meson exit-77 if warmup CoV exceeds 0.05 on a noisy localhost.
test('rss_bounded_nightly', test_rss_bounded_exe,
     suite: 'stress-nightly',
     timeout: 600,
     env: {'WL_RSS_BOUNDED_STRICT': '1', 'WL_RSS_BOUNDED_R': '500'})

# Release tier: strict per-rotation delta gate at R=1000.
test('rss_bounded_release', test_rss_bounded_exe,
     suite: 'stress-release',
     timeout: 1200,
     env: {'WL_RSS_BOUNDED_STRICT': '1', 'WL_RSS_BOUNDED_R': '1000'})

# ASan tier: RSS portion is compile-time skipped (ASan instrumentation
# confounds VmRSS/VmHWM signal).  Ledger and rotation assertions still
# run under ASan to surface UAF/heap-overflow on the rotation hot path.
test('rss_bounded_asan', test_rss_bounded_exe,
     suite: 'asan',
     timeout: 240)

# ============================================================================
# Issue #599: rotate-latency p50/p99/p999 gate.  Companion to #598's
# RSS-bounded gate -- same workload (K=64 handles, 24-byte payload,
# compound_arena), same rotation_ops vtable, but gates wall-clock latency
# of the rotate_eval_arena + gc_epoch_boundary pair.
#
# Suite: 'perf' (mirrors test_log_perf_gate.c).  Default-suite invocation
# SKIPs unless WIRELOG_PERF_GATE=1.  No 'asan' variant: the test is
# compile-time-skipped under sanitizers (wall-clock timing is invalidated
# by ASan/TSan instrumentation).
#
#   Linux:   env WIRELOG_PERF_GATE=1 taskset -c 0 meson test -C build --suite perf
#   Other:   no shipped stability design today -- test SKIPs at runtime.
# ============================================================================

test_rotate_latency_exe = executable(
  'test_rotate_latency',
  files('test_rotate_latency.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

# PR tier: N=1000.  Opt-in via WIRELOG_PERF_GATE=1; default invocation SKIPs.
test('rotate_latency_pr', test_rotate_latency_exe,
     suite: 'perf',
     timeout: 60,
     env: {'WIRELOG_PERF_GATE': '1', 'WL_ROTATE_LATENCY_N': '1000',
           'WIRELOG_ROTATION': 'standard'})

test('rotate_latency_pr_pinned', test_rotate_latency_exe,
     suite: 'perf',
     timeout: 60,
     env: {'WIRELOG_PERF_GATE': '1', 'WL_ROTATE_LATENCY_N': '1000',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

# Nightly tier: strict (p999 gated) at N=10000.
test('rotate_latency_nightly', test_rotate_latency_exe,
     suite: 'perf',
     timeout: 600,
     env: {'WIRELOG_PERF_GATE': '1', 'WL_ROTATE_LATENCY_STRICT': '1',
           'WL_ROTATE_LATENCY_N': '10000',
           'WIRELOG_ROTATION': 'standard'})

test('rotate_latency_nightly_pinned', test_rotate_latency_exe,
     suite: 'perf',
     timeout: 600,
     env: {'WIRELOG_PERF_GATE': '1', 'WL_ROTATE_LATENCY_STRICT': '1',
           'WL_ROTATE_LATENCY_N': '10000',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

# Release tier: strict at N=100000.
test('rotate_latency_release', test_rotate_latency_exe,
     suite: 'stress-release',
     timeout: 1800,
     env: {'WIRELOG_PERF_GATE': '1', 'WL_ROTATE_LATENCY_STRICT': '1',
           'WL_ROTATE_LATENCY_N': '100000',
           'WIRELOG_ROTATION': 'standard'})

test('rotate_latency_release_pinned', test_rotate_latency_exe,
     suite: 'stress-release',
     timeout: 1800,
     env: {'WIRELOG_PERF_GATE': '1', 'WL_ROTATE_LATENCY_STRICT': '1',
           'WL_ROTATE_LATENCY_N': '100000',
           'WIRELOG_ROTATION': 'pinned',
           'WIRELOG_ROTATION_ACKNOWLEDGE_PLACEHOLDER': '1'})

# ----------------------------------------------------------------------------
# deep_copy ledger-charge canary (Issue #598)
# Vacuous today (col_rel_deep_copy has no production rotation callers);
# regression canary for the deep-copy ledger contract.
# ----------------------------------------------------------------------------

test_deep_copy_ledger_canary_exe = executable(
  'test_deep_copy_ledger_canary',
  files('test_deep_copy_ledger_canary.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('deep_copy_ledger_canary', test_deep_copy_ledger_canary_exe)

# ============================================================================
# Compound arena lifecycle observability (Issue #583)
# WL_LOG=COMPOUND:5 must emit alloc/freeze/unfreeze tags.
# ============================================================================

test_compound_arena_trace_exe = executable(
  'test_compound_arena_trace',
  files('test_compound_arena_trace.c'),
  arena_src,
  thread_src,
  files(
    '../wirelog/util/log.c',
    '../wirelog/util/log_emit.c',
  ),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep, math_dep],
)

test('compound_arena_trace', test_compound_arena_trace_exe, suite: 'log')

# ============================================================================
# Differential arrangement deep-copy + inline compound visibility (Issue #532 Task 4)
# ============================================================================

test_diff_arrangement_inline_shadow_exe = executable(
  'test_diff_arrangement_inline_shadow',
  files('test_diff_arrangement_inline_shadow.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('diff_arrangement_inline_shadow', test_diff_arrangement_inline_shadow_exe, timeout: 60)

# ============================================================================
# K-Fusion Correctness Tests (Issue #534 Task 5)
# Verifies K=1/K=2/K=4/K=8 byte-for-byte output equivalence via fingerprint
# ============================================================================

test_k_fusion_correctness_exe = executable(
  'test_k_fusion_correctness',
  files('test_k_fusion_correctness.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('k_fusion_correctness', test_k_fusion_correctness_exe, timeout: 60)

# ============================================================================
# Nonrecursive multi-worker authorization result checks (Issue #534 Task 5 - Auth Use Case)
# ============================================================================

test_nonrecursive_multiworker_authorization_exe = executable(
  'test_nonrecursive_multiworker_authorization',
  files('test_nonrecursive_multiworker_authorization.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('nonrecursive_multiworker_authorization', test_nonrecursive_multiworker_authorization_exe, timeout: 60)

# ============================================================================
# TSan stress: concurrent readers over nested inline compound (Issue #534 Task 3)
# K=4 workers x 10k iterations over scope(metadata(t,ts,loc,risk)) inline/4.
# + 100 insert/delete lifecycle cycles with K=4 concurrent readers per epoch.
# TSan clean == 0 data races on inline column buffers.
# ============================================================================

test_inline_concurrent_read_exe = executable(
  'test_inline_concurrent_read',
  files('test_inline_concurrent_read.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('inline_concurrent_read', test_inline_concurrent_read_exe,
     suite: 'tsan',
     timeout: 180)

# ============================================================================
# ASan stress: K=4 workers, nested inline + side-relation arena GC (Issue #534 Task 4)
# K=4 independent workers x 2500 cycles: arena alloc/retain/gc + inline store/retrieve.
# + arena freeze/unfreeze correctness under the concurrent reader epoch model.
# ASan clean == 0 leaks, 0 use-after-free.
# ============================================================================

test_e2e_asan_side_relation_nested_exe = executable(
  'test_e2e_asan_side_relation_nested',
  files('test_e2e_asan_side_relation_nested.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('e2e_asan_side_relation_nested', test_e2e_asan_side_relation_nested_exe,
     suite: 'asan',
     timeout: 120)

# ============================================================================
# Per-Worker Session State (Issue #315)
# ============================================================================

test_worker_session_exe = executable(
  'test_worker_session',
  files('test_worker_session.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('worker_session', test_worker_session_exe)

# ============================================================================
# Worker Arena Borrow (Issue #579 / R-5)
# ============================================================================

test_worker_arena_borrow_exe = executable(
  'test_worker_arena_borrow',
  files('test_worker_arena_borrow.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('worker_arena_borrow', test_worker_arena_borrow_exe)

# ============================================================================
# Exchange Operator (Issue #316)
# ============================================================================

test_td_exchange_exe = executable(
  'test_td_exchange',
  files('test_td_exchange.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('td_exchange', test_td_exchange_exe)

# ============================================================================
# Distributed Stratum Evaluator Non-Recursive Path (Issue #318)

test_tdd_nonrecursive_exe = executable(
  'test_tdd_nonrecursive',
  files('test_tdd_nonrecursive.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_nonrecursive', test_tdd_nonrecursive_exe)
foreach mode : ['step-slices', 'cap', 'limit', 'per-join-limit']
  output_limit = mode == 'limit' ? '24' : '0'
  if mode == 'per-join-limit'
    output_limit = '6'
  endif
  test('tdd_nonrecursive_' + mode, test_tdd_nonrecursive_exe,
       args: ['--' + mode],
       env: ['WIRELOG_TDD_MIN_ROWS_PER_WORKER=1',
             'WIRELOG_NONREC_TDD_MIN_ROWS_PER_WORKER=' + (mode == 'cap' ? '1' : '32768'),
             'WIRELOG_TDD_MAX_ACTIVE_WORKERS=' + (mode == 'cap' ? '1' : '4'),
             'WIRELOG_JOIN_OUTPUT_LIMIT=' + output_limit])
endforeach


# #1572 moved this target onto testlib_prod because it needed no per-target
# macros.  The BDX seed fault injectors are compiled into eval.c behind
# -DWL_TEST_BDX_SEED, so this target is no longer one of the "equivalent"
# ones: linking the shared library would leave every hook undefined.  The
# sources come back, as they do for the other hook-bearing targets.
test_tdd_recursive_exe = executable(
  'test_tdd_recursive',
  files('test_tdd_recursive.c'),
  backend_src,
  parser_src,
  ir_src,
  optimizer_src,
  arena_src,
  io_src,
  thread_src,
  workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  # --wrap is GNU ld only, so the allocation-failure sweep is Linux-only and
  # its define travels with it; test_bdx_seed_allocation_failure_is_atomic has
  # an #else branch for the platforms that do not get it.  WL_TEST_TDD_MERGE
  # and WL_TEST_TDD_RESET_RESTORE gate plain-C fault injectors with no linker
  # dependency, so they are defined on every platform; those sources compile
  # into this executable directly and never into libwirelog.
  c_args: host_machine.system() == 'linux'
    ? ['-DWL_TEST_BDX_SEED=1', '-DWL_TEST_TDD_MERGE=1',
       '-DWL_TEST_TDD_RESET_RESTORE=1', '-DWL_TEST_OWNER_PUBLICATION=1',
       '-DWL_TEST_ALLOC_WRAP=1']
    : ['-DWL_TEST_BDX_SEED=1', '-DWL_TEST_TDD_MERGE=1',
       '-DWL_TEST_TDD_RESET_RESTORE=1', '-DWL_TEST_OWNER_PUBLICATION=1'],
  link_args: host_machine.system() == 'linux'
    ? ['-Wl,--wrap=malloc', '-Wl,--wrap=calloc', '-Wl,--wrap=realloc'] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
)

test('tdd_recursive', test_tdd_recursive_exe)

# ============================================================================
# TDD Exchange Operator Integration (Issue #318 Phase 3)
# ============================================================================

test_tdd_exchange_exe = executable(
  'test_tdd_exchange',
  files('test_tdd_exchange.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_exchange', test_tdd_exchange_exe)

test_tdd_convergence_exe = executable(
  'test_tdd_convergence',
  files('test_tdd_convergence.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_convergence', test_tdd_convergence_exe)

# ============================================================================
# TDD Integration Tests (Issue #321)
# ============================================================================

test_tdd_integration_exe = executable(
  'test_tdd_integration',
  files('test_tdd_integration.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_integration', test_tdd_integration_exe)

# ============================================================================
# Per-Worker Frontier Progress Protocol (Issue #317)
# ============================================================================

test_frontier_progress_exe = executable(
  'test_frontier_progress',
  files('test_frontier_progress.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('frontier_progress', test_frontier_progress_exe)

# ============================================================================
# Multiworker Integration Tests (Issue #321)
# ============================================================================

test_td_multiworker_exe = executable(
  'test_td_multiworker',
  files('test_td_multiworker.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('td_multiworker', test_td_multiworker_exe)

# ============================================================================
# TDD Multi-Worker Regression Tests (Issue #404)
# ============================================================================

test_tdd_multiworker_exe = executable(
  'test_tdd_multiworker',
  files('test_tdd_multiworker.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_multiworker', test_tdd_multiworker_exe)

test_tdd_sorted_merge_atomic_exe = executable(
  'test_tdd_sorted_merge_atomic',
  files('test_tdd_sorted_merge_atomic.c', '../wirelog/columnar/eval.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: host_machine.system() == 'linux' ? [testlib_prod_no_lto] : [testlib_prod],
  c_args: ['-DWL_TEST_TDD_SORTED_MERGE_HOOK'],
  link_args: host_machine.system() == 'linux'
    ? ['-Wl,--wrap=calloc', '-Wl,--wrap=malloc'] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
)

test('tdd_sorted_merge_atomic', test_tdd_sorted_merge_atomic_exe)

test_relation_append_exe = executable(
  'test_relation_append',
  files('test_relation_append.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('relation_append', test_relation_append_exe)

test_memory_admission_relation_exe = executable(
  'test_memory_admission_relation',
  files('test_memory_admission_relation.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_TEST_RELATION_RESIZE_HOOK=1',
           '-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)

test('memory_admission_relation', test_memory_admission_relation_exe,
     suite: 'unit')

test_memory_admission_join_exe = executable(
  'test_memory_admission_join',
  files('test_memory_admission_join.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_TEST_RELATION_RESIZE_HOOK=1',
           '-DWL_TEST_JOIN_CACHE_HOOK=1'],
  link_with: [testlib_prod],
)

test('memory_admission_join', test_memory_admission_join_exe,
     suite: 'unit')

test_tdd_decision_stats_exe = executable(
  'test_tdd_decision_stats',
  files('test_tdd_decision_stats.c'),
  backend_src,
  parser_src,
  ir_src,
  optimizer_src,
  arena_src,
  io_src,
  thread_src,
  workqueue_src,
  c_args: ['-DWL_COLUMNAR_EVAL_TEST_SUBMISSION'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

# The sanitizer matrix on ARM is substantially slower for the worker and
# exchange stress cases than the default Meson 30-second test timeout.
test('tdd_decision_stats', test_tdd_decision_stats_exe, timeout: 300)

test_tdd_decision_stats_seq_exe = executable(
  'test_tdd_decision_stats_nofusion',
  files('test_tdd_decision_stats.c'),
  backend_src, parser_src, ir_src, optimizer_src, arena_src,
  io_src, thread_src, workqueue_src,
  c_args: ['-DENABLE_K_FUSION=0', '-DWL_COLUMNAR_EVAL_TEST_SUBMISSION'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)
test('tdd_decision_stats_nofusion', test_tdd_decision_stats_seq_exe, timeout: 300)


# Actual W>1 TDD dispatch plus inline compound logical-output and
# insert/remove/reinsert lifecycle coverage (Issue #1396 unit 2).
test_tdd_inline_workers_exe = executable(
  'test_tdd_inline_workers',
  files('test_tdd_inline_workers.c'),
  backend_src,
  parser_src,
  ir_src,
  optimizer_src,
  arena_src,
  io_src,
  thread_src,
  workqueue_src,
  c_args: ['-DWL_COLUMNAR_EVAL_TEST_SUBMISSION',
           '-DWL_COLUMNAR_EVAL_TEST_OWNER_LIFETIME'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)
test('tdd_inline_workers', test_tdd_inline_workers_exe, timeout: 300)

test('mem_report_contract_selftest', bench_flowlog_json_py3,
     args: [files('test_mem_report_contract_selftest.py')[0]],
     suite: 'bench')
# Two binaries, each run sequentially with WL_MEM_REPORT off and on.
# Allow all four 300-second child budgets plus 60 seconds for the wrapper.
test('mem_report_contract', bench_flowlog_json_py3,
     args: [files('test_mem_report_contract.py')[0],
            test_tdd_decision_stats_exe.full_path(),
            test_tdd_decision_stats_seq_exe.full_path()],
     depends: [test_tdd_decision_stats_exe, test_tdd_decision_stats_seq_exe],
     suite: 'bench',
     timeout: 1260)

# Issue #1380: memory ledger coverage, WL_MEM_REPORT result identity and
# fixture baseline emission.  Built for both fusion configurations because
# the join/arrangement paths differ between them.
foreach configuration : ['default', 'nofusion']
  mem_instr_args = configuration == 'nofusion' ? ['-DENABLE_K_FUSION=0'] : []
  mem_instr_exe = executable(
    'test_mem_instrumentation_' + configuration,
    files('test_mem_instrumentation.c'),
    backend_src, parser_src, ir_src, optimizer_src, arena_src,
    io_src, thread_src, workqueue_src,
    c_args: mem_instr_args,
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  )
  test('mem_instrumentation_' + configuration, mem_instr_exe, timeout: 300)
endforeach
test('tdd_execution_audit', bench_flowlog_json_py3,
     args: [files('test_tdd_execution_audit.py')[0],
            '--runtime-bin', test_tdd_decision_stats_exe.full_path(),
            '--runtime-bin', test_tdd_decision_stats_seq_exe.full_path()],
     depends: [test_tdd_decision_stats_exe, test_tdd_decision_stats_seq_exe],
     suite: 'bench',
     timeout: 90)

test('flowlog_portfolio_result_validation', bench_flowlog_json_py3,
     args: [files('test_flowlog_portfolio.py')[0]],
     suite: 'bench',
     timeout: 30)

test_tdd_single_key_owner_exe = executable(
  'test_tdd_single_key_owner',
  files('test_tdd_single_key_owner.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('tdd_single_key_owner', test_tdd_single_key_owner_exe)

test_constant_filter_pushdown_exe = executable(
  'test_constant_filter_pushdown',
  files('test_constant_filter_pushdown.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('constant_filter_pushdown', test_constant_filter_pushdown_exe)

# ============================================================================
# Safe Worker Scaling Tests (Issue #409)
# ============================================================================

test_safe_worker_scaling_exe = executable(
  'test_safe_worker_scaling',
  files('test_safe_worker_scaling.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('safe_worker_scaling', test_safe_worker_scaling_exe)

test_workers_as_cap_exe = executable(
  'test_workers_as_cap',
  files('test_workers_as_cap.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('workers_as_cap', test_workers_as_cap_exe)

test_columnar_teardown_exe = executable(
  'test_columnar_teardown',
  files('test_columnar_teardown.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('columnar_teardown', test_columnar_teardown_exe,
     suite: 'unit', timeout: 60)

# ============================================================================
# Queue Transport Equivalence and Stress Tests (Issue #410)
# ============================================================================

test_queue_transport_exe = executable(
  'test_queue_transport',
  files('test_queue_transport.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('queue_transport', test_queue_transport_exe)

# ============================================================================
# DOOP Multi-Worker Stability Tests (Issue #416)
# ============================================================================

# Issue #958: the intern table is shared by every parallel worker.  The
# K-fusion path (recursive rule, 4 IDB body atoms, cat() in the head) is
# the cheapest way to reach it -- no row-count gate, 30 facts suffice.
test_intern_parallel_determinism_exe = executable(
  'test_intern_parallel_determinism',
  files('test_intern_parallel_determinism.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('intern_parallel_determinism', test_intern_parallel_determinism_exe)

test_doop_multiworker_exe = executable(
  'test_doop_multiworker',
  files('test_doop_multiworker.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('doop_multiworker', test_doop_multiworker_exe,
  env: ['DOOP_DATA_DIR=' + meson.project_source_root() / 'bench/data/doop'],
)

# ============================================================================
# String Operations Tests (Issue #143)
# ============================================================================

test_string_ops_exe = executable(
  'test_string_ops',
  files('test_string_ops.c'),
  intern_src,
  string_ops_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('string_ops', test_string_ops_exe)

test_string_parser_exe = executable(
  'test_string_parser',
  files('test_string_parser.c'),
  parser_src,
  ir_src,
  optimizer_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
)

test('string_parser', test_string_parser_exe)

test_string_eval_exe = executable(
  'test_string_eval',
  files('test_string_eval.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('string_eval', test_string_eval_exe)

test_idb_placeholder_types_exe = executable(
  'test_idb_placeholder_types',
  files('test_idb_placeholder_types.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('idb_placeholder_types', test_idb_placeholder_types_exe, timeout: 120)

test_wirelog_easy_exe = executable(
  'test_wirelog_easy',
  files('test_wirelog_easy.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  '../wirelog/wirelog-easy.c',
  '../wirelog/api_facade.c',
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

test('wirelog_easy', test_wirelog_easy_exe)

# Issue #718: inline .dl static-fact materialization regression.
test_wirelog_easy_inline_facts_exe = executable(
  'test_wirelog_easy_inline_facts',
  files('test_wirelog_easy_inline_facts.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('wirelog_easy_inline_facts', test_wirelog_easy_inline_facts_exe)

test_host_insert_width_exe = executable(
  'test_host_insert_width',
  files('test_host_insert_width.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('host_insert_width', test_host_insert_width_exe)

# Issue #717 / #703: behavioral-parity test for the advanced session API.
test_wirelog_advanced_exe = executable(
  'test_wirelog_advanced',
  files('test_wirelog_advanced.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  '../wirelog/wirelog-easy.c',
  '../wirelog/api_facade.c',
  '../wirelog/wirelog_advanced.c',
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

test('wirelog_advanced', test_wirelog_advanced_exe)

# Issue #2324: symbol guards derived from int64 side-compound lanes.
test_session_window_guard_reuse_exe = executable(
  'test_session_window_guard_reuse', files('test_session_window_guard_reuse.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  link_with: wirelog_lib,
)
test('session_window_guard_reuse', test_session_window_guard_reuse_exe,
  suite: ['unit', 'tsan'])

# Issue #2321: non-evaluating host source inspection.
test_source_inspection_exe = executable(
  'test_source_inspection',
  files('test_source_inspection.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  '../wirelog/wirelog-easy.c',
  '../wirelog/api_facade.c',
  '../wirelog/wirelog_advanced.c',
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

test('source_inspection', test_source_inspection_exe)

# #2487: bounded host source-row visit, its endings, refusals and the
# re-entry guard.
test_source_visit_exe = executable(
  'test_source_visit',
  files('test_source_visit.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  '../wirelog/wirelog-easy.c',
  '../wirelog/api_facade.c',
  '../wirelog/wirelog_advanced.c',
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

test('source_visit', test_source_visit_exe,
  env: ['WIRELOG_TDD_MIN_ROWS_PER_WORKER=1'])

test_easy_source_inspection_exe = executable(
  'test_easy_source_inspection',
  files('test_easy_source_inspection.c'),
  parser_src,
  ir_src,
  optimizer_src,
  backend_src,
  io_src,
  arena_src,
  thread_src,
  workqueue_src,
  '../wirelog/wirelog-easy.c',
  '../wirelog/api_facade.c',
  '../wirelog/wirelog_advanced.c',
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

# glibc's tcache counts cached free chunks as in use, which would hide a small
# allocation from the query-heap measurement; meson runs with it disabled.
test('easy_source_inspection', test_easy_source_inspection_exe,
  env: ['GLIBC_TUNABLES=glibc.malloc.tcache_count=0'])

# Installed-header host contract exercised against the production library.
test_wirelog_advanced_spill_exe = executable(
  'test_wirelog_advanced_spill', files('test_wirelog_advanced_spill.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  link_with: wirelog_lib,
)
test('wirelog_advanced_spill', test_wirelog_advanced_spill_exe,
  suite: ['unit', 'tsan'], timeout: 120)

test_public_symbol_text_exe = executable(
  'test_public_symbol_text', files('test_public_symbol_text.c'),
  include_directories: [wirelog_inc],
  link_with: wirelog_lib,
)
test('public_symbol_text', test_public_symbol_text_exe,
  suite: ['unit', 'abi'])
# #2287: the spill fixtures must not inherit the bounded join knob.
test('wirelog_advanced_spill_join_batch_env', test_wirelog_advanced_spill_exe,
  env: ['WIRELOG_JOIN_BATCH_BYTES=224'],
  suite: ['unit'], timeout: 120)

# #2318: keep each 320 MiB causal workload out of the duplicated regular/env
# runs. MSVC hit their 120s ceiling; public spill also approached it (115/116s).
# 300s is scoped I/O headroom, not a measured Windows completion time.
# Serial execution avoids competing spill I/O; all cases remain in default/TSan.
foreach workload : ['join', 'aggregate', 'composite']
  test('wirelog_advanced_spill_budget_' + workload, test_wirelog_advanced_spill_exe,
    args: ['--budget-' + workload], env: ['WIRELOG_JOIN_BATCH_BYTES=224'],
    suite: ['unit', 'tsan', 'spill_budget'], timeout: 300, is_parallel: false)
endforeach
# Large JOIN-result floor experiment, separate from repeated regular/env runs.
test('wirelog_advanced_spill_budget_join_aggregate', test_wirelog_advanced_spill_exe,
  args: ['--budget-join-aggregate'], env: ['WIRELOG_JOIN_BATCH_BYTES=224'],
  suite: ['unit', 'tsan', 'spill_budget'], timeout: 300, is_parallel: false)



# Issue #841: umbrella public API symbols are real linkable/runtime
# entry points, not only header declarations.
test_wirelog_public_api_exe = executable(
  'test_wirelog_public_api',
  files('test_wirelog_public_api.c'),
  c_args: [
    '-DWL_TEST_EXPECT_EMBEDDED=' + (is_embedded ? '1' : '0'),
    '-DWL_TEST_EXPECT_IPC=' + (ipc_option == 'enabled' ? '1' : '0'),
  ],
  include_directories: [wirelog_inc, wirelog_src_inc],
  link_with: wirelog_lib,
)

test('wirelog_public_api', test_wirelog_public_api_exe)

if host_machine.system() == 'linux'
  # Compile the library sources into the test itself instead of linking
  # libwirelog_static.a.  Under the project default b_lto=true that archive
  # holds LLVM bitcode when the compiler is clang, and this target is
  # b_lto=false (the portable guarantee that --wrap interposition is applied,
  # see test_jpp above), so a plain non-LTO clang link cannot read it:
  # "libwirelog_static.a: error adding symbols: file format not recognized".
  # gcc only survived because its driver always loads the LTO plugin.  Same
  # pattern as test_program_oom / test_plan_gen_oom.
  test_wirelog_result_oom_exe = executable(
    'test_wirelog_result_oom',
    files('test_wirelog_result_oom.c'),
    wirelog_sources,
    config_h_file,
    include_directories: [wirelog_inc, wirelog_src_inc],
    c_args: ['-DWIRELOG_BUILDING'],
    dependencies: [threads_dep, zlib_dep, nanoarrow_dep, xxhash_dep,
                    mbedtls_dep, math_dep],
    link_args: ['-Wl,--wrap=malloc', '-Wl,--wrap=calloc',
                '-Wl,--wrap=realloc',
                '-Wl,--wrap=wl_columnar_memory_reserve_checked'],
    override_options: ['b_lto=false'],
  )
  test('wirelog_result_oom', test_wirelog_result_oom_exe, suite: 'unit')
endif

# ============================================================================
# Baseline .input Fixture Snapshot Tests (Issue #448)
# ============================================================================

baseline_py3 = find_program('python3', 'python', required: true)
baseline_diff_script = files('golden_diff_baseline.py')
baseline_fixture_dir = meson.project_source_root() / 'tests/fixtures/baseline_input'
baseline_snapshot_dir = meson.project_source_root() / 'tests/baseline_snapshots'

# Issue #464: CLI-dependent tests skip on Android (wirelog_cli is not
# built when -Dandroid=true; see meson.build CLI Driver section).  The
# guard mirrors the cli executable() guard in the project meson.build.
if not is_android
  test('baseline_int_edges',
    baseline_py3,
    args: [
      baseline_diff_script[0],
      wirelog_cli.full_path(),
      baseline_fixture_dir / 'int_edges.dl',
      baseline_snapshot_dir / 'int_edges_stdout.txt',
    ],
    depends: wirelog_cli,
    workdir: baseline_fixture_dir,
    suite: 'baseline', timeout: 120,
  )

  test('baseline_sym_family',
    baseline_py3,
    args: [
      baseline_diff_script[0],
      wirelog_cli.full_path(),
      baseline_fixture_dir / 'sym_family.dl',
      baseline_snapshot_dir / 'sym_family_stdout.txt',
    ],
    depends: wirelog_cli,
    workdir: baseline_fixture_dir,
    suite: 'baseline', timeout: 120,
  )

  test('baseline_tab_nodes',
    baseline_py3,
    args: [
      baseline_diff_script[0],
      wirelog_cli.full_path(),
      baseline_fixture_dir / 'tab_nodes.dl',
      baseline_snapshot_dir / 'tab_nodes_stdout.txt',
    ],
    depends: wirelog_cli,
    workdir: baseline_fixture_dir,
    suite: 'baseline', timeout: 120,
  )

  # ============================================================================
  # CLI Version / Help Surface Test (Issue #801)
  # Reuses baseline_py3 (already resolved above) to invoke the executable.
  # ============================================================================

  test('cli_parse_diagnostics',
    baseline_py3,
    args: [
      files('test_cli_parse_diagnostics.py')[0],
      wirelog_cli.full_path(),
    ],
    depends: wirelog_cli,
    suite: 'cli', timeout: 120,
  )

  test('string_compare_ops',
    baseline_py3,
    args: [
      files('test_string_compare_ops.py')[0],
      wirelog_cli.full_path(),
    ],
    depends: wirelog_cli,
    suite: 'cli', timeout: 120,
  )

  test('inline_slot_types',
    baseline_py3,
    args: [
      files('test_inline_slot_types.py')[0],
      wirelog_cli.full_path(),
    ],
    depends: wirelog_cli,
    suite: 'cli', timeout: 120,
  )

  test('fact_literal_lanes',
    baseline_py3,
    args: [
      files('test_fact_literal_lanes.py')[0],
      wirelog_cli.full_path(),
    ],
    depends: wirelog_cli,
    suite: 'cli', timeout: 120,
  )

  test('cli_version',
    baseline_py3,
    args: [
      files('test_cli_version.py')[0],
      wirelog_cli.full_path(),
      meson.project_version(),
    ],
    depends: wirelog_cli,
    suite: 'cli', timeout: 120,
  )
endif

# ============================================================================
# I/O Adapter Registry Tests (#450)
# ============================================================================

test_io_adapter_exe = executable(
  'test_io_adapter',
  files('test_io_adapter.c', '../wirelog/io/io_adapter.c', '../wirelog/io/csv_adapter.c', '../wirelog/io/csv_reader.c', '../wirelog/columnar/memory_governor.c', '../wirelog/evaluation_control.c', '../wirelog/io/io_ctx.c', '../wirelog/intern.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING'],
  dependencies: [threads_dep],
  install: false,
)
test('io_adapter', test_io_adapter_exe)

# Scalar addon registry ABI/lifecycle core (Issue #1245, first atomic unit).
test_extension_registry_exe = executable(
  'test_extension_registry',
  files('test_extension_registry.c', '../wirelog/extension_registry.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING'],
  dependencies: [threads_dep],
  install: false,
)
test('extension_registry', test_extension_registry_exe)

# Session-owned extension snapshot lifetime (Issue #1250 atomic unit).
test_session_extension_snapshot_exe = executable(
  'test_session_extension_snapshot',
  files('test_session_extension_snapshot.c',
        '../wirelog/session.c', '../wirelog/session_delta_callback.c',
        '../wirelog/evaluation_control.c', '../wirelog/extension_registry.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING'],
  dependencies: [threads_dep],
  install: false,
)
test('session_extension_snapshot', test_session_extension_snapshot_exe)

# Internal session creation options remain outside the installed API.  The
# fake backend verifies options dispatch without requiring a Windows host.
test_session_options_exe = executable(
  'test_session_options',
  files('test_session_options.c', '../wirelog/session.c',
        '../wirelog/session_delta_callback.c', '../wirelog/evaluation_control.c',
        '../wirelog/extension_registry.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING'],
  dependencies: [threads_dep],
  install: false,
)
test('session_options', test_session_options_exe)

# Internal operation admission closes synchronously around backend teardown.
test_session_admission_exe = executable(
  'test_session_admission',
  files('test_session_admission.c', '../wirelog/session.c',
        '../wirelog/session_delta_callback.c', '../wirelog/evaluation_control.c',
        '../wirelog/extension_registry.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING', '-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [threads_dep],
  install: false,
)
test('session_admission', test_session_admission_exe,
     suite: 'unit', timeout: 60)

if host_machine.system() == 'darwin'
  test_thread_mach_before_exe = executable(
    'test_thread_mach_before',
    files('test_thread_mach_before.c'),
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [threads_dep],
    install: false,
  )
  test('thread_mach_before', test_thread_mach_before_exe)

  test_thread_mach_after_exe = executable(
    'test_thread_mach_after',
    files('test_thread_mach_after.c'),
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [threads_dep],
    install: false,
  )
  test('thread_mach_after', test_thread_mach_after_exe)
endif

test_extension_filter_exe = executable(
  'test_extension_filter',
  files('test_extension_filter.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('extension_filter', test_extension_filter_exe)

# Issue #1986: pin how often a value-position scalar @call runs, so a change
# to the invocation contract in docs/SEMANTICS.md is deliberate, not silent.
test_extension_replay_exe = executable(
  'test_extension_replay',
  files('test_extension_replay.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('extension_replay', test_extension_replay_exe)

# Issue #1994: a session stepped without a delta callback must hold exactly
# the current model -- no copy per step, no residue after a retraction.
test_easy_plain_step_exe = executable(
  'test_easy_plain_step',
  files('test_easy_plain_step.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_plain_step', test_easy_plain_step_exe)

test_easy_delta_head_input_exe = executable(
  'test_easy_delta_head_input',
  files('test_easy_delta_head_input.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_delta_head_input', test_easy_delta_head_input_exe)

test_easy_head_input_set_exe = executable(
  'test_easy_head_input_set',
  files('test_easy_head_input_set.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_head_input_set', test_easy_head_input_set_exe)

test_delta_nullary_retract_exe = executable(
  'test_delta_nullary_retract',
  files('test_delta_nullary_retract.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
)

test('delta_nullary_retract', test_delta_nullary_retract_exe)

test_easy_callback_snapshot_exe = executable(
  'test_easy_callback_snapshot',
  files('test_easy_callback_snapshot.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_callback_snapshot', test_easy_callback_snapshot_exe)

# #2487: a refused delta callback registration is reported and changes
# nothing, in both facades.
test_delta_cb_refusal_exe = executable(
  'test_delta_cb_refusal',
  files('test_delta_cb_refusal.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('delta_cb_refusal', test_delta_cb_refusal_exe)

test_easy_callback_cleared_exe = executable(
  'test_easy_callback_cleared',
  files('test_easy_callback_cleared.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_callback_cleared', test_easy_callback_cleared_exe)

test_easy_recursive_seed_workers_exe = executable(
  'test_easy_recursive_seed_workers',
  files('test_easy_recursive_seed_workers.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_recursive_seed_workers', test_easy_recursive_seed_workers_exe)

test_easy_nullary_fact_exe = executable(
  'test_easy_nullary_fact',
  files('test_easy_nullary_fact.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_nullary_fact', test_easy_nullary_fact_exe)

test_colname_vars_exe = executable(
  'test_colname_vars',
  files('test_colname_vars.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('colname_vars', test_colname_vars_exe)

# Compiled with the library sources: the TDD decision stats it reads are
# hidden in libwirelog.
test_aggregate_key_expr_exe = executable(
  'test_aggregate_key_expr',
  files('test_aggregate_key_expr.c'),
  backend_src,
  parser_src,
  ir_src,
  optimizer_src,
  arena_src,
  io_src,
  thread_src,
  workqueue_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)

test('aggregate_key_expr', test_aggregate_key_expr_exe, timeout: 300)

test_easy_nullary_remove_exe = executable(
  'test_easy_nullary_remove',
  files('test_easy_nullary_remove.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_nullary_remove', test_easy_nullary_remove_exe)

test_easy_head_insert_first_exe = executable(
  'test_easy_head_insert_first',
  files('test_easy_head_insert_first.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('easy_head_insert_first', test_easy_head_insert_first_exe)

# ============================================================================
# I/O Context Accessor Tests (#452)
# ============================================================================

test_io_ctx_exe = executable(
  'test_io_ctx',
  files('test_io_ctx.c', '../wirelog/io/io_ctx.c'),
  intern_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING'],
  dependencies: [threads_dep],
  install: false,
)
test('io_ctx', test_io_ctx_exe)

# ============================================================================
# I/O Dispatch Tests (#457)
# ============================================================================

test_io_dispatch_exe = executable(
  'test_io_dispatch',
  files('test_io_dispatch.c'),
  parser_src,
  ir_src,
  io_src,
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING', '-DTEST_DISPATCH_PRESENT'],
  dependencies: [threads_dep],
  install: false,
)
test('io_dispatch', test_io_dispatch_exe)

# ============================================================================
# .input CSV Arity Validation Tests (#977)
# Drives the full pipeline (parse -> plan -> load .input -> evaluate) so the
# columnar insert path sees the loaded rows; a width mismatch between the CSV
# and the .decl must fail the load instead of re-striding (or over-reading).
# ============================================================================

test_input_arity_exe = executable(
  'test_input_arity',
  files('test_input_arity.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  install: false,
  link_with: [testlib_prod],
)
test('input_arity', test_input_arity_exe)

# ============================================================================
# CLI physical column rendering (#1036)
# ============================================================================
test_cli_physical_columns_exe = executable(
  'test_cli_physical_columns',
  files('test_cli_physical_columns.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  install: false,
  link_with: [testlib_prod],
)
test('cli_physical_columns', test_cli_physical_columns_exe)

# ============================================================================
# CSV Reader Line/Field Limit Tests (#953)
# The reader used to pull lines through a fixed 4096-byte fgets buffer, so a
# longer physical line was delivered in chunks and every chunk became its own
# tuple -- truncation that fabricated rows.  #977's width check cannot cover
# the class because the reader never assembles the whole line.  Drives the
# full pipeline, plus one direct wl_csv_parse_line_ex() case for the field
# buffer that is only reachable off the file path, and a >256-column case
# pinning that #997's row-write capacity bound survives the rewrite.
# ============================================================================

test_csv_limits_exe = executable(
  'test_csv_limits',
  files('test_csv_limits.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  install: false,
  link_with: [testlib_prod],
)
test('csv_limits', test_csv_limits_exe)

# ============================================================================
# Wide-relation CSV Loading Tests (Issue #997)
# The string-aware CSV parser wrote one int64_t per declared column into a
# fixed row_values[256] frame buffer with no capacity check, so a relation
# with 257+ columns and at least one symbol overflowed the caller's stack.
# Drives the pipeline, wl_csv_read_file_via_ctx(), and the public
# wirelog_load_facts_from_csv() entry an embedder reaches the parser through.
# ============================================================================

test_csv_wide_columns_exe = executable(
  'test_csv_wide_columns',
  files('test_csv_wide_columns.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  install: false,
  link_with: [testlib_prod],
)

# ============================================================================
# Wide-Relation Row Buffer Tests (#1000)
# Every columnar operator copies rows through an int64_t[COL_STACK_MAX]
# buffer but fills it at the relation's width, so relations wider than 32
# columns smash the stack (SIGABRT in release, not just an ASan report).
# One rule shape per operator kind at widths 32 / 33 / 200.
# ============================================================================

test_wide_relation_exe = executable(
  'test_wide_relation',
  files('test_wide_relation.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  install: false,
  link_with: [testlib_prod],
)
test('csv_wide_columns', test_csv_wide_columns_exe)
test('wide_relation', test_wide_relation_exe, timeout: 120)

# ============================================================================
# Concurrent I/O Adapter Registry Stress Test (#459)
# Exercises mutex safety under TSan: concurrent find, register/unregister,
# and mixed readers+writers.  Linux/macOS only (pthreads; skipped on Windows).
# ============================================================================

test_io_adapter_concurrent_exe = executable(
  'test_io_adapter_concurrent',
  files('test_io_adapter_concurrent.c',
        '../wirelog/io/io_adapter.c',
        '../wirelog/io/csv_adapter.c',
        '../wirelog/io/csv_reader.c',
        '../wirelog/columnar/memory_governor.c',
        '../wirelog/evaluation_control.c',
        '../wirelog/io/io_ctx.c',
        '../wirelog/intern.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING'],
  dependencies: [threads_dep],
  install: false,
)
test('io_adapter_concurrent', test_io_adapter_concurrent_exe)

# ============================================================================
# Mock Adapter Error-Path Tests for ASan (#459)
# Exercises NULL inputs, boundary scheme lengths, registry-full, and
# error-string clearing.  ASan catches out-of-bounds writes on scheme copy.
# ============================================================================

test_io_adapter_asan_exe = executable(
  'test_io_adapter_asan',
  files('test_io_adapter_asan.c',
        '../wirelog/io/io_adapter.c',
        '../wirelog/io/csv_adapter.c',
        '../wirelog/io/csv_reader.c',
        '../wirelog/columnar/memory_governor.c',
        '../wirelog/evaluation_control.c',
        '../wirelog/io/io_ctx.c',
        '../wirelog/intern.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING'],
  dependencies: [threads_dep],
  install: false,
)
test('io_adapter_asan', test_io_adapter_asan_exe)

# ======================================================================
# Plugin loader tests (Issue #461)
# Only built when io_plugin_dlopen is enabled and not on Windows
# ======================================================================
if io_plugin_dlopen_option == 'enabled' and not is_windows

  # Mock plugin shared library (valid adapter)
  mock_plugin_lib = shared_library(
    'mock_plugin_adapter',
    files('mock_plugin_adapter.c'),
    include_directories: [wirelog_inc, wirelog_src_inc],
    install: false,
  )

  # Mock plugin shared library (ABI mismatch — always returns NULL)
  mock_plugin_bad_abi_lib = shared_library(
    'mock_plugin_adapter_bad_abi',
    files('mock_plugin_adapter_bad_abi.c'),
    include_directories: [wirelog_inc, wirelog_src_inc],
    install: false,
  )

  _dl_test_dep = cc.find_library('dl', required: false)
  test_plugin_loader_exe = executable(
    'test_plugin_loader',
    files('test_plugin_loader.c',
          '../wirelog/cli/plugin_loader.c',
          '../wirelog/io/io_adapter.c',
          '../wirelog/io/csv_adapter.c',
          '../wirelog/io/csv_reader.c',
          '../wirelog/columnar/memory_governor.c',
          '../wirelog/evaluation_control.c',
          '../wirelog/io/io_ctx.c',
          '../wirelog/intern.c'),
    thread_src,
    include_directories: [wirelog_inc, wirelog_src_inc],
    c_args: ['-DWIRELOG_BUILDING', '-DWL_HAVE_PLUGIN_LOADER'],
    dependencies: [threads_dep] + (_dl_test_dep.found() ? [_dl_test_dep] : []),
    install: false,
  )
  test('plugin_loader', test_plugin_loader_exe,
    args: [mock_plugin_lib.full_path(), mock_plugin_bad_abi_lib.full_path()],
    depends: [mock_plugin_lib, mock_plugin_bad_abi_lib],
  )

endif

# ======================================================================
# bench_compound smoke test (Issue #536 TDD red step)
# Execs bench/bench_compound --mode parser --iters 10 and asserts
# stdout contains p50=, p95=, p99=.  bench_compound_exe is defined in
# bench/meson.build (processed before this subdir); depends: ensures
# the binary is built before the test runs.
# ======================================================================

test_bench_compound_smoke_exe = executable(
  'test_bench_compound_smoke',
  files('test_bench_compound.c'),
  include_directories: [],
  install: false,
)

# bench_compound_exe is defined in bench/meson.build (processed before
# this subdir).  depends: ensures the binary is built before the test runs;
# args: passes the absolute path so the test does not rely on CWD.
test('bench_compound_smoke', test_bench_compound_smoke_exe,
  args: [bench_compound_exe.full_path()],
  depends: [bench_compound_exe],
  timeout: bench_smoke_timeout,
)

# ======================================================================
# bench_intern smoke test (Issue #1472)
# Execs bench/bench_intern over every scenario with a small put count and
# asserts the metric tokens, a zero governor delta for duplicates, and no
# error token.  bench_intern_exe is defined in bench/meson.build.
# ======================================================================

test_bench_intern_smoke_exe = executable(
  'test_bench_intern_smoke',
  files('test_bench_intern.c'),
  include_directories: [],
  install: false,
)

test('bench_intern_smoke', test_bench_intern_smoke_exe,
  args: [bench_intern_exe.full_path()],
  depends: [bench_intern_exe],
  timeout: bench_smoke_timeout,
)

# Batch-append benchmark smoke (Issue #2036). Timing values are never gated.
test_bench_batch_append_smoke_exe = executable(
  'test_bench_batch_append_smoke',
  files('test_bench_batch_append.c'),
  install: false,
)

test('bench_batch_append_smoke', test_bench_batch_append_smoke_exe,
  args: [bench_batch_append_exe.full_path()],
  depends: [bench_batch_append_exe],
  timeout: bench_smoke_timeout,
)

# GC-only ownership of compound handle IDs during retained cleanup.
test_compound_gc_hold_exe = executable(
  'test_compound_gc_hold',
  files('test_compound_gc_hold.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('compound_gc_hold', test_compound_gc_hold_exe, timeout: 60)

# Whole-session controlled gates and actual admission-key owner/report checks.
# Actual one-relation controlled publication is covered by evaluation_serial.
# evaluation_control.c already comes from testlib_prod.
test_evaluation_attempt_owner_exe = executable(
  'test_evaluation_attempt_owner',
  files('test_evaluation_attempt_owner.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('evaluation_attempt_owner', test_evaluation_attempt_owner_exe)

# Exercise generated INT32 joins with interruption and signed retry. Removing
# declaration evidence must leave plan, observer and report state untouched.
# #2544: a peer thread refuses, cancels and resets around real attempts.
test_evaluation_retry_exe = executable(
  'test_evaluation_retry',
  files('test_evaluation_retry.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('evaluation_retry', test_evaluation_retry_exe, timeout: 60,
  suite: ['unit', 'tsan'])

# Raw evaluating/stable snapshots, lower quiescent reclamation and whole
# controlled snapshot no-side-effect gates. Registrations remain unchanged.
test_evaluation_snapshot_cutoff_exe = executable(
  'test_evaluation_snapshot_cutoff',
  files('test_evaluation_snapshot_cutoff.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)

test('evaluation_snapshot_cutoff', test_evaluation_snapshot_cutoff_exe,
     timeout: 60)

# Internal foundation; cancellation and shared admission use real threads.
test_evaluation_control_exe = executable(
  'test_evaluation_control',
  files('test_evaluation_control.c', '../wirelog/evaluation_control.c'),
  thread_src,
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
  install: false,
)
test('evaluation_control', test_evaluation_control_exe,
     suite: ['unit', 'tsan'], timeout: 60)


# The private financial class has no exported native control/ID. Actual public
# construction/rollback and a live unrelated successor exercise its lifetime.
test_evaluation_source_bank_exe = executable(
  'test_evaluation_source_bank',
  files('test_evaluation_source_bank.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
test('evaluation_source_bank', test_evaluation_source_bank_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# Paired lexical Source financial ownership in actual public OP/CLOSE scopes.
test('evaluation_source_fresh_birth_exhaustion', test_evaluation_source_bank_exe,
     args: ['--fresh-exhaustion'], suite: ['unit', 'tsan'], timeout: 30)

test_evaluation_source_finance_exe = executable(
  'test_evaluation_source_finance',
  files('test_evaluation_source_finance.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
test('evaluation_source_finance', test_evaluation_source_finance_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_session_source_unstarted_exe = executable(
  'test_session_source_unstarted', files('test_session_source_unstarted.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
test('session_source_unstarted', test_session_source_unstarted_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_session_destroy_prepare_exe = executable(
  'test_session_destroy_prepare', files('test_session_destroy_prepare.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
test('session_destroy_prepare', test_session_destroy_prepare_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_session_reset_turnover_exe = executable(
  'test_session_reset_turnover', files('test_session_reset_turnover.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
test('session_reset_turnover', test_session_reset_turnover_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# Genuine generations and condition-variable ordered stale-footer histories.
test_evaluation_attempt_identity_exe = executable(
  'test_evaluation_attempt_identity',
  files('test_evaluation_attempt_identity.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  install: false,
)
test('evaluation_attempt_identity', test_evaluation_attempt_identity_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #1984: recognize explicit multiway input occurrences without changing TDD
# admission. The actual benchmark source prevents a toy-plan-only proof.
tdd_driver_wrap = host_machine.system() == 'linux'
test_tdd_delta_driver_plan_exe = executable(
  'test_tdd_delta_driver_plan',
  files('test_tdd_delta_driver_plan.c'),
  backend_src, parser_src, ir_src, optimizer_src, arena_src,
  io_src, thread_src, workqueue_src,
  c_args: ['-DENABLE_K_FUSION=0'] + (tdd_driver_wrap ? ['-DWL_TEST_ALLOC_WRAP=1'] : []),
  link_args: tdd_driver_wrap ? ['-Wl,--wrap=calloc'] : [],
  override_options: tdd_driver_wrap ? ['b_lto=false'] : [],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)
test('tdd_delta_driver_plan', test_tdd_delta_driver_plan_exe,
     env: ['WIRELOG_TEST_CSPA_PLAN=' + meson.project_source_root() / 'bench/workloads/cspa.dl'])

# #1984: actual operator consumption of occurrence-bound worker inputs.
test_tdd_occurrence_execution_exe = executable(
  'test_tdd_occurrence_execution',
  files('test_tdd_occurrence_execution.c'),
  backend_src, parser_src, ir_src, optimizer_src, arena_src,
  io_src, thread_src, workqueue_src,
  c_args: ['-DENABLE_K_FUSION=0', '-DWL_SESSION_TEST_HOOKS=1'] + (tdd_driver_wrap ? ['-DWL_TEST_ALLOC_WRAP=1'] : []),
  link_args: tdd_driver_wrap ? ['-Wl,--wrap=calloc'] : [],
  override_options: tdd_driver_wrap ? ['b_lto=false'] : [],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
)
test('tdd_occurrence_execution', test_tdd_occurrence_execution_exe,
     env: ['WIRELOG_TEST_CSPA_PLAN=' + meson.project_source_root() / 'bench/workloads/cspa.dl'])

# Hosted heap correctness evidence must contain every required result.
test('required_correctness_contract', py3,
     args: [meson.project_source_root() / 'scripts/ci/test-required-correctness.py',
            test_crdt_perf_gate_exe],
     suite: 'abi', timeout: 60)

# #1821 controlled materialization, internal test hooks only.
test_evaluation_work_exe = executable(
  'test_evaluation_work',
  files('test_evaluation_work.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [testlib_prod_memory_hooks],
)
test('evaluation_work', test_evaluation_work_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #1821: numeric expression preparation, execution and governed disposal.
test_evaluation_numeric_exe = executable(
  'test_evaluation_numeric',
  files('test_evaluation_numeric.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_numeric', test_evaluation_numeric_exe, suite: ['unit', 'tsan'], timeout: 60)

# #1821 fresh controlled scalar relation creation.
test_evaluation_relation_creation_exe = executable(
  'test_evaluation_relation_creation', files('test_evaluation_relation_creation.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_relation_creation', test_evaluation_relation_creation_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #1821 physical-row projection with original attempt and resource authority.
test_evaluation_copy_exe = executable(
  'test_evaluation_copy', files('test_evaluation_copy.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_copy', test_evaluation_copy_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #1821: genuine FIFO numeric FILTER lifetime, budget and semantic witnesses.
# Release-refusal instrumentation comes from the source-unique MEMORY archive;
# defining MEMORY on the test TU alone does not instrument production objects.
test_evaluation_numeric_operators_exe = executable(
  'test_evaluation_numeric_operators',
  files('test_evaluation_numeric_operators.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [testlib_prod_memory_hooks],
)
test('evaluation_numeric_operators', test_evaluation_numeric_operators_exe,
     suite: ['unit', 'tsan'], timeout: 600)


# Controlled ledger publication with real governor/peer composition.
test_evaluation_output_materialization_exe = executable(
  'test_evaluation_output_materialization',
  files('test_evaluation_output_materialization.c',
        '../wirelog/columnar/mem_ledger_publication.c',
        '../wirelog/columnar/mem_ledger.c',
        '../wirelog/columnar/memory_governor.c',
        '../wirelog/evaluation_control.c'),
  thread_src,
  c_args: ['-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_COLUMNAR_MEM_LEDGER_PUBLICATION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
  install: false,
)
test('evaluation_output_materialization', test_evaluation_output_materialization_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# Unfunded description and callback-free one-CAS publication under separate
# finite grants. Existing prepared publication remains an independent target.
test_mem_ledger_description_exe = executable(
  'test_mem_ledger_description',
  files('test_mem_ledger_description.c',
        '../wirelog/columnar/mem_ledger_publication.c',
        '../wirelog/columnar/mem_ledger.c',
        '../wirelog/columnar/memory_governor.c',
        '../wirelog/evaluation_control.c'),
  thread_src,
  c_args: ['-DWL_COLUMNAR_MEM_LEDGER_PUBLICATION_TEST_HOOKS=1', '-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep], install: false,
)
test('mem_ledger_description', test_mem_ledger_description_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# Finite three-event/two-ledger sibling; old max2 target remains unchanged.
test_mem_ledger_transfer_exe = executable(
  'test_mem_ledger_transfer',
  files('test_mem_ledger_transfer.c',
        '../wirelog/columnar/mem_ledger_publication.c',
        '../wirelog/columnar/mem_ledger.c',
        '../wirelog/columnar/memory_governor.c',
        '../wirelog/evaluation_control.c'),
  thread_src,
  c_args: ['-DWL_COLUMNAR_MEM_LEDGER_PUBLICATION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep], install: false,
)
foreach transfer_case : ['domains', 'failures', 'authority']
  test('mem_ledger_transfer_' + transfer_case, test_mem_ledger_transfer_exe,
       args: [transfer_case], suite: ['unit', 'tsan', 'mem_ledger_transfer'], timeout: 60)
endforeach

# Production numeric plan continuation, with a source-unique hook archive.
test_evaluation_numeric_plan_exe = executable(
  'test_evaluation_numeric_plan', files('test_evaluation_numeric_plan.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1',
           '-DWL_COLUMNAR_MEM_LEDGER_PUBLICATION_TEST_HOOKS=1'],
  link_with: [testlib_prod_memory_hooks],
)
# --main runs every test but the prepared-initializer lifecycle group, which
# has its own registration so the K3 provider gate can select it by name.
test('evaluation_numeric_plan', test_evaluation_numeric_plan_exe,
     args: ['--main'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_prepared_lifecycle', test_evaluation_numeric_plan_exe,
     args: ['--prepared-lifecycle'], suite: ['unit', 'tsan'], timeout: 120)

test_evaluation_join_exe = executable(
  'test_evaluation_join', files('test_evaluation_join.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [testlib_prod_memory_hooks],
)
test('evaluation_join', test_evaluation_join_exe,
     suite: ['unit', 'tsan'], timeout: 120)

# Initial scalar sorted-distinct with real separately funded host actions.
test_evaluation_consolidate_exe = executable(
  'test_evaluation_consolidate',
  files('test_evaluation_consolidate.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [testlib_prod_memory_hooks],
)
test('evaluation_consolidate', test_evaluation_consolidate_exe,
     suite: ['unit', 'tsan'], timeout: 600)

# Full backend fixture: retain source-unique production hooks in one archive.
test_evaluation_serial_exe = executable(
  'test_evaluation_serial', files('test_evaluation_serial.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1',
           '-DWL_TEST_LFTJ_ADMISSION_HOOKS=1'],
  link_with: [testlib_prod_memory_hooks],
)
test_evaluation_k3_calls_exe = executable(
  'test_evaluation_k3_calls', files('test_evaluation_k3_calls.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_k3_calls', test_evaluation_k3_calls_exe,
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)

test('evaluation_k3_batch', test_evaluation_k3_calls_exe,
     args: ['--batch'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=64', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)

# Same success histories with counters enabled only around public calls.
test_evaluation_k3_actors_exe = executable(
  'test_evaluation_k3_actors', files('test_evaluation_k3_calls.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_K3_ACTOR_TRACE=1'],
  link_with: [testlib_prod],
)
test('evaluation_k3_actors', test_evaluation_k3_actors_exe,
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_k3_batch_actors', test_evaluation_k3_actors_exe,
     args: ['--batch'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=64', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)

# Keep the ordinary fixture linkable against a hook-free production archive.
# The second build checks exact Original observations across public retries.
test_evaluation_k3_original_exe = executable(
  'test_evaluation_k3_original', files('test_evaluation_k3_calls.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_k3_original', test_evaluation_k3_original_exe,
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)

test('evaluation_k3_batch_original', test_evaluation_k3_original_exe,
     args: ['--batch'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=64', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)

test_evaluation_join_prepared_auto_exe = executable(
  'test_evaluation_join_prepared_auto', files('test_evaluation_join_prepared_auto.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1'],
  link_with: [testlib_prod_memory_hooks],
)
test_evaluation_observer_resources_exe = executable(
  'test_evaluation_observer_resources', files('test_evaluation_observer_resources.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1'],
  link_with: [testlib_prod_memory_hooks],
)
# Partition the independent histories; the complete matrix exceeded 2400 s
# under GCC ThreadSanitizer. Running the executable without an argument still
# exercises every history in its original order.
test('evaluation_observer_resources', test_evaluation_observer_resources_exe,
     args: ['retirement'], suite: ['unit', 'tsan'], timeout: 600)
foreach group : ['producer_retired', 'producer_successor',
                 'producer_default_retired', 'producer_default_successor',
                 'producer_ended', 'producer_retry', 'abort_close']
  test('evaluation_observer_resources_' + group, test_evaluation_observer_resources_exe,
       args: [group], suite: ['unit', 'tsan'], timeout: 600)
endforeach

test('evaluation_join_prepared_auto_domains', test_evaluation_join_prepared_auto_exe,
     args: ['--domains'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)
# The recursive route exceeds the TSan and Windows process watchdogs
# when all independent failure and retry histories run in one process.
foreach group : ['paths', 'payments', 'stages', 'refusals']
  test('evaluation_join_prepared_init_recursive_' + group,
       test_evaluation_join_prepared_auto_exe,
       args: ['--prepared-init-recursive', group],
       env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
       suite: ['unit', 'tsan'], timeout: 120)
endforeach
foreach route : ['default', 'observed', 'snapshot']
  test('evaluation_join_prepared_init_' + route,
       test_evaluation_join_prepared_auto_exe,
       args: ['--prepared-init-' + route],
       env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
       suite: ['unit', 'tsan'], timeout: 120)
endforeach
# A PARKED session parent adopted by a STEP promoted at observed preflight.
test('evaluation_join_prepared_parent_parked',
     test_evaluation_join_prepared_auto_exe,
     args: ['--prepared-parent-parked'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)

# The suite grew with the retained cleanup matrices: 54-90 s under ASan and
# 361 s on the gcc TSan leg of PR run 43579525238 (275 s in run 43565866587),
# timing out at 120 s (ASan clang) and 480 s (TSan clang) on a slow runner.
# The recursive extrema protocol of PR #2477 took it to 111 s on the arm ASan
# leg and past 300 s on a slow x86 ASan runner.
test('evaluation_serial', test_evaluation_serial_exe,
     args: ['--registered'],
     suite: ['unit', 'tsan'], timeout: 600)
test('evaluation_running_numeric_finish', test_evaluation_serial_exe,
     args: ['--running-numeric-finish'], suite: ['unit', 'tsan'])
test('evaluation_observer_error_metadata', test_evaluation_serial_exe,
     args: ['--observer-error-metadata'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_observer_prepare_discard_work', test_evaluation_serial_exe,
     args: ['--observer-prepare-discard-work'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_observer_fallback_close', test_evaluation_serial_exe,
     args: ['--observer-fallback-close'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_successor_reader_release_work', test_evaluation_serial_exe,
     args: ['--successor-reader-release-work'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_successor_reader_acquire_work', test_evaluation_serial_exe,
     args: ['--successor-reader-acquire-work'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 60)
# On Windows the recovery sweep exceeded 60s alongside the batch and
# observer tests (run 51535016285). Keep its watchdog and run it alone.
test('evaluation_prepared_close_validation', test_evaluation_serial_exe,
     args: ['--staging-native-recovery'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     is_parallel: host_machine.system() != 'windows',
     suite: ['unit', 'tsan'], timeout: 60)
# Give the cancellation and work-limit cases at each frontier phase a bounded
# TSan budget. Append the other parts to preserve the older shard assignments.
test('evaluation_frontier_original_stops', test_evaluation_serial_exe,
     args: ['--frontier-original-stops', 'cancel-part', '0'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)
foreach name, part : {'first': '0', 'second': '1'}
  test('evaluation_frontier_original_work_stops_' + name, test_evaluation_serial_exe,
       args: ['--frontier-original-stops', 'work-part', part],
       env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
       suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
endforeach
test('evaluation_frontier_main_stops', test_evaluation_serial_exe,
     args: ['--frontier-main-stops'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_private_main_stops', test_evaluation_serial_exe,
     args: ['--private-main-stops'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_committed_observer_main_stops', test_evaluation_serial_exe,
     args: ['--committed-observer-main-stops'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_diff_main_stops', test_evaluation_serial_exe,
     args: ['--diff-main-stops'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_merge_ack_main_stops', test_evaluation_serial_exe,
     args: ['--merge-ack-main-stops'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_nonlinear_recovery', test_evaluation_serial_exe,
     args: ['--nonlinear-recovery'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_transaction_stops', test_evaluation_serial_exe,
     args: ['--recursive-transaction-stops'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_post_finish_metadata', test_evaluation_serial_exe,
     args: ['--recursive-post-finish-metadata'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_watchdog_policy', test_evaluation_serial_exe,
     args: ['--recursive-watchdog-policy'],
     suite: ['unit', 'tsan'], timeout: 30)
test('evaluation_recursive_successor_work', test_evaluation_serial_exe,
     args: ['--recursive-successor-work'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
foreach width : ['one', 'two']
  foreach fault : ['alloc', 'status', 'ack', 'native-status', 'native-ack']
    fin_suites = ['unit', 'tsan', 'evaluation_join_hosts'] + ((width == 'one' and fault == 'alloc') ? [] : ['tsan-pr-exempt'])
    test('evaluation_recursive_join_finance_' + width + '_' + fault,
         test_evaluation_serial_exe, args: ['--recursive-join-finance', width, fault],
         env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
         suite: fin_suites, timeout: 120)
  endforeach
  foreach site : ['first', 'roll-first', 'status', 'roll-status', 'late-status',
                   'ack', 'roll-ack', 'late-ack', 'inner-roll-status',
                   'out-first', 'out-status', 'out-terminal', 'out-ack', 'out-roll-ack', 'out-roll-terminal',
                   'ended-first', 'ended-status', 'late-ended-status',
                   'ended-ack', 'late-ended-ack', 'inner-ended-status']
    test('evaluation_recursive_join_parent_' + width + '_' + site,
         test_evaluation_serial_exe,
         args: ['--recursive-join-finance', width, 'parent-' + site],
         env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
         suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach
test('evaluation_recursive_single_join_work', test_evaluation_serial_exe,
     args: ['--recursive-single-join-work'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_two_join_work', test_evaluation_serial_exe,
     args: ['--recursive-two-join-work'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_observed_owner_recovery', test_evaluation_serial_exe,
     args: ['--observed-owner-recovery'], suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_observed_source_end_recovery', test_evaluation_serial_exe,
     args: ['--observed-source-end-recovery'], suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_running_framed_source_end', test_evaluation_serial_exe,
     args: ['--running-framed-source-end'], suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_running_filter_map_row', test_evaluation_serial_exe,
     args: ['--running-filter-map-row'], suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_running_join_reduce_row', test_evaluation_serial_exe,
     args: ['--running-join-reduce-row'], suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_observed_source_begin_recovery', test_evaluation_serial_exe,
     args: ['--observed-source-begin-recovery'], suite: ['unit', 'tsan'], timeout: 60)
test('evaluation_metadata_backend_contract', test_evaluation_serial_exe,
     args: ['--metadata-contract'],
     suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_completion_backend_contract', test_evaluation_serial_exe,
     args: ['--completion-contract'],
     suite: ['unit', 'tsan'], timeout: 120)
# #2262: each group must clear the inherited bounded join knob.
# Run the independent groups under separate watchdogs.
foreach part : ['recursive', 'session', 'entry']
  suffix = part == 'recursive' ? '' : '_' + part
  test('evaluation_serial_join_batch_env' + suffix, test_evaluation_serial_exe,
       args: ['--registered-' + part],
       env: ['WIRELOG_JOIN_BATCH_BYTES=224'],
       suite: ['unit'] + (part == 'session' ? ['tsan-pr-exempt'] : []), timeout: 300)
endforeach

# #1372 primitive spill I/O faults stay out of the production library.
test_spill_segments_exe = executable(
  'test_spill_segments',
  files('test_spill_segments.c', '../wirelog/columnar/spill.c',
        '../wirelog/intern.c',
        '../wirelog/columnar/memory_governor.c', '../wirelog/evaluation_control.c') + thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep],
  c_args: ['-DWL_TEST_SPILL=1'],
)
test('spill_segments', test_spill_segments_exe, suite: ['unit', 'tsan'], timeout: 60)

# Internal spill ownership through real coordinator/worker teardown.
test_session_spill_exe = executable(
  'test_session_spill', files('test_session_spill.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('session_spill', test_session_spill_exe, suite: ['unit', 'tsan'], timeout: 120)

# Actual evaluator routing with deterministic spill I/O faults.
test_join_spill_exe = executable(
  'test_join_spill', files('test_join_spill.c', '../wirelog/columnar/spill.c'),
  c_args: ['-DWL_TEST_SPILL=1', '-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  override_options: ['b_lto=false'],
)
test('join_spill', test_join_spill_exe, suite: ['unit', 'tsan'], timeout: 120)
# #2287: the spill fixtures must not inherit the bounded join knob.
test('join_spill_join_batch_env', test_join_spill_exe,
  env: ['WIRELOG_JOIN_BATCH_BYTES=224'],
  suite: ['unit'], timeout: 120)

# Production resumable observer baseline and transferable reader transitions.
test_evaluation_observer_build_exe = executable(
  'test_evaluation_observer_build',
  files('test_evaluation_observer_build.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_observer_build', test_evaluation_observer_build_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #1372 owned numeric resident/spilled payloads.
test_batch_payload_exe = executable(
  'test_batch_payload', files('test_batch_payload.c', '../wirelog/columnar/batch_payload.c', '../wirelog/columnar/spill.c'),
  c_args: ['-DWL_TEST_BATCH_PAYLOAD=1', '-DWL_TEST_SPILL=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  override_options: ['b_lto=false'],
)
test('batch_payload', test_batch_payload_exe, suite: ['unit', 'tsan'], timeout: 120)

# #1372 explicit indexed JOIN over immutable resident/spilled payloads.
test_payload_join_exe = executable(
  'test_payload_join', files('test_payload_join.c',
    '../wirelog/columnar/payload_join.c', '../wirelog/columnar/spill.c'),
  c_args: ['-DWL_TEST_PAYLOAD_JOIN=1', '-DWL_TEST_SPILL=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  override_options: ['b_lto=false'],
)
test('payload_join', test_payload_join_exe, suite: ['unit', 'tsan'], timeout: 120)

# Persistent, sealed right-only EDB ownership and actual bounded JOIN access.
test_session_cold_relation_exe = executable(
  'test_session_cold_relation', files('test_session_cold_relation.c', '../wirelog/columnar/spill.c'),
  c_args: ['-DWL_TEST_SPILL=1', '-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  override_options: ['b_lto=false'],
)
test('session_cold_relation', test_session_cold_relation_exe, suite: ['unit', 'tsan'], timeout: 120)
# #2287: the spill fixtures must not inherit the bounded join knob.
test('session_cold_relation_join_batch_env', test_session_cold_relation_exe,
  env: ['WIRELOG_JOIN_BATCH_BYTES=224'],
  suite: ['unit'], timeout: 120)

# #2318: keep each 320 MiB causal workload out of the duplicated regular/env
# runs. MSVC hit their 120s ceiling; public spill also approached it (115/116s).
# 300s is scoped I/O headroom, not a measured Windows completion time.
# Serial execution avoids competing spill I/O; all cases remain in default/TSan.
foreach workload : ['join', 'aggregate', 'composite']
  test('session_cold_relation_budget_' + workload, test_session_cold_relation_exe,
    args: ['--budget-' + workload], env: ['WIRELOG_JOIN_BATCH_BYTES=224'],
    suite: ['unit', 'tsan', 'spill_budget'], timeout: 300, is_parallel: false)
endforeach
# Large JOIN-result floor experiment, separate from repeated regular/env runs.
test('session_cold_relation_budget_join_aggregate', test_session_cold_relation_exe,
  args: ['--budget-join-aggregate'], env: ['WIRELOG_JOIN_BATCH_BYTES=224'],
  suite: ['unit', 'tsan', 'spill_budget'], timeout: 300, is_parallel: false)


# #2294/#2295: generated controlled STEP/SNAPSHOT lifecycle composition.
test_evaluation_lifecycle_exe = executable(
  'test_evaluation_lifecycle', files('test_evaluation_lifecycle.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [testlib_prod_memory_hooks],
)
test('evaluation_lifecycle', test_evaluation_lifecycle_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #1372 segmented numeric trace ownership and lazy bounded cursors.
test_trace_store_exe = executable(
  'test_trace_store', files('test_trace_store.c',
    '../wirelog/columnar/trace_store.c', '../wirelog/columnar/batch_payload.c',
    '../wirelog/columnar/spill.c'),
  c_args: ['-DWL_TEST_TRACE_STORE=1', '-DWL_TEST_BATCH_PAYLOAD=1', '-DWL_TEST_SPILL=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
  override_options: ['b_lto=false'],
)
test('trace_store', test_trace_store_exe, suite: ['unit', 'tsan'], timeout: 120)
# The real private image journals physical frees separately from attribution,
# credit return and the final transaction acknowledgement.
test_arrangement_diff_drain_exe = executable(
  'test_arrangement_diff_drain', files('test_arrangement_diff_drain.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('arrangement_diff_drain', test_arrangement_diff_drain_exe,
     suite: ['unit', 'tsan', 'evaluation_differential'], timeout: 30)

test_session_post_finish_tx_exe = executable(
  'test_session_post_finish_tx', files('test_session_post_finish_tx.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('session_post_finish_tx', test_session_post_finish_tx_exe,
     args: ['--non-c1'],
     suite: ['unit', 'tsan'], timeout: 60)
test('session_post_finish_tx_c1', test_session_post_finish_tx_exe,
     args: ['--c1'],
     suite: ['unit', 'tsan'], timeout: 60)
test('session_post_finish_tx_peer', test_session_post_finish_tx_exe,
     args: ['--peer'],
     suite: ['unit', 'tsan'], timeout: 60)
test('session_post_finish_tx_endpoint_refusals', test_session_post_finish_tx_exe,
     args: ['--death'],
     suite: ['unit', 'tsan'], timeout: 60)

test_session_retained_bridge_exe = executable(
  'test_session_retained_bridge', files('test_session_retained_bridge.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# Each group keeps the same retained history and owns its watchdog.
foreach part : ['role', 'bind-early', 'bind-late']
  suffix = part == 'role' ? '' : '_' + part
  test('session_retained_bridge' + suffix, test_session_retained_bridge_exe,
       args: [part], suite: ['unit', 'tsan'], timeout: 120)
endforeach

test_session_snapshot_frontier_exe = executable(
  'test_session_snapshot_frontier', files('test_session_snapshot_frontier.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# At 60 s it took 105.2 s of 120 s on the gcc ASan leg (x2) of CI Main run
# 52224494862 (#2566).
test('session_snapshot_frontier', test_session_snapshot_frontier_exe,
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)

# #2296: scalar source selectors and legal differential/removal routes.
test_evaluation_differential_exe = executable(
  'test_evaluation_differential', files('test_evaluation_differential.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# Keep every selector combination, but give independent qualifications their
# own watchdog and diagnostics. Select the entire set with
# `meson test --suite evaluation_differential` (including sanitizer builds).
foreach differential_case : [
  'selectors-auto', 'selectors-full', 'selectors-delta', 'selectors-empty',
  'selectors-empty-after-seed', 'recursive-successor', 'generated-mutations',
  'recursive-recovery',
]
  test('evaluation_differential_' + differential_case,
       test_evaluation_differential_exe, args: [differential_case],
       suite: ['unit', 'tsan', 'evaluation_differential']
         + (differential_case == 'selectors-auto' ? [] : ['tsan-pr-exempt']), timeout: 60)
endforeach

# #2297: real session batch producer and private destination.
test_evaluation_join_hosts_exe = executable(
  'test_evaluation_join_hosts', files('test_evaluation_join_hosts.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [testlib_prod],
)
# Keep each recovery sweep within its watchdog on the instrumented builds
# where running all scenarios in one process can exhaust the time budget.
split_recovery_histories = (
  _b_sanitize.contains('thread') or linux_x64_asan_ubsan
)
# On Linux ARM64 ASan/UBSan the two JOIN sweeps together exceeded 60 s.
# Keep the iteration-cap calibration on its existing schedule.
split_join_recovery = split_recovery_histories or (
  linux_asan_ubsan and host_machine.cpu_family() == 'aarch64'
)
# Each complete wide session history owns its existing watchdog. Keep every
# domain tuple, including raw/repeat/cleanup, without a redundant aggregate.
foreach join_host_case : [
  'domains-empty-plain', 'domains-empty-filtered',
  'domains-kind0', 'domains-kind2', 'domains-kind3', 'domains-kind4',
  'domains-kind5', 'domains-kind6', 'domains-kind7', 'domains-kind8',
  'domains-kind9', 'domains-kind11',
  'domains-wide-plain', 'domains-wide-timestamped', 'domains-capacity',
  'growth-stop', 'growth-partial', 'growth-precommit', 'growth-table', 'growth-exact', 'growth-exact-oom', 'growth-denied',
  'recovery', 'failures', 'funding', 'sink-end', 'stream-end', 'stream-batch-end',
  'stream-finish',
  'stream-row', 'sink-row',
]
  join_host_suites = ['unit', 'tsan', 'evaluation_join_hosts']
  if join_host_case.startswith('domains-')
    join_host_suites += ['evaluation_join_host_domains']
  endif
  if join_host_case not in ['funding', 'recovery']
    join_host_suites += ['tsan-pr-exempt']
  endif
  wide_join_host = join_host_case in ['domains-wide-plain', 'domains-wide-timestamped']
  join_host_parallel = true
  join_host_timeout = 60
  # At 60 s, in CI Main run 52115887126, recovery took 49.4 s of 60 s on the
  # macOS clang ASan leg (no multiplier) and 388.3 s of 480 s on the gcc TSan
  # leg (x8) (#2566). Where the histories are split, recovery_work shares
  # this budget.
  if join_host_case == 'recovery'
    join_host_timeout = 120
  endif
  if join_host_case.startswith('growth-') or wide_join_host
    join_host_parallel = false
    join_host_timeout = 120
  endif
  # A complete 257-column, 32-batch history keeps one controlled session live
  # through every ACK. Measured GCC TSan runs took up to 653s. CI applies a 4x
  # multiplier to the per-test timeout.
  if wide_join_host and get_option('b_sanitize').contains('thread')
    join_host_timeout = 210
  endif
  if join_host_case.startswith('growth-') and _b_sanitize.contains('address')
    # The precommit failure and retry took 130 s under local ASan load.
    join_host_timeout = 180
  endif
  join_host_arg = join_host_case
  if join_host_case == 'recovery' and split_join_recovery
    # Each stop reason covers every checkpoint and its own mixed-ACK retry.
    join_host_arg = 'recovery-cancel'
    test('evaluation_join_hosts_recovery_work', test_evaluation_join_hosts_exe,
         args: ['recovery-work'], suite: join_host_suites, timeout: join_host_timeout,
         is_parallel: join_host_parallel)
  endif
  test('evaluation_join_hosts_' + join_host_case,
       test_evaluation_join_hosts_exe, args: [join_host_arg],
       suite: join_host_suites, timeout: join_host_timeout,
       is_parallel: join_host_parallel)
endforeach

# #2298: real generated LFTJ session admission, metadata and recovery.
test_evaluation_lftj_hosts_exe = executable(
  'test_evaluation_lftj_hosts', files('test_evaluation_lftj_hosts.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# Keep the policy campaigns and disjoint batch0/1 error-order partitions
# under separate 60s watchdogs; no policy cases are omitted or duplicated.
# the executable's manual `policy` alias still runs their complete union.
foreach lftj_host_case : ['recursive', 'domains', 'recovery', 'failures', 'admission', 'native', 'metadata-native', 'microsteps', 'policy-two', 'policy-errors-unbatched', 'policy-errors-batched', 'policy-metadata', 'policy-suffix', 'qualification']
  test('evaluation_lftj_hosts_' + lftj_host_case,
       test_evaluation_lftj_hosts_exe, args: [lftj_host_case],
       suite: ['unit', 'tsan', 'evaluation_lftj_hosts']
         + (lftj_host_case == 'domains' ? [] : ['tsan-pr-exempt']), timeout: 60)
endforeach

# #2296/#1953: actual physical timestamps and signed multiplicity transport.
test_evaluation_physical_exe = executable(
  'test_evaluation_physical', files('test_evaluation_physical.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
           '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  link_with: [testlib_prod_memory_hooks],
)
test('evaluation_physical', test_evaluation_physical_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_evaluation_iteration_cap_exe = executable(
  'test_evaluation_iteration_cap', files('test_evaluation_iteration_cap.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# The exact and one-short histories share one measured convergence bound.
# The fixed-limit stop histories do not need that calibration. The bounds
# took 40 s on the arm ASan leg of PR #2477 and passed 60 s on a slow runner.
if split_recovery_histories
  test('evaluation_iteration_cap', test_evaluation_iteration_cap_exe,
       args: ['bounds'], suite: ['unit', 'tsan'], timeout: 180)
  test('evaluation_iteration_cap_stops', test_evaluation_iteration_cap_exe,
       args: ['stops'], suite: ['unit', 'tsan'], timeout: 180)
else
  test('evaluation_iteration_cap', test_evaluation_iteration_cap_exe,
       suite: ['unit', 'tsan'], timeout: 180)
endif

# #2345: public facades report the iteration limit and deliver no rows.
test_facade_iteration_cap_exe = executable(
  'test_facade_iteration_cap', files('test_facade_iteration_cap.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('facade_iteration_cap', test_facade_iteration_cap_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #2345: a failed typed delta fails its own step, not every later one.
test_advanced_typed_step_failure_exe = executable(
  'test_advanced_typed_step_failure',
  files('test_advanced_typed_step_failure.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_args: host_machine.system() == 'linux' ? ['-Wl,--wrap=calloc'] : [],
  override_options: host_machine.system() == 'linux' ? ['b_lto=false'] : [],
  link_with: host_machine.system() == 'linux' ? [testlib_prod_no_lto] : [testlib_prod],
)
test('advanced_typed_step_failure', test_advanced_typed_step_failure_exe)

# #2345: the CLI fails at the iteration limit and prints no capped rows.
test_cli_iteration_cap_exe = executable(
  'test_cli_iteration_cap', files('test_cli_iteration_cap.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('cli_iteration_cap', test_cli_iteration_cap_exe)

# #2351: controlled sessions keep stepping, and report governed denials.
test_controlled_recovery_exe = executable(
  'test_controlled_recovery', files('test_controlled_recovery.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# Each builder sweep visits every entry through its own terminal sentinel.
test('controlled_recovery_serial_report', test_controlled_recovery_exe,
     args: ['serial-report'], suite: ['unit', 'tsan'], timeout: 120)
test('controlled_recovery', test_controlled_recovery_exe,
     args: ['recovery'], suite: ['unit', 'tsan'], timeout: 120)
# At 120 s, on the gcc ASan leg (x2), shape timed out at 240 s in CI Main run
# 52275912626 and retained took 236.8 s in run 52224494862 (#2566).
foreach phase : ['shape', 'retained']
  test('controlled_recovery_builder_' + phase, test_controlled_recovery_exe,
       args: ['builder-' + phase], suite: ['unit', 'tsan'], timeout: 240)
endforeach

test_session_budget_refusal_exe = executable(
  'test_session_budget_refusal', files('test_session_budget_refusal.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# 27 cells of 17 governed runs, each creating its own sessions.  Measured on
# the dev host at 5s run directly and 55s with MALLOC_PERTURB_, which meson sets
# and which makes glibc scrub every session's 64MB arena.
test('session_budget_refusal', test_session_budget_refusal_exe,
     suite: ['unit', 'tsan'], timeout: 300)

test_evaluation_session_physical_exe = executable(
  'test_evaluation_session_physical', files('test_evaluation_session_physical.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_session_physical', test_evaluation_session_physical_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_evaluation_compound_sources_exe = executable(
  'test_evaluation_compound_sources', files('test_evaluation_compound_sources.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_compound_sources', test_evaluation_compound_sources_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_evaluation_facts_sources_exe = executable(
  'test_evaluation_facts_sources', files('test_evaluation_facts_sources.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_facts_sources', test_evaluation_facts_sources_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_evaluation_source_shapes_exe = executable(
  'test_evaluation_source_shapes', files('test_evaluation_source_shapes.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_source_shapes', test_evaluation_source_shapes_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_evaluation_side_compounds_exe = executable(
  'test_evaluation_side_compounds', files('test_evaluation_side_compounds.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_side_compounds', test_evaluation_side_compounds_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #2301: cold (spill-backed) sources in controlled single-worker sessions.
test_evaluation_cold_sources_exe = executable(
  'test_evaluation_cold_sources',
  files('test_evaluation_cold_sources.c', '../wirelog/columnar/spill.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_TEST_SPILL=1', '-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
  override_options: ['b_lto=false'],
)
test('evaluation_cold_snapshot_recovery', test_evaluation_cold_sources_exe,
     args: ['snapshot_recovery'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_cold_schema_registry', test_evaluation_cold_sources_exe,
     args: ['schema_registry'], suite: ['unit', 'tsan'], timeout: 120)
# None of these sweeps creates a thread, so the PR TSan lanes skip them
# through suite tsan-pr-exempt (#2478): build-primary proves on every PR that
# they stay thread-free, and the main and Tier 1 TSan legs still run them.
# The two shortest, `snapshot` and `edb_head`, stay in the PR TSan lanes as
# representatives, for the reports TSan makes without a second thread.
cold_sources_suite = ['unit', 'tsan', 'tsan-pr-exempt']
# Every build registers the same sweeps with the same arguments, which the
# proof needs: it matches each skipped registration to a probed plain one.
# Where a sanitizer leg needs a sweep in two parts, every build runs it in
# those parts.  The two parts together run exactly the cases of the whole,
# so the split adds only a process start and, for a `children`/`session`
# pair, a second calibration run.
# PR #2477 took this sweep to 154 s on the arm ASan leg, which applies no
# timeout multiplier.
test('evaluation_cold_sources', test_evaluation_cold_sources_exe,
     suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_later_maps_sources', test_evaluation_cold_sources_exe,
     args: ['later_maps'], suite: ['unit', 'tsan'], timeout: 300)
test('evaluation_cold_right_sources', test_evaluation_cold_sources_exe,
     args: ['right'], suite: cold_sources_suite, timeout: 300)
test('evaluation_cold_right_after_filter_sources',
     test_evaluation_cold_sources_exe, args: ['right_after_filter'],
     suite: cold_sources_suite, timeout: 300)
# At 300 s it took 2066.2 s of 2400 s on the gcc TSan leg (x8) of CI Main run
# 52275912626 (#2566).
test('evaluation_cold_right_second_sources', test_evaluation_cold_sources_exe,
     args: ['right_second'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_right_second_filter_sources',
     test_evaluation_cold_sources_exe, args: ['right_second_filter'],
     suite: cold_sources_suite, timeout: 300)
test('evaluation_cold_twice_sources', test_evaluation_cold_sources_exe,
     args: ['twice'], suite: cold_sources_suite, timeout: 300)
test('evaluation_cold_self_denials_sources', test_evaluation_cold_sources_exe,
     args: ['self', 'denials'], suite: cold_sources_suite, timeout: 300)
test('evaluation_cold_self_sources', test_evaluation_cold_sources_exe,
     args: ['self', 'stops'], suite: cold_sources_suite, timeout: 300)
test('evaluation_cold_both_sources', test_evaluation_cold_sources_exe,
     args: ['both', 'left-first'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_both_right_first_sources', test_evaluation_cold_sources_exe,
     args: ['both', 'right-first'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_snapshot_sources', test_evaluation_cold_sources_exe,
     args: ['snapshot'], suite: ['unit', 'tsan'], timeout: 300)
test('evaluation_cold_turns_sources', test_evaluation_cold_sources_exe,
     args: ['turns'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_turns_last_sources', test_evaluation_cold_sources_exe,
     args: ['turns_last'], suite: cold_sources_suite, timeout: 600)
# The sixth bundle's program refusals, admitted (#2301). The sanitizer leg
# applies no timeout multiplier, so these sweeps have a limit of 600 seconds.
test('evaluation_cold_third_sources', test_evaluation_cold_sources_exe,
     args: ['third'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_third_self_loaded_sources', test_evaluation_cold_sources_exe,
     args: ['third_self', 'loaded'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_third_self_sources', test_evaluation_cold_sources_exe,
     args: ['third_self', 'sealed'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_third_registry_sources',
     test_evaluation_cold_sources_exe, args: ['third_registry'],
     suite: cold_sources_suite, timeout: 600)
# The combined route/order sweeps exceeded the Main TSan watchdog (#2479).
# Keep each complete history, with identical registration on every build.
foreach third_case : ['third_both_after', 'third_right_two']
  foreach route : ['sealed', 'loaded']
    foreach order : ['left-first', 'right-first']
      test('evaluation_cold_' + third_case + '_' + route + '_' + order + '_sources',
           test_evaluation_cold_sources_exe, args: [third_case, route, order],
           suite: cold_sources_suite, timeout: 600)
    endforeach
  endforeach
endforeach
test('evaluation_cold_third_both_mid_loaded_sources', test_evaluation_cold_sources_exe,
     args: ['third_both_mid', 'loaded'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_third_both_mid_sources',
     test_evaluation_cold_sources_exe, args: ['third_both_mid', 'sealed'],
     suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_general_step_sources', test_evaluation_cold_sources_exe,
     args: ['general_step'], suite: cold_sources_suite, timeout: 600)
# A cold input with an INLINE compound column read by a JOIN, admitted
# (#2301). The sanitizer leg applies no timeout multiplier, so these sweeps
# have a limit of 600 seconds; each is split in two, its second part named
# with "_tail", so that each part takes about half the time of the whole.
# The two "_both" tails are split again into their "both" shape and two
# halves of their "rebind" shape.
foreach inline_part : ['inline', 'inline_tail', 'inline_both',
                       'inline_both_tail', 'inline_both_last',
                       'inline_both_last_tail']
  inline_args = [inline_part]
  if inline_part in ['inline_both_tail', 'inline_both_last_tail']
    inline_args += ['both']
    foreach rebind_part : ['rebind', 'rebind_session']
      test('evaluation_cold_' + inline_part + '_' + rebind_part + '_sources',
           test_evaluation_cold_sources_exe, args: [inline_part, rebind_part],
           suite: cold_sources_suite, timeout: 600)
    endforeach
  endif
  # At 600 s, on the gcc TSan leg (x8), inline took 4202.4 s of 4800 s in
  # CI Main run 52224494862, and inline_tail timed out at 4800 s in runs
  # 52115887126 and 52275912626 (#2566).
  test('evaluation_cold_' + inline_part + '_sources',
       test_evaluation_cold_sources_exe, args: inline_args,
       suite: cold_sources_suite,
       timeout: inline_part in ['inline', 'inline_tail'] ? 1200 : 600)
endforeach
# A head that is also an EDB, admitted where the seed route takes the program
# (#2301): the parity, lifecycle and refusal run, and one run of stops,
# denials and reads per program and route, split so that each takes at most
# about 20 seconds in a release build. The sanitizer leg applies no timeout
# multiplier, so these sweeps have a limit of 600 seconds.
foreach edb_part : ['edb_head', 'edb_head_stops_filters',
                    'edb_head_stops_antijoin', 'edb_head_stops_batch',
                    'edb_head_stops_filters_cold', 'edb_head_stops_count',
                    'edb_head_stops_count_cold',
                    'edb_head_stops_count_cold_reduce',
                    'edb_head_stops_three_join',
                    'edb_head_stops_three_join_cold',
                    'edb_head_stops_same_head_filters',
                    'edb_head_stops_same_head']
  test('evaluation_cold_' + edb_part + '_sources',
       test_evaluation_cold_sources_exe, args: [edb_part],
       suite: edb_part == 'edb_head' ? ['unit', 'tsan'] : cold_sources_suite,
       timeout: 600)
endforeach

# PR #2477 took this sweep to 143 s on the arm ASan leg.
test('evaluation_cold_evaluating_sources', test_evaluation_cold_sources_exe,
     args: ['evaluating'], suite: cold_sources_suite, timeout: 600)

# Each sweep below whose comment begins "At N s" had its budget raised for
# #2566: in CI Main runs 52058949470, 52115887126, 52224494862 or 52275912626
# it timed out or used 80% or more of its budget on a GitHub-hosted runner.
# The comment gives the worst case at the former budget N; CI Main's TSan
# legs run at x8 and its Linux ASan legs at x2.
# At 300 s: timed out at 2400 s on gcc TSan in run 52275912626.
test('evaluation_cold_evaluating_join_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_join'],
     suite: cold_sources_suite, timeout: 600)

# PR #2477 took this sweep to 156 s on the arm ASan leg.
test('evaluation_cold_evaluating_count_session_sources', test_evaluation_cold_sources_exe,
     args: ['evaluating_count', 'session'], suite: cold_sources_suite, timeout: 600)
# At 300 s: timed out at 2400 s on gcc TSan in run 52115887126.
test('evaluation_cold_evaluating_count_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_count', 'children'],
     suite: cold_sources_suite, timeout: 600)

# At 300 s: 2375.2 s of 2400 s on gcc TSan in run 52224494862.
test('evaluation_cold_evaluating_right_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_right'],
     suite: cold_sources_suite, timeout: 600)

# Run each complete publication sweep in one process to check stop ordering.
# At 300 s: session timed out at 2400 s on gcc TSan in run 52115887126, and
# children took 492.1 s of 600 s on gcc ASan in run 52275912626.
test('evaluation_cold_evaluating_twice_session_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_twice_session'],
     suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_evaluating_twice_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_twice_children'],
     suite: cold_sources_suite, timeout: 600)

test('evaluation_cold_evaluating_self_session_sources', test_evaluation_cold_sources_exe,
     args: ['evaluating_self', 'session'], suite: cold_sources_suite, timeout: 300)
test('evaluation_cold_evaluating_self_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_self', 'children'],
     suite: cold_sources_suite, timeout: 300)

# At 300 s: timed out at 600 s on gcc ASan in runs 52224494862 and
# 52275912626, and at 2400 s on gcc and clang TSan.
test('evaluation_cold_evaluating_both_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_both'],
     suite: cold_sources_suite, timeout: 600)

# At 300 s: 2151.7 s of 2400 s on gcc TSan in run 52224494862.
test('evaluation_cold_evaluating_both_last_session_sources', test_evaluation_cold_sources_exe,
     args: ['evaluating_both_last', 'session'], suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_evaluating_both_last_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_both_last', 'children'],
     suite: cold_sources_suite, timeout: 300)

# At 600 s: 4196.1 s of 4800 s on gcc TSan in run 52224494862.
test('evaluation_cold_evaluating_other_self_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_other_self'],
     suite: cold_sources_suite, timeout: 1200)

# At 600 s: 4627.3 s of 4800 s on gcc TSan in run 52115887126.
test('evaluation_cold_evaluating_other_self_last_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_other_self_last'],
     suite: cold_sources_suite, timeout: 1200)

# At 600 s: 995.3 s of 1200 s on gcc ASan in run 52275912626.
test('evaluation_cold_evaluating_alternate_session_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_alternate_session'],
     suite: cold_sources_suite, timeout: 1200)
test('evaluation_cold_evaluating_alternate_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_alternate_children'],
     suite: cold_sources_suite, timeout: 600)

test('evaluation_cold_evaluating_alternate_last_session_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_alternate_last', 'session'],
     suite: cold_sources_suite, timeout: 600)
test('evaluation_cold_evaluating_alternate_last_sources',
     test_evaluation_cold_sources_exe, args: ['evaluating_alternate_last', 'children'],
     suite: cold_sources_suite, timeout: 600)

test_evaluation_empty_edb_sources_exe = executable(
  'test_evaluation_empty_edb_sources', files('test_evaluation_empty_edb_sources.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# Run the complete coverage with: meson test --suite evaluation_empty_edb_sources
# Each stop kind cancels and exhausts the work limit at every discovered
# checkpoint of its borrowed and private-empty STEP stops, and at sampled work
# tails of the general route's private empty input. Splitting by kind keeps the
# existing 60-second watchdog on CI runners.
test('evaluation_empty_edb_sources', test_evaluation_empty_edb_sources_exe,
     args: ['--matrix'],
     suite: ['unit', 'tsan', 'evaluation_empty_edb_sources'], timeout: 60)
foreach stop_case : [
  ['single', '0'],
  ['union_a', '1'],
  ['union_c', '2'],
  ['union_both', '3'],
  ['filter', '4'],
  ['count', '5'],
  ['grouped', '6'],
  ['two_col', '7'],
  ['int_expr', '8'],
  ['two_col_expr', '9'],
  ['two_edb_expr', '10'],
  ['narrow', '11'],
  ['narrow_two_edb', '12'],
  ['facts', '13'],
  ['facts_two', '14'],
  ['facts_expr', '15'],
  ['facts_filter', '16'],
  ['input', '17'],
  ['input_two', '18'],
  ['input_expr', '19'],
  ['int32', '20'],
  ['uint32', '21'],
  ['uint64', '22'],
  ['bool', '23'],
]
  test('evaluation_empty_edb_sources_stops_' + stop_case[0],
       test_evaluation_empty_edb_sources_exe,
       args: ['--stops', stop_case[1]],
       suite: ['unit', 'tsan', 'evaluation_empty_edb_sources', 'tsan-pr-exempt'], timeout: 60)
endforeach

test_session_frontier_parent_exe = executable(
  'test_session_frontier_parent', files('test_session_frontier_parent.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
foreach frontier_parent_mode : ['plain', 'cancel', 'work', 'ended', 'successor', 'funding-before', 'funding-after', 'ended-zero', 'error-ended']
  test('session_frontier_parent_' + frontier_parent_mode,
       test_session_frontier_parent_exe, args: [frontier_parent_mode],
       suite: ['unit', 'tsan', 'evaluation_join_hosts']
         + (frontier_parent_mode == 'plain' ? [] : ['tsan-pr-exempt']), timeout: 60)
endforeach

foreach route : ['join', 'snapshot']
  test('session_frontier_parent_' + route + '_finance', test_session_frontier_parent_exe,
       args: ['plain', route + '-finance'], suite: ['unit', 'tsan', 'evaluation_join_hosts'],
       timeout: 60)
endforeach

test_evaluation_physical_retirement_exe = executable(
  'test_evaluation_physical_retirement', files('test_evaluation_physical_retirement.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_physical_retirement', test_evaluation_physical_retirement_exe,
     suite: ['unit', 'tsan'], timeout: 60)

test_managed_merge_staged_ack_exe = executable(
  'test_managed_merge_staged_ack', files('test_managed_merge_staged_ack.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('managed_merge_staged_ack', test_managed_merge_staged_ack_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #2297: changing prefix schemas, actual FULL probes and excluded stages.
# Issue #2370: measurement-only observation-interval meter. Built and
# registered only with -Dwirelog_observation_meter=true (Linux). The report
# lands next to the test binary; tests/observation_meter_report.py
# symbolizes it.
if get_option('wirelog_observation_meter')
  test_observation_meter_exe = executable(
    'test_observation_meter', files('test_observation_meter.c'),
    include_directories: [wirelog_inc, wirelog_src_inc],
    dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
    link_with: [testlib_prod],
  )
  test('observation_meter_c1', test_observation_meter_exe,
       env: ['WL_OBSERVATION_METER_OUT='
             + meson.current_build_dir() / 'observation_meter_c1.txt'],
       suite: ['observation_meter'], timeout: 600)
endif

# #2372: SEMIJOIN/ANTIJOIN differential matrix with a reference oracle.
join_probe_matrix_h = custom_target('join_probe_matrix_cases',
  output: 'join_probe_matrix_cases.h',
  input: files('gen_join_probe_matrix.py'),
  command: [py3, '@INPUT@', '@OUTPUT@'])
test_evaluation_join_probes_exe = executable(
  'test_evaluation_join_probes',
  [files('test_evaluation_join_probes.c'), join_probe_matrix_h],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# Measurement/retry comparisons remain within one complete named history.
foreach join_probe_case : [
  'keys', 'keys-wide0', 'keys-wide1', 'keys-wide2', 'bindings',
  'domains0', 'domains1', 'domains2', 'domains3', 'domains4', 'domains5',
  'schema0', 'schema1',
  'events0', 'events1', 'events2', 'events3', 'events4',
  'allocations0', 'allocations1', 'allocations2', 'schema-final-denial',
  'first-semi', 'first-anti', 'funding', 'filtered-numeric', 'filtered-scalar', 'filtered-sparse', 'recursive-prefilter',
  'natural-semi', 'natural-semi-batch', 'filtered-inline-right', 'inline-left',
  'inline-anti-pipeline', 'recursive-anti', 'funded-probe', 'reset-envelope',
  'natural-semi-c1', 'inline-anti-c1', 'probe-denials',
]
  test('evaluation_join_probes_' + join_probe_case,
       test_evaluation_join_probes_exe, args: [join_probe_case],
       suite: ['unit', 'tsan', 'evaluation_join_hosts', 'evaluation_join_probes'],
       timeout: 60)
endforeach
# #2372: 16 shards of the generated SEMIJOIN/ANTIJOIN matrix. Each shard runs
# its cases through plain and controlled sessions in STEP and SNAPSHOT modes.
# With MALLOC_PERTURB_=105 one shard took 6s native and 11s under ASan on the
# dev host; the timeout leaves room for TSan and shared CI runners.
foreach shard : range(16)
  test('evaluation_join_probes_matrix' + shard.to_string(),
       test_evaluation_join_probes_exe, args: ['matrix' + shard.to_string()],
       suite: ['unit', 'tsan', 'evaluation_join_hosts', 'evaluation_join_probes'],
       timeout: 300)
endforeach

# #2297: authentic unspecialized empty descriptors retain both source gates.
test_relation_empty_source_exe = executable(
  'test_relation_empty_source', files('test_relation_empty_source.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('relation_empty_source', test_relation_empty_source_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# #2300: resource-bearing scalar END uses one actual reader action per turn.
test_relation_scalar_source_end_exe = executable(
  'test_relation_scalar_source_end', files('test_relation_scalar_source_end.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('relation_scalar_source_end', test_relation_scalar_source_end_exe,
     suite: ['unit', 'tsan'], timeout: 60)

# Independent generated-program oracle (#2242).
recursive_random_model_exe = executable(
  'test_recursive_random_model', files('test_recursive_random_model.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
# Bound each process's campaign without dropping original indices or profiles.
foreach recursive_model_shard : ['0', '1', '2']
  test('recursive_random_model_' + recursive_model_shard,
       recursive_random_model_exe, args: [recursive_model_shard],
       suite: ['recursive_models'], timeout: 180)
endforeach

# #2297: configured controlled JOIN sink policy and recovery.
test_evaluation_join_host_policies_exe = executable(
  'test_evaluation_join_host_policies', files('test_evaluation_join_host_policies.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_join_host_policies', test_evaluation_join_host_policies_exe,
     suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 60)

test('evaluation_join_resource_policies', test_evaluation_join_host_policies_exe,
     args: ['--resources'],
     suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)

test('evaluation_join_policy_precedence', test_evaluation_join_host_policies_exe,
     args: ['--precedence'],
     suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)

test_evaluation_join_host_strict_exe = executable(
  'test_evaluation_join_host_strict', files('test_evaluation_join_host_strict.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_join_host_strict', test_evaluation_join_host_strict_exe,
     suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 60)

# #2297: transaction-owned JOIN sources across real public operations.
test_evaluation_join_host_lifecycle_exe = executable(
  'test_evaluation_join_host_lifecycle', files('test_evaluation_join_host_lifecycle.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
# GCC POSIX TSan can exceed the 240 s Main watchdog in either domain.
native_end_timeout = (_b_sanitize.contains('thread') and cc.get_id() == 'gcc' and
  host_machine.system() == 'linux' and host_machine.cpu_family() == 'x86_64' and
  threads_option == 'posix') ? 120 : 60
foreach join_lifecycle_case : ['successors', 'delivery-pressure', 'delivery-retry', 'snapshots', 'recovery', 'funding', 'snapshot-recovery', 'appends', 'strict', 'native-end', 'snapshot-end', 'snapshot-payload-end', 'bootstrap-end', 'constructor-faults', 'snapshot-finish-refusal', 'snapshot-no-begin-prior', 'metadata-binding', 'metadata-head', 'snapshot-retained-overflow', 'constructor-exhaust-step', 'constructor-exhaust-snapshot', 'snapshot-finance-birth', 'snapshot-exhaust-evaluating-end', 'snapshot-exhaust-evaluating-successor', 'snapshot-exhaust-completed-end', 'snapshot-exhaust-completed-successor', 'admission-strata-step', 'admission-strata-snapshot', 'admission-strata-refusal', 'admission-read-failure', 'private-cap']
  # With the former 60 s the strict case took 224-227 s of the 240 s it had
  # on the gcc TSan leg (60 s x 4), on main e5b753fb and on PR #2352.
  # In PR run 43579525238 constructor-faults timed out at 60 s (ASan clang)
  # and 240 s (both TSan legs), metadata-binding timed out at 240 s on clang
  # TSan and used 57 s of 60 s under ASan clang, and bootstrap-end and
  # snapshot-finish-refusal used 191 s and 182 s of 240 s on clang TSan.
  # recovery used 194 s of 240 s on gcc TSan in run 43565866587.
  # At 120 s, on the gcc TSan leg (x8) of CI Main, strict took 884.5 s of
  # 960 s in run 52275912626, and bootstrap-end and snapshot-finish-refusal
  # took 807.0 s and 768.8 s in run 52115887126 (#2566).
  join_lifecycle_timeout = 60
  if join_lifecycle_case in ['constructor-faults', 'metadata-binding',
                             'strict', 'bootstrap-end',
                             'snapshot-finish-refusal']
    join_lifecycle_timeout = 240
  elif join_lifecycle_case == 'recovery'
    join_lifecycle_timeout = 120
  endif
  join_lifecycle_arg = join_lifecycle_case
  if join_lifecycle_case == 'constructor-faults'
    join_lifecycle_arg = 'constructor-faults-step'
  elif join_lifecycle_case == 'native-end'
    join_lifecycle_arg = 'native-end-prior'
    join_lifecycle_timeout = native_end_timeout
  endif
  test('evaluation_join_host_lifecycle_' + join_lifecycle_case,
       test_evaluation_join_host_lifecycle_exe, args: [join_lifecycle_arg],
       suite: ['unit', 'tsan', 'evaluation_join_hosts'],
       timeout: join_lifecycle_timeout)
endforeach
test('evaluation_join_host_lifecycle_constructor-faults-snapshot',
     test_evaluation_join_host_lifecycle_exe, args: ['constructor-faults-snapshot'],
     suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 240)

# Each Native END domain has its own watchdog on every build. The combined
# process hit its 480 s deadline under GCC TSan in PR run 48719796622.
test('evaluation_join_host_lifecycle_native-end-successor', test_evaluation_join_host_lifecycle_exe,
     args: ['native-end-successor'], suite: ['unit', 'tsan', 'evaluation_join_hosts'],
     timeout: native_end_timeout)

# #2298 actual composed aggregate admission under configured JOIN batches.
test_evaluation_reduce_batch_owner_exe = executable(
  'test_evaluation_reduce_batch_owner', files('test_evaluation_reduce_batch_owner.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
test('evaluation_reduce_batch_owner', test_evaluation_reduce_batch_owner_exe,
     suite: ['unit', 'tsan'], timeout: 120)
# Every supported/rejected scalar tag must remain visible in the #2299 ledger.
test('expression_inventory', py3,
  args: [files('../scripts/ci/check-expression-inventory.py')],
  suite: 'abi',
)
test('expression_inventory_selftest', py3,
  args: [files('../scripts/ci/test-check-expression-inventory.py')],
  suite: 'abi',
)

# #2299 immutable bytes: independent limits and interruption/lifetime checks.
expression_bytes_exe = executable('test_evaluation_expression_bytes',
  files('test_evaluation_expression_bytes.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_expression_bytes', expression_bytes_exe,
  suite: ['unit', 'tsan'], timeout: 60,
)

expression_intern_exe = executable('test_evaluation_expression_intern',
  files('test_evaluation_expression_intern.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_expression_intern', expression_intern_exe,
  suite: ['unit', 'tsan'], timeout: 60,
)

expression_strings_exe = executable('test_evaluation_expression_strings',
  files('test_evaluation_expression_strings.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_expression_strings', expression_strings_exe,
  suite: ['unit', 'tsan'], timeout: 120,
)
test('evaluation_expression_configured_pipeline', expression_strings_exe,
  args: ['configured-pipeline'],
  env: ['WIRELOG_JOIN_BATCH_BYTES=128', 'WIRELOG_JOIN_BATCH_STRICT=0'],
  suite: ['unit', 'tsan'], timeout: 120,
)
map_recovery_exe = executable('test_evaluation_map_recovery',
  files('test_evaluation_map_recovery.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_map_recovery_terminal', map_recovery_exe,
  suite: ['unit', 'tsan'], timeout: 120,
)
test('evaluation_unary_forward_refusals', map_recovery_exe,
  args: ['unary-forward'], suite: ['unit', 'tsan'], timeout: 120,
)

expression_crypto_exe = executable('test_evaluation_expression_crypto',
  files('test_evaluation_expression_crypto.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_expression_crypto', expression_crypto_exe,
  suite: ['unit', 'tsan'], timeout: 120,
)

# #2299 bounded registry lookup/lease foundation; raw registry target above
# deliberately still links without any evaluation-control implementation.
test_evaluation_extension_lookup_exe = executable(
  'test_evaluation_extension_lookup',
  files('test_evaluation_extension_lookup.c', '../wirelog/extension_control.c',
        '../wirelog/extension_registry.c', '../wirelog/evaluation_control.c'),
  thread_src,
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWIRELOG_BUILDING', '-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [threads_dep], install: false,
)
test('evaluation_extension_lookup', test_evaluation_extension_lookup_exe,
     suite: ['unit', 'tsan'])

test_evaluation_join_scalar_recovery_exe = executable(
  'test_evaluation_join_scalar_recovery',
  files('test_evaluation_join_scalar_recovery.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
foreach group : ['birth', 'fresh', 'unary', 'preframe']
  test('evaluation_join_scalar_recovery_' + group,
       test_evaluation_join_scalar_recovery_exe, args: [group],
       suite: ['unit', 'tsan'], timeout: 120)
endforeach

# #2299 narrow one-column FILTER uses the qualified general recovery route.
observed_filter_recovery_exe = executable('test_evaluation_observed_filter_recovery',
  files('test_evaluation_observed_filter_recovery.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_observed_filter_recovery', observed_filter_recovery_exe,
  suite: ['unit', 'tsan'], timeout: 120,
)

# #2299 actual bounded extension expression and callback lifetime hosts.
test_evaluation_expression_extensions_exe = executable(
  'test_evaluation_expression_extensions',
  files('test_evaluation_expression_extensions.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_expression_extensions', test_evaluation_expression_extensions_exe,
     args: ['core'], suite: ['unit', 'tsan'], timeout: 240)

# #2299 actual scalar host intersections.
expression_hosts_exe = executable('test_evaluation_expression_hosts',
  files('test_evaluation_expression_hosts.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
# At 120 s it took 108.1 s of 120 s on the clang Build leg (no multiplier) of
# CI Main run 52224494862 (#2566).
test('evaluation_expression_hosts', expression_hosts_exe,
  suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 240)

expression_reduce_exe = executable('test_evaluation_expression_reduce',
  files('test_evaluation_expression_reduce.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_expression_reduce', expression_reduce_exe,
  suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)

expression_schema_exe = executable('test_evaluation_expression_schema',
  files('test_evaluation_expression_schema.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_expression_schema', expression_schema_exe,
  suite: ['unit', 'tsan'], timeout: 120)

empty_expression_sources_exe = executable('test_evaluation_empty_expression_sources',
  files('test_evaluation_empty_expression_sources.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_empty_expression_sources', empty_expression_sources_exe,
  suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)

seed_physical_exe = executable('test_evaluation_seed_physical',
  files('test_evaluation_seed_physical.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
# The complete physical matrix exceeded its 120-second CI watchdog in
# PR run 43610325434. Preserve every family and its original timeout.
foreach family : [
  ['matrix', '--matrix'],
  ['histories', '--histories'],
  ['component_1', '--component-1'],
  ['component_unloaded', '--component-unloaded'],
  ['component_5', '--component-5'],
  ['resource', '--resource-only'],
  ['paid_tails', '--paid-tails'],
  ['malformed', '--malformed'],
  ['init', '--init'],
]
  test('evaluation_seed_physical_' + family[0], seed_physical_exe,
    args: [family[1]],
    suite: ['unit', 'tsan', 'evaluation_seed_physical']
      + (family[0] == 'matrix' ? [] : ['tsan-pr-exempt']), timeout: 120)
endforeach

seed_private_compact_exe = executable('test_evaluation_seed_private_compact',
  files('test_evaluation_seed_private_compact.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_TEST_RELATION_RESIZE_HOOK=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
test('evaluation_seed_private_compact', seed_private_compact_exe,
  suite: ['unit', 'tsan'], timeout: 120)

# Actual raw allocation ordinals and source-admission seams share one library.
radix_workspace_hook_src = files('../wirelog/columnar/relation.c',
  '../wirelog/columnar/memory_governor.c', '../wirelog/evaluation_control.c')
radix_workspace_common_src = []
foreach source : testlib_prod_src
  if not radix_workspace_hook_src.contains(source)
    radix_workspace_common_src += source
  endif
endforeach
assert(radix_workspace_common_src.length() + 3 == testlib_prod_src.length(),
  'radix fixture replaces exactly relation/governor/control')
radix_workspace_hook_lib = static_library('testlib_radix_workspace_hooks',
  radix_workspace_hook_src,
  objects: testlib_prod.extract_objects(radix_workspace_common_src),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: testlib_prod_c_args + ['-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
    '-DWL_TEST_CONSOLIDATE_ALLOC_HOOK=1'],
  override_options: ['unity=off', 'b_lto=false'])
radix_workspace_attempt_exe = executable('test_evaluation_radix_workspace',
  files('test_evaluation_radix_workspace.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1',
    '-DWL_TEST_CONSOLIDATE_ALLOC_HOOK=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [radix_workspace_hook_lib])
test('evaluation_radix_workspace', radix_workspace_attempt_exe,
  suite: ['unit', 'tsan'], timeout: 120)

# Captured before the cursor refactor through actual raw compiler/session paths.
recursive_cursor_parity_exe = executable('test_recursive_cursor_parity',
  files('test_recursive_cursor_parity.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod])
test('recursive_cursor_parity', recursive_cursor_parity_exe,
  args: files('data/recursive_cursor_baseline.txt'),
  suite: ['unit', 'tsan'], timeout: 120)
recursive_scalar_union_exe = executable('test_evaluation_recursive_scalar_union',
  files('test_evaluation_recursive_scalar_union.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod])
test('evaluation_recursive_scalar_union', recursive_scalar_union_exe,
  suite: ['unit', 'tsan'], timeout: 120)
recursive_filter_seed_exe = executable('test_evaluation_recursive_filter_seed',
  files('test_evaluation_recursive_filter_seed.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod])
test('evaluation_recursive_inferred_prior', recursive_filter_seed_exe,
  args: ['inferred-prior'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_int64_unary_arms', recursive_filter_seed_exe,
  args: ['unary-arms'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_int64_snapshot', recursive_filter_seed_exe,
  args: ['snapshot'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_join_right_predicate', recursive_filter_seed_exe,
  args: ['join-right'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_int64_scalar_domains', recursive_filter_seed_exe,
  args: ['scalar-domains'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)

recursive_scalar_carriers_exe = executable('test_evaluation_recursive_scalar_carriers',
  files('test_evaluation_recursive_scalar_carriers.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod])
# The alternate compiler emits all rotated copies into one serial operator list.
# Keep the alternate planner's sanitizer registration out of the full-LTO unit.
flat_planner = static_library('testlib_flat_planner', '../wirelog/exec_plan_gen.c',
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: testlib_prod_c_args + ['-DENABLE_K_FUSION=0'],
  override_options: ['b_lto=false'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep])
recursive_probe_flat_exe = executable('test_evaluation_join_probes_flat',
  [files('test_evaluation_join_probes.c'), join_probe_matrix_h],
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [flat_planner, testlib_prod])
test('evaluation_join_probes_recursive-prefilter-flat', recursive_probe_flat_exe,
  args: ['recursive-prefilter'],
  suite: ['unit', 'tsan', 'evaluation_join_hosts', 'evaluation_join_probes'],
  timeout: 60)
test('evaluation_join_probes_recursive-anti-flat', recursive_probe_flat_exe,
  args: ['recursive-anti'],
  suite: ['unit', 'tsan', 'evaluation_join_hosts', 'evaluation_join_probes'],
  timeout: 60)
recursive_scalar_flat_exe = executable('test_evaluation_recursive_scalar_flat',
  files('test_evaluation_recursive_scalar_carriers.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: testlib_prod_c_args + ['-DWL_TEST_FLAT_SCALAR_PLANNER=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [flat_planner, testlib_prod])
test('evaluation_recursive_scalar_flat', recursive_scalar_flat_exe,
  args: ['nonlinear'], suite: ['unit', 'tsan'], timeout: 120)
# The two expression families of shape 19 exercise independent public sessions.
fusion_group_parts = {
  '': ['fusion_group', '16-17'],
  '_shape18': ['fusion_group', '18'],
  '_shape19': ['fusion_group', '19', '1'],
  '_shape19_expr2': ['fusion_group', '19', '2'],
}
foreach suffix, group_args : fusion_group_parts
  test('evaluation_recursive_scalar_flat_group' + suffix, recursive_scalar_flat_exe,
    args: group_args, suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
endforeach
test('evaluation_recursive_scalar_named_fusion', recursive_scalar_carriers_exe,
  args: ['named-fusion'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_scalar_named_heads', recursive_scalar_carriers_exe,
  args: ['named-heads'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
# At 120 s it took 812.9 s of 960 s on the gcc TSan leg (x8) of CI Main run
# 52115887126 (#2566).
test('evaluation_recursive_scalar_joined_arms', recursive_scalar_carriers_exe,
  args: ['joined-arms'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 240)
test('evaluation_recursive_scalar_carriers', recursive_scalar_carriers_exe, suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_filtered_scalar_carriers', recursive_scalar_carriers_exe,
  args: ['filters'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_scalar_fusion', recursive_scalar_carriers_exe,
  args: ['nonlinear'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
foreach family : ['peer', 'reader', 'prior', 'peers', 'strata', 'inferred', 'prior_right']
  test('evaluation_recursive_scalar_flat_cross_' + family, recursive_scalar_flat_exe,
    args: ['k-cross', family], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
  test('evaluation_recursive_scalar_fusion_cross_' + family, recursive_scalar_carriers_exe,
    args: ['k-cross', family], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
  test('evaluation_recursive_scalar_fusion_cross_' + family + '_batch', recursive_scalar_carriers_exe,
    args: ['k-cross', family], env: ['WIRELOG_JOIN_BATCH_BYTES=128'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
endforeach
foreach suffix, group_args : fusion_group_parts
  test('evaluation_recursive_scalar_fusion_group' + suffix, recursive_scalar_carriers_exe,
    args: group_args, suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
endforeach
# At 120 s it took 808.0 s of 960 s on the gcc TSan leg (x8) of CI Main run
# 52224494862 (#2566).
test('evaluation_recursive_scalar_flat_mixed', recursive_scalar_flat_exe,
  args: ['fusion_mixed'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 240)
test('evaluation_nonrecursive_insert_slices', recursive_scalar_carriers_exe,
  args: ['nonrecursive-slices'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_nonrecursive_insert_slices_batch', recursive_scalar_carriers_exe,
  args: ['nonrecursive-slices-batch'], env: ['WIRELOG_JOIN_BATCH_BYTES=128'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_scalar_join_order', recursive_scalar_carriers_exe,
  args: ['join-order'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_scalar_join_order_batch', recursive_scalar_carriers_exe,
  args: ['join-order'], env: ['WIRELOG_JOIN_BATCH_BYTES=128'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_scalar_join_order_strict', recursive_scalar_carriers_exe,
  args: ['join-order'], env: ['WIRELOG_JOIN_BATCH_BYTES=128', 'WIRELOG_JOIN_BATCH_STRICT=1'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_scalar_fusion_mixed', recursive_scalar_carriers_exe,
  args: ['fusion_mixed'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_scalar_fusion_mixed_batch', recursive_scalar_carriers_exe,
  args: ['fusion_mixed', '20-21'], env: ['WIRELOG_JOIN_BATCH_BYTES=128'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_scalar_fusion_mixed_batch_shape22', recursive_scalar_carriers_exe,
  args: ['fusion_mixed', '22'], env: ['WIRELOG_JOIN_BATCH_BYTES=128'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
foreach suffix, group_args : fusion_group_parts
  test('evaluation_recursive_scalar_fusion_group_batch' + suffix, recursive_scalar_carriers_exe,
    args: group_args, env: ['WIRELOG_JOIN_BATCH_BYTES=128'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
endforeach
# At 120 s it timed out at 960 s on the gcc TSan leg (x8) of CI Main run
# 52275912626 (#2566).
test('evaluation_recursive_scalar_fusion_batch', recursive_scalar_carriers_exe,
  args: ['nonlinear'], env: ['WIRELOG_JOIN_BATCH_BYTES=128'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 240)
test('evaluation_recursive_scalar_carriers_snapshot', recursive_scalar_carriers_exe,
  args: ['snapshot'], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
test('evaluation_recursive_int64_map', recursive_filter_seed_exe,
  args: ['map'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_filter_seed', recursive_filter_seed_exe,
  suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_dual_arm', recursive_filter_seed_exe,
  args: ['dual'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_int64_named_snapshot', recursive_filter_seed_exe,
  args: ['numeric-named-snapshot'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_int64_named_head', recursive_filter_seed_exe,
  args: ['numeric-named'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_named_peer', recursive_filter_seed_exe,
  args: ['named-peer'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_feedback_callback', recursive_filter_seed_exe,
  args: ['feedback'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_join_forward_refusals', test_evaluation_expression_extensions_exe,
     args: ['join-forward'], suite: ['unit', 'tsan'], timeout: 120)

# #2299 actual inline-seed canonical host and owning cleanup tails.
seed_hosts_exe = executable('test_evaluation_seed_hosts',
  files('test_evaluation_seed_hosts.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1', '-DWL_COLUMNAR_MEMORY_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod_memory_hooks],
)
# All dynamic frontiers are partitioned by ordinal modulo32; no coverage cap
# depends on how many actual turns a profile discovers. Keep the full no-arg
# runner available locally, with bounded CI jobs under allocator perturbation.
foreach family : [
  'recursive-feedback',
  'recursive-identity',
  'healthy-successor',
  'maintenance-overflows',
  'maintenance-credit',
  'maintenance-native-underflows',
  'maintenance-refusals',
  'maintenance-native-dispose',
  'positives',
  'retirement',
  'declared-lifecycle',
  'stops',
  'child-error',
  'governor-denials',
  'name-vectors',
  'committed-end',
  'unloaded',
  'unloaded-stops',
  'unloaded-history',
  'unloaded-lifecycle',
  'snapshot-boundary',
  'partial-init',
  'birth-failures',
  'compact-recompute',
  'retained-header-end',
  'parent-gate-literals',
  'arena-attempt-restoration',
  'partial-header-close',
]
  test('evaluation_seed_hosts_' + family, seed_hosts_exe,
    args: [family],
    suite: ['unit', 'tsan', 'evaluation_seed_hosts']
      + (family == 'positives' ? [] : ['tsan-pr-exempt']), timeout: 120)
endforeach
foreach strict : [0, 1]
  test('evaluation_seed_hosts_batch_' + strict.to_string(), seed_hosts_exe,
    args: ['batch-seed', strict.to_string()],
    env: ['WIRELOG_JOIN_BATCH_BYTES=128', 'WIRELOG_JOIN_BATCH_STRICT=' + strict.to_string()],
    suite: ['unit', 'tsan', 'evaluation_seed_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach
test('evaluation_seed_hosts_inactive_destructor', seed_hosts_exe,
  args: ['inactive-destructor'], suite: ['unit', 'tsan', 'evaluation_seed_hosts'], timeout: 120)
foreach observed : range(2)
  test('evaluation_seed_hosts_retry_suffix_' + observed.to_string(), seed_hosts_exe,
    args: ['retry-suffix', observed.to_string()],
    suite: ['unit', 'tsan', 'evaluation_seed_hosts', 'tsan-pr-exempt'], timeout: 120)
  test('evaluation_seed_hosts_reader_binding_' + observed.to_string(), seed_hosts_exe,
    args: ['reader-binding', observed.to_string()],
    suite: ['unit', 'tsan', 'evaluation_seed_hosts', 'tsan-pr-exempt'], timeout: 120)
  foreach shard : range(32)
    foreach family : ['frontier', 'partial-headers']
      test('evaluation_seed_hosts_' + family + '_' + observed.to_string() + '_' + shard.to_string(),
        seed_hosts_exe, args: [family, observed.to_string(), shard.to_string()],
        suite: ['unit', 'tsan', 'evaluation_seed_hosts', 'tsan-pr-exempt'], timeout: 120)
    endforeach
  endforeach
endforeach

# Every frontier discovered on the newly admitted declared observed plan is
# replayed exactly once across these shards, with both Original-END histories.
foreach shard : range(32)
  test('evaluation_seed_hosts_declared_frontier_' + shard.to_string(), seed_hosts_exe,
    args: ['declared-frontier', '1', shard.to_string()],
    suite: ['unit', 'tsan', 'evaluation_seed_hosts', 'evaluation_declared_seed', 'tsan-pr-exempt'], timeout: 120)
endforeach

# Genuine unloaded head, with empty and preinserted body inputs. Every ordinal
# is replayed with and without a successor across the complete modulo32 census.
foreach observed : range(2)
  foreach shard : range(32)
    test('evaluation_seed_hosts_unloaded_frontier_' + observed.to_string() + '_' + shard.to_string(),
      seed_hosts_exe, args: ['unloaded-frontier', observed.to_string(), shard.to_string()],
      suite: ['unit', 'tsan', 'evaluation_seed_hosts', 'evaluation_unloaded_seed', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

# Ordinary unary STRING through the actual issued Source BANK metadata path.
evaluation_recursive_string_source_exe = executable(
  'test_evaluation_recursive_string_source',
  files('test_evaluation_recursive_string_source.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  link_with: [testlib_prod],
)
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_source_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_source_exe,
      args: [heads.to_string(), observed.to_string()],
      env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_source'], timeout: 120)
    foreach ack_stop : ['ack_dispatch', 'ack_prepare', 'ack_commit', 'ack_inert']
      test('evaluation_recursive_string_source_@0@_@1@_@2@'.format(heads, observed, ack_stop),
        evaluation_recursive_string_source_exe,
        args: [heads.to_string(), observed.to_string(), ack_stop],
        env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
        suite: ['unit', 'tsan', 'evaluation_recursive_string_source'], timeout: 120)
    endforeach
    test('evaluation_recursive_string_source_@0@_@1@_main_classifier'.format(heads, observed),
      evaluation_recursive_string_source_exe,
      args: [heads.to_string(), observed.to_string(), 'main_classifier'],
      env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_source'], timeout: 120)
    foreach stop : range(1, 74)
      test('evaluation_recursive_string_source_@0@_@1@_stop_@2@'.format(heads, observed, stop),
        evaluation_recursive_string_source_exe,
        args: [heads.to_string(), observed.to_string(), stop.to_string()],
        env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
        suite: ['unit', 'tsan', 'evaluation_recursive_string_source'], timeout: 120)
    endforeach
  endforeach
endforeach

foreach observed : [0, 1]
  foreach cut : range(1, 16)
    mode = 'status_transport_' + cut.to_string()
    test('evaluation_recursive_string_source_2_@0@_@1@'.format(observed, mode),
      evaluation_recursive_string_source_exe,
      args: ['2', observed.to_string(), mode],
      env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_source'], timeout: 120)
  endforeach
  foreach mode : ['status_retire', 'status_original', 'status_receipt', 'status_ack', 'status_birth']
    test('evaluation_recursive_string_source_2_@0@_@1@'.format(observed, mode),
      evaluation_recursive_string_source_exe,
      args: ['2', observed.to_string(), mode],
      env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_source'], timeout: 120)
  endforeach
endforeach

# Declared unary STRING SCCs through the actual retained Session transaction.
evaluation_recursive_string_exe = executable('test_evaluation_recursive_string',
  files('test_evaluation_recursive_string.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod])
foreach diff : ['0', '1']
  test('evaluation_recursive_nullary_' + diff, evaluation_recursive_string_exe,
    args: ['nullary'], env: ['WIRELOG_DIFF_ENABLED=' + diff],
    suite: ['unit', 'tsan'], timeout: 120)
endforeach
test('evaluation_recursive_float_identity', evaluation_recursive_string_exe,
  args: ['float-identity'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_numeric_rules', evaluation_recursive_string_exe,
  args: ['numeric-rules'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_wide', evaluation_recursive_string_exe,
  args: ['wide'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_int32_identity', evaluation_recursive_string_exe,
  args: ['integer'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_upper', evaluation_recursive_string_exe,
  args: ['upper'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_trim', evaluation_recursive_string_exe,
  args: ['trim'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_trim_recovery', evaluation_recursive_string_exe,
  args: ['trim-recovery'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_filter', evaluation_recursive_string_exe,
  args: ['filter'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_feedback_map', evaluation_recursive_string_exe,
  args: ['feedback-map'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_host_pairs', evaluation_recursive_string_exe,
  args: ['host-pairs'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_two_head_feedback', evaluation_recursive_string_exe,
  args: ['two-head-feedback'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_self_only_projection', evaluation_recursive_string_exe,
  args: ['self-only'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_two_head_expression', evaluation_recursive_string_exe,
  args: ['two-head-expression'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_nested_map', evaluation_recursive_string_exe,
  args: ['nested-map'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_rows', evaluation_recursive_string_exe,
  args: ['rows'], suite: ['unit', 'tsan'], timeout: 120)
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_stops_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['stops', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach
test('evaluation_recursive_string_refusals', evaluation_recursive_string_exe,
  args: ['refusals'], suite: ['unit', 'tsan'], timeout: 120)
test('evaluation_recursive_string_failures', evaluation_recursive_string_exe,
  args: ['failures'], suite: ['unit', 'tsan'], timeout: 120)

# Every reached metadata/bottom cut is assigned to exactly one modulo16 shard.
# Existing normal watchdogs remain; focused representatives are separate tests.
# The exhaustive cut matrices below create no thread, so the PR TSan lanes
# skip them through suite tsan-pr-exempt (#2473): build-primary proves they
# stay thread-free, and the focused representatives keep running under TSan.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    foreach shard : range(16)
      foreach family : ['metadata_cuts', 'bottom_cuts']
        family_id = family == 'metadata_cuts' ? '0' : '1'
        test('evaluation_recursive_string_@0@_@1@_@2@_@3@'.format(family, heads, observed, shard),
          evaluation_recursive_string_exe,
          args: ['lifecycle', family_id, heads.to_string(), observed.to_string(), shard.to_string(), '16'],
          suite: ['unit', 'tsan', 'evaluation_recursive_string_cuts', 'tsan-pr-exempt'], timeout: 120)
      endforeach
    endforeach
    test('evaluation_recursive_string_bottom_alloc_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['lifecycle', '2', heads.to_string(), observed.to_string(), '0', '1'],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_cuts', 'tsan-pr-exempt'], timeout: 120)
    test('evaluation_recursive_string_focused_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['lifecycle', '4', heads.to_string(), observed.to_string(), '0', '1'],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_focused']
        + (heads == 2 ? ['tsan-pr-exempt'] : []), timeout: 120)
  endforeach
endforeach

# Public active-round CANCEL/WORK representatives; public END remains open.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    foreach shard : range(16)
      foreach family : ['public_cuts', 'public_focused']
        family_id = family == 'public_cuts' ? '0' : '1'
        exempt_public = family == 'public_cuts' or shard > 0 or heads == 2
        test('evaluation_recursive_string_@0@_@1@_@2@_@3@'.format(family, heads, observed, shard),
          evaluation_recursive_string_exe,
          args: ['public', family_id, heads.to_string(), observed.to_string(), shard.to_string(), '16'],
          suite: ['unit', 'tsan', 'evaluation_recursive_string_@0@'.format(family)]
            + (exempt_public ? ['tsan-pr-exempt'] : []), timeout: 120)
      endforeach
    endforeach
  endforeach
endforeach

# Existing scalar MAIN continuation, sticky WORK and genuine fresh-action guard.
foreach mode : range(5)
  foreach heads : [1, 2]
    foreach observed : [0, 1]
      retirement_rep = mode in [0, 1] and heads == 1 and observed == 1
      test('evaluation_recursive_string_retirement_@0@_@1@_@2@'.format(mode, heads, observed),
        evaluation_recursive_string_exe,
        args: ['retirement', mode.to_string(), heads.to_string(), observed.to_string()],
        suite: ['unit', 'tsan', 'evaluation_recursive_string_retirement']
          + (retirement_rep ? [] : ['tsan-pr-exempt']), timeout: 120)
    endforeach
  endforeach
endforeach

# Actual observed CONCAT ownership after Original END; successor is separate.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_ended_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['ended', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_ended']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Register shards 1..15 in every build as tsan-pr-exempt; focused shard 0/16 stays in PR TSan.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    foreach shard : range(1, 16)
      test('evaluation_recursive_string_endstage_@0@_@1@_@2@'.format(heads, observed, shard),
        evaluation_recursive_string_exe,
        args: ['endstage', heads.to_string(), observed.to_string(), shard.to_string(), '16'],
        suite: ['unit', 'tsan', 'evaluation_recursive_string_endstage', 'tsan-pr-exempt'], timeout: 120)
    endforeach
    test('evaluation_recursive_string_endstage_focused_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['endstage', heads.to_string(), observed.to_string(), '0', '16'],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_endstage_focused']
        + (heads == 2 ? ['tsan-pr-exempt'] : []), timeout: 120)
  endforeach
endforeach

# Controlled persistent image/slot malloc failure, preserving natural retries.
foreach pair : [['scalar', 'observed'], ['scalar', 'plain'], ['scalar', 'snapshot'], ['inline', 'observed']]
  foreach mode : ['index-image-nomem', 'index-slots-nomem']
    test('evaluation_join_cache_@0@_@1@_@2@'.format(pair[0], pair[1], mode),
      test_evaluation_join_cache_exe, args: [pair[0], pair[1], mode],
      suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

# Existing-entry metadata malloc failures after distinct copied prefixes.
foreach pair : [['scalar', 'observed'], ['scalar', 'plain'], ['scalar', 'snapshot'], ['inline', 'observed']]
  foreach mode : ['index-first-name-nomem', 'index-first-keys-nomem', 'index-second-name-nomem', 'index-second-keys-nomem']
    test('evaluation_join_cache_@0@_@1@_@2@'.format(pair[0], pair[1], mode),
      test_evaluation_join_cache_exe, args: [pair[0], pair[1], mode],
      suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

# Replacement index allocations: unallocated header through owned array prefix.
foreach pair : [['scalar', 'observed'], ['scalar', 'plain'], ['scalar', 'snapshot'], ['inline', 'observed']]
  foreach mode : ['index-header-nomem', 'index-keys-nomem', 'index-heads-nomem', 'index-next-nomem']
    test('evaluation_join_cache_@0@_@1@_@2@'.format(pair[0], pair[1], mode),
      test_evaluation_join_cache_exe, args: [pair[0], pair[1], mode],
      suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

# Complete frame-present child-unbound END representatives, all four fixtures.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_unbound_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['unbound', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_unbound']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Recovery through the bounded private JOIN while an external pin remains live.
foreach mode : ['pin-cancel', 'pin-work']
  test('evaluation_join_cache_scalar_observed_' + mode, test_evaluation_join_cache_exe,
    args: ['scalar', 'observed', mode],
    suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach

# Runtime typed-key/payload reuse; finite public history and raw DIFF compatibility.
join_runtime_cache_exe = executable('test_evaluation_join_runtime_cache',
  files('test_evaluation_join_runtime_cache.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod])
foreach kind : range(3)
  foreach route : range(3)
    test('evaluation_join_runtime_cache_@0@_@1@'.format(kind, route),
      join_runtime_cache_exe, args: [kind.to_string(), route.to_string(), 'healthy'],
      suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
  endforeach
  test('evaluation_join_runtime_cache_seed_@0@'.format(kind),
    join_runtime_cache_exe, args: [kind.to_string(), '0', 'seed'],
    suite: ['unit', 'tsan', 'evaluation_join_hosts']
      + (kind == 0 ? [] : ['tsan-pr-exempt']), timeout: 120)
endforeach
foreach mode : ['cancel', 'nomem', 'pin']
  test('evaluation_join_runtime_cache_' + mode, join_runtime_cache_exe,
    args: ['2', '0', mode], suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach

# Genuine deferred invalidation under two differential pins, then last-release reset.
foreach pair : [[0, 0], [1, 1], [2, 2]]
  test('evaluation_join_runtime_cache_deferred_@0@'.format(pair[0]),
    join_runtime_cache_exe, args: [pair[0].to_string(), pair[1].to_string(), 'deferred'],
    suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach
foreach mode : ['deferred-cancel', 'deferred-work']
  test('evaluation_join_runtime_cache_' + mode, join_runtime_cache_exe,
    args: ['2', '0', mode], suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach

# Shared raw DIFFERENTIAL producer causes, then genuine public ordinary cache reuse.
foreach mode : ['raw-clone-denied', 'raw-growth-denied', 'raw-clone-nomem',
                'raw-cold-clone-nomem', 'raw-clone-keys-nomem', 'raw-clone-heads-nomem',
                'raw-clone-next-nomem', 'raw-growth-heads-nomem', 'raw-growth-next-nomem',
                'raw-active', 'raw-pin']
  test('evaluation_join_runtime_cache_' + mode, join_runtime_cache_exe,
    args: ['2', '1', mode], suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach

# Complete ordinary/compiler predicate-chain acceptance, with actual public histories.
join_acceptance_exe = executable('test_evaluation_join_acceptance',
  files('test_evaluation_join_acceptance.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod])
foreach route : ['plain', 'observed', 'snapshot']
  test('evaluation_join_cache_scalar_' + route + '_finance-birth',
       test_evaluation_join_cache_exe, args: ['scalar', route, 'finance-birth'],
       suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach
foreach mode : ['chains', 'probe-chains', 'expressions', 'expression-faults', 'selectors', 'fallbacks', 'cache-clear-cycle', 'running-growth']
  test('evaluation_join_acceptance_' + mode, join_acceptance_exe, args: [mode],
    suite: ['unit', 'tsan', 'evaluation_join_hosts']
      + (mode == 'chains' ? [] : ['tsan-pr-exempt']), timeout: 120)
endforeach

# Few missing distinct ownership prefixes; do not import the old56-case matrix.
foreach mode : ['index-new-key0-name', 'index-new-key0-keys', 'index-new-key1-keys', 'index-key1-next', 'index-key1-denied']
  test('evaluation_join_cache_scalar_observed_' + mode,
    test_evaluation_join_cache_exe, args: ['scalar', 'observed', mode],
    suite: ['unit', 'tsan', 'evaluation_join_hosts', 'tsan-pr-exempt'], timeout: 120)
endforeach

# Bound framed children after their numeric executor has closed.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_cleared_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['cleared', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_cleared']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Frame-absent retained receipt custody, using every discovered endpoint.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_receipt_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['receipt', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_receipt']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Audit every eligible EVALUATE observation against disjoint custody families.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_partition_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['partition', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_partition']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Exact insertion-delta names consumed by natural K-fusion and direct caches.
test_evaluation_materialized_selectors_exe = executable(
  'test_evaluation_materialized_selectors',
  files('test_evaluation_materialized_selectors.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS=1'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
# The alternate generator exports the actual serial DELTA_COPIES plan.
# It shares the production runtime with the preserved-fusion executable.
test_evaluation_materialized_flat_selector_exe = executable(
  'test_evaluation_materialized_flat_selector',
  files('test_evaluation_materialized_selectors.c'),
  include_directories: [wirelog_inc, wirelog_src_inc],
  c_args: testlib_prod_c_args,
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [flat_planner, testlib_prod],
)
foreach flat_case : ['fusion-root-4-flat-ids-max-proof-ack-step', 'fusion-root-4-flat-ids-max-proof-native-status-snapshot', 'fusion-root-4-flat', 'fusion-root-4-flat-step', 'fusion-root-4-flat-ids-ack-step', 'fusion-root-4-flat-ids-native-status-snapshot']
  test('evaluation_materialized_selectors_' + flat_case,
       test_evaluation_materialized_flat_selector_exe, args: [flat_case],
       suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)
endforeach
foreach selector_case : ['hash', 'cache', 'natural', 'root', 'root-recovery', 'root-recovery-work', 'root-recovery-loan', 'root-sticky', 'root-sticky-cancel', 'root-sticky-ended', 'root-sticky-successor', 'request-copy-step', 'request-copy-snapshot', 'request-rebegin-step', 'request-rebegin-snapshot', 'native-race-step', 'native-race-snapshot', 'native-race-cancel-step', 'native-race-cancel-snapshot', 'native-race-tail-step', 'native-race-tail-snapshot', 'native-initial-step', 'native-initial-snapshot', 'native-initial-alloc-step', 'native-initial-mutex-snapshot', 'live-alloc-step-advance', 'live-mutex-snapshot-ack', 'original-pin-step', 'original-pin-snapshot', 'root-ack-stop-out', 'root-ack-stop-max', 'root-ack-stop-in', 'root-ack-stop-roll', 'live-alloc-reserve-step-status', 'live-alloc-reserve-snapshot-status', 'live-ids-reserve-step-status', 'live-ids-reserve-snapshot-status', 'live-ids-reserve-tail-cancel-step-status', 'live-ids-reserve-tail-work-snapshot-status', 'fusion-root-1-step', 'fusion-root-1-ids-status-step', 'fusion-root-1-ids-max-proof-status-step', 'fusion-root-1-ids-max-proof-native-ack-snapshot', 'fusion-root-1-ids-native-ack-snapshot', 'fusion-root-2-snapshot', 'fusion-root-4-step', 'fusion-root-4-snapshot', 'fusion-root-4-raw', 'fusion-root-4-parallel', 'fusion-root-5-step', 'fusion-root-6-snapshot', 'live-ids-fusion4-reserve-step-status', 'live-ids-fusion4-reserve-snapshot-status', 'root-ack-stop-early', 'root-ack-stop-refusal', 'root-ack-stop-refusal-in', 'root-ack-stop-refusal-late', 'root-ack-stop-refusal-tls', 'root-ack-stop-refusal-entry']
  test('evaluation_materialized_selectors_' + selector_case,
       test_evaluation_materialized_selectors_exe, args: [selector_case],
       suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)
endforeach
foreach route : ['step', 'snapshot']
  foreach boundary : ['parked-limit-half', 'parked-limit-high', 'parked-limit-max', 'live-ids-parked', 'live-alloc-parked', 'live-alloc-parked-ack', 'live-ids-reserve-depleted', 'live-ids-reserve-depleted-repeat', 'live-ids-reserve-depleted-short', 'live-ids-reserve-depleted-exact']
    mode = boundary + '-' + route
    test('evaluation_materialized_selectors_' + mode,
         test_evaluation_materialized_selectors_exe, args: [mode],
         suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)
  endforeach
  foreach action : ['advance', 'status', 'ack']
    foreach fault : ['ids', 'stop', 'ids-roll', 'stop-roll']
      mode = 'live-' + fault + '-' + route + '-' + action
      test('evaluation_materialized_selectors_' + mode,
           test_evaluation_materialized_selectors_exe, args: [mode],
           suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)
    endforeach
  endforeach
endforeach

# Genuine END and successor recovery for every discovered fresh retirement class.
# GCC TSan exceeds the unsharded watchdog; two modulo shards retain every cut.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    foreach shard : range(2)
      owner_rep = heads == 1 and observed == 1 and shard == 0
      test('evaluation_recursive_string_owner_@0@_@1@_@2@'.format(heads, observed, shard),
        evaluation_recursive_string_exe,
        args: ['owner', heads.to_string(), observed.to_string(), shard.to_string(), '2'],
        suite: ['unit', 'tsan', 'evaluation_recursive_string_owner']
          + (owner_rep ? [] : ['tsan-pr-exempt']), timeout: 120)
    endforeach
  endforeach
endforeach

# Full selected-MAIN class endpoints: ASan full cell exceeds120s, so all cuts
# are assigned exactly once to eight modulo shards; both END outcomes remain.
# At 120 s every two-head shard used 80% or more of its budget in CI Main:
# up to 940.3 s of 960 s on the gcc TSan leg (x8, run 52115887126) and
# 215.0 s of 240 s on the gcc ASan leg (x2, run 52275912626) (#2566).
foreach heads : [1, 2]
  foreach observed : [0, 1]
    foreach shard : range(8)
      test('evaluation_recursive_string_mainowner_@0@_@1@_@2@'.format(heads, observed, shard),
        evaluation_recursive_string_exe,
        args: ['mainowner', heads.to_string(), observed.to_string(), shard.to_string(), '8'],
        suite: ['unit', 'tsan', 'evaluation_recursive_string_mainowner', 'tsan-pr-exempt'],
        timeout: heads == 2 ? 240 : 120)
    endforeach
  endforeach
endforeach

# Noncircular census of every observed retirement/MAIN marker combination.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_owner_audit_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['owner-audit', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_owner_audit']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Actual prepublication observer BASELINE END and live successor histories.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_observer_baseline_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['observer-baseline', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_observer_end']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Actual prepublication observer EVENTS END and live successor histories.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_observer_events_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['observer-events', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_observer_end']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Audit every phase 9/10 public return independently of the selected cuts.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_observer_audit_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['observer-audit', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_observer_end']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Exact observed-retraction producer keys and transactional signed consumers.
test_evaluation_retraction_domains_exe = executable(
  'test_evaluation_retraction_domains',
  files('test_evaluation_retraction_domains.c'),
  c_args: ['-DWL_SESSION_TEST_HOOKS', '-DWL_TEST_RELATION_RESIZE_HOOK'],
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [nanoarrow_dep, threads_dep, xxhash_dep, mbedtls_dep, math_dep],
  link_with: [testlib_prod],
)
foreach retraction_case : ['public', 'staging', 'typed', 'faults', 'stops', 'metadata', 'seed_baseline', 'seed_recovery']
  test('evaluation_retraction_domains_' + retraction_case,
       test_evaluation_retraction_domains_exe, args: [retraction_case],
       suite: ['unit', 'tsan', 'evaluation_join_hosts'], timeout: 120)
endforeach

# END during actual prepublication release of the old readers.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_readers_end_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['readers-end', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_prepublication_end']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# END during actual reversible role-3 claims before publication.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_claims_end_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['claims-end', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_prepublication_end']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Full prepublication public-return domain before endpoint selection.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_prepublication_audit_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['prepublication-audit', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_prepublication_end']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# Actual configured work exhaustion at the prepublication cutoff.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_cutoff_stop_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['cutoff-stop', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_cutoff']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
    test('evaluation_recursive_string_cutoff_audit_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['cutoff-audit', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_cutoff']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# ASan and TSan pilots approached the watchdog. Partition the full endpoint
# union across eight shards and run both END outcomes on the same shard.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    foreach phase : ['retire', 'finish']
      foreach shard : range(8)
        test('evaluation_recursive_string_publication_@0@_@1@_@2@_@3@'.format(phase, heads, observed, shard),
          evaluation_recursive_string_exe,
          args: ['publication-' + phase, heads.to_string(), observed.to_string(), shard.to_string(), '8'],
          suite: ['unit', 'tsan', 'evaluation_recursive_string_publication_end', 'tsan-pr-exempt'], timeout: 120)
      endforeach
    endforeach
  endforeach
endforeach

# Count every postpublication return, including inactive completion tails.
foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_publication_audit_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['publication-audit', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_publication_end']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

foreach heads : [1, 2]
  foreach observed : [0, 1]
    test('evaluation_recursive_string_delivery_audit_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['delivery-audit', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_delivery']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
    test('evaluation_recursive_string_delivery_successor_@0@_@1@'.format(heads, observed),
      evaluation_recursive_string_exe,
      args: ['delivery-successor', heads.to_string(), observed.to_string()],
      suite: ['unit', 'tsan', 'evaluation_recursive_string_delivery']
        + (heads == 1 and observed == 1 ? [] : ['tsan-pr-exempt']), timeout: 120)
  endforeach
endforeach

# The combined extension test hit its GCC TSan watchdog. Give each session
# stop ABI/route and each other session family its own budget. Append these
# registrations to preserve the existing Meson slice order.
foreach route : range(3)
  foreach abi : range(2)
    test('evaluation_expression_extensions_session_stops_@0@_@1@'.format(abi, route),
      test_evaluation_expression_extensions_exe,
      args: ['session-stops', abi.to_string(), route.to_string()],
      suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 240)
  endforeach
endforeach

foreach group : ['session-positive', 'host-errors', 'public-errors']
  test('evaluation_expression_extensions_' + group.underscorify(),
    test_evaluation_expression_extensions_exe,
    args: [group], suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 240)
endforeach

test('evaluation_frontier_original_stops_second', test_evaluation_serial_exe,
     args: ['--frontier-original-stops', 'cancel-part', '1'],
     env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
     suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)

foreach part : ['2', '3', '4']
  foreach outcome, name : {'cancel': 'stops', 'work': 'work_stops'}
    test('evaluation_frontier_original_' + name + '_part_' + part,
         test_evaluation_serial_exe,
         args: ['--frontier-original-stops', outcome + '-part', part],
         env: ['WIRELOG_JOIN_BATCH_BYTES=', 'WIRELOG_JOIN_BATCH_STRICT='],
         suite: ['unit', 'tsan', 'tsan-pr-exempt'], timeout: 120)
  endforeach
endforeach

# Exercise the shipped CLI, since test_plugin_loader compiles its own loader.
if not mobile_cross
  adapter_args = [files('test_cli_adapter.py')[0], wirelog_cli.full_path()]
  adapter_deps = [wirelog_cli]
  if io_plugin_dlopen_option == 'enabled' and not is_windows
    adapter_args += [mock_plugin_lib.full_path(), mock_plugin_bad_abi_lib.full_path()]
    adapter_deps += [mock_plugin_lib, mock_plugin_bad_abi_lib]
  endif
  test('cli_adapter', baseline_py3, args: adapter_args, depends: adapter_deps,
       suite: 'cli', timeout: 120)
endif
