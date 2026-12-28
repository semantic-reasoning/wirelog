# examples/08-delta-queries/meson.build
# Delta Queries demo using the wirelog_easy facade (#441)
#
# Include all wirelog sources directly (same pattern as wirelog_cli) to
# ensure proper linking under LTO. Linking against wirelog_static_lib fails
# on ubuntu-clang + LTO because the LTO plugin does not pull in all needed
# symbols from a static archive.

delta_demo = executable(
  'delta_demo',
  files('delta_demo.c'),
  wirelog_sources,
  config_h_file,
  include_directories: [wirelog_inc, wirelog_src_inc],
  dependencies: [threads_dep, zlib_dep, nanoarrow_dep, xxhash_dep, mbedtls_dep, math_dep],
  install: false,
)

# Golden-output regression test: run delta_demo and diff stdout against
# expected.txt, which is the output the README shows.
py3 = find_program('python3', 'python', required: true)
test(
  'example_08_delta_demo_golden',
  py3,
  args: [
    files('../09-retraction-basics/golden_diff.py')[0],
    delta_demo.full_path(),
    meson.current_source_dir() / 'expected.txt',
  ],
  depends: delta_demo,
  suite: 'examples',
  timeout: 120,
)
