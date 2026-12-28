# examples/07-multi-source-analysis/meson.build
# Golden-output regression test for the multi-source integration example.
#
# The runner copies the example into a temporary tree, runs the CLI from its
# root and diffs the produced files against the committed ones, so nothing
# under the source tree is written.

py3 = find_program('python3', 'python', required: true)

test(
  'example_07_multi_source_analysis_golden',
  py3,
  args: [
    meson.project_source_root() / 'examples' / 'golden_example_diff.py',
    '--cli', wirelog_cli.full_path(),
    '--root', meson.project_source_root(),
    '--dir', 'examples/07-multi-source-analysis',
    '--program', 'multi_source.dl',
    '--golden', 'integrated_out.csv',
    '--golden', 'a_only_out.csv',
    '--golden', 'b_only_out.csv',
    '--golden', 'conflict_out.csv',
    '--golden', 'customers_per_country_out.csv',
    # The verification step the example's README documents.
    '--same', 'integrated_out.csv:expected_integrated.csv',
  ],
  depends: wirelog_cli,
  suite: 'examples',
  timeout: 120,
)
