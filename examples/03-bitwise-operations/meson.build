# examples/03-bitwise-operations/meson.build
# Golden-output regression test for the bitwise permission example.
#
# The runner copies the example into a temporary tree, runs the CLI from its
# root and diffs the produced files against the committed ones, so nothing
# under the source tree is written.

py3 = find_program('python3', 'python', required: true)

test(
  'example_03_bitwise_operations_golden',
  py3,
  args: [
    meson.project_source_root() / 'examples' / 'golden_example_diff.py',
    '--cli', wirelog_cli.full_path(),
    '--root', meson.project_source_root(),
    '--dir', 'examples/03-bitwise-operations',
    '--program', 'bitwise_perms.dl',
    '--golden', 'access_output.csv',
    '--golden', 'combined_output.csv',
    '--golden', 'exclusive_output.csv',
    # The verification step the example's README documents.
    '--same', 'access_output.csv:expected_access.csv',
  ],
  depends: wirelog_cli,
  suite: 'examples',
  timeout: 120,
)
