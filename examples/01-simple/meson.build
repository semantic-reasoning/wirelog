# examples/01-simple/meson.build
# Golden-output regression test for the ancestry tutorial.
#
# ancestors_output.csv is not committed, so the runner checks the step the
# README documents: the produced file must match ancestors_expected.csv.
# The runner copies the example into a temporary tree and runs the CLI from
# its root, so nothing under the source tree is written.

py3 = find_program('python3', 'python', required: true)

test(
  'example_01_simple_golden',
  py3,
  args: [
    meson.project_source_root() / 'examples' / 'golden_example_diff.py',
    '--cli', wirelog_cli.full_path(),
    '--root', meson.project_source_root(),
    '--dir', 'examples/01-simple',
    '--program', 'ancestors.dl',
    '--same', 'ancestors_output.csv:ancestors_expected.csv',
  ],
  depends: wirelog_cli,
  suite: 'examples',
  timeout: 120,
)

test(
  'example_golden_reference',
  py3,
  args: [files('test_golden_reference.py')[0], wirelog_cli.full_path()],
  depends: wirelog_cli,
  suite: 'examples',
  timeout: 120,
)
