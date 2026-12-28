# examples/02-graph-reachability/meson.build
# Golden-output regression test for the flight reachability example.
#
# The runner copies the example into a temporary tree, runs the CLI from its
# root and diffs the produced file against the committed one, so nothing
# under the source tree is written.

py3 = find_program('python3', 'python', required: true)

test(
  'example_02_graph_reachability_golden',
  py3,
  args: [
    meson.project_source_root() / 'examples' / 'golden_example_diff.py',
    '--cli', wirelog_cli.full_path(),
    '--root', meson.project_source_root(),
    '--dir', 'examples/02-graph-reachability',
    '--program', 'graph_reachability.dl',
    '--golden', 'reachable_routes.csv',
  ],
  depends: wirelog_cli,
  suite: 'examples',
  timeout: 120,
)
