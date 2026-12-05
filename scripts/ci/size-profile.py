#!/usr/bin/env python3
"""Capture and compare the resolved production Meson/toolchain size profile."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import re
import tempfile

# Options that are not part of the production recipe identity.
#
# The first group is environment/install-path specific and never belongs in a
# recipe fingerprint.  The second group (tests / examples / documentation /
# enable_fuzz) only adds extra, non-production build targets (test suites, demo
# executables, docs, the fuzz harness) and never alters how the production
# `wirelog` library is compiled or linked; the resolved effective_compile_/
# link_arguments and the binary size budget still guard any real recipe drift.
# Excluding them lets a PR introduce or toggle such an option (e.g. the new
# `examples` demos gate) without perturbing the size-comparison baseline, while
# every option that actually shapes the library (optimization, b_lto, mbedTLS,
# ...) stays fail-closed.
EXCLUDED_OPTIONS = {"prefix", "bindir", "datadir", "includedir", "infodir", "libdir",
                    "libexecdir", "localedir", "localstatedir", "mandir", "meson_command",
                    "sharedstatedir", "sysconfdir",
                    "tests", "examples", "documentation", "enable_fuzz"}
# Measurement-only options read as their default when a source tree predates
# them (#2370). A base without the option builds exactly what a head with it
# off builds; a head that enables it still differs and fails closed.
ABSENT_OPTION_DEFAULTS = {"wirelog_observation_meter": False}

def run(*args):
    return subprocess.check_output(args, text=True, stderr=subprocess.PIPE, encoding="utf-8")

def replace_root(value, root, placeholder):
    """Normalize supported Meson argv path operands, not arbitrary option text.

    Meson supplies separate operands as separate array entries. Attached
    include/search options and explicit path-valued options are recognized
    below; -Wl comma fields are interpreted only for known path options.
    Unknown options (notably -D definitions and linker sonames) stay literal.
    Never split on whitespace or scan a path's suffix for another root.
    """
    text = str(value)
    root = str(root)

    def path(operand):
        if operand == root:
            return placeholder
        if operand.startswith(root) and operand[len(root):len(root) + 1] in ("/", "\\"):
            return placeholder + operand[len(root):]
        return operand

    def attached(operand):
        for prefix in ("-isystem", "-iquote", "-idirafter", "-isysroot",
                       "-include", "-imacros", "-I", "-L", "-B",
                       "--sysroot=", "--ld-path="):
            if operand.startswith(prefix):
                return prefix + path(operand[len(prefix):])
        return path(operand)

    if not text.startswith("-Wl,"):
        return attached(text)

    # GNU-style linker forms emitted by Meson. Only rpath/rpath-link operands
    # are colon lists; punctuation in other paths is part of the path itself.
    path_options = {"-L", "--library-path", "--version-script", "--dynamic-list",
                    "-T", "--script", "-Map", "--sysroot", "--ld-path"}
    list_options = {"-rpath", "--rpath", "-rpath-link", "--rpath-link"}
    fields = text.split(",")
    index = 1
    while index < len(fields):
        option, equals, operand = fields[index].partition("=")
        if option in path_options | list_options:
            if not equals:
                index += 1
                if index == len(fields):
                    break
                operand = fields[index]
            normalized = (":".join(path(part) for part in operand.split(":"))
                          if option in list_options else path(operand))
            fields[index] = option + "=" + normalized if equals else normalized
        elif fields[index].startswith("-L"):
            fields[index] = "-L" + path(fields[index][2:])
        else:
            # An unknown option may consume the next field as literal text
            # (e.g. -soname,-L/src). Do not reinterpret its remaining fields.
            break
        index += 1
    return ",".join(fields)

def selected_linker_fingerprint(compiler, parameters):
    if not compiler:
        raise ValueError("production C compiler is unavailable for selected linker discovery")
    selected = []
    include_next = False
    for value in map(str, parameters):
        if include_next:
            selected.append(value)
            include_next = False
            continue
        if value == "-B":
            selected.append(value)
            include_next = True
        elif (value.startswith(("-B", "-fuse-ld=", "-Wl,-fuse-ld=", "--ld-path=",
                                "-Wl,--ld-path="))):
            selected.append(value)
    with tempfile.TemporaryDirectory(prefix="wirelog-linker-profile-") as temp:
        output = Path(temp) / "linker-version-probe"
        command = list(compiler) + selected + ["-Wl,--version", "-x", "c", "/dev/null", "-o", str(output)]
        try:
            result = subprocess.run(command, text=True, capture_output=True, check=False, encoding="utf-8")
        except OSError as exc:
            raise ValueError(f"could not query selected linker: {exc}") from exc
        transcript = result.stdout + "\n" + result.stderr
        recognizable = (r"GNU ld(?:\s|\()", r"GNU gold(?:\s|\()", r"LLD(?:\s|$)",
                        r"Apple ld(?:\s|$)", r"ld64(?:\s|$)")
        lines = [line.strip() for line in transcript.splitlines()
                 if any(re.search(pattern, line, re.IGNORECASE) for pattern in recognizable)]
        if result.returncode != 0 or not lines:
            raise ValueError("could not identify/version the selected linker; refusing unknown profile")
        return {"version_line": lines[-1], "selected_flags": selected}

def production_private_include(target, build):
    """Recognize one introspected Meson output's own private directory only.

    Unsupported/ambiguous layouts retain literal parameters. In particular,
    this does not infer a directory from version-looking text in user flags.
    """
    filenames = target.get("filename")
    if not isinstance(filenames, list) or len(filenames) != 1:
        return None
    if not isinstance(filenames[0], str):
        return None
    output = Path(filenames[0])
    if not output.is_absolute():
        return None
    try:
        relative = output.relative_to(build)
    except ValueError:
        return None
    if not relative.name or ".." in relative.parts:
        return None
    private = output.with_name(output.name + ".p")
    # Preserve any parent subdirectory, only alias the output-derived basename.
    return str(private), str(private.with_name("<PRODUCTION_PRIVATE>"))


def compile_private_includes(values, private):
    """Alias exact -I operands, never definitions, neighbors or link options."""
    result = list(values)
    if private is None:
        return result
    directory, alias = private
    for index, value in enumerate(values):
        if value == "-I" + directory:
            result[index] = "-I" + alias
        elif index and values[index - 1] == "-I" and value == directory:
            result[index] = alias
    return result


def capture(build_dir, source_dir, source_sha):
    build = Path(build_dir).resolve()
    source = Path(source_dir).resolve()
    info = json.loads(run("meson", "introspect", "--buildoptions", str(build)))
    options = {item["name"]: item.get("value") for item in info
               if item.get("name") not in EXCLUDED_OPTIONS}
    for name, default in ABSENT_OPTION_DEFAULTS.items():
        options.setdefault(name, default)
    compilers = json.loads(run("meson", "introspect", "--compilers", str(build)))
    tools = {}
    for machine, languages in sorted(compilers.items()):
        tools[machine] = {}
        for language, data in sorted(languages.items()):
            exe = list(data.get("exelist", []))
            linker = list(data.get("linker_exelist", []))
            target = None
            if exe:
                try:
                    target = run(*(exe + ["-dumpmachine"])).strip()
                except (OSError, subprocess.CalledProcessError):
                    target = None
            tools[machine][language] = {
                "id": data.get("id"), "version": data.get("version"),
                "full_version": data.get("full_version"),
                "exelist": exe, "linker_exelist": linker,
                "linker_id": data.get("linker_id"),
                "compiler_target": target,
            }
    targets = json.loads(run("meson", "introspect", "--targets", str(build)))
    target = next((item for item in targets if item.get("name") == "wirelog" and
                   item.get("type") in ("shared library", "static library")), None)
    if target is None:
        raise ValueError("Meson introspection has no production wirelog library target")
    def normalized(values):
        # Build paths can be nested under the source path; replace them first
        # so nested and external build layouts normalize identically.
        normalized_values = []
        for value in values:
            text = replace_root(value, build, "<BUILD>")
            text = replace_root(text, source, "<SOURCE>")
            normalized_values.append(text)
        return normalized_values
    private = production_private_include(target, build)
    compile_profile = []
    link_profile = []
    for item in target.get("target_sources", []):
        if "compiler" in item:
            compile_profile.append({"language": item.get("language"), "machine": item.get("machine"),
                                   "compiler": normalized(item.get("compiler", [])),
                                   "parameters": normalized(compile_private_includes(item.get("parameters", []), private))})
        if "linker" in item:
            link_profile.append({"linker": normalized(item.get("linker", [])),
                                 "parameters": normalized(item.get("parameters", []))})
    c_compiler = tools.get("host", {}).get("c", {}).get("exelist", [])
    all_link_parameters = [parameter for item in link_profile for parameter in item["parameters"]]
    selected_linker = selected_linker_fingerprint(c_compiler, all_link_parameters)
    profile = {
        "schema_version": 1,
        "source_sha": source_sha,
        "platform": {"system": platform.system(), "machine": platform.machine()},
        "options": options,
        "tools": tools,
        "selected_linker": selected_linker,
        "production_target_type": target.get("type"),
        "effective_compile_arguments": sorted(compile_profile, key=lambda x: json.dumps(x, sort_keys=True)),
        "effective_link_arguments": link_profile,
    }
    return profile

def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    cap = sub.add_parser("capture")
    cap.add_argument("--build-dir", required=True)
    cap.add_argument("--source-dir", required=True)
    cap.add_argument("--source-sha", required=True)
    cap.add_argument("--output", required=True)
    cmp = sub.add_parser("compare")
    cmp.add_argument("base")
    cmp.add_argument("head")
    fp = sub.add_parser("fingerprint")
    fp.add_argument("profile")
    args = parser.parse_args()
    try:
        if args.command == "capture":
            profile = capture(args.build_dir, args.source_dir, args.source_sha)
            Path(args.output).write_text(json.dumps(profile, sort_keys=True, indent=2) + "\n", encoding="utf-8")
            print(f"profile captured for {args.source_sha}")
            return 0
        if args.command == "fingerprint":
            profile = json.loads(Path(args.profile).read_text(encoding="utf-8"))
            profile.pop("source_sha", None)
            print(hashlib.sha256(json.dumps(profile, sort_keys=True, separators=(",", ":")).encode()).hexdigest())
            return 0
        base = json.loads(Path(args.base).read_text(encoding="utf-8"))
        head = json.loads(Path(args.head).read_text(encoding="utf-8"))
        if base.get("schema_version") != 1 or head.get("schema_version") != 1:
            raise ValueError("unsupported profile schema")
        left, right = dict(base), dict(head)
        left.pop("source_sha", None); right.pop("source_sha", None)
        if left != right:
            keys = sorted(set(left) | set(right))
            changed = [key for key in keys if left.get(key) != right.get(key)]
            raise ValueError("production profile mismatch: " + ", ".join(changed))
        print("production profiles match")
        return 0
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError, json.JSONDecodeError) as exc:
        print(f"size-profile: {exc}", file=sys.stderr)
        return 1

if __name__ == "__main__":
    raise SystemExit(main())
