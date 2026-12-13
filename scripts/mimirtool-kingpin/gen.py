#!/usr/bin/env python3
"""Regenerates crates/mimirtool/src/kingpin/generated/{model,help}.json from upstream Go.

The model comes from scripts/mimirtool-kingpin/main.go (kingpin Application.Model() of
cmd/mimirtool/main.go, built against .ref/mimir's vendor tree); help texts are the exact
output of target/go-mimirtool (--help per command path, --help-long per path, --help-man).
remote-read's --from/--to defaults depend on time.Now(); they are replaced by {{NOW-1H}} and
{{NOW}} placeholders that the Rust front-end fills in at runtime.

Usage: scripts/mimirtool-kingpin/gen.py   (from the repo root)
"""
import json
import os
import re
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
REF = os.path.join(ROOT, ".ref", "mimir")
GO_BIN = os.path.join(ROOT, "target", "go-mimirtool")
OUT = os.path.join(ROOT, "crates", "mimirtool", "src", "kingpin", "generated")
TS = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})"


def dump_model():
    d = os.path.join(REF, "cmd", "mimirtool-kpdump")
    os.makedirs(d, exist_ok=True)
    shutil.copy(os.path.join(ROOT, "scripts", "mimirtool-kingpin", "main.go"), os.path.join(d, "main.go"))
    env = dict(os.environ, GOFLAGS="-mod=vendor", TZ="UTC")
    out = subprocess.run(["go", "run", "./cmd/mimirtool-kpdump"], cwd=REF, env=env, check=True,
                         capture_output=True, text=True).stdout
    shutil.rmtree(d)
    return json.loads(out)


def fix_time_defaults(cmd, path):
    for f in cmd["flags"]:
        if path and path[0] == "remote-read" and f["name"] in ("from", "to"):
            f["default"] = ["{{NOW-1H}}" if f["name"] == "from" else "{{NOW}}"]
    for c in cmd["commands"]:
        fix_time_defaults(c, path + [c["name"]])


def paths(cmd, path=()):
    yield list(path)
    for c in cmd["commands"]:
        yield from paths(c, path + (c["name"],))


def run(args, stream):
    env = dict(os.environ, TZ="UTC", MIMIRTOOL_SKIP_VERSION_CHECK="1")
    for k in list(env):
        if k.startswith("MIMIR_") or k.startswith("GRAFANA_"):
            del env[k]
    p = subprocess.run([GO_BIN] + args, env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL)
    if p.returncode != 0:
        sys.exit(f"{args}: exit {p.returncode}: {p.stderr}")
    return p.stdout if stream == "stdout" else p.stderr


def placeholder_times(text):
    text = re.sub(r'(--from=")' + TS + '"', r'\1{{NOW-1H}}"', text)
    return re.sub(r'(--to=")' + TS + '"', r'\1{{NOW}}"', text)


def main():
    model = dump_model()
    fix_time_defaults(model, [])
    help_texts = {}
    for p in paths(model):
        key = " ".join(p)
        if p and p[0] == "help":
            # The help command's PreAction prints the usage before --help/--help-long run.
            continue
        help_texts[key] = {
            "help": placeholder_times(run(p + ["--help"], "stderr")),
            "help_long": placeholder_times(run(p + ["--help-long"], "stdout")),
        }
    man = placeholder_times(run(["--help-man"], "stdout"))
    # LongHelpTemplate ends with the app-wide "Commands:" section, identical for every context.
    root_long = help_texts[""]["help_long"]
    commands_long = root_long[root_long.index("\nCommands:\n") + 1:]
    for key, texts in help_texts.items():
        if not texts["help_long"].endswith(commands_long):
            sys.exit(f"--help-long of {key!r} does not end with the app Commands section")
        texts["help_long_prefix"] = texts.pop("help_long")[: -len(commands_long)]
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "model.json"), "w") as f:
        json.dump(model, f, indent=1, sort_keys=True)
        f.write("\n")
    with open(os.path.join(OUT, "help.json"), "w") as f:
        json.dump({"commands": help_texts, "commands_long": commands_long, "man": man}, f, indent=1, sort_keys=True)
        f.write("\n")


if __name__ == "__main__":
    main()
