#!/usr/bin/env bash
# Liveness proof for the processor staging script.
#
# The staging passes over the real transpile, and the parity pin that reads its
# output reads only the manifest and the copied component — so the transpiled
# modules could all be dangling links and every gate would still be green. Here
# the inputs are fixtures: a transpile directory of symlinks (the shape a
# sandboxed action's inputs actually have) must stage as real files, an empty
# version file must be rejected naming the file, a kind that is not the fold of
# the specification's class must be rejected naming both, and the copied
# component must land writable, because the emitter runs over the staged tree.
# A stylesheet must land in the kind's tree under `<kind>.css` and reach the
# emitter as its sixth argument; an empty one must be refused; a stage given none
# must hand the emitter five arguments, which is what keeps its record v3.
set -uo pipefail

stage_script="$1"
stage_lib="$2"
tmp="${TEST_TMPDIR:?TEST_TMPDIR must be set}"
failures=0

fail() {
    echo "FAIL: $1"
    failures=$((failures + 1))
}

# Every case stages with the shared library, which is where the sidecar stem is
# spelled; a trailing flag is as good as a leading one to the script's parser.
stage() {
    "$stage_script" "$@" --stage-lib "$stage_lib"
}

# The real emitter shells out to wasm-tools; this one only records that it was
# handed the staged directory, which is what the copy above it has to produce,
# and how many arguments it was given and the sheet path when there is one.
emitter="$tmp/emit.sh"
cat > "$emitter" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
kind="$1"; component="$2"; dest="$3"; version="$4"; spec_path="$5"
spec_name="$(basename "$spec_path")"
printf '%s\n' "$#" > "$dest/../argc.txt"
if [ "$#" -ge 6 ]; then
    printf '%s\n' "$6" > "$dest/../sheet-arg.txt"
fi
printf '{"kind":"%s","jco_version":"%s","spec":"%s","files":[' \
    "$kind" "$version" "$spec_name" > "$dest/manifest.json"
(cd "$dest" && find -L . -type f -printf '%P\n' | LC_ALL=C sort | paste -sd,) \
    >> "$dest/manifest.json"
printf ']}\n' >> "$dest/manifest.json"
[ -r "$component" ] || { echo "emitter cannot read the component" >&2; exit 1; }
[ -r "$spec_path" ] || { echo "emitter cannot read the spec" >&2; exit 1; }
STUB
chmod +x "$emitter"

# The real one parses the specification; this one answers with whatever the
# fixture puts in a file, which is what lets the mismatch arm be driven without
# a compiler in the test.
dsl_cli="$tmp/dsl_cli.sh"
cat > "$dsl_cli" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
[ "$1" = "wire-kind" ] || { echo "unexpected subcommand $1" >&2; exit 1; }
cat "$(dirname "$2")/wire-kind.txt"
STUB
chmod +x "$dsl_cli"

# A transpile directory whose entries are symlinks, nested as jco's output is.
mkdir -p "$tmp/real/interfaces" "$tmp/transpiled/interfaces"
printf 'export const mod = 1;\n' > "$tmp/real/demo.js"
printf 'export type T = 1;\n' > "$tmp/real/interfaces/ports.d.ts"
ln -s "$tmp/real/demo.js" "$tmp/transpiled/demo.js"
ln -s "$tmp/real/interfaces/ports.d.ts" "$tmp/transpiled/interfaces/ports.d.ts"

printf '\0asm fixture\n' > "$tmp/demo.wasm"
chmod a-w "$tmp/demo.wasm"
printf '1.4.0' > "$tmp/version.txt"
# Read-only, like every source input a sandboxed action is handed.
printf 'component Demo {\n  abi = processor;\n}\n' > "$tmp/demo.brenn"
chmod a-w "$tmp/demo.brenn"
printf 'demo' > "$tmp/wire-kind.txt"

out="$tmp/out"
if ! stage demo "$tmp/demo.wasm" "$tmp/transpiled" "$tmp/version.txt" "$tmp/demo.brenn" \
    "$emitter" "$dsl_cli" "$out" > "$tmp/stage.log" 2>&1; then
    fail "staging a well-formed transpile failed: $(cat "$tmp/stage.log")"
fi

dest="$out/processor/demo"
for rel in demo.js interfaces/ports.d.ts; do
    if [ -L "$dest/$rel" ]; then
        fail "$rel staged as a symlink; the served tree would hold a dangling link"
    elif [ ! -f "$dest/$rel" ]; then
        fail "$rel did not reach the staged tree"
    fi
done

# The emitter walks the staged tree, so an unfollowed copy shows up as a
# manifest that lists the component and nothing else.
if ! grep -qF "interfaces/ports.d.ts" "$dest/manifest.json"; then
    fail "the manifest does not list the transpiled modules: $(cat "$dest/manifest.json")"
fi
if ! grep -qF '"1.4.0"' "$dest/manifest.json"; then
    fail "the manifest does not record the version it was given"
fi

# The component is copied out of a read-only input and then rewritten by nothing
# here, but the real emitter needs it writable beside the output.
if [ ! -w "$dest/demo.component.wasm" ]; then
    fail "the staged component is not writable"
fi

# The specification is staged under the kind's name, byte-identical to the
# authored file, and early enough that the emitter's file walk lists it.
if ! cmp -s "$tmp/demo.brenn" "$dest/demo.spec.brenn"; then
    fail "the staged specification is not a verbatim copy of the authored file"
fi
if ! grep -qF "demo.spec.brenn" "$dest/manifest.json"; then
    fail "the manifest does not list the staged specification: $(cat "$dest/manifest.json")"
fi
if [ ! -w "$dest/demo.spec.brenn" ]; then
    fail "the staged specification is not writable"
fi

# No sheet given: the emitter gets its five arguments and nothing more, and no
# sheet is staged.
if [ "$(cat "$out/processor/argc.txt" 2>/dev/null)" != 5 ]; then
    fail "a stage given no stylesheet did not hand the emitter exactly five arguments"
fi
if [ -n "$(find "$dest" -name '*.css' -print -quit)" ]; then
    fail "a stage given no stylesheet staged one"
fi
rm -f "$out/processor/argc.txt"

# A version file the derivation left empty would put an empty jco version in
# every manifest.
: > "$tmp/empty-version.txt"
if out_text=$(stage demo "$tmp/demo.wasm" "$tmp/transpiled" "$tmp/empty-version.txt" \
    "$tmp/demo.brenn" "$emitter" "$dsl_cli" "$tmp/out_empty" 2>&1); then
    fail "an empty version file should be rejected, exited 0: $out_text"
elif ! grep -qF "empty-version.txt" <<< "$out_text"; then
    fail "the rejection does not name the version file: $out_text"
fi

# A kind the BUILD author typed that is not the fold of the class name in the
# specification beside it. Every file would stage, every hash would verify, and
# the page would ask for a directory that does not exist.
if out_text=$(stage demo-panel "$tmp/demo.wasm" "$tmp/transpiled" "$tmp/version.txt" \
    "$tmp/demo.brenn" "$emitter" "$dsl_cli" "$tmp/out_mismatch" 2>&1); then
    fail "a kind that is not the class's wire kind should be rejected, exited 0: $out_text"
else
    for needle in demo-panel demo demo.brenn; do
        if ! grep -qF "$needle" <<< "$out_text"; then
            fail "the kind rejection does not name $needle: $out_text"
        fi
    done
    if [ -e "$tmp/out_mismatch/processor" ]; then
        fail "a rejected kind staged files anyway"
    fi
fi

# No sidecars given, none staged: the output root is `processor/` alone, which
# is what every in-tree kind stages.
if [ "$(cd "$out" && find . -mindepth 1 -maxdepth 1 -printf '%P\n')" != "processor" ]; then
    fail "a stage given no sidecars holds more than processor/: $(cd "$out" && ls -A)"
fi

# Sidecars land at the output's root under the kind's stem — hyphens folded to
# underscores, the one name the server reads — outside the record's directory,
# so the record's file list does not name them.
printf 'demo-panel' > "$tmp/wire-kind.txt"
printf '# Demo panel\n' > "$tmp/help.md"
printf '{"type": "object"}\n' > "$tmp/schema.json"
chmod a-w "$tmp/help.md" "$tmp/schema.json"
out_side="$tmp/out_sidecars"
if ! stage demo-panel "$tmp/demo.wasm" "$tmp/transpiled" "$tmp/version.txt" "$tmp/demo.brenn" \
    "$emitter" "$dsl_cli" "$out_side" --help "$tmp/help.md" --schema "$tmp/schema.json" \
    > "$tmp/sidecars.log" 2>&1; then
    fail "staging with sidecars failed: $(cat "$tmp/sidecars.log")"
else
    if ! cmp -s "$tmp/help.md" "$out_side/brenn_demo_panel.help.md"; then
        fail "the help sidecar is not staged as brenn_demo_panel.help.md: $(cd "$out_side" && ls -A)"
    fi
    if ! cmp -s "$tmp/schema.json" "$out_side/brenn_demo_panel.schema.json"; then
        fail "the schema sidecar is not staged as brenn_demo_panel.schema.json: $(cd "$out_side" && ls -A)"
    fi
    if grep -qF "brenn_demo_panel" "$out_side/processor/demo-panel/manifest.json"; then
        fail "the record lists a sidecar: $(cat "$out_side/processor/demo-panel/manifest.json")"
    fi
    if [ -n "$(find "$out_side/processor" -name 'brenn_*' -print -quit)" ]; then
        fail "a sidecar was staged inside processor/"
    fi
fi

# A sheet lands in the kind's tree under the one name the reader derives,
# byte-identical and writable, early enough for the emitter's walk to list it,
# and the emitter is handed its staged path.
printf '[data-kind="demo-panel"] { color: red; }\n' > "$tmp/panel-style.css"
chmod a-w "$tmp/panel-style.css"
out_sheet="$tmp/out_sheet"
if ! stage demo-panel "$tmp/demo.wasm" "$tmp/transpiled" "$tmp/version.txt" "$tmp/demo.brenn" \
    "$emitter" "$dsl_cli" "$out_sheet" --stylesheet "$tmp/panel-style.css" \
    > "$tmp/sheet.log" 2>&1; then
    fail "staging with a stylesheet failed: $(cat "$tmp/sheet.log")"
else
    sheet_dest="$out_sheet/processor/demo-panel/demo-panel.css"
    if ! cmp -s "$tmp/panel-style.css" "$sheet_dest"; then
        fail "the stylesheet is not staged as processor/demo-panel/demo-panel.css: $(cd "$out_sheet" && find . -type f)"
    fi
    if [ ! -w "$sheet_dest" ]; then
        fail "the staged stylesheet is not writable"
    fi
    if ! grep -qF "demo-panel.css" "$out_sheet/processor/demo-panel/manifest.json"; then
        fail "the manifest does not list the staged stylesheet: $(cat "$out_sheet/processor/demo-panel/manifest.json")"
    fi
    if [ "$(cat "$out_sheet/processor/sheet-arg.txt" 2>/dev/null)" != "$sheet_dest" ]; then
        fail "the emitter was not handed the staged stylesheet: $(cat "$out_sheet/processor/sheet-arg.txt" 2>/dev/null)"
    fi
fi

# A zero-byte sheet is a wrong label or a failed generation.
: > "$tmp/empty.css"
if out_text=$(stage demo-panel "$tmp/demo.wasm" "$tmp/transpiled" "$tmp/version.txt" \
    "$tmp/demo.brenn" "$emitter" "$dsl_cli" "$tmp/out_empty_sheet" --stylesheet "$tmp/empty.css" 2>&1); then
    fail "an empty stylesheet should be rejected, exited 0: $out_text"
elif ! grep -qF "empty.css" <<< "$out_text"; then
    fail "the empty-stylesheet rejection does not name the file: $out_text"
fi

if out_text=$(stage demo-panel "$tmp/demo.wasm" "$tmp/transpiled" "$tmp/version.txt" \
    "$tmp/demo.brenn" "$emitter" "$dsl_cli" "$tmp/out_bad_flag" --readme "$tmp/help.md" 2>&1); then
    fail "an unknown flag should be rejected, exited 0: $out_text"
elif ! grep -qF -e "--readme" <<< "$out_text"; then
    fail "the flag rejection does not name the flag: $out_text"
fi

if [ "$failures" -ne 0 ]; then
    echo "$failures case(s) failed"
    exit 1
fi
echo "processor_stage: all cases passed"
