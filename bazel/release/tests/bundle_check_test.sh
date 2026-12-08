#!/usr/bin/env bash
# Liveness proof for the component-tree contract gate.
#
# The gate passes over brenn's own release tree on every run, which says nothing
# about whether it would notice a package that never got copied or a kind whose
# record binds bytes that changed. Here the tree is a fixture, mutated one way at
# a time. Two shapes are covered that brenn's tarball never takes and a bundle
# does: a tree with no `components/` at all, and a tree with no `surface/`.
set -uo pipefail

names="$1"
gate="$2"
record_lib="$3"
emit="$4"
export WIT_LIB="$5"
emit_processor="$6"
stage_lib="$7"
skin_stage="$8"
core_tokens="$9"
tmp="${TEST_TMPDIR:?TEST_TMPDIR must be set}"

# The gate takes the staging body by path, as the assembler does — that is where
# the names it looks for in the tree are written. Every case below drives it
# through this wrapper so the path is stated once rather than at twenty call
# sites.
check="$tmp/bundle_check"
cat > "$check" <<EOF
#!/usr/bin/env bash
exec "$gate" "\$@" --stage-lib "$stage_lib"
EOF
chmod +x "$check"
failures=0

fail() {
    echo "FAIL: $1"
    failures=$((failures + 1))
}

manifest="$tmp/manifest.txt"
cat > "$manifest" <<'EOF'
# Component packages shipped to deployments.
shipped
EOF

# The emitter reads the artifact's imports through `wasm-tools`, and these
# artifacts are seven bytes of fixture. The stub answers with a world that
# imports nothing, which is all the emitter needs to agree the declared world is
# not contradicted; what is under test here is the gate, not the scrape.
export WASM_TOOLS="$tmp/wasm-tools-stub"
cat > "$WASM_TOOLS" <<'EOF'
#!/usr/bin/env bash
echo "package brenn:fixture;"
EOF
chmod +x "$WASM_TOOLS"

# Named for the package it belongs to: the emitter holds a package's spec to its
# own name. The two authored files differ from each other so that a module
# joined to the wrong component cannot pass by coincidence.
mkdir -p "$tmp/authored"
authored_spec="$tmp/authored/shipped.brenn"
printf 'component Shipped {}\n' > "$authored_spec"
kind_spec="$tmp/authored/panel.spec.brenn"
printf 'component Panel { abi = processor; }\n' > "$kind_spec"

# The records are written by the build's own emitters, over the fixtures' own
# bytes. Hand-written ones would prove the gate against a format nothing holds
# equal to what ships, and a record whose hashes were made up would pass a gate
# that re-computed nothing.
build_components() {
    local tree="$1"
    mkdir -p "$tree/components/shipped" "$tree/scripts"
    cp "$names" "$tree/scripts/manifest_names.sh"
    chmod +x "$tree/scripts/manifest_names.sh"
    cp "$manifest" "$tree/components/deployed-components.txt"
    printf '\0asm\1\0\0\0' > "$tree/components/shipped/brenn_one.wasm"
    "$emit" shipped brenn:processor "$tree/components/shipped/brenn_one.wasm" \
        "$tree/components/shipped/package.json" "$authored_spec" \
        "$tree/components/shipped/shipped.brenn"
    cp "$authored_spec" "$tree/modules/shipped.brenn"
}

# With a second argument the kind ships a stylesheet, and its record is v4.
build_surface() {
    local tree="$1" sheeted="${2:-}" kind_dir="$1/surface/processor/panel"
    local sheet_args=()
    mkdir -p "$kind_dir"
    printf '\0asm\1\0\0\0' > "$kind_dir/panel.component.wasm"
    printf 'export function instantiate() {}\n' > "$kind_dir/panel.js"
    cp "$kind_spec" "$kind_dir/panel.spec.brenn"
    if [ -n "$sheeted" ]; then
        printf '[data-kind="panel"] { color: red; }\n' > "$kind_dir/panel.css"
        sheet_args=("$kind_dir/panel.css")
    fi
    "$emit_processor" panel "$kind_dir/panel.component.wasm" "$kind_dir" \
        1.4.0 "$kind_dir/panel.spec.brenn" ${sheet_args[@]+"${sheet_args[@]}"}
    cp "$kind_spec" "$tree/modules/panel.brenn"
}

# A skin package, written by the stage `surface_skin` runs: the entry sheet,
# the authored sheet declaring the core vocabulary, one font and the record. A
# skin owes no module.
build_skin() {
    local tree="$1" src="$tmp/skin-src/skins/plain" token
    rm -rf "$tmp/skin-src" "$tmp/skin-out"
    mkdir -p "$src/fonts"
    {
        printf 'body {\n'
        while read -r token _; do
            case "$token" in --*) printf '    %s: #123;\n' "$token" ;; esac
        done < "$core_tokens"
        printf '}\n@font-face { font-family: "P"; src: url("fonts/p.woff2"); }\n'
    } > "$src/plain.css"
    printf 'wOF2 fixture\n' > "$src/fonts/p.woff2"
    "$skin_stage" plain "$src/plain.css" skins/plain/plain.css "$core_tokens" \
        "$tmp/skin-out" --stage-lib "$stage_lib" \
        --asset skins/plain/fonts/p.woff2 "$src/fonts/p.woff2"
    mkdir -p "$tree/surface/skin"
    cp -R "$tmp/skin-out/skin/plain" "$tree/surface/skin/plain"
    chmod -R u+w "$tree/surface/skin"
}

# Rewrites the skin record's digest to match the directory, so a case can
# change a file and still reach the rule it means to test.
reseal_skin() {
    local dir="$tree/surface/skin/plain" digest
    digest="$(stage_skin_digest "$dir")"
    sed -i "s/\"content_sha256\": \"[0-9a-f]*\"/\"content_sha256\": \"$digest\"/" "$dir/manifest.json"
}

# A replay-world package: artifact and record, no specification, and so no
# module. The whole tree owes nothing to the module root.
build_replay() {
    local tree="$1"
    mkdir -p "$tree/components/shipped" "$tree/scripts"
    cp "$names" "$tree/scripts/manifest_names.sh"
    chmod +x "$tree/scripts/manifest_names.sh"
    cp "$manifest" "$tree/components/deployed-components.txt"
    printf '\0asm\1\0\0\0' > "$tree/components/shipped/brenn_one.wasm"
    "$emit" shipped brenn:replay "$tree/components/shipped/brenn_one.wasm" \
        "$tree/components/shipped/package.json"
}

build_tree() {
    local tree="$1" shape="${2:-both}"
    rm -rf "$tree"
    mkdir -p "$tree/modules"
    case "$shape" in
        both) build_components "$tree"; build_surface "$tree" ;;
        components) build_components "$tree" ;;
        surface) build_surface "$tree" ;;
        sheeted) build_surface "$tree" sheeted ;;
        skinned) build_components "$tree"; build_surface "$tree"; build_skin "$tree" ;;
        skins) build_skin "$tree" ;;
        replay) build_replay "$tree" ;;
    esac
}

tree="$tmp/tree"

build_tree "$tree"
if ! "$check" "$names" "$record_lib" "$tree" --manifest "$manifest" > "$tmp/ok.log" 2>&1; then
    fail "a complete tree should pass: $(cat "$tmp/ok.log")"
fi

# A bundle need not ship both placements, and a gate that required either would
# refuse the two shapes a component repository is most likely to release.
build_tree "$tree" components
if ! "$check" "$names" "$record_lib" "$tree" --manifest "$manifest" > "$tmp/be.log" 2>&1; then
    fail "a tree with no surface kinds should pass: $(cat "$tmp/be.log")"
fi
build_tree "$tree" surface
if ! "$check" "$names" "$record_lib" "$tree" > "$tmp/fe.log" 2>&1; then
    fail "a tree with no packages should pass with no manifest: $(cat "$tmp/fe.log")"
fi

# A bundle of replay-world packages alone: its components are named by a
# `replay_protection` block's `component =`, not by an import, so its module
# root is empty on purpose. Requiring a module here would leave an out-of-tree
# replay author with a bundle no gate would pass.
build_tree "$tree" replay
if ! "$check" "$names" "$record_lib" "$tree" --manifest "$manifest" > "$tmp/replay.log" 2>&1; then
    fail "a replay-only tree should pass with an empty module root: $(cat "$tmp/replay.log")"
fi

reject() {
    local label="$1" needle="$2" out
    shift 2
    if out=$("$check" "$names" "$record_lib" "$tree" "$@" 2>&1); then
        fail "$label should be rejected, exited 0: $out"
    elif ! grep -qF "$needle" <<< "$out"; then
        fail "$label: the rejection does not name the problem: $out"
    fi
}

# The caller's own arguments. A tree carrying packages and checked without a
# manifest is a check that asserts nothing about the set that ships.
build_tree "$tree"
reject "a components tree with nothing to check the manifest against" \
    "no --manifest was given"

# The manifest, the grammar tool beside it, and the packages it names.
build_tree "$tree"; rm "$tree/components/deployed-components.txt"
reject "a missing manifest" "components/deployed-components.txt is missing" --manifest "$manifest"

build_tree "$tree"; printf 'shipped\nalso\n' > "$tree/components/deployed-components.txt"
reject "a manifest that is not the one checked against" "differs from" --manifest "$manifest"

build_tree "$tree"; rm "$tree/scripts/manifest_names.sh"
reject "a tree with no manifest grammar" "scripts/manifest_names.sh is missing" --manifest "$manifest"

build_tree "$tree"; mkdir -p "$tree/components/test_only"
reject "a package nothing listed" "test_only" --manifest "$manifest"

build_tree "$tree"; printf '\0asm\1\0\0\1' > "$tree/components/shipped/brenn_one.wasm"
reject "an artifact its record does not bind" "hashes to" --manifest "$manifest"

build_tree "$tree"; printf 'stray\n' > "$tree/components/shipped/notes.txt"
reject "a file the record does not bind" \
    "components/shipped/ does not hold exactly the files its record binds" --manifest "$manifest"

# ---------------------------------------------------------------------------
# The surface asset records. Each of these reaches the target host as a tree the
# service refuses at the bounce, with the service already stopped.
# ---------------------------------------------------------------------------
build_tree "$tree" surface; rm "$tree/surface/processor/panel/manifest.json"
reject "a processor kind with no record" "surface/processor/panel/manifest.json is missing"

build_tree "$tree" surface
printf '\0asm\1\0\0\1' > "$tree/surface/processor/panel/panel.component.wasm"
reject "a processor component its record does not bind" "panel.component.wasm hashes to"

build_tree "$tree" surface
sed -i 's/"kind": "panel"/"kind": "elsewhere"/' "$tree/surface/processor/panel/manifest.json"
reject "a processor record staged under another kind's name" "but it is staged under panel"

build_tree "$tree" surface
sed -i 's/"v": 3,/"v": 2,/' "$tree/surface/processor/panel/manifest.json"
reject "a record version the host does not read" "states record version 2"

# A kind with a stylesheet records v4, which the host reads beside v3: the sheet
# is bound by name and hash like the specification, and its two fields are
# present exactly when the record is v4.
build_tree "$tree" sheeted
if ! "$check" "$names" "$record_lib" "$tree" > "$tmp/sheeted.log" 2>&1; then
    fail "a kind with a stylesheet should pass: $(cat "$tmp/sheeted.log")"
fi

build_tree "$tree" sheeted
printf '[data-kind="panel"] { color: blue; }\n' > "$tree/surface/processor/panel/panel.css"
reject "a stylesheet its record does not bind" "panel.css hashes to"

build_tree "$tree" sheeted
sed -i 's/"v": 4,/"v": 3,/' "$tree/surface/processor/panel/manifest.json"
reject "a v3 record carrying stylesheet fields" "v3 record carrying a stylesheet field"

build_tree "$tree" sheeted
sed -i '/"stylesheet_sha256"/d' "$tree/surface/processor/panel/manifest.json"
reject "a v4 record without the stylesheet hash" "states no stylesheet_sha256"

build_tree "$tree" sheeted
sed -i '/"stylesheet"/d' "$tree/surface/processor/panel/manifest.json"
reject "a v4 record without the stylesheet name" "states no stylesheet"

build_tree "$tree" sheeted
sed -i 's/"stylesheet": "panel.css"/"stylesheet": "other.css"/' "$tree/surface/processor/panel/manifest.json"
reject "a v4 record naming a stylesheet the host does not derive" "the host derives that name as panel.css"

build_tree "$tree" sheeted
sed -i 's/"v": 4,/"v": 5,/' "$tree/surface/processor/panel/manifest.json"
reject "a record version newer than the host reads" "states record version 5"

# The record's file list is what boot validation walks, so a file it does not
# list is one the host never verifies and the install sync copies anyway.
build_tree "$tree" surface
printf 'stray\n' > "$tree/surface/processor/panel/extra.js"
reject "a file no record lists" \
    "surface/processor/panel/ does not hold exactly the files its record lists"

build_tree "$tree" surface; rm "$tree/surface/processor/panel/panel.js"
reject "a transpiled file the record lists and the tree lacks" \
    "surface/processor/panel/ does not hold exactly the files its record lists"

# A kind's documentation sidecars, flat beside `processor/` under the stem the
# server reads. The pair passes; one naming no staged kind is documentation
# nothing serves, and an empty one is a blank help page served in place of the
# server's stub.
build_tree "$tree" surface
printf '# Panel\n' > "$tree/surface/brenn_panel.help.md"
printf '{"type": "object"}\n' > "$tree/surface/brenn_panel.schema.json"
if ! "$check" "$names" "$record_lib" "$tree" > "$tmp/sidecars.log" 2>&1; then
    fail "a kind's help and schema sidecars should pass: $(cat "$tmp/sidecars.log")"
fi

build_tree "$tree" surface; printf '# Other\n' > "$tree/surface/brenn_other.help.md"
reject "a help sidecar naming no staged kind" "surface/brenn_other.help.md names no staged kind"

build_tree "$tree" surface; printf '{}\n' > "$tree/surface/brenn_other.schema.json"
reject "a schema sidecar naming no staged kind" "surface/brenn_other.schema.json names no staged kind"

build_tree "$tree" surface; : > "$tree/surface/brenn_panel.help.md"
reject "an empty sidecar" "surface/brenn_panel.help.md is empty"

# ---------------------------------------------------------------------------
# Skin packages. Each of these reaches the target host as a skin the service
# refuses at the bounce, or as one whose rules escape the skin layer.
# ---------------------------------------------------------------------------
# shellcheck source=/dev/null
. "$stage_lib"

build_tree "$tree" skinned
if ! out=$("$check" "$names" "$record_lib" "$tree" --manifest "$manifest" 2>&1); then
    fail "a tree with a skin beside its packages and kinds should pass: $out"
elif ! grep -qF "1 skin(s)" <<< "$out"; then
    fail "the summary does not count the skin: $out"
fi

# A bundle may ship skins and nothing else.
build_tree "$tree" skins
if ! out=$("$check" "$names" "$record_lib" "$tree" 2>&1); then
    fail "a skins-only tree should pass: $out"
fi

# Its empty module root does not survive into a runfiles tree, and it owes no
# module, so its absence is not refused.
build_tree "$tree" skins; rm -rf "$tree/modules"
if ! out=$("$check" "$names" "$record_lib" "$tree" 2>&1); then
    fail "a skins-only tree with no module root should pass: $out"
fi

build_tree "$tree" skins
printf 'wOF2 changed\n' > "$tree/surface/skin/plain/fonts/p.woff2"
reject "a skin whose bytes its record does not bind" \
    "surface/skin/plain/ hashes to"

build_tree "$tree" skins
printf 'stray\n' > "$tree/surface/skin/plain/notes.txt"
reseal_skin
reject "a file the skin record does not list" \
    "surface/skin/plain/ does not hold exactly the files its record lists"

build_tree "$tree" skins
rm "$tree/surface/skin/plain/fonts/p.woff2"
reseal_skin
reject "a listed file the skin directory lacks" \
    "surface/skin/plain/ does not hold exactly the files its record lists"

build_tree "$tree" skins
sed -i 's/"skin": "plain"/"skin": "other"/' "$tree/surface/skin/plain/manifest.json"
reject "a skin record staged under another name" "record for skin other, but it is staged under plain"

build_tree "$tree" skins
sed -i 's/"v": 1,/"v": 2,/' "$tree/surface/skin/plain/manifest.json"
reject "a skin record version the host does not read" "states record version 2"

build_tree "$tree" skins
sed -i 's/, "plain.src.css"//' "$tree/surface/skin/plain/manifest.json"
reject "a skin record not listing the authored sheet" "does not list plain.src.css"

build_tree "$tree" skins
sed -i 's/"stylesheet": "plain.css"/"stylesheet": "plain.src.css"/' "$tree/surface/skin/plain/manifest.json"
reject "a skin record naming another stylesheet" "but the page links plain.css"

# An entry sheet carrying rules of its own: those rules would be unlayered and
# outrank every kind. Resealed, so the digest is not what catches it.
build_tree "$tree" skins
printf 'body { color: red; }\n' >> "$tree/surface/skin/plain/plain.css"
reseal_skin
reject "an entry sheet that is more than the import" \
    "plain.css is not the one import line"

build_tree "$tree" skins
rm "$tree/surface/skin/plain/manifest.json"
reject "a skin with no record" "surface/skin/plain/manifest.json is missing or empty"

build_tree "$tree" skins
printf 'x\n' > "$tree/surface/skin/loose.css"
reject "a loose file beside the skin directories" "surface/skin/ holds files beside the skin directories: loose.css"

# ---------------------------------------------------------------------------
# The module root. Each of these reaches the target host as a configuration that
# cannot compile, or as one that compiles against bytes nothing installed binds.
# ---------------------------------------------------------------------------
build_tree "$tree"; rm -rf "$tree/modules"
reject "a tree with no module root" "modules/ is missing" --manifest "$manifest"

build_tree "$tree"; rm "$tree"/modules/*
reject "an empty module root" "modules/ holds no files" --manifest "$manifest"

build_tree "$tree"; rm "$tree/modules/panel.brenn"
reject "a surface kind whose module did not stage" \
    "modules/panel.brenn is missing or empty" --manifest "$manifest"

build_tree "$tree"; printf 'component Shipped { abi = processor; }\n' > "$tree/modules/shipped.brenn"
reject "a backend module that differs from its packaged copy" \
    "modules/shipped.brenn differs from components/shipped/shipped.brenn" --manifest "$manifest"

build_tree "$tree"; printf 'component Stray {}\n' > "$tree/modules/stray.brenn"
reject "a module no package stands behind" \
    "modules/stray.brenn is byte-identical to no packaged specification" --manifest "$manifest"

build_tree "$tree"; printf 'notes\n' > "$tree/modules/README.txt"
reject "a file in the module root that is not a module" \
    "modules/README.txt is not a .brenn module" --manifest "$manifest"

# ---------------------------------------------------------------------------
# The listed half of the module root
# ---------------------------------------------------------------------------
# A library module is owed by a list rather than by a component, so the
# pair-it-with-an-owner rule above cannot pass it and the list is the only thing
# that can. Every way the list and the tree can disagree reaches a host as
# vocabulary a config resolves in the build and nowhere on the target.
build_tree "$tree"
printf 'assembly Commons() {}\n' > "$tree/modules/commons.brenn"
printf 'commons.brenn\n' > "$tree/modules/library-modules.txt"
if ! "$check" "$names" "$record_lib" "$tree" --manifest "$manifest" > "$tmp/listed.log" 2>&1; then
    fail "a listed library module should pass: $(cat "$tmp/listed.log")"
fi

build_tree "$tree"; printf 'absent.brenn\n' > "$tree/modules/library-modules.txt"
reject "a listed name with no file" \
    "lists absent.brenn, but modules/absent.brenn is missing or empty" --manifest "$manifest"

build_tree "$tree"; printf 'shipped.brenn\n' > "$tree/modules/library-modules.txt"
reject "a listed name that is also a package's specification" \
    "one module has one owner" --manifest "$manifest"

build_tree "$tree"; printf 'notes.txt\n' > "$tree/modules/library-modules.txt"
printf 'notes\n' > "$tree/modules/notes.txt"
reject "a listed name that is not a module" \
    "lists notes.txt, which is not a .brenn module" --manifest "$manifest"

build_tree "$tree"; : > "$tree/modules/library-modules.txt"
reject "an empty list" \
    "library-modules.txt is empty" --manifest "$manifest"

# The unlisted, unowned module is still refused, and the refusal names both
# ways a module can be accounted for — a reader who added the file and forgot
# the list needs to be told the list exists.
build_tree "$tree"; printf 'assembly Commons() {}\n' > "$tree/modules/commons.brenn"
reject "an unlisted, unowned module" \
    "is listed by no library-modules.txt" --manifest "$manifest"

# The candidate globs are what a caller with a placement of its own states
# instead of the defaults; stating one that matches nothing must not quietly
# pass the module it was meant to stand behind.
build_tree "$tree" surface
if out=$("$check" "$names" "$record_lib" "$tree" --module-candidate "$tree/nowhere/*.brenn" 2>&1); then
    fail "a candidate glob matching nothing should leave every module unbacked: $out"
elif ! grep -qF "modules/panel.brenn is byte-identical to no packaged specification" <<< "$out"; then
    fail "a candidate glob matching nothing: the rejection does not name the problem: $out"
fi

# And the gate's own preconditions.
if out=$("$check" "$names" "$record_lib" "$tmp/absent" 2>&1); then
    fail "a tree that does not exist should be rejected, exited 0: $out"
elif ! grep -qF "not a directory" <<< "$out"; then
    fail "the rejection does not say what went wrong: $out"
fi

if [ "$failures" -ne 0 ]; then
    echo "$failures case(s) failed"
    exit 1
fi
echo "bundle_check: all cases passed"
