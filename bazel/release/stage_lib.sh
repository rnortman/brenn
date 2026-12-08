#!/usr/bin/env bash
# The staging body brenn's release tree and a component bundle share.
#
# Sourced, never executed: `bazel/release/assemble.sh` and
# `bazel/wasm/bundle_assemble.sh` each take it as `--stage-lib FILE`, the shape
# `assemble.sh` already uses for `--record-lib`. Both trees are certified by one
# `bazel/release/bundle_check.sh`, so the staging that produces them is one
# implementation too: a packaging rule added to one half and not the other is a
# green build and a tree the shared checker rejects. The checker sources it as
# well, and so do `bazel/surface/processor_stage.sh`, for the sidecar names, and
# `bazel/surface/skin_stage.sh`, for the skin package's shape.
#
# What is here is what both callers do with `components/` and `modules/`, and
# the naming rule for a surface kind's documentation sidecars, and the shape
# of a skin package (`surface/skin/<name>/`). What is not:
# brenn's binaries, asset trees and offer-all-ship-listed manifest loop, and the
# bundle's manifest-equals-packages set check, per-stage shape checks and
# authored-root equality. Those are each one caller's own.
#
# Every function refuses by writing to stderr and exiting non-zero, so a caller
# reads a return value from none of them. The two sidecar functions and the
# skin functions answer on stdout or by exit status and refuse nothing.
#
# Two globals carry the association from `stage_associate_packages` to
# `stage_package`, because a bash array cannot cross a function boundary by
# name:
#
#   STAGE_PKG_DIR[name]    the package's directory
#   STAGE_PKG_FILES[name]  its files, one per line
#
# A third carries the library modules from `stage_library_module` to
# `stage_library_list`, for the same reason.
#
#   STAGE_LIBRARY_MODULES  the basenames staged as library modules

declare -gA STAGE_PKG_DIR=()
declare -gA STAGE_PKG_FILES=()
declare -ga STAGE_LIBRARY_MODULES=()

# The listed half of the module root, beside the harvested half. Absent from a
# tree that lists none.
STAGE_LIBRARY_LIST="library-modules.txt"

# Package name → the files of its directory, so a manifest entry resolves a
# whole package by the name it states. The build declares each package's files
# under `<something>/<name>/`, so the parent directory's basename is the name.
stage_associate_packages() {
    local file dir name
    for file in "$@"; do
        dir="$(dirname "$file")"
        name="$(basename "$dir")"
        if [ -n "${STAGE_PKG_DIR[$name]:-}" ] && [ "${STAGE_PKG_DIR[$name]}" != "$dir" ]; then
            echo "ERROR: two package directories are named $name:" \
                 "${STAGE_PKG_DIR[$name]} and $dir" >&2
            exit 1
        fi
        STAGE_PKG_DIR["$name"]="$dir"
        STAGE_PKG_FILES["$name"]="${STAGE_PKG_FILES[$name]:-}$file"$'\n'
    done
}

# The manifest and its grammar, side by side. The reader on the target host
# execs the shipped grammar rather than transcribing it, and a transcription is
# one that goes stale the release the format grows an annotation.
stage_manifest() {
    local out="$1" manifest="$2" names="$3"
    mkdir -p "$out/components" "$out/scripts"
    cp -L "$manifest" "$out/components/deployed-components.txt"
    cp -L "$names" "$out/scripts/manifest_names.sh"
    chmod +x "$out/scripts/manifest_names.sh"
}

# A surface kind's sidecar stem: `brenn_` and the kind with every hyphen an
# underscore, the stem the server's `sidecar_stem` reads `<stem>.help.md` and
# `<stem>.schema.json` under, flat beside `processor/`.
stage_sidecar_stem() {
    printf 'brenn_%s\n' "${1//-/_}"
}

# The kind under `<surface>/processor/` whose sidecar `entry` is, printed; nothing
# when `entry` is not a sidecar name or its stem is no kind staged there.
stage_sidecar_owner() {
    local surface="$1" entry="$2" stem kind_dir kind
    case "$entry" in
        brenn_*.help.md) stem="${entry%.help.md}" ;;
        brenn_*.schema.json) stem="${entry%.schema.json}" ;;
        *) return 0 ;;
    esac
    for kind_dir in "$surface"/processor/*/; do
        [ -d "$kind_dir" ] || continue
        kind="$(basename "$kind_dir")"
        if [ "$stem" = "$(stage_sidecar_stem "$kind")" ]; then
            printf '%s\n' "$kind"
            return 0
        fi
    done
}

# ---------------------------------------------------------------------------
# Skin packages: `surface/skin/<name>/`
# ---------------------------------------------------------------------------
#
# Stated here because three scripts hold a skin to them: the stage that writes
# one (`bazel/surface/skin_stage.sh`), the bundle assembler that copies it, and
# the checker that certifies it. The host's reader restates them in Rust.

# Exit status 0 when `name` is a legal skin name: the kind grammar,
# `^[a-z0-9][a-z0-9-]*$` with no `--` run. Prints nothing.
stage_skin_name_ok() {
    case "$1" in
        *--*) return 1 ;;
    esac
    [[ "$1" =~ ^[a-z0-9][a-z0-9-]*$ ]]
}

# The entry sheet the page links for skin `name`, with its trailing newline: one
# import that places the authored sheet in the `skin` cascade layer. The layer
# is assigned by the importing rule, so no text in the authored sheet can move
# its rules out of it.
stage_skin_entry() {
    printf '@import url("%s.src.css") layer(skin);\n' "$1"
}

# Every file in the skin directory `dir` but its top-level `manifest.json`, as
# paths relative to `dir`, sorted bytewise: the record's `files` list.
stage_skin_files() {
    (cd "$1" && find -L . -type f ! -path ./manifest.json -printf '%P\n' | LC_ALL=C sort)
}

# The skin's `content_sha256`: the SHA-256 of the listing `sha256sum` prints for
# `stage_skin_files`, in that order, run in `dir`. One digest over every file,
# so a font replaced under an unchanged sheet is a changed skin.
stage_skin_digest() {
    local dir="$1"
    stage_skin_files "$dir" |
        (cd "$dir" && while IFS= read -r file; do sha256sum -- "$file"; done) |
        sha256sum | awk '{print $1}'
}

# One package directory, plus the module it owes. A processor-world package
# carries its authored specification as `<name>.brenn`; a replay-world one has
# no component class and so nothing to import, which is a shape and not a
# mistake.
stage_package() {
    local out="$1" name="$2" dest file
    dest="$out/components/$name"
    mkdir -p "$dest"
    while read -r file; do
        [ -n "$file" ] || continue
        cp -L "$file" "$dest/$(basename "$file")"
    done <<< "${STAGE_PKG_FILES[$name]}"

    # The record is mandatory: without it the package is unresolvable, so a
    # tarball missing one deploys a host that panics on the component it was
    # built to ship.
    if [ ! -f "$dest/package.json" ]; then
        echo "ERROR: the package $name holds no package.json" >&2
        exit 1
    fi

    if [ -f "$dest/$name.brenn" ]; then
        stage_module "$out" "$dest/$name.brenn" "$name.brenn" "components/$name/$name.brenn"
    fi
}

# One name per staged module, so the flat root cannot hold two files claiming
# one import. Reached twice means one authored file staged at both placements;
# a second copy that differs is two different files under one import name, and
# which of them a deployment compiles against cannot come down to copy order.
stage_module() {
    local out="$1" src="$2" name="$3" shown="$4"
    if [ -e "$out/modules/$name" ]; then
        if cmp -s "$out/modules/$name" "$src"; then
            return 0
        fi
        echo "ERROR: $shown differs from the copy already staged as modules/$name;" \
             "one name is one authored module" >&2
        exit 1
    fi
    mkdir -p "$out/modules"
    cp -L "$src" "$out/modules/$name"
}

# The surface half, read off the staged tree: a kind's packaged copy sits inside
# the kind's own directory. Harvesting rather than listing keeps the staged set
# equal to the shipped set by construction.
stage_harvest_surface_modules() {
    local out="$1" kind_dir kind
    for kind_dir in "$out"/surface/processor/*/; do
        [ -d "$kind_dir" ] || continue
        kind="$(basename "$kind_dir")"
        if [ ! -f "$kind_dir$kind.spec.brenn" ]; then
            echo "ERROR: surface processor kind $kind ships no packaged module" >&2
            exit 1
        fi
        stage_module "$out" "$kind_dir$kind.spec.brenn" "$kind.brenn" \
            "surface/processor/$kind/$kind.spec.brenn"
    done
}

# What the staged trees owe the module root, recomputed from those trees: every
# specification a staged package or a staged surface kind carries has to be
# under `modules/` as the name an import spells. A tree that owes a module and
# does not carry it is a deployment whose config refuses `use @<name>::…` at
# boot, with the service already stopped.
#
# Recomputed rather than counted as the staging goes, because a counter the
# staging increments cannot answer this: an edit that stops the harvest running
# stops the increments in the same edit, and the assertion goes quiet exactly
# when it is needed. Reading the trees back is independent of how they got
# there, and is a check a caller's test can drive over a tree it built by hand.
#
# Owing nothing is legal: a bundle whose packages are all replay-world carries
# no specification at all and is named by a `replay_protection` block's
# `component =` rather than by an import.
stage_assert_modules_owed() {
    local out="$1" dir name src missing=""
    # A package's specification is the one named for the package, and a kind's
    # is the one named for the kind: the same two names the staging copies from.
    for dir in "$out"/components/*/ "$out"/surface/processor/*/; do
        [ -d "$dir" ] || continue
        name="$(basename "$dir")"
        case "$dir" in
            */surface/processor/*) src="$dir$name.spec.brenn" ;;
            *)                     src="$dir$name.brenn" ;;
        esac
        [ -f "$src" ] || continue
        [ -f "$out/modules/$name.brenn" ] \
            || missing="$missing modules/$name.brenn (${src#"$out"/})"
    done
    if [ -n "$missing" ]; then
        echo "ERROR: the staged trees carry specifications with no module under" \
             "modules/:$missing; the harvest that puts them under one import" \
             "root did not run" >&2
        exit 1
    fi
}

# One library module: a packaged `.brenn` that no component package and no
# surface kind owns, so the harvest cannot find it and the checkers cannot pair
# it with an owner. It is staged flat beside the harvested modules and its
# basename is recorded, and the recorded list is what tells every later reader
# that this file is owed by a list rather than by a package.
#
# Called after the harvest, so a basename the harvest already staged is caught
# here: two files under one import name is a deployment compiling against
# whichever the copy order left, and a library module may not shadow the
# authored module of a component installed beside it. Two library modules
# sharing a basename are the same collision reached the other way — two roots
# each shipping a `commons.brenn` — and are refused first, so the message names
# the list rather than a component that owns nothing.
stage_library_module() {
    local out="$1" src="$2" name
    name="$(basename "$src")"
    case "$name" in
        *.brenn) ;;
        *)
            echo "ERROR: $src is not a .brenn file; a library module is authored" \
                 "configuration text" >&2
            exit 1
            ;;
    esac
    local listed
    for listed in ${STAGE_LIBRARY_MODULES[@]+"${STAGE_LIBRARY_MODULES[@]}"}; do
        if [ "$listed" = "$name" ]; then
            echo "ERROR: the library module $src would be staged as modules/$name," \
                 "which another library module of this tree is listed under; one" \
                 "name is one authored module" >&2
            exit 1
        fi
    done
    if [ -e "$out/modules/$name" ]; then
        echo "ERROR: the library module $src would be staged as modules/$name," \
             "which a component's own authored module already holds; one name is" \
             "one authored module" >&2
        exit 1
    fi
    mkdir -p "$out/modules"
    cp -L "$src" "$out/modules/$name"
    STAGE_LIBRARY_MODULES+=("$name")
}

# The list, written once after every library module is staged. Sorted, so the
# file is a function of the set and not of the caller's argument order, and
# absent when nothing was listed.
stage_library_list() {
    local out="$1"
    [ "${#STAGE_LIBRARY_MODULES[@]}" -gt 0 ] || return 0
    printf '%s\n' "${STAGE_LIBRARY_MODULES[@]}" | LC_ALL=C sort \
        > "$out/modules/$STAGE_LIBRARY_LIST"
}
