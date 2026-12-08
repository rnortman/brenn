#!/usr/bin/env bash
# Stage one skin package: `skin/<name>/` under the output directory.
#
# Usage: skin_stage.sh <name> <stylesheet> <stylesheet-short-path> \
#            <core-tokens> <out-dir> --stage-lib FILE \
#            [--asset <short-path> <file>]...
#
# The package holds four kinds of file:
#
#   <name>.css       the entry sheet the page links, written here: one import
#                    placing the authored sheet in the `skin` cascade layer
#   <name>.src.css   the authored sheet, byte for byte, so the browser's line
#                    numbers are the source's
#   <asset path>     each asset, at its path relative to the authored sheet's
#                    directory, so a relative `url()` means what it meant there
#   manifest.json    the record, written last because it lists the rest
#
# Each asset arrives with its workspace short path beside the file to copy, and
# is placed by the short path relative to the stylesheet's: an asset outside
# that directory is refused.
#
# The checks read text and do not parse CSS. None of them is what keeps the
# sheet in its layer — the import does that — so a check fooled by a comment
# costs a misleading refusal, never a skin that escapes it. Each refuses with a
# message naming the file and the rule:
#
#   - a name outside the kind grammar (`stage_skin_name_ok`);
#   - an empty sheet;
#   - `@import` anywhere in the sheet: a file it pulled in would be held to
#     neither the `url()` rule below nor the record's file list;
#   - a core token from `<core-tokens>` the sheet does not declare;
#   - a `url()` that is not a relative path to a staged asset: a scheme, a
#     leading `/`, a `..` segment, or a file no `--asset` carries. The page's
#     content policy is `default-src 'self'`, so the browser would block the
#     first two, and the last is a misspelt path;
#   - an asset staged at `manifest.json`, `<name>.css` or `<name>.src.css`;
#   - an asset path holding anything beyond letters, digits, `.`, `_`, `-` and
#     `/`: the record is scraped one line at a time, and its file list is split
#     on commas and quoted without escapes.
set -euo pipefail

name="$1"
sheet="$2"
sheet_short="$3"
core_tokens="$4"
out="$5"
shift 5

stage_lib=""
asset_shorts=()
asset_files=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        --stage-lib) stage_lib="$2"; shift 2 ;;
        --asset) asset_shorts+=("$2"); asset_files+=("$3"); shift 3 ;;
        *) echo "skin_stage: unrecognized argument: $1" >&2; exit 2 ;;
    esac
done
if [ -z "$stage_lib" ]; then
    echo "skin_stage: --stage-lib is required" >&2
    exit 2
fi
# shellcheck source=/dev/null
. "$stage_lib"

refuse() {
    echo "skin_stage: surface_skin $name: $1" >&2
    exit 1
}

if ! stage_skin_name_ok "$name"; then
    refuse "\"$name\" is not a skin name; a skin name is lowercase letters, digits and single hyphens, starting with a letter or digit"
fi

if [ ! -s "$sheet" ]; then
    refuse "the stylesheet $sheet_short is empty"
fi

if grep -qi '@import' "$sheet"; then
    refuse "$sheet_short contains @import; a skin is one authored sheet, and a sheet it imports is held to no check. If the match is in a comment, reword the comment"
fi

# Every core token is declared: the name, then optional space, then `:`. The
# character before it is not one a longer custom property name could hold, so
# `--x-accent:` does not declare `--accent`.
missing=()
while read -r token _; do
    case "$token" in
        --*) ;;
        *) continue ;;
    esac
    if ! grep -qE "(^|[^A-Za-z0-9_-])${token}[[:space:]]*:" "$sheet"; then
        missing+=("$token")
    fi
done < "$core_tokens"
if [ "${#missing[@]}" -gt 0 ]; then
    refuse "$sheet_short does not declare the core token(s) ${missing[*]}; every skin declares every token in core-tokens.txt"
fi

sheet_dir="$(dirname "$sheet_short")"
asset_paths=()
for i in "${!asset_shorts[@]}"; do
    short="${asset_shorts[$i]}"
    case "$short" in
        "$sheet_dir"/*) rel="${short#"$sheet_dir"/}" ;;
        *) refuse "the asset $short is not under $sheet_dir/, the directory holding the stylesheet" ;;
    esac
    case "$rel" in
        manifest.json | "$name.css" | "$name.src.css")
            refuse "the asset $short would stage at $rel, which the package's own files occupy"
            ;;
    esac
    if ! [[ "$rel" =~ ^[A-Za-z0-9._/-]+$ ]]; then
        refuse "the asset $short stages at $rel, which holds a character outside letters, digits, '.', '_', '-' and '/'"
    fi
    asset_paths+=("$rel")
done

# Every `url(…)` names a staged asset by a relative path. CSS function names
# are case-insensitive, so `URL(` is one too.
while IFS= read -r ref; do
    [ -n "$ref" ] || continue
    target="${ref#[uU][rR][lL](}"
    target="${target%)}"
    target="$(printf '%s' "$target" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
    target="${target#[\"\']}"
    target="${target%[\"\']}"
    case "$target" in
        "") refuse "$sheet_short has an empty $ref" ;;
        /*) refuse "$sheet_short names $target in $ref, an absolute path; a skin's url() names one of its assets by a path relative to the sheet" ;;
    esac
    if [[ "$target" =~ ^[A-Za-z][A-Za-z0-9+.-]*: ]]; then
        refuse "$sheet_short names $target in $ref, which has a scheme; the page's content policy allows only the skin's own assets, named by a path relative to the sheet"
    fi
    case "/$target/" in
        */../*) refuse "$sheet_short names $target in $ref, which climbs out with a .. segment" ;;
    esac
    found=0
    for rel in ${asset_paths[@]+"${asset_paths[@]}"}; do
        if [ "$rel" = "${target#./}" ]; then
            found=1
            break
        fi
    done
    if [ "$found" -eq 0 ]; then
        refuse "$sheet_short names $target in $ref, which is not one of the assets the surface_skin carries. If the match is in a comment, reword the comment"
    fi
done < <(grep -oiE 'url\([^)]*\)' "$sheet" || true)

dest="$out/skin/$name"
mkdir -p "$dest"

# -L, because the action's inputs are staged as symlinks out of the sandbox.
cp -L "$sheet" "$dest/$name.src.css"
chmod u+w "$dest/$name.src.css"
stage_skin_entry "$name" > "$dest/$name.css"
for i in "${!asset_paths[@]}"; do
    rel="${asset_paths[$i]}"
    mkdir -p "$(dirname "$dest/$rel")"
    cp -L "${asset_files[$i]}" "$dest/$rel"
    chmod u+w "$dest/$rel"
done

digest="$(stage_skin_digest "$dest")"
{
    printf '{\n'
    printf '  "v": 1,\n'
    printf '  "skin": "%s",\n' "$name"
    printf '  "stylesheet": "%s.css",\n' "$name"
    printf '  "files": ['
    first=1
    while IFS= read -r file; do
        [ "$first" -eq 1 ] || printf ', '
        printf '"%s"' "$file"
        first=0
    done < <(stage_skin_files "$dest")
    printf '],\n'
    printf '  "content_sha256": "%s"\n' "$digest"
    printf '}\n'
} > "$dest/manifest.json"
