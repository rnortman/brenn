#!/usr/bin/env bash
# Liveness proof for the skin staging script.
#
# A conforming skin must stage `skin/<name>/` with the entry sheet, the authored
# sheet byte for byte, its assets at their paths relative to the sheet, and a
# record whose file list and digest are the directory's. Every refusal must
# fire, naming what it refused. The sheets declare the real core vocabulary,
# read from the file the rule reads, so a token added there is one these
# fixtures must declare too.
set -uo pipefail

stage_script="$1"
stage_lib="$2"
core_tokens="$3"
tmp="${TEST_TMPDIR:?TEST_TMPDIR must be set}"
failures=0

fail() {
    echo "FAIL: $1"
    failures=$((failures + 1))
}

# shellcheck source=/dev/null
. "$stage_lib"

# Every core token, declared once, as a skin's token block.
declarations() {
    while read -r token _; do
        case "$token" in
            --*) printf '    %s: #123;\n' "$token" ;;
        esac
    done < "$core_tokens"
}

src="$tmp/src/skins/plain"

# A conforming skin in a source tree: the sheet, a font under `fonts/` and an
# image beside the sheet, each named by a relative `url()` in a different
# spelling.
setup() {
    rm -rf "$tmp/src" "$tmp/out"
    mkdir -p "$src/fonts"
    {
        printf 'body {\n'
        declarations
        printf '}\n'
        printf '@font-face { font-family: "P"; src: url("fonts/p.woff2") format("woff2"); }\n'
        printf 'body { background-image: URL( dot.svg ); }\n'
        printf 'pre { border-image: url('"'"'./dot.svg'"'"'); }\n'
    } > "$src/plain.css"
    printf 'wOF2 fixture\n' > "$src/fonts/p.woff2"
    printf '<svg xmlns="http://www.w3.org/2000/svg"/>\n' > "$src/dot.svg"
}

# The workspace short paths the rule hands the script, beside the files.
SHEET_SHORT="surface/skins/plain/plain.css"
ASSETS=(--asset surface/skins/plain/fonts/p.woff2 "$src/fonts/p.woff2"
        --asset surface/skins/plain/dot.svg "$src/dot.svg")

run() {
    local name="$1" sheet="$2"
    shift 2
    "$stage_script" "$name" "$sheet" "$SHEET_SHORT" "$core_tokens" "$tmp/out" \
        --stage-lib "$stage_lib" "$@"
}

reject() {
    local label="$1" needle="$2" out
    shift 2
    if out=$(run "$@" 2>&1); then
        fail "$label should be rejected, exited 0: $out"
    elif ! grep -qF -e "$needle" <<< "$out"; then
        fail "$label: the rejection does not name the problem: $out"
    fi
}

# ---------------------------------------------------------------------------
# A conforming skin
# ---------------------------------------------------------------------------
setup
if ! out=$(run plain "$src/plain.css" "${ASSETS[@]}" 2>&1); then
    fail "a conforming skin should stage: $out"
else
    dest="$tmp/out/skin/plain"
    got="$(cd "$tmp/out" && find . -mindepth 1 -printf '%P\n' | LC_ALL=C sort)"
    want="$(printf '%s\n' skin skin/plain skin/plain/dot.svg skin/plain/fonts \
        skin/plain/fonts/p.woff2 skin/plain/manifest.json skin/plain/plain.css \
        skin/plain/plain.src.css | LC_ALL=C sort)"
    if [ "$got" != "$want" ]; then
        fail "the staged tree is not the package:
$(diff -u <(echo "$want") <(echo "$got") --label expected --label staged)"
    fi
    if [ "$(cat "$dest/plain.css")" != '@import url("plain.src.css") layer(skin);' ] ||
        [ "$(wc -l < "$dest/plain.css")" != 1 ]; then
        fail "the entry sheet is not the one import line: $(cat "$dest/plain.css")"
    fi
    if ! cmp -s "$dest/plain.css" <(stage_skin_entry plain); then
        fail "the entry sheet is not what stage_skin_entry states"
    fi
    if ! cmp -s "$dest/plain.src.css" "$src/plain.css"; then
        fail "the authored sheet was not staged byte for byte"
    fi
    if ! cmp -s "$dest/fonts/p.woff2" "$src/fonts/p.woff2"; then
        fail "the font did not stage at its relative path"
    fi
    record="$dest/manifest.json"
    if ! grep -qx '  "v": 1,' "$record"; then
        fail "the record is not version 1: $(cat "$record")"
    fi
    if ! grep -qx '  "skin": "plain",' "$record"; then
        fail "the record does not name the skin: $(cat "$record")"
    fi
    if ! grep -qx '  "stylesheet": "plain.css",' "$record"; then
        fail "the record does not name the entry sheet: $(cat "$record")"
    fi
    if ! grep -qx '  "files": \["dot.svg", "fonts/p.woff2", "plain.css", "plain.src.css"\],' "$record"; then
        fail "the record's files are not the directory's, sorted: $(cat "$record")"
    fi
    # The digest, recomputed by hand rather than through the library, so a
    # library that hashed the wrong listing cannot agree with itself.
    want_digest="$(cd "$dest" && sha256sum dot.svg fonts/p.woff2 plain.css plain.src.css | sha256sum | awk '{print $1}')"
    if ! grep -qx "  \"content_sha256\": \"$want_digest\"" "$record"; then
        fail "the record's digest is not the listing's ($want_digest): $(cat "$record")"
    fi
fi

# A sheet the browser's error recovery has to work through stages exactly as
# written: the layer is assigned by the import, so nothing here inspects it.
setup
{
    printf '@charset "utf-8";\n'
    printf '@namespace svg url("dot.svg");\n'
    cat "$src/plain.css"
    printf '}\n'
} > "$src/odd.css"
if ! out=$(run plain "$src/odd.css" "${ASSETS[@]}" 2>&1); then
    fail "a sheet with @charset, @namespace and a surplus } should stage: $out"
elif ! cmp -s "$tmp/out/skin/plain/plain.src.css" "$src/odd.css"; then
    fail "the odd sheet was not staged byte for byte"
fi

# A skin with no assets and no url() at all.
setup
{ printf 'body {\n'; declarations; printf '}\n'; } > "$src/bare.css"
if ! out=$(run plain "$src/bare.css" 2>&1); then
    fail "a skin with no assets should stage: $out"
elif ! grep -qx '  "files": \["plain.css", "plain.src.css"\],' "$tmp/out/skin/plain/manifest.json"; then
    fail "a bare skin's record lists: $(cat "$tmp/out/skin/plain/manifest.json")"
fi

# ---------------------------------------------------------------------------
# Refusals
# ---------------------------------------------------------------------------
setup
reject "an upper-case name" "\"Plain\" is not a skin name" Plain "$src/plain.css" "${ASSETS[@]}"
setup
reject "a name with a -- run" "\"pl--ain\" is not a skin name" pl--ain "$src/plain.css" "${ASSETS[@]}"
setup
reject "a name starting with a hyphen" "\"-plain\" is not a skin name" -plain "$src/plain.css" "${ASSETS[@]}"

setup
: > "$src/plain.css"
reject "an empty sheet" "is empty" plain "$src/plain.css" "${ASSETS[@]}"

setup
printf '@import "other.css";\n' >> "$src/plain.css"
reject "a sheet with a string @import" "contains @import" plain "$src/plain.css" "${ASSETS[@]}"

setup
printf '/* see @import below */\n' >> "$src/plain.css"
reject "@import in a comment" "reword the comment" plain "$src/plain.css" "${ASSETS[@]}"

setup
sed -i '/--accent:/d' "$src/plain.css"
reject "a missing core token" "core token(s) --accent;" plain "$src/plain.css" "${ASSETS[@]}"

# A use is not a declaration, and neither is a longer name ending in the token.
setup
sed -i 's/--accent: #123;/color: var(--accent); --x-accent: #123;/' "$src/plain.css"
reject "a token used and never declared" "core token(s) --accent;" plain "$src/plain.css" "${ASSETS[@]}"

setup
printf 'p { background: url("/static/x.png"); }\n' >> "$src/plain.css"
reject "an absolute url()" "an absolute path" plain "$src/plain.css" "${ASSETS[@]}"

setup
printf 'p { background: url(https://example.com/x.png); }\n' >> "$src/plain.css"
reject "a url() with a scheme" "which has a scheme" plain "$src/plain.css" "${ASSETS[@]}"

setup
printf 'p { background: url("data:image/png;base64,AAAA"); }\n' >> "$src/plain.css"
reject "a data: url()" "which has a scheme" plain "$src/plain.css" "${ASSETS[@]}"

setup
printf 'p { background: url("fonts/../dot.svg"); }\n' >> "$src/plain.css"
reject "a url() with a .. segment" "with a .. segment" plain "$src/plain.css" "${ASSETS[@]}"

setup
printf 'p { background: url("fonts/q.woff2"); }\n' >> "$src/plain.css"
reject "a url() naming an unstaged file" "fonts/q.woff2" plain "$src/plain.css" "${ASSETS[@]}"

setup
reject "an asset outside the sheet's directory" \
    "is not under surface/skins/plain/" plain "$src/plain.css" "${ASSETS[@]}" \
    --asset surface/skins/other/x.svg "$src/dot.svg"

setup
reject "an asset at the authored sheet's staged name" "plain.src.css, which the package's own files occupy" \
    plain "$src/plain.css" "${ASSETS[@]}" --asset surface/skins/plain/plain.src.css "$src/dot.svg"

setup
reject "an asset at the record's name" "manifest.json, which the package's own files occupy" \
    plain "$src/plain.css" "${ASSETS[@]}" --asset surface/skins/plain/manifest.json "$src/dot.svg"

setup
reject "an asset path the record cannot carry" "holds a character outside" \
    plain "$src/plain.css" "${ASSETS[@]}" --asset "surface/skins/plain/a,b.svg" "$src/dot.svg"

if [ "$failures" -ne 0 ]; then
    echo "$failures case(s) failed"
    exit 1
fi
echo "skin_stage: all cases passed"
