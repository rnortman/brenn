#!/usr/bin/env bash
# Every font face brenn stages travels with its family's licence text.
#
# Usage: font_licences_test.sh <bench-faces-names> <stage-dir>...
#
# `<bench-faces-names>` lists the file names of `bench_faces`, the label a skin
# in another bundle copies faces from, one per line; each `<stage-dir>` is a
# `surface_skin` output, `skin/<name>/` inside it. A face is a file named
# `*.woff2`, `*.woff`, `*.ttf` or `*.otf`, in any case. In a stage every face
# must have its family's licence file in the same directory, and that file
# must have the sha256 recorded for it below; among the label's files every
# face must have its family's licence file among them too. The package's
# record is not read: `stage_skin_files` writes its `files` from the same
# directory. A face whose name matches no family in the table fails, so a face
# added without a licence is caught here rather than shipped.
#
# The check is then run over broken copies of the first stage and of the
# label's names, to prove it fails and names the file.
set -uo pipefail

# Face file-name prefix -> licence file beside it. The longest matching prefix
# wins, so a family whose prefix extends another's (`foo-mono-` beside `foo-`)
# is not read as the shorter one.
FAMILIES=(
    "b612-:b612-OFL.txt"
    "b612mono-:b612-OFL.txt"
    "chivo-:chivo-OFL.txt"
    "silkscreen-:silkscreen-OFL.txt"
)

# Licence file -> sha256 of its upstream `OFL.txt` at the commit
# `surface/skins/BUILD.bazel` names. A fresh copy from upstream changes the
# commit there and the digest here.
DIGESTS=(
    "b612-OFL.txt:a815f65bc72d90494b01842d3171f7cb0f9f935e023d9cc260904d221ef1064a"
    "chivo-OFL.txt:c9b69fa18c372df2b187b49efc57b1ea643b86a938e5af32f6b5a7af1017c891"
    "silkscreen-OFL.txt:86c5e9c9382cdcc5948704fdfe60f2aa164a719746931219a42736ecd9cefbd3"
)

# Succeeds when file name `$1` is a font face.
is_face() {
    case "${1,,}" in
        *.woff2 | *.woff | *.ttf | *.otf) return 0 ;;
    esac
    return 1
}

# The recorded sha256 for licence file name `$1`, or nothing when none is.
digest_for() {
    local entry
    for entry in "${DIGESTS[@]}"; do
        if [ "${entry%%:*}" = "$1" ]; then
            printf '%s' "${entry#*:}"
            return
        fi
    done
}

# The licence file for face file name `$1`, or nothing when no prefix matches.
licence_for() {
    local face="$1" entry prefix best="" licence=""
    for entry in "${FAMILIES[@]}"; do
        prefix="${entry%%:*}"
        if [[ "$face" == "$prefix"* ]] && [ "${#prefix}" -gt "${#best}" ]; then
            best="$prefix"
            licence="${entry#*:}"
        fi
    done
    printf '%s' "$licence"
}

# Check every skin package in stage directory `$1`. Prints one line per failure
# and returns 1 if there was any.
check_stage() {
    local stage="$1" pkg face rel dir base licence want got checked bad=0
    if [ ! -d "$stage/skin" ]; then
        echo "stage $stage holds no skin/ directory; the check would assert nothing"
        return 1
    fi
    for pkg in "$stage"/skin/*/; do
        pkg="${pkg%/}"
        checked=" "
        while IFS= read -r rel; do
            [ -n "$rel" ] || continue
            dir="$(dirname "$rel")"
            base="$(basename "$rel")"
            licence="$(licence_for "$base")"
            if [ -z "$licence" ]; then
                echo "face $rel in package ${pkg#"$stage"/} belongs to no font family with a licence file"
                bad=1
                continue
            fi
            if [ "$dir" = "." ]; then
                face="$licence"
            else
                face="$dir/$licence"
            fi
            if [ ! -f "$pkg/$face" ]; then
                echo "face $rel in package ${pkg#"$stage"/} has no licence file $face beside it"
                bad=1
                continue
            fi
            [[ "$checked" == *" $face "* ]] && continue
            checked+="$face "
            want="$(digest_for "$licence")"
            got="$(sha256sum "$pkg/$face" | cut -d' ' -f1)"
            if [ -z "$want" ]; then
                echo "licence file $face in package ${pkg#"$stage"/} has no recorded sha256"
                bad=1
            elif [ "$got" != "$want" ]; then
                echo "licence file $face is not upstream's bytes in package ${pkg#"$stage"/}: sha256 $got, recorded $want"
                bad=1
            fi
        done < <(cd "$pkg" && find -L . -type f -printf '%P\n' | LC_ALL=C sort | while IFS= read -r f; do is_face "$(basename "$f")" && printf '%s\n' "$f"; done)
    done
    return "$bad"
}

# Check the label's file names, given as arguments. Prints one line per
# failure and returns 1 if there was any.
check_label() {
    local file base licence have bad=0
    local -a names=("$@")
    for base in "${names[@]}"; do
        is_face "$base" || continue
        licence="$(licence_for "$base")"
        if [ -z "$licence" ]; then
            echo "face $base in bench_faces belongs to no font family with a licence file"
            bad=1
            continue
        fi
        have=0
        for file in "${names[@]}"; do
            if [ "$file" = "$licence" ]; then
                have=1
                break
            fi
        done
        if [ "$have" -eq 0 ]; then
            echo "face $base in bench_faces: its licence file $licence is not one of the label's files"
            bad=1
        fi
    done
    return "$bad"
}

if [ "$#" -lt 2 ]; then
    echo "usage: $0 <bench-faces-names> <stage-dir>..." >&2
    exit 2
fi
labels=()
while IFS= read -r name; do
    [ -n "$name" ] && labels+=("$name")
done < "$1"
shift
stages=("$@")
if [ "${#labels[@]}" -eq 0 ]; then
    echo "ERROR: $0: the bench_faces name list is empty; the check would assert nothing"
    exit 1
fi

failures=0
fail() {
    echo "FAIL: $1"
    failures=$((failures + 1))
}

for stage in "${stages[@]}"; do
    if ! out="$(check_stage "$stage")"; then
        fail "stage $stage:"$'\n'"$out"
    fi
done
if ! out="$(check_label "${labels[@]}")"; then
    fail "bench_faces:"$'\n'"$out"
fi

tmp="${TEST_TMPDIR:?TEST_TMPDIR must be set}"
first="${stages[0]}"
pkg_name="$(basename "$(find -L "$first/skin" -mindepth 1 -maxdepth 1 -type d | LC_ALL=C sort | head -n 1)")"

broken() {
    local name="$1"
    rm -rf "${tmp:?}/$name"
    mkdir -p "$tmp/$name"
    cp -RL "$first/." "$tmp/$name/"
    chmod -R u+w "$tmp/$name"
    printf '%s' "$tmp/$name"
}

expect_failure() {
    local label="$1" stage="$2" needle="$3" out
    if out="$(check_stage "$stage")"; then
        fail "$label: the check passed"
    elif [[ "$out" != *"$needle"* ]]; then
        fail "$label: the failure does not name $needle: $out"
    fi
}

copy="$(broken no-licence)"
licence_file="$(cd "$copy/skin/$pkg_name" && find . -type f -name '*-OFL.txt' -printf '%P\n' | LC_ALL=C sort | head -n 1)"
if [ -z "$licence_file" ]; then
    fail "the first stage, $first, holds no licence file to remove"
else
    rm "$copy/skin/$pkg_name/$licence_file"
    expect_failure "a stage with $licence_file removed" "$copy" "$licence_file"
fi

copy="$(broken unlicensed)"
mkdir -p "$copy/skin/$pkg_name/fonts"
printf 'wOF2 fixture\n' > "$copy/skin/$pkg_name/fonts/unlicensed-400.woff2"
expect_failure "a stage with an unlicensed face" "$copy" "fonts/unlicensed-400.woff2"

copy="$(broken unlicensed-ttf)"
mkdir -p "$copy/skin/$pkg_name/fonts"
printf 'ttf fixture\n' > "$copy/skin/$pkg_name/fonts/unlicensed-400.TTF"
expect_failure "a stage with an unlicensed upper-case .TTF face" "$copy" "fonts/unlicensed-400.TTF"

copy="$(broken edited-licence)"
if [ -n "$licence_file" ]; then
    printf ' \n' >> "$copy/skin/$pkg_name/$licence_file"
    expect_failure "a stage with $licence_file edited" "$copy" "$licence_file is not upstream's bytes"
fi

saved=("${FAMILIES[@]}")
for order in "foo-:foo-OFL.txt foo-mono-:foomono-OFL.txt" "foo-mono-:foomono-OFL.txt foo-:foo-OFL.txt"; do
    read -r -a FAMILIES <<< "$order"
    for pair in foo-mono-400.woff2:foomono-OFL.txt foo-400.woff2:foo-OFL.txt; do
        got="$(licence_for "${pair%%:*}")"
        [ "$got" = "${pair#*:}" ] ||
            fail "overlapping prefixes ($order): ${pair%%:*} read as $got, not ${pair#*:}"
    done
done
FAMILIES=("${saved[@]}")

for extra in unlicensed-400.woff2 unlicensed-400.otf; do
    if ! out="$(check_label "${labels[@]}" "$extra")"; then
        [[ "$out" == *"$extra"* ]] ||
            fail "bench_faces with unlicensed face $extra: the failure does not name it: $out"
    else
        fail "bench_faces with unlicensed face $extra: the check passed"
    fi
done

without=()
for file in "${labels[@]}"; do
    case "$file" in
        *-OFL.txt) ;;
        *) without+=("$file") ;;
    esac
done
if ! out="$(check_label "${without[@]}")"; then
    [[ "$out" == *"-OFL.txt is not one of the label's files"* ]] ||
        fail "bench_faces without its licence file: the failure does not name it: $out"
else
    fail "bench_faces without its licence file: the check passed"
fi

if [ "$failures" -gt 0 ]; then
    echo "$failures check(s) failed"
    exit 1
fi
echo "every staged face carries its family's licence file, upstream's bytes"
