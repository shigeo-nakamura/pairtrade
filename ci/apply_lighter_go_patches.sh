#!/usr/bin/env bash
# Apply the local patches for a pinned lighter-go ref to a fresh checkout,
# before libsigner.so is built from it.
#
#   ci/apply_lighter_go_patches.sh <lighter-go-dir> <lighter-go-ref>
#
# Patches live in ci/lighter-go-patches/<ref>/*.patch and are applied in
# name order. A ref with no patch directory is an error, so bumping
# LIGHTER_GO_REF forces a decision about every carried patch (drop it when
# upstream has it, or re-export it for the new ref).
#
# Writes <lighter-go-dir>/.debot-patches listing "<sha256>  <patch name>";
# the shared build-libsigner-al2023 action refuses to build without it and
# keys its cache on it, so a patch change can never reuse an unpatched build.
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <lighter-go-dir> <lighter-go-ref>" >&2
  exit 2
fi
lighter_go_dir=$1
ref=$2
patch_dir="$(cd "$(dirname "$0")" && pwd)/lighter-go-patches/${ref}"

if [ ! -d "$patch_dir" ]; then
  echo "no patch directory for lighter-go ${ref} (${patch_dir}); decide which patches carry over before bumping the ref" >&2
  exit 1
fi
if [ -e "${lighter_go_dir}/.debot-patches" ]; then
  echo "${lighter_go_dir} is already patched" >&2
  exit 1
fi

shopt -s nullglob
patches=("$patch_dir"/*.patch)
if [ "${#patches[@]}" -eq 0 ]; then
  echo "${patch_dir} has no patches" >&2
  exit 1
fi

marker=$(mktemp)
for p in "${patches[@]}"; do
  git -C "$lighter_go_dir" apply --check "$p"
  git -C "$lighter_go_dir" apply "$p"
  (cd "$patch_dir" && sha256sum "$(basename "$p")") >> "$marker"
  echo "applied $(basename "$p") to lighter-go ${ref}"
done
mv "$marker" "${lighter_go_dir}/.debot-patches"
cat "${lighter_go_dir}/.debot-patches"
