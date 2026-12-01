#!/usr/bin/env bash
# Build croc bản cũ và bản mới cho Windows và macOS để gửi cho cả nhóm.
#
#   test/benchmark_real/build_binaries.sh [OLD_REF] [NEW_REF] [PATCH]
#
# Mặc định: cũ = 58a317db, mới = 18a1b529 + patches/bdp-window.patch của
# test/benchmark_docker. Kết quả nằm trong test/benchmark_real/dist/.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
OLD_REF="${1:-58a317db}"
NEW_REF="${2:-18a1b529}"
PATCH="${3:-$REPO/test/benchmark_docker/patches/bdp-window.patch}"
WT="$HERE/.worktrees"
DIST="$HERE/dist"
mkdir -p "$WT" "$DIST"

prepare() { # <name> <ref> [patch]
    rm -rf "$WT/$1"; git -C "$REPO" worktree prune
    git -C "$REPO" worktree add --detach "$WT/$1" "$2" >/dev/null
    if [[ -n "${3:-}" && -f "$3" ]]; then git -C "$WT/$1" apply "$3"; fi
}
prepare old "$OLD_REF"
prepare new "$NEW_REF" "$PATCH"

for ver in old new; do
    for target in windows/amd64 darwin/arm64 darwin/amd64 linux/amd64; do
        os="${target%/*}"; arch="${target#*/}"
        ext=""; [[ "$os" == windows ]] && ext=".exe"
        out="$DIST/croc-$ver-$os-$arch$ext"
        echo "==> $out"
        (cd "$WT/$ver" && CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" go build -trimpath -tags netgo,osusergo -o "$out" .)
    done
done
echo "Xong. Gửi file trong $DIST cho từng máy theo hệ điều hành; macOS chạy: xattr -d com.apple.quarantine <file>; chmod +x <file>"
