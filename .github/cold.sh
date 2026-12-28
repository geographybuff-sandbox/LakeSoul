set -u
MAIN=d5bc1cb6d844e91640d861837c3c16e2681140df
FIX=8834b449070fe3bb82ea08820d437a8b36c21fa0
git cat-file -e "$MAIN^{commit}" 2>/dev/null || git fetch -q origin "$MAIN" || git fetch -q https://github.com/lakesoul-io/LakeSoul.git main
export PROBE_DIR=/tmp/probe-data; mkdir -p $PROBE_DIR
T="cargo test --profile test-fast -p lakesoul-ivm --all-features --test cold_probe"
use() { git checkout -q "$1" -- rust/lakesoul-ivm/src || exit 1; $T --no-run 2>&1 | tail -40; echo "RESULT build $1 rc=${PIPESTATUS[0]}"; }
run() { RUST_LOG=lakesoul_ivm::runtime=debug $T -- --exact "$1" --nocapture 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep -aE "^COLD|^STEP|view refresh finished|^test |panicked"; echo "RESULT $SIDE $1 rc=${PIPESTATUS[0]}"; }
export PROBE_SET=$SIDE
if [ $SIDE = fix ]; then use $MAIN; PROBE_PHASE=create run cold_upgrade; use $FIX; PROBE_PHASE=run run cold_upgrade; else use $MAIN; fi
run cold_keys
run cold_shapes
exit 0
