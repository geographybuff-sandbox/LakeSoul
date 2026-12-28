set -u
label=$1; ref=$2; set_name=$3; phase=$4
git checkout -q "$ref" -- rust/lakesoul-ivm/src || exit 1
export PROBE_DIR=/tmp/probe-data; mkdir -p $PROBE_DIR
T="cargo test --profile test-fast -p lakesoul-ivm --all-features --test avg_probe"
$T --no-run; echo "RESULT $label build rc=$?"
run() { "$@" 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep -aE "^PROBE|^COST|view refresh finished|^test |panicked|error"; echo "RESULT $label rc=${PIPESTATUS[0]}"; }
if [ "$phase" = create ]; then
  for s in $set_name; do PROBE_SET=$s PROBE_PHASE=create run $T -- --exact probe_upgrade --nocapture; done
else
  PROBE_SET=$set_name PROBE_PHASE=run run $T -- --exact probe_upgrade --nocapture
fi
if [ "${COST:-}" = 1 ]; then RUST_LOG=lakesoul_ivm::runtime=debug run $T -- --exact probe_cost --nocapture; fi
if [ "${STEPS:-}" = 1 ]; then run $T -- --exact probe_steps --nocapture; fi
exit 0
