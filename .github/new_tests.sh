set -u
label=$1; ref=$2; n=$3
git cat-file -e "$ref^{commit}" 2>/dev/null || git fetch -q origin "$ref" || git fetch -q https://github.com/geographybuff/LakeSoul.git bug/avg-bigint-overflow
git checkout -q "$ref" -- rust/lakesoul-ivm/src || exit 1
T="cargo test --profile test-fast -p lakesoul-ivm --all-features --test ivm_contracts"
$T --no-run; echo "RESULT $label build rc=$?"
for i in $(seq $n); do $T -- avg_bigint append_only_bigint lone_bigint_avg decimal_avg_keeps columns_may_be_named_like 2>&1 | grep -aE "^test |left:|right:|assertion|panicked|^  (left|right)|over "; echo "RESULT $label run $i rc=${PIPESTATUS[0]}"; done
exit 0
