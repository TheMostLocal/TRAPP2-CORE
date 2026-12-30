#!/usr/bin/env bash
# z279 - the intraday loop's syncs are never blocked by the CORE overlay (pipeline/intraday_loop.sh).
# 2026-12-23: the books' PRs #6-#8 (pipeline/fetch_history.py, a file CORE overlays) were merged at 12:54-12:59 ET while
# every loop ran; the overlay left that file changed in each job, so the merge with origin aborted silently, every push
# after it was rejected, and the books' GitHub data stood still for up to 3.5 hours. This rebuilds that case in scratch
# repositories and runs the loop's own functions (taken from the script, as they are) against it.
set -u
LOOP=$(readlink -f "$(dirname "$0")/../pipeline/intraday_loop.sh")
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT
cd "$W"
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t GIT_CONFIG_NOSYSTEM=1 HOME="$W"
git config --global init.defaultBranch main
git config --global advice.detachedHead false
fn() { awk -v n="$1" '$0 ~ "^"n"\\(\\) \\{" {p=1} p {print} p && $0=="}" {exit}' "$LOOP"; }
for f in core_overlay pipeline_to_head own_over_origin sync_origin commit_push take_tickers one_pass; do
  s=$(fn "$f"); [ -n "$s" ] || { echo "FAIL: no $f() in $LOOP"; exit 1; }; eval "$s"
done
eval "$(grep -m1 '^PUSH_FAILED_PASSES=' "$LOOP")"
BRANCH=main
sleep() { :; }                                      # the retries' back-off
FAILS=0
ok()   { echo "ok   $1"; }
bad()  { echo "FAIL $1"; FAILS=$((FAILS + 1)); }
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: got '$2', want '$3'"; fi; }
show() { git --git-dir="$W/origin.git" show "main:$1" 2>/dev/null | tail -1; }

# a book on GitHub: its own pipeline copy, its data
git init -q --bare origin.git
git clone -q origin.git seed 2>/dev/null; cd seed
mkdir -p pipeline data/intraday .github/workflows
echo "book v1" > pipeline/fetch_history.py; echo "book v1" > pipeline/human_corrections.py; echo "# the book's loop" > pipeline/intraday_loop.sh
printf 't,price\nAAPL,1\n' > data/master.csv; echo '[1]' > data/intraday/2026-12-23.json; echo 'on: push' > .github/workflows/intraday.yml
git add -A; git commit -qm seed; git push -q origin HEAD:main 2>/dev/null; cd "$W"
# CORE, and the job: checked out, CORE's pipeline copied over it (the workflow's step), CORE_DIR set
mkdir -p core/pipeline
echo "core v2" > core/pipeline/fetch_history.py; echo "core v2" > core/pipeline/human_corrections.py
echo "core only" > core/pipeline/feeds.py; echo "# CORE's loop" > core/pipeline/intraday_loop.sh
git clone -q origin.git job; cp -r core/pipeline/. job/pipeline/; CORE_DIR="$W/core"
pr() {   # a PR merged on GitHub: file=content ...
  rm -rf "$W/pr"; git clone -q "$W/origin.git" "$W/pr"
  ( cd "$W/pr"; for kv in "$@"; do mkdir -p "$(dirname "${kv%%=*}")"; printf '%s\n' "${kv#*=}" > "${kv%%=*}"; done
    git add -A; git commit -qm "Merge pull request"; git push -q origin HEAD:main )
}

# 1. the 12-23 case: a book PR touches a file CORE overlays, then the job's pass pushes
pr pipeline/fetch_history.py="book v3" .github/workflows/intraday.yml="on: [push, workflow_dispatch]"
cd "$W/job"
printf 't,price\nAAPL,2\n' > data/master.csv; echo '[1,2]' > data/intraday/2026-12-23.json
out=$(commit_push "Quotes + intraday tape" 2>&1)
case "$out" in *"pushed (attempt 2)"*) ok "1 the pass pushes after a PR touched an overlaid file";; *) bad "1 the pass pushes: $out";; esac
check "1 GitHub has this pass's master" "$(show data/master.csv)" "AAPL,2"
check "1 ... and its tape point" "$(show data/intraday/2026-12-23.json)" "[1,2]"
check "1 ... and keeps the PR's file" "$(show pipeline/fetch_history.py)" "book v3"
check "1 ... and the PR's workflow" "$(show .github/workflows/intraday.yml)" "on: [push, workflow_dispatch]"
check "1 the job runs CORE's script again" "$(cat pipeline/fetch_history.py)" "core v2"
check "1 ... and has CORE's own files" "$(cat pipeline/feeds.py 2>/dev/null)" "core only"
check "1 no failed pass counted" "$PUSH_FAILED_PASSES" "0"

# 2. between passes: another PR on an overlaid file and another writer's data - the sync takes both, the overlay back
pr pipeline/human_corrections.py="book v4" data/signals.json='{"by":"mid-day refresh"}'
out=$(sync_origin 2>&1)
if git merge-base --is-ancestor origin/main HEAD; then ok "2 the checkout is up to origin"; else bad "2 behind origin: $out"; fi
check "2 the other writer's file is here" "$(cat data/signals.json)" '{"by":"mid-day refresh"}'
check "2 the job runs CORE's human_corrections" "$(cat pipeline/human_corrections.py)" "core v2"
check "2 the sync said nothing went wrong" "$(printf '%s' "$out" | grep -c '::warning::')" "0"

# 3. z181 holds: a master the remote rebuilt while the pass ran is kept, the pass's tape point too
pr data/master.csv="$(printf 't,price\nAAPL,9\nMSFT,9')"
printf 't,price\nAAPL,3\n' > data/master.csv; echo '[1,2,3]' > data/intraday/2026-12-23.json
out=$(commit_push "Quotes + intraday tape" 2>&1)
check "3 the rebuilt master is kept (z181)" "$(show data/master.csv)" "MSFT,9"
check "3 the pass's tape point is pushed" "$(show data/intraday/2026-12-23.json)" "[1,2,3]"

# 4. the last resort: no merge can be made (an untracked file here that GitHub now has) - the pass still lands
sync_origin >/dev/null 2>&1
echo "the job's stray" > data/stray.json
pr data/stray.json="from GitHub"
printf 't,price\nAAPL,4\nMSFT,4\n' > data/master.csv; echo '[1,2,3,4]' > data/intraday/2026-12-23.json
out=$(commit_push "Quotes + intraday tape" 2>&1)
case "$out" in *"merge with origin/main failed"*"over origin/main"*"pushed (attempt 2)"*) ok "4 a merge that can't be made is said, and the pass lands over origin";;
  *) bad "4 the last resort: $out";; esac
check "4 GitHub has this pass's master" "$(show data/master.csv)" "MSFT,4"
check "4 ... and its tape point" "$(show data/intraday/2026-12-23.json)" "[1,2,3,4]"
check "4 ... and GitHub's own file" "$(show data/stray.json)" "from GitHub"
check "4 the overlay is back" "$(cat pipeline/feeds.py 2>/dev/null)" "core only"

# 5. a push that can never land is counted (the job then ends red)
git remote set-url origin "$W/nowhere.git"
echo '[1,2,3,4,5]' > data/intraday/2026-12-23.json
commit_push "Quotes + intraday tape" >/dev/null 2>&1
check "5 a failed pass is counted" "$PUSH_FAILED_PASSES" "1"
grep -q 'if \[ "\$PUSH_FAILED_PASSES" -gt 0 \]; then' "$LOOP" && grep -q '^  exit 1$' "$LOOP" && ok "5 the job ends red when a pass failed" || bad "5 no red ending"
git remote set-url origin "$W/origin.git"
# z379: every push of the loop packs each file against its own earlier version (the repos grew ~250 MB a week without it)
check "5 every push is a path-walk push" "$(grep -c 'git .*push -q origin' "$LOOP")" "$(grep -c 'git -c pack.usePathWalk=true push -q origin' "$LOOP")"

# 6. this script survives its own file being put back while bash reads it (git writes a new file)
cd "$W/job"
cp "$W/core/pipeline/intraday_loop.sh" pipeline/intraday_loop.sh
printf '#!/usr/bin/env bash\necho first\nread -r _ < "%s/go"\necho "second: the running copy"\n' "$W" > pipeline/intraday_loop.sh
mkfifo "$W/go"
bash pipeline/intraday_loop.sh > "$W/ran.txt" 2>&1 &
pid=$!
for _ in 1 2 3 4 5 6 7 8 9 10; do grep -q first "$W/ran.txt" 2>/dev/null && break; command sleep 0.1; done
pipeline_to_head
echo go > "$W/go"; wait "$pid"
check "6 the running script went on as it was" "$(tail -1 "$W/ran.txt")" "second: the running copy"
check "6 the book's own copy is back on disk" "$(cat pipeline/intraday_loop.sh)" "# the book's loop"

# 7. z405: an accepted ticker - take_tickers.py puts the line on GitHub and says 10; the pass has it before the quotes run, a line
#    Collin saved meanwhile is there too, and what the pass commits never holds the list
mkdir -p "$W/bin"; echo "z405" > "$W/core/pipeline/take_tickers.py"; : > "$W/calls.txt"
cat > "$W/bin/python" <<PY
#!/usr/bin/env bash
case "\$1" in
  pipeline/take_tickers.py) [ -f "$W/rc" ] || exit 0
    rm -rf "$W/api"; git clone -q "$W/origin.git" "$W/api"; cd "$W/api"; printf 'HIS\nSKHY  # accepted in Review 2026-12-30 (z405)\n' >> data/tickers.txt
    git commit -qam "tickers: + SKHY"; git push -q origin HEAD:main; exit "\$(cat "$W/rc")" ;;
  *) echo "\$(basename "\$1") \$(tail -1 data/tickers.txt)" >> "$W/calls.txt" ;;
esac
PY
chmod +x "$W/bin/python"; PATH="$W/bin:$PATH"
live_push() { :; }; full_fetch() { :; }
pr data/tickers.txt="ABEV"
sync_origin >/dev/null 2>&1; core_overlay
one_pass >/dev/null 2>&1
check "7 no new ticker: the pass runs as before" "$(grep -m1 fetch_quotes_fast "$W/calls.txt")" "fetch_quotes_fast.py ABEV"
: > "$W/calls.txt"; echo 10 > "$W/rc"
printf 't,price\nAAPL,7\n' > "$W/next.csv"
one_pass >/dev/null 2>&1
check "7 the new line is here before the quotes" "$(grep -m1 fetch_quotes_fast "$W/calls.txt")" "fetch_quotes_fast.py SKHY  # accepted in Review 2026-12-30 (z405)"
check "7 ... with what he saved meanwhile" "$(sed -n 2p data/tickers.txt)" "HIS"
check "7 CORE's scripts are back after the sync" "$(cat pipeline/take_tickers.py)" "z405"
# a pass that has to merge: the remote's list stays whole
rm -f "$W/rc"; pr data/tickers.txt="$(printf 'ABEV\nHIS\nSKHY  # accepted in Review 2026-12-30 (z405)\nNEXT')"
cp "$W/next.csv" data/master.csv
out=$(commit_push "Quotes + intraday tape" 2>&1)
check "7 a push that meets a newer list keeps it" "$(show data/tickers.txt)" "NEXT"
check "7 ... and lands the pass" "$(show data/master.csv)" "AAPL,7"
echo 1 > "$W/rc"; one_pass >/dev/null 2>&1 && ok "7 a failure of it never stops the pass" || bad "7 a failure stopped the pass"

[ "$FAILS" -eq 0 ] && echo "test_loop_sync: all passed" || { echo "test_loop_sync: $FAILS failed"; exit 1; }
