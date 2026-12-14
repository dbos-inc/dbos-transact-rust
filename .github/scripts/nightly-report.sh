#!/usr/bin/env bash
# Reports a nightly run's results as GitHub issues.
#
# Used by nightly.yml here and in dbos-enterprise-rust, which runs this copy from main. Each entry
# of `$EXPECTED` is a leg of the run, and the entries with the same label are one thing to report:
# the build (`kind: "build"`), or a database version (no `kind`). It fails when any of its legs did
# not succeed, including a leg that left no result. For each:
#
# - failing, no open issue: open one, labelled `nightly` and assigned to `$OWNER`, and post to Slack;
# - failing, issue open: comment on it with this run, so the issue records every red night;
# - passing, issue open: comment, close it, and post to Slack.
#
# When every database version fails, the cause is rarely the databases, so that is one issue,
# "every database version", rather than one per version; the versions' own issues are left as they
# are until some version passes. And when the versions ran, an open issue for a version no longer
# in the list is closed, since nothing would close it otherwise.
#
# Slack hears only when an issue opens or closes, so a failure that persists is one message, not
# one a night. With no webhook configured the post is skipped with a notice. A failed GitHub call
# for one entry doesn't stop the others; the script fails at the end instead.
#
# Environment:
#   EXPECTED           JSON array of the run's legs, each with `label`, `leg` and optionally `kind`
#   RESULTS_DIR        directory of result files, one per leg that finished: {label, leg, outcome}
#   OWNER              GitHub login new issues are assigned to
#   RUN_URL            this run, for the issue and the messages
#   GH_REPO, GH_TOKEN  for gh, with permission to write issues
#   SLACK_WEBHOOK_URL  optional, a Slack incoming webhook
set -euo pipefail

: "${EXPECTED:?}" "${RESULTS_DIR:?}" "${OWNER:?}" "${RUN_URL:?}" "${GH_REPO:?}"

LABEL=nightly
ALL="every database version"
gh label create "$LABEL" --color FBCA04 --force \
  --description "Raised by the nightly database matrix" >/dev/null

notify() {
  if [ -z "${SLACK_WEBHOOK_URL:-}" ]; then
    echo "::notice::No Slack webhook is configured, so this was not posted: $1"
    return
  fi
  jq -n --arg text "$1" '{text: $text}' \
    | curl -sS --fail --retry 3 -X POST -H 'Content-Type: application/json' --data @- \
      "$SLACK_WEBHOOK_URL" >/dev/null \
    || echo "::warning::The Slack post failed: $1"
}

shopt -s nullglob
files=("$RESULTS_DIR"/*.json)
results='[]'
if [ ${#files[@]} -gt 0 ]; then
  results=$(jq -s '.' "${files[@]}")
fi

# The list of legs must be one this script can report on: anything else would report nothing, or
# close issues it shouldn't, and pass.
jq -e 'type == "array" and length > 0 and all(.[];
    type == "object" and (.label | type) == "string" and .label != ""
    and (.leg | type) == "string" and .leg != "" and ((.kind // "build") == "build"))' \
  <<<"$EXPECTED" >/dev/null || { echo "::error::EXPECTED is not a list of legs: $EXPECTED"; exit 1; }

# What to report, one JSON object a line: label, kind, and what failed (empty when nothing did).
# Built whole before anything is reported, so that malformed input fails here, under `set -e`.
report=$(jq -c --argjson results "$results" --arg all "$ALL" '
  [group_by(.label)[]
   | {label: .[0].label,
      kind: (.[0].kind // "version"),
      problems: [.[] as $leg
        | ([$results[] | select(.label == $leg.label and .leg == $leg.leg)][0].outcome
            // "no result") as $outcome
        | select($outcome != "success")
        | "\($leg.leg): \($outcome)"]}]
  | map(select(.kind == "build")) as $builds
  | map(select(.kind == "version")) as $versions
  | $builds
    + if ($versions | length) == 0 then []
      elif ($versions | length) > 1 and all($versions[]; .problems != []) then
        [{label: $all, kind: "all", problems: [$versions[].problems[]]}]
      else
        [{label: $all, kind: "all", problems: []}] + $versions
      end
  | .[]' <<<"$EXPECTED")
# The labels this run speaks for, when it tested any version at all.
known=$(jq -c --arg all "$ALL" '
  [.[] | select((.kind // "version") == "version") | .label] | unique
  | if . == [] then null else . + [$all] end' <<<"$EXPECTED")
issues=$(gh issue list --label "$LABEL" --state open --limit 200 --json number,title)

body() { # label kind problems
  case "$2" in
    build) printf '%s' "In $RUN_URL, $1 fails, so no database version was tested:

$3

The cause is in the build job's log. Every nightly run comments here while it fails, and the \
first run where it passes closes this issue." ;;
    all) printf '%s' "The nightly fails on every database version, in $RUN_URL, so the cause is \
probably not a database: a regression on main, a new toolchain lint, or a test that fails \
everywhere.

$3

Each leg's cargo output is in that run's artifacts. Every nightly run comments here while every \
version fails, and the first run where one passes closes this issue; versions still failing then \
get issues of their own." ;;
    *) printf '%s' "The nightly fails on $1, in $RUN_URL:

$3

Each leg's cargo output is in that run's artifacts. Every nightly run comments here while $1 \
fails, and the first run where it passes closes this issue. If the cause is that DBOS can't \
support $1 at all, list it under \`excluded\` in \`.github/database-versions.json\` in \
dbos-transact-rust, with the reason; the next run then closes this issue." ;;
  esac
}

# Reports one entry. Errors are checked by hand: `set -e` doesn't apply inside a function called
# from `||`.
report_one() {
  local entry=$1 label kind problems title issue url
  label=$(jq -r .label <<<"$entry") || return 1
  kind=$(jq -r .kind <<<"$entry") || return 1
  problems=$(jq -r '.problems | map("- " + .) | join("\n")' <<<"$entry") || return 1
  title="Nightly: $label fails"
  issue=$(jq -r --arg title "$title" 'first(.[] | select(.title == $title) | .number) // empty' \
    <<<"$issues") || return 1

  if [ -n "$problems" ]; then
    echo "::error::$title"
    if [ -n "$issue" ]; then
      gh issue comment "$issue" --body "Still failing in $RUN_URL:

$problems" >/dev/null || return 1
    else
      url=$(gh issue create --title "$title" --label "$LABEL" --assignee "$OWNER" \
        --body "$(body "$label" "$kind" "$problems")") || return 1
      notify "$GH_REPO: $title. $url"
    fi
  elif [ -n "$issue" ]; then
    gh issue close "$issue" --comment "Passing again in $RUN_URL." >/dev/null || return 1
    notify "$GH_REPO: passing again, closing #$issue ($title)."
  fi
}

status=0
while IFS= read -r entry; do
  [ -n "$entry" ] || continue
  report_one "$entry" || { echo "::warning::Reporting $entry failed"; status=1; }
done <<<"$report"

# Issues for versions taken out of the list, by `excluded` or at end of life.
if [ "$known" != null ]; then
  while IFS= read -r stale; do
    [ -n "$stale" ] || continue
    number=$(jq -r .number <<<"$stale")
    title=$(jq -r .title <<<"$stale")
    if gh issue close "$number" \
        --comment "No longer tested: it left the nightly's database versions." >/dev/null; then
      notify "$GH_REPO: no longer tested, closing #$number ($title)."
    else
      echo "::warning::Closing #$number failed"
      status=1
    fi
  done < <(jq -c --argjson known "$known" '
    .[] | select(.title | test("^Nightly: .* fails$"))
        | select((.title | capture("^Nightly: (?<label>.*) fails$").label) as $label
                 | $known | index($label) | not)
        | select(.title | test("^Nightly: the build ") | not)' <<<"$issues")
fi

exit "$status"
