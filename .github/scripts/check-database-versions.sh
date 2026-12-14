#!/usr/bin/env bash
# Compares database-versions.json with the versions endoflife.date says each vendor supports, and
# keeps one GitHub issue open while they differ.
#
# It reports a supported version the file neither tests nor excludes (a new release), a tested
# version past its end of life, an exclusion past its end of life (it can be dropped), and a listed
# version endoflife.date doesn't know (a typo, or a cycle it renamed). The issue's body is the
# current difference: a run that finds a different one rewrites it, comments, and posts to Slack;
# a run that finds the same one does nothing; a run that finds none closes it.
#
# A cycle is supported while its `eol` is false or a date after today. For CockroachDB that is the
# end of assistance support, the last date Cockroach Labs supports a self-hosted line at all.
#
# Environment:
#   VERSIONS_FILE      path to database-versions.json
#   OWNER              GitHub login the issue is assigned to
#   RUN_URL            this run
#   GH_REPO, GH_TOKEN  for gh, with permission to write issues
#   SLACK_WEBHOOK_URL  optional, a Slack incoming webhook
#   DRY_RUN            set to print the difference and touch nothing, which needs only VERSIONS_FILE
set -euo pipefail

: "${VERSIONS_FILE:?}"
if [ -z "${DRY_RUN:-}" ]; then
  : "${OWNER:?}" "${RUN_URL:?}" "${GH_REPO:?}"
fi

LABEL=nightly
TITLE="Nightly: the database version list is out of date"
today=$(date -u +%F)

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

# Read whole first, so that a malformed file fails here, under `set -e`, rather than reading as a
# list with nothing in it, which would close the issue.
databases=$(jq -c '.databases[]' "$VERSIONS_FILE")
[ -n "$databases" ] || { echo "::error::$VERSIONS_FILE lists no databases"; exit 1; }

findings=""
while IFS= read -r database; do
  name=$(jq -r .name <<<"$database")
  product=$(jq -r .endoflife <<<"$database")
  cycles=$(curl -sS --fail --retry 3 "https://endoflife.date/api/$product.json")
  found=$(jq -r --argjson db "$database" --arg today "$today" '
    def live: .eol == false or ((.eol | type) == "string" and .eol > $today);
    (map({key: .cycle, value: .}) | from_entries) as $by_cycle
    | ($db.versions + ($db.excluded | keys)) as $listed
    | ([.[] | select(live) | .cycle | select(. as $c | $listed | index($c) | not)]
        | map("- \(.) is supported and released \($by_cycle[.].releaseDate // "recently"): add it to `versions`, or to `excluded` with the reason"))
    + ($db.versions | map(select($by_cycle[.] != null and ($by_cycle[.] | live | not)))
        | map("- \(.) reached end of life on \($by_cycle[.].eol): remove it from `versions`"))
    + ($db.excluded | keys | map(select($by_cycle[.] != null and ($by_cycle[.] | live | not)))
        | map("- \(.) reached end of life on \($by_cycle[.].eol): remove it from `excluded`"))
    + ($listed | map(select($by_cycle[.] == null))
        | map("- \(.) is not a cycle endoflife.date lists"))
    | join("\n")' <<<"$cycles")
  if [ -n "$found" ]; then
    findings+="### $name (https://endoflife.date/$product)"$'\n\n'"$found"$'\n\n'
  fi
done <<<"$databases"

if [ -n "${DRY_RUN:-}" ]; then
  printf '%s' "${findings:-The database version list matches endoflife.date.
}"
  exit 0
fi

issue=$(gh issue list --label "$LABEL" --state open --limit 200 --json number,title,body \
  | jq -c --arg title "$TITLE" 'first(.[] | select(.title == $title)) // empty')

if [ -z "$findings" ]; then
  echo "The database version list matches endoflife.date."
  if [ -n "$issue" ]; then
    number=$(jq -r .number <<<"$issue")
    gh issue close "$number" --comment "The list matches endoflife.date again, in $RUN_URL."
    notify "$GH_REPO: the nightly's database version list is current again, closing #$number."
  fi
  exit 0
fi

body="The database versions the nightly tests, in \`.github/database-versions.json\`, no longer \
match what the vendors support:

${findings}Update the file's lists and its \`reviewed\` date. The next run after that change \
reaches main closes this issue."
echo "$body"

gh label create "$LABEL" --color FBCA04 --force \
  --description "Raised by the nightly database matrix" >/dev/null
if [ -z "$issue" ]; then
  url=$(gh issue create --title "$TITLE" --label "$LABEL" --assignee "$OWNER" --body "$body")
  notify "$GH_REPO: the nightly's database versions are out of date. $url"
# Carriage returns dropped, which GitHub stores in a body edited on the web.
elif [ "$(jq -r .body <<<"$issue" | tr -d '\r')" != "$body" ]; then
  number=$(jq -r .number <<<"$issue")
  gh issue edit "$number" --body "$body"
  gh issue comment "$number" --body "The difference changed in $RUN_URL; the description is current."
  notify "$GH_REPO: the nightly's database versions are out of date in a new way. #$number"
fi
