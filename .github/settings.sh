#!/usr/bin/env bash
# Applies the merge settings and the rule sets in .github/rulesets to a repository on GitHub.
#
#   .github/settings.sh <owner>/<repo>
#
# A repository made from a template gets the template's files and none of its settings, so run this
# once after creating one, and again after changing a rule set. Needs gh and jq, and an administrator
# of the repository signed in to gh.
set -euo pipefail

repo=${1:?usage: .github/settings.sh <owner>/<repo>}
here=$(cd "$(dirname "$0")" && pwd)

# One pull request is one commit on main: its title is the subject and its description the body.
gh api --silent -X PATCH "repos/$repo" \
  -F allow_squash_merge=true -F allow_merge_commit=false -F allow_rebase_merge=false \
  -f squash_merge_commit_title=PR_TITLE -f squash_merge_commit_message=PR_BODY \
  -F delete_branch_on_merge=true
echo "$repo: merges by squash only, and deletes a branch once it is merged"

# The rule for main requires a pull request, and an empty repository has no branch to open one against.
if ! commits=$(gh api --silent "repos/$repo/commits?per_page=1" 2>&1); then
  if [[ $commits == *"HTTP 409"* ]]; then
    echo "$repo: has no commit yet, so no rule set was applied. Push the first commit, then run this again."
    exit 0
  fi
  echo "$repo: can't read its commits: $commits" >&2
  exit 1
fi

if ! existing=$(gh api "repos/$repo/rulesets?includes_parents=false" --jq '.[] | "\(.id)\t\(.name)"' 2>&1); then
  echo "$repo: GitHub refuses rule sets here. A private repository needs a paid plan for them." >&2
  echo "$existing" >&2
  exit 1
fi

failed=0
for file in "$here"/rulesets/*.json; do
  name=$(jq -r .name "$file")
  id=$(awk -F'\t' -v name="$name" '$2 == name { print $1 }' <<<"$existing")
  if [[ -n $id ]]; then
    result=$(gh api -X PUT "repos/$repo/rulesets/$id" --input "$file" 2>&1) || { echo "$repo: rule set '$name' not updated: $result" >&2; failed=1; continue; }
    echo "$repo: rule set '$name' updated"
  else
    result=$(gh api -X POST "repos/$repo/rulesets" --input "$file" 2>&1) || { echo "$repo: rule set '$name' not created: $result" >&2; failed=1; continue; }
    echo "$repo: rule set '$name' created"
  fi
done
exit "$failed"
