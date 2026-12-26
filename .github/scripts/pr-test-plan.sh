#!/usr/bin/env bash
# Choose what a pull request has to test, using pion's plan.
# Usage: pr-test-plan.sh <base-commit> [<records-dir> <nextest-config>]
#   (run on a disposable checkout of the head)
# Prints `packages=<JSON array>` and `filtered=<true|false>` for $GITHUB_OUTPUT.
# With pion's compiler records of the merge base, writes <nextest-config>, whose
# profile `pion` selects single tests; a filterset is too long for an argument.
set -euo pipefail

base=$(git merge-base "$1" HEAD)
refs=${2:-}
config=${3:-}
metadata=$(cargo metadata --no-deps --format-version 1)

# What Cargo says belongs to a crate: each member's directory. The root package
# sits at the top of the repository, so only its target directories count.
owned=$(jq -r '
  (.workspace_root + "/") as $root
  | .packages[]
  | (.manifest_path | sub("[^/]*$"; "")) as $dir
  | if $dir != $root then $dir
    else .targets[].src_path | if sub("[^/]*$"; "") == $root then . else sub("[^/]*$"; "") end
    end
  | ltrimstr($root)' <<<"$metadata" | sort -u)

# Markdown that no source file embeds cannot change a test.
embedded=$(git grep -hoE 'include_(str|bytes)!\("[^"]*\.md"\)' -- '*.rs' |
  sed -E 's/.*"([^"]*)".*/\1/' | xargs -rn1 basename | sort -u || true)

outside=
ignored=()
while IFS= read -r -d '' file; do
  if [[ $file == *.md ]] && ! grep -qxF -- "$(basename "$file")" <<<"$embedded"; then
    ignored+=("$file")
    continue
  fi
  inside=
  while IFS= read -r entry; do
    if [[ $file == "$entry" || ($entry == */ && $file == "$entry"*) ]]; then
      inside=1
      break
    fi
  done <<<"$owned"
  [[ -n $inside ]] || outside=$file
done < <(git diff -z --name-only --no-renames "$base" HEAD)

# A file outside every crate (workspace manifest, lockfile, vendored or shared
# inputs, CI itself) may affect any of them.
if [[ -n $outside ]]; then
  echo "Testing every crate: $outside is outside all crate sources." >&2
  printf 'packages=%s\n' "$(jq -c '[.packages[].name] | sort' <<<"$metadata")"
  printf 'filtered=false\n'
  exit 0
fi

# pion assigns ignored files to the root package, so leave them out of its input.
for file in "${ignored[@]}"; do
  if git cat-file -e "$base:$file" 2>/dev/null; then
    git checkout -q "$base" -- "$file"
  else
    git rm -qf -- "$file"
  fi
done
git -c user.name=ci -c user.email=ci@localhost commit -qam 'Plan input' --allow-empty

plan=$(mktemp)
args=(--base "$base" --head HEAD --format json)
if [[ -n $refs && -n $(ls "$refs" 2>/dev/null) ]] &&
  cargo pion plan "${args[@]}" --refs "$refs" --refs-revision base >"$plan"; then
  echo 'Selecting tests from the compiler records of the merge base.' >&2
  out=$(cargo pion render --plan "$plan" --format github-output)
  grep '^packages=' <<<"$out"
  filterset=$(sed -n 's/^filterset=//p' <<<"$out")
  # Integration tests start built executables, which references cannot show, so
  # they all run.
  if [[ -n $filterset && -n $config ]]; then
    printf '[profile.pion]\ndefault-filter = """\n%s + kind(test)\n"""\n' "$filterset" >"$config"
    printf 'filtered=true\n'
  else
    printf 'filtered=false\n'
  fi
else
  echo 'No compiler records for the merge base: selecting whole crates.' >&2
  cargo pion plan "${args[@]}" >"$plan"
  cargo pion render --plan "$plan" --format github-output | grep '^packages='
  printf 'filtered=false\n'
fi
