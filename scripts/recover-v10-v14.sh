#!/usr/bin/env bash
# Run at the root of the original node4 checkout. No bundles needed.
# No force push, reset, clean, or reimplementation. Publish exact known objects.
set -euo pipefail

TOOLS=refs/remotes/origin/dev/v14-batch128-experiment-tools
V14=3fc08840cde0209e7b790226c4a4a757ea328f4b
cd "$(git rev-parse --show-toplevel)"

refs=()
while read -r sha branch; do
    if git cat-file -e "${sha}^{commit}" 2>/dev/null; then
        printf 'FOUND   %s %s\n' "$sha" "$branch"
        refs+=("$sha:refs/heads/$branch")
    else
        printf 'MISSING %s %s\n' "$sha" "$branch"
    fi
done <<'VERSIONS'
a1b9dc38295cf3cd6c7618e5d6e05d8059bb655c dev/v10-stateless
f726b6f43d245d33e2acefbb35634b6cad74409e dev/v11-batch-spreader
fecc83e43ec2a047ccf61d2fb7331349abb3f6b0 dev/v12-idle-grace
83fa461c4e61251d2e27585c4a1911c8e0eed1e1 dev/v13-no-idle-proposals
3fc08840cde0209e7b790226c4a4a757ea328f4b dev/v14-batch128
VERSIONS

if (( ${#refs[@]} == 0 )); then
    echo "No original V10-V14 commits are available locally; nothing published." >&2
    git log -1 --oneline
    exit 1
fi
printf 'Publishing available exact revisions to %s\n' "$(git remote get-url --push origin)"
git push --atomic origin "${refs[@]}"

if ! git cat-file -e "${V14}^{commit}" 2>/dev/null; then
    echo "Recovered the available older revisions, but V14 is missing. No experiment started." >&2
    exit 1
fi
if ! git diff --quiet HEAD --; then
    echo "Tracked working tree changes exist; refusing to switch." >&2
    exit 1
fi
git switch --detach "$V14"
git show "$TOOLS:docs/v14-changed-files.sha256" | sha256sum --check
echo "V14 recovered; all 11 archived changed-file fingerprints match."
echo "Ready for the guarded batch128 experiment after old replica processes stop."
