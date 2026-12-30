#!/usr/bin/env bash
# Builds a package for each platform that is named, or for this machine:
#   scripts/package.sh linux/amd64 linux/arm64 darwin/arm64
# and leaves it in dist/. It needs a brokoli on the PATH.
set -euo pipefail
cd "$(dirname "$0")/.."
platforms=("$@")
[ ${#platforms[@]} -gt 0 ] || platforms=("$(go env GOOS)/$(go env GOARCH)")
rm -rf dist && mkdir -p dist
staging=$(mktemp -d)
trap 'rm -rf "$staging"' EXIT
payloads=()
for platform in "${platforms[@]}"; do
  os=${platform%/*} arch=${platform#*/}
  CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath -ldflags '-s -w' -o "$staging/payloads/$os-$arch/spark" .
  payloads+=("{\"runtime\":\"native\",\"os\":\"$os\",\"arch\":\"$arch\",\"path\":\"payloads/$os-$arch\",\"entrypoint\":\"spark\"}")
done
# What the package says of itself is what the plugin says.
go run . spec | python3 -c '
import json, sys
spec = json.load(sys.stdin)
spec["packaging_version"], spec["payloads"] = 1, json.loads(sys.argv[1])
json.dump(spec, open(sys.argv[2], "w"), indent=2)
print(spec["version"])' "[$(IFS=,; echo "${payloads[*]}")]" "$staging/manifest.json" > "$staging/version"
version=$(cat "$staging/version") && rm "$staging/version"
brokoli plugins package "$staging" --out "dist/spark-$version.bkg" --verify
