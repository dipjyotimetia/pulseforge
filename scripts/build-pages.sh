#!/usr/bin/env bash
# Run from the repository root. Provide a new or empty output directory.
set -euo pipefail
python=$1 binary=$2 output=$3
shift 3
mkdir -p "$output"
if [[ -n "$(ls -A "$output")" ]]; then
  echo "Pages output must be empty: $output" >&2
  exit 1
fi
revision=$(git rev-parse HEAD)
go_version=$(awk '$1 == "go" {print $2; exit}' go.mod)
sed -e "s/@REVISION@/$revision/" -e "s/@GO_VERSION@/$go_version/" site/index.html > "$output/index.html"
cp site/site.css "$output/"
touch "$output/.nojekyll"
"$python" scripts/test-render-pages-docs.py
"$python" scripts/render-pages-docs.py "$output"
"$python" scripts/pages-samples.py "$binary" "$output/reports" "$@"
"$python" scripts/check-pages.py "$output"
