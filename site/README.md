# Typhon GitHub Pages

After this workflow is merged, set the repository’s **Settings → Pages →
Build and deployment → Source** to **GitHub Actions**. Run **Typhon
documentation** from `main` to publish the first deployment. Pull requests
build and verify the site without Pages write permissions. Once enabled,
pushes to `main` deploy automatically. Add the published URL to the
repository’s About section after verifying it.

Preview from the repository root, using the Go version in `go.mod`:

```bash
work=$(mktemp -d)
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install --require-hashes -r scripts/pages-requirements.txt
go build -o "$work/typhon" ./cmd/typhon
scripts/build-pages.sh "$work/venv/bin/python" "$work/typhon" "$work/typhon-site"
python3 -m http.server --bind 127.0.0.1 --directory "$work" 8000
```

Open `http://127.0.0.1:8000/typhon-site/` so Pages prefix behavior is exercised.
The site build renders tracked Markdown from the repository, verifies relative
paths and fragments, and generates two HTML reports from fresh loopback
tests. Raw run directories stay in temporary storage. Add
`--smoke-quickstart` to the site build to exercise the beginner scenario as
CI does. Stop the preview server and remove the temporary directory when done.
