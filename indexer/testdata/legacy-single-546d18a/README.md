# Old single-project build fixture

These two files are unchanged output from fork commit `546d18aaa14e4092330e547db8b0ee586520f236`, built and run on Linux on 2026-12-07. The old binary ran `init --yes`, then `watch --no-ui` in a temporary committed Git repository with `main.go` and `a/b/y.go`, using local Ollama nomic-embed-text. It reported two files indexed and two chunks created. The snapshot contains two entries and an empty GitScanState: old single-project watch did not save a git receipt.

Source files: `/tmp/grepai-legacy-proof/single/.grepai/{index.gob,scan-snapshot.gob}`. Raw build log: `/tmp/grepai-legacy-proof/single-old.log`. This is synthetic test source, not user code.

SHA256:
- index.gob: `9e02389b8e813589df6bfe1f1fb45280e410a151af23a7fded246b6d289c4fc8`
- scan-snapshot.gob: `8902dfb043662f96d3ff3584abb9407e60f764df19b4434cb0f2d4e7724b0b44`

A decoded nonempty snapshot and the named nonempty local store preserve saved-work status. They do not prove complete source coverage or store membership. No directory listing, source walk, or Git command is needed. Missing saved rules or watches remain explicit gaps.
