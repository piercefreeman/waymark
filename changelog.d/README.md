# Pending changelog entries

One file per entry, written in the same commit as the change it describes:

```text
+<slug>.<type>.md    for changes without a PR number yet (the usual case)
<PR#>.<type>.md      when the PR number is already known
```

`<type>` is one of `breaking`, `added`, `changed`, `fixed`, `removed`. The file body is
one or two markdown sentences stating what a user of Waymark sees or must do.

A release (`bin/changelog build --version <X.Y.Z>`) moves the entries into
[CHANGELOG.md](../CHANGELOG.md) and deletes the fragment files.
See the "Changelog" section of [CONTRIBUTING.md](../CONTRIBUTING.md) for the policy on
what gets an entry.
