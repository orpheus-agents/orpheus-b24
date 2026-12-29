# Development

Use Go 1.27.5, Make and Docker on Linux. Run `make check` from the repository root.
It checks the module, GitHub workflow, formatting, static analysis, dependencies,
build and race tests. Go package checks start when the first package lands.
The first run downloads pinned tools and images.

Use `make fix gofix` to apply formatting and Go updates. Inspect the diff.
Follow the [review process](../AGENTS.md#development-workflow) for each pull request.
