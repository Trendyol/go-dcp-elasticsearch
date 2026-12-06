## Contribution Guidelines

Thank you for your interest in `go-dcp-elasticsearch`!

Contributions come in many forms: submitting issues, writing code, improving documentation, and participating in discussions.

### Issues

There are 2 types of issues:

- **Issue/Bug:** You've found a bug with the code and want to report it or track a fix.
- **Issue/Feature:** You have an enhancement idea that benefits from input from others before implementing a proposal.

### Before You File

1. **Check for existing issues:** Search open issues to avoid duplicates. Add comments or reactions (👍 / 👎) on existing issues.
2. **For bugs:** Verify it is not an environment issue (for example, check that your configuration is valid and network connections are reachable).
3. **For security vulnerabilities:** Do **not** open a public issue — see [SECURITY.md](SECURITY.md) for private reporting instructions.

### Local Development & Verification

- **Go version:** `1.26` (`toolchain go1.26.11` in `go.mod`).
- **Default branch:** `master`.
- **Install tools:** `make init` (installs `golangci-lint` `v2.15.0` and `fieldalignment`).
- **Format & lint:** `make fmt`, `make lint` (or `make lint-changed` for modified files).
- **Unit tests:** `make test` (`go test -race -count=1 ./...`) and `make coverage`.
- **Examples:** `make build-examples`.
- **Live integration tests:** `make compose`, `make test-integration`, and `make compose-down`.

### Pull Requests

- Raise or reference an issue describing the change when appropriate.
- Fork the repository and create a branch off `master`.
- Implement your change along with targeted unit/regression tests.
- Update relevant documentation (`README.md`, `docs/`) if behavior or configuration changes.
- Open a PR against `master` (use GitHub Draft PRs for early work-in-progress feedback).
- Ensure CI checks (`lint`, `build`, `unit-tests`, and `integration`) pass.

### Developer Certificate of Origin (DCO)

By contributing to this project, you certify that you have the right to submit the code under the project's [LICENSE](LICENSE). Adding a `Signed-off-by` trailer (`git commit -s`) is welcomed (not currently enforced by an automated CI gate):

```text
Signed-off-by: Random X Developer <random@developer.example.org>
```

### Use of Third-Party Code

- Third-party code must include compatible licenses.

**Thank you!** Contributions to open source, large or small, make projects like this possible.

### Code of Conduct

This project follows the [Contributor Covenant Code of Conduct](https://www.contributor-covenant.org/).
