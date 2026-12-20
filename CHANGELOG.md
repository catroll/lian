# Changelog

All notable changes to `lian` and `lian2` are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
Semantic Versioning. Neither package is published to PyPI; a version here means
a tag in this repository.

## [Unreleased]

### lian

#### Fixed

- `.gitignore` no longer hides new files under `lian/lib/`.
- The SSH tests read their host and credentials from `LIAN_TEST_SSH_*`
  instead of a hard-coded password, and skip when no host is configured.

#### Changed

- The one-off bootstrap script `init_this_project.sh` was removed; running it
  again would have truncated `README.md`, `.gitignore`, `LICENSE` and
  `requirements.txt`.
- `LICENSE` names its copyright holder, and `NOTICE`,
  `THIRD_PARTY_NOTICES.md` and `licenses/` now list the vendored code with
  its licence texts.
- Added a `Makefile` (`make help`), a uv workspace, pytest, lint, type
  checking and a GitHub Actions workflow; see `docs/operations.md`.
- The state before these changes is frozen in the tag `legacy-2019`.

### lian2

#### Added

- Package skeleton: `lian2/pyproject.toml`, `lian2/src/lian2`, its own test
  tree, built with `uv_build`, Python 3.12 or newer, no dependencies.

[Unreleased]: https://github.com/catroll/lian/compare/legacy-2019...HEAD
