# Changelog

All notable changes to `lian` and `lian2` are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
Semantic Versioning. Neither package is published to PyPI; a version here means
a tag in this repository.

## [Unreleased]

### lian

#### Fixed

- `requirements.txt` no longer lists the PyPI placeholder `bson` or
  `setuptools`, and now declares `six`, `cached-property` and `paramiko`
  that the code imports. The version is `0.0.4`.
- `setup.py` discovers all subpackages, so `lian.lib`, `lian.tests`,
  `lian.tools` and `lian.web` ship in the wheel; `python_requires` now
  matches the Python 2.7 and 3.x classifiers; `MANIFEST.in` keeps
  `requirements.txt` in the sdist so the wheel can build from it.
- `.gitignore` no longer hides new files under `lian/lib/`.
- The SSH tests read their host and credentials from `LIAN_TEST_SSH_*`
  instead of a hard-coded password, and skip when no host is configured.

#### Changed

- `Pipfile` and `Pipfile.lock` are removed: they pinned Python 3.6 and the
  unbuildable `bson` package. `uv.lock` is the single lock file.
- `build.sh` calls `python3 -m build` instead of the deprecated
  `setup.py sdist` / `bdist_wheel` paths.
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
