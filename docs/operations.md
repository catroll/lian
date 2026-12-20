# Operations

How to work on this repository: tools, targets, tests, CI and builds. What the
packages are is in the README; this file is for the person changing them.

## Tools

Everything runs through [uv](https://docs.astral.sh/uv/); `uv.lock` decides the
versions of the development tools and of the runtime dependencies of `lian`.

| Tool | Version at the time of writing | Why this one |
| --- | --- | --- |
| pytest | 9.2.0 | test runner for both packages |
| ruff | 0.17.8 | lint and formatter, `lian2` only |
| ty | 1.5.0 | type checker for `lian2`; newest stable release on 2026-12-21, same toolchain as uv and ruff |
| build | 1.6.1 | builds the legacy `lian` distribution from `setup.py` |

`lian` itself is not linted or reformatted: a formatter would bury its fixes
under formatting changes, and its Python 2.7 compatible style is deliberate.

## Targets

`make` and `make help` list them. The usual ones:

| Target | What it does |
| --- | --- |
| `make install` | `uv sync`: creates `.venv` with both packages and the dev tools; safe to repeat |
| `make test` | both test trees, each with its own pytest configuration |
| `make check` | format check, lint, type check and tests without optional extras: what CI runs first |
| `make test-extras` | install the `extras` group and run the `lian2` optional-extra tests |
| `make build` | `lian2` wheel and sdist into `dist/lian2/`, `lian` wheel and sdist into `dist/lian/` |
| `make clean` | build output and caches; `.venv` is kept |

To test another interpreter, point the environment elsewhere and sync with
that version:

```sh
UV_PROJECT_ENVIRONMENT=/tmp/lian-venv313 uv sync --python 3.13
UV_PROJECT_ENVIRONMENT=/tmp/lian-venv313 make test
```

## Tests of `lian`

Tests that need a service use it only when its settings are in the
environment; otherwise pytest skips them and reports the reason.

| Service | Variables |
| --- | --- |
| MySQL | `LIAN_TEST_MYSQL_HOST`, `LIAN_TEST_MYSQL_PORT` (default 3306), `LIAN_TEST_MYSQL_USER`, `LIAN_TEST_MYSQL_PASSWORD`, `LIAN_TEST_MYSQL_DATABASE` |
| Redis | `LIAN_TEST_REDIS_URL`; the tests flush the database they are given, so name a spare one (`/15`) |
| MongoDB | `LIAN_TEST_MONGO_URI` |
| SSH | `LIAN_TEST_SSH_HOST`, `LIAN_TEST_SSH_USER`, `LIAN_TEST_SSH_PASSWORD` or `LIAN_TEST_SSH_KEY_FILENAME` |

The tests create and drop their own tables, keys and collections. Never point
them at a database that holds anything you need.

Two throwaway services on the loopback interface are enough for a full local
run; both stay out of the regular ports and data directories:

```sh
redis-server --port 16379 --bind 127.0.0.1 --save "" --appendonly no \
    --dir /tmp/lian-test-redis --daemonize yes
mysqld --no-defaults --datadir=/tmp/lian-test-mysql --socket=/tmp/lian-test-mysql.sock \
    --port=13306 --bind-address=127.0.0.1 --mysqlx=OFF &

export LIAN_TEST_MYSQL_HOST=127.0.0.1 LIAN_TEST_MYSQL_PORT=13306 \
       LIAN_TEST_MYSQL_USER=root LIAN_TEST_MYSQL_PASSWORD='' LIAN_TEST_MYSQL_DATABASE=lian_test \
       LIAN_TEST_REDIS_URL=redis://127.0.0.1:16379/15
make test-lian
```

`mysqld --initialize-insecure --datadir=...` creates the data directory the
first time. Stop both afterwards (`redis-cli -p 16379 shutdown nosave`,
`mysqladmin -S /tmp/lian-test-mysql.sock -u root shutdown`).

The variables are credentials when they point at a real database: keep them in
the environment of the shell or in the vault-backed tooling, never in a file
in this repository.

## CI

GitHub Actions runs `make check` and then `make test-extras` on Python 3.12,
3.13 and 3.14 for every push to `master` and every pull request
(`.github/workflows/ci.yml`), with MySQL, Redis and MongoDB as service
containers. The first step stays free of optional extras. The workflow only exists on GitHub;
the other remote serves the repository without running it.

## Commits and releases

- Commit messages follow the Angular convention: `type(scope): subject`, with
  the body explaining why. One coherent change per commit.
- Neither package is uploaded to PyPI. A release is a version in
  `CHANGELOG.md` plus a tag: `v0.0.4` for `lian`, `v0.1.0` for `lian2`.
  `make build` must succeed on the tagged commit.
- Documentation, comments and commit messages name no company.
