# Changelog

All notable changes to `lian` and `lian2` are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
Semantic Versioning. Neither package is published to PyPI; a version here means
a tag in this repository.

## [Unreleased]

### lian2

#### Added

- `lian2.singleton`: thread-safe lazy singleton wrapper with `@singleton` /
  `Singleton(cls)`, `instance()`, `reset_instance()`, class attribute
  delegation and `isinstance` support. It replaces the non-thread-safe
  `.instance()` implementation in lian.

### lian

#### Changed

- `frozen_time.py` documents its actual intent in English: it is a per-key
  accumulator for frozen seconds and deliberately does not intercept or
  replace `time`/`datetime`; tests cover initialization, accumulation and
  random initialization.

## [0.4.0] - 2026-12-21

### Repository

#### Changed

- `lian` now has the same `src/` layout as `lian2`: the package lives in
  `lian/src/lian`, its tests in `lian/tests`, and its build files (`setup.py`,
  `requirements.txt`, `MANIFEST.in`, `build.sh`, `README.rst`, `NOTICE`,
  `THIRD_PARTY_NOTICES.md`, `licenses/`) under `lian/`. The repository root
  keeps only shared documentation, workspace configuration and both packages.
  The wheel no longer ships `lian.tests`; tests live next to the package under
  `lian/tests`.
- isort 9.0.2 and black 26.12.0 are development tools for both packages
  (`make format`, `make format-check`); ruff remains the linter for `lian2`.

#### Removed

- The empty `lian/web/` package (session and authentication placeholders).

### lian2

#### Added

- Optional infrastructure extras: `orm` (PyMySQL connection pool, SQL
  builder and `BASE` ORM), `redis` (wrapper with TTL helpers, atomic hash
  pop and command pass-through), `mongo` (motor asyncio wrapper with
  monitoring registration) and `mq` (pika AMQP producer with bounded queue
  and graceful shutdown). Each extra has independent tests and usage
  documentation in `docs/extras.md`. `make check` still installs no extra;
  `make test-extras` runs all extra tests.

## [0.3.0] - 2026-12-21

### lian2

#### Added

- Optional `crypto`, `docs` and `image` extras. Core `lian2.crypto` provides
  HMAC, constant-time comparison, secure tokens and SHA-256 helpers using
  the standard library; the `crypto` extra wraps Fernet encryption and
  Scrypt password hashing, `docs` wraps Word, Excel and PDF read/write
  libraries, and `image` wraps Pillow resize/thumbnail/convert operations.
  `make check` installs no extra and skips the extras tests; `make
  test-extras` runs them. Library evaluation and the security/cost review
  are in `docs/extras.md`.

## [0.2.0] - 2026-12-21

### lian2

#### Added

- Iterator helpers (`chunked`, `flatten`, `unique`, `group_by`,
  `partition`, `sliding_window`), nested data helpers (`get_in`, `set_in`,
  `update_in`, `merge`), `retry` with backoff and jitter, a bounded
  thread-safe `ttl_cache`, `compose` and `curry`. Docstrings state the
  standard-library coverage and the reference library; the coverage table
  is in `docs/lian2.md`.
- String helpers (`slugify`, `truncate`, `bytes2human`, snake/kebab/title
  case) and date/time helpers (`parse_datetime`, `to_timezone`,
  `relative_time`, `get_weekday`/`get_monday`/`get_sunday`, week and
  yesterday helpers, `get_time_str`). All time functions are
  timezone-aware and accept an explicit `tz`; `get_weekday` handles a
  `None` date before validating its type.

## [0.0.4] - 2026-12-21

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
- `utils/time.py`: `get_time_ten_min_align` accepts minute 0 and keeps an
  exact ten-minute slot instead of moving it back one slot.
- `utils/words.py`: `int2ordinal` gives 11, 12 and 13 the `th` suffix.
- `utils/json_encoder.py`: `Decimal` values keep their full precision as
  strings, `frozenset`, `timedelta` and `UUID` are encoded, and
  `json_encode` takes keyword options only instead of an unusable `*args`.
- `utils/naming.py`: consecutive capitals become one word
  (`HTTPServer` -> `http_server`), and non-string input raises `TypeError`
  instead of being returned unchanged.
- `utils/array.py`: `permutation` and `permutation_unique` delegate to
  `itertools.permutations` and `itertools.combinations`.
- `utils/b62.py`: negative integers raise `ValueError`, leading zero bytes
  survive a round trip, and the removed `time.clock` call is gone.
- `utils/compute.py`: `change_rate` raises a clear `ZeroDivisionError`;
  `decimal_align` sets its precision and rounds half up explicitly.
- `utils/random_string.py`: uses `secrets` (or `SystemRandom` on Python 2)
  and accepts a `chars` argument.
- `constant.py`: `in` and `is_valid` work on constant classes through a
  metaclass.
- ORM: the pool no longer tracks leases by `id(conn)` or releases from a
  wrapper destructor; acquire waits with a timeout and connect retries are
  bounded. Connections are created lazily, and `release()` is locked and
  idempotent.
- ORM: `execute()` commits by default and both execution and context exit
  roll back on errors; exceptions from `_execute` now reach the caller.
- ORM: `IN` filters work with PyMySQL 1.2, `LIKE` wildcards are escaped,
  and identifiers (condition keys, fields, order_by, group_by, update
  fields, table and database names) are validated.
- ORM: `update()` and `delete()` reject an empty condition, `OFFSET`
  without `LIMIT` emits a valid query, `find()` runs one query and honours
  `raw_sql`, slow SQL is reported above one second, and SQL text with
  literal values is no longer logged.
- ORM: `execute()` and `query()` accept `args` for parameterized
  statements, `insert(mode='insert-ignore')` and `insert_many(ignore=True)`
  are available, and `transaction()` runs several statements on one
  connection with commit or rollback.
- Redis: `get_list()` and `hpop()` no longer decode already-decoded values;
  `keys()` follows every `SCAN` page, `gets()` uses a local pipeline,
  `hpop()` pops atomically, `instance()` takes connection arguments and
  `set()` no longer expires keys by default. Connection keywords pass
  through, unknown commands are forwarded, and `set_list()` accepts
  `first_push=False`.
- Mongo: `get_client()` caches the client and sets connection timeouts,
  `delete()`/`delete_sync()` use `delete_one`, `read_fail(db, col)` takes
  the names and returns the first document, and monitoring registration is
  idempotent with an `unregister()`.
- MQ: the producer no longer publishes heartbeat messages to the business
  queue, uses the AMQP heartbeat, runs a daemon thread with `shut_down()`,
  bounds its local queue, keeps connection state per instance, clears
  handles in `close()`, propagates reconnect errors and backs off with
  throttled logging.
- SSH: private keys load through `paramiko.PKey.from_path` (RSA, ECDSA and
  other types), host keys are verified against `known_hosts`, remote paths
  are shell-quoted, `upload()`/`download()` propagate errors, and
  `execute()` sleeps instead of spinning while draining output.
- Deploy tooling: `--ignore-dirs` and `--ignore-files` now also filter
  uploads, missing files raise instead of calling `exit()`, the tool no
  longer imports a top-level `settings` module or reads plaintext
  passwords from `connection.json` (use `LIAN_DEPLOY_PASSWORD` or a
  per-host variant).
- Daemon: a stale pid file no longer blocks startup, and `stop()` verifies
  that the pid belongs to this program before sending SIGTERM.
- `utils/thread_context.py`: no longer imports the removed
  `tornado.stack_context`; `global_context` is a plain context manager,
  the metaclass works on Python 3 and `ThreadContext.set(**data)` replaces
  the current thread's context.
- `utils/tornado_validation.py`: defines its own missing-argument sentinel,
  uses `six.string_types`, inherits from `object` and initialises
  `errors` when it is `None`.
- `dispatcher.py`: imports `sys` and `func_accepts_kwargs`, so `DEBUG =
  True` reports a receiver without `**kwargs` as a `ValueError`.
- `config.py`: invalid escape sequences in string literals are gone, and
  `simplify` assertions name the offending argument, accept a string as
  `args` and check that each entry has two items.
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

## [0.1.0] - 2026-12-21

### lian2

#### Added

- Package skeleton: `lian2/pyproject.toml`, `lian2/src/lian2`, its own test
  tree, built with `uv_build`, Python 3.12 or newer, no dependencies.
- Core helpers ported from `lian` and fixed: Chinese numerals with negative
  numbers and `十` for 10, timezone-aware time helpers with corrected
  ten-minute alignment, ordinal suffixes, CamelCase/underline conversion,
  base62 with leading-zero-safe bytes, lossless JSON encoding for
  `Decimal`/sets/`timedelta`/`UUID`, arithmetic helpers with explicit
  rounding, file checksums (SHA-256 default, MD5 documented as non-security)
  and secrets-based random strings with configurable characters. Each module
  has doctests and pytest coverage.

[Unreleased]: https://github.com/catroll/lian/compare/v0.4.0...HEAD
[0.0.4]: https://github.com/catroll/lian/releases/tag/v0.0.4
[0.1.0]: https://github.com/catroll/lian/releases/tag/v0.1.0
[0.2.0]: https://github.com/catroll/lian/releases/tag/v0.2.0
[0.3.0]: https://github.com/catroll/lian/releases/tag/v0.3.0
[0.4.0]: https://github.com/catroll/lian/releases/tag/v0.4.0
