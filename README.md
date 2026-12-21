# lian

Two Python helper libraries live in this repository.

| Package | What it is | Status |
| --- | --- | --- |
| `lian` | The 2018 personal toolkit: an ORM over MySQL, Redis/Mongo/MQ wrappers, SSH deployment helpers, a daemon, vendored modules and a handful of utility functions. | Maintained only for bug fixes; it keeps its Python 2/3 compatible style. Code is in `lian/src/lian`, tests in `lian/tests`, build metadata in `lian/`. |
| `lian2` | A new dependency-free library of small helpers, written from scratch for Python 3.12 and newer. Graphics, document and optional cryptographic helpers are planned as optional extras. | Implemented: core helpers (Chinese numerals, time, ordinals, naming, base62, JSON encoding, arithmetic, hashing, random strings), string/text helpers, iterators, nested data, `retry`, `ttl_cache`, `compose`, `curry` and `singleton`, plus optional `crypto`, `docs`, `image`, `orm`, `redis`, `mongo` and `mq` extras. See [docs/extras.md](docs/extras.md). |

`lian` and `lian2` share the repository but not their API: `lian2` does not aim to be
compatible with the `lian` published on PyPI. Neither package is published to
PyPI.

## Quick start

Development uses [uv](https://docs.astral.sh/uv/) and GNU make:

```sh
make help     # list the targets
make install  # create .venv with both packages and the dev tools
make check    # format check, lint, type check and tests
make build    # build both distributions into dist/
```

See [docs/operations.md](docs/operations.md) for tools, tests, CI and releases,
and [docs/lian2.md](docs/lian2.md) for the lian2 core helper coverage table and references.
The repository keeps the two packages side by side: `lian/src/lian` and
`lian/tests`, `lian2/src/lian2` and `lian2/tests`; packaging and tool files live
inside each package directory.

## License

Apache License 2.0. Vendored code keeps its own licenses, listed in
[lian/THIRD_PARTY_NOTICES.md](lian/THIRD_PARTY_NOTICES.md).
