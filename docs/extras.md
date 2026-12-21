# lian2 optional extras

The core of `lian2` has no third-party dependencies. Features that cannot
be implemented with the standard library live in optional extras; the
wrapper modules import their dependency lazily at module import time, so
the core keeps working when an extra is not installed.

| Extra | Install | Modules | Purpose |
| --- | --- | --- | --- |
| `crypto` | `pip install "lian2[crypto]"` | `lian2.extras.crypto` | Fernet symmetric encryption, Scrypt password hashing |
| `docs` | `pip install "lian2[docs]"` | `lian2.extras.documents` | Word, Excel and PDF read/write wrappers |
| `image` | `pip install "lian2[image]"` | `lian2.extras.image` | Resize, thumbnail and convert images |
| `orm` | `pip install "lian2[orm]"` | `lian2.extras.orm` | MySQL connection pool, condition builder and lightweight ORM |
| `redis` | `pip install "lian2[redis]"` | `lian2.extras.redis` | Redis wrapper with TTL helpers, atomic hash pop and command pass-through |
| `mongo` | `pip install "lian2[mongo]"` | `lian2.extras.mongo` | Async MongoDB wrapper and idempotent monitoring registration |
| `mq` | `pip install "lian2[mq]"` | `lian2.extras.mq` | AMQP producer with daemon worker, bounded queue and graceful shutdown |

Core helpers built on `hashlib`, `hmac` and `secrets` stay in
`lian2.crypto`; they need no extra.

## Usage

```python
from lian2.extras import crypto

key = crypto.generate_key()
token = crypto.encrypt_text("secret", key)
assert crypto.decrypt_text(token, key) == "secret"
encoded = crypto.hash_password("correct horse")
assert crypto.verify_password("correct horse", encoded)
```

```python
from lian2.extras import documents

documents.write_docx("sample.docx", ["First paragraph"])
documents.write_xlsx("sample.xlsx", {"sheet": [["name", 1]]})
documents.write_pdf("sample.pdf", ["Hello PDF"])
```

```python
from lian2.extras import image

image.resize_image("source.png", "small.png", (320, 200))
image.thumbnail("source.png", "thumb.png", (64, 64))
image.convert_image("source.png", "source.jpg", image_format="JPEG")
```

`make check` installs no extra and skips the extras tests when their
modules are missing; `make test-extras` installs the `extras` dependency
group and runs `lian2/tests/extras`.

### MQ usage

```python
from lian2.extras.mq import MQInstance

producer = MQInstance({"host": "127.0.0.1"}, "jobs")
producer.connect()
producer.produce("payload")
producer.shut_down(timeout=5)
```

The producer keeps lian's fixed behaviour: the AMQP heartbeat replaces
heartbeat messages in the business queue, the worker thread is a daemon
with `shut_down()`, the local queue is bounded and raises `MQQueueFull`,
connection state is per instance, `close()` clears handles and checks
`is_open`, `reconnect()` propagates errors, and retry logging is throttled
with backoff. There is no local broker requirement in the test suite: the
tests use a fake pika channel.

### Mongo usage

```python
import asyncio
from lian2.extras import mongo

mongo.DBS["main"] = {"args": ("mongodb://127.0.0.1:27017",), "kwargs": {}}
client = mongo.MongoClient()
asyncio.run(client.ping("main"))
asyncio.run(client.delete("main", "app", "items", "65f000000000000000000000"))
document = asyncio.run(client.read_fail("app", "failures"))
```

The wrapper uses motor's asyncio client, caches one client per configured
name, sets connect/socket/server-selection timeouts, returns the first
document from `read_fail(db, col)` without overwriting earlier results, and
offers `delete_sync()` for code outside a running event loop. Monitoring is
idempotent and can be removed with `mongo_monitoring.unregister()`.

### Redis usage

```python
from lian2.extras.redis import Redis

client = Redis(host="127.0.0.1", port=6379, db=0)
client.set("key", "value", seconds=60)
client.set_list("items", ["a", "b"])
client.set_list("items", ["c"], first_push=False)
client.hset("jobs", "one", "payload")
assert client.hpop("jobs") == "payload"
```

The wrapper keeps the lian Redis API: connection keywords pass through,
unwrapped commands are forwarded, `set()` does not expire by default,
`set_list(first_push=False)` appends, `keys()` follows every SCAN page,
`gets()` uses a local pipeline, `hpop()` is atomic with a Lua script and
`instance()` accepts connection arguments.

### ORM usage

```python
from lian2.extras.orm import BASE, ConnectionPool, execute, transaction

ConnectionPool.init({"main": {"host": "127.0.0.1", "user": "root", "database": "app"}})
execute("INSERT INTO items (name) VALUES (%s)", ("first",), db_label="main")
with transaction("main") as connection:
    cursor = connection.cursor()
    cursor.execute("UPDATE items SET name = %s WHERE id = %s", ("second", 1))
```

The port follows the fixed lian ORM: labelled pools, lazy connections,
bounded acquire/connect timeouts, validated identifiers, escaped values,
LIKE wildcard escaping, parameterized `execute`/`query`, `INSERT IGNORE`,
required conditions on update/delete, a single-query `find`, and no SQL
literals in logs. `BASE` subclasses provide `select`, `find`, `insert`,
`insert_many`, `update`, `count` and `delete`; `transaction()` commits or
rolls back on one connection.

## Library evaluation (2026-12-21)

Versions were taken from PyPI on 2026-12-21; activity and licence checks
used the PyPI metadata, the upstream repository and the OSV API. All
listed versions had no known OSV entries on that date.

| Library | Version | Licence | Maintenance | Role and decision |
| --- | --- | --- | --- | --- |
| `cryptography` | 51.0.1 | Apache-2.0 OR BSD-3-Clause | Release 2026-12-04; repository commits 2026-12-20 | Fernet and Scrypt. Maintained, widely deployed and already the base of Python TLS stacks; chosen for the crypto extra. |
| `python-docx` | 1.2.0 | MIT | Release 2025-06-16; repository commits 2026-08-01 | The de-facto `.docx` reader/writer; chosen for Word documents. |
| `openpyxl` | 3.1.5 | MIT | Release 2024-06-28 | Reads and writes `.xlsx` with one dependency. Its last release is the oldest in this table; alternatives would need two packages (a reader and a writer) or a much heavier data stack, so it is kept and should be re-checked when a newer release appears. |
| `pypdf` | 7.4.2 | BSD-3-Clause | Release 2026-12-19; repository commits 2026-12-19 | PDF text extraction and page reading; chosen over a second parser because it is actively maintained under a permissive licence. |
| `reportlab` | 5.1.3 | BSD | Release 2026-12-01 | Simple text PDF creation; mature and active, and has no dependency pull-in. |
| `Pillow` | 13.0.0 | MIT-CMU | Release 2026-10-16; repository commits 2026-12-20 | The standard image library; chosen for the image extra. |
| `PyMySQL` | 1.2.4 | MIT | Release 2026-11-09 | Pure-Python MySQL driver used by lian's ORM; chosen for the `orm` extra because the legacy ORM and its tests already target it and it keeps the extra lightweight. |
| `redis-py` | 8.2.1 | MIT | Release 2026-12-14 | Client used by the lian Redis wrapper; active and Python 3.11+; chosen for the `redis` extra. |
| `motor` | 3.7.1 | Apache-2.0 | Release 2025-05-14; depends on pymongo 4.20.3 (Apache-2.0, release 2026-12-10) | Async MongoDB driver following lian's Mongo wrapper; the extra uses motor's asyncio client and keeps pymongo through motor. |
| `pika` | 1.5.2 | BSD-3-Clause | Release 2026-12-15 | RabbitMQ/AMQP client used by the lian MQ producer; active and chosen for the `mq` extra. |

The alternatives considered for documents were writing minimal parsers or
extending the core with heavy dependencies; both would cost more than a
thin optional wrapper. None of these libraries is imported by the core.

## Security and cost review

- **Crypto:** Fernet is authenticated encryption; a modified token or the
  wrong key raises `InvalidToken`. Keys are supplied by the caller and
  belong in KeePassXC or the environment, never in a source file.
  `hash_password` uses a random 16-byte salt and Scrypt; verification
  bounds `n`, `r` and `p` and rejects malformed strings before allocating
  memory. Passwords and keys are not logged.
- **Documents and images:** office and PDF files are untrusted input.
  Parsers are kept on current releases (see the table), and callers that
  accept uploads should limit file size and run parsing in an isolated
  process when the input is hostile. The wrappers add no network or shell
  calls.
- **MQ:** the local queue is bounded and publishing is best-effort per
  caller; callers should choose a timeout for `shut_down()`. Messages are
  sent only to the configured broker, and credentials come from the
  connection parameters supplied by the caller. No paid API is used.
- **Mongo:** connection strings may contain credentials and belong in the
  caller's configuration or the environment; the wrapper does not log
  connection strings. `asyncio.run`-based `delete_sync` must not be called
  from inside a running event loop. Monitoring logs command metadata, not
  document payloads.
- **Redis:** keys and values are sent only to the configured server; the
  wrapper does not log command arguments, only slow command names. Lua
  `hpop` is atomic. Callers supply connection credentials; no paid API.
- **ORM:** identifiers are validated, values are escaped, statements can be
  parameterized, update/delete require conditions and SQL literals are not
  logged. Database credentials belong in the caller's configuration or the
  environment. Pool connections are released to a bounded pool.
- **Cost:** every extra runs locally; there are no paid APIs, network
  egress, quotas or background jobs. Disk use is proportional to the file
  the caller asks to write; callers should cap uploaded file sizes.
