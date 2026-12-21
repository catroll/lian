# lian2 core helpers

`lian2` implements its helpers without third-party dependencies. Before
adding a function, check the standard library first: when a standard
library primitive already covers the use case, `lian2` either omits the
function or provides a documented thin alias.

| Function | Standard library coverage | Reference |
| --- | --- | --- |
| `iterators.chunked` | thin alias of `itertools.batched` (3.12+) | `more-itertools.chunked` |
| `iterators.flatten` | thin alias of `itertools.chain.from_iterable` | `more-itertools.flatten` |
| `iterators.unique` | none with a key and order preservation | `more-itertools.unique_everseen` |
| `iterators.group_by` | `itertools.groupby` needs sorted input and yields iterators | `toolz.groupby` |
| `iterators.partition` | none | `more-itertools.partition` |
| `iterators.sliding_window` | `itertools.pairwise` covers width 2 only | `more-itertools.windowed` |
| `nested.get_in` | none | `toolz.get_in`, `glom` |
| `nested.set_in` | none | `toolz.assoc_in` (this version mutates) |
| `nested.update_in` | none | `toolz.update_in` |
| `nested.merge` | `dict |` covers two shallow mappings | `toolz.merge` |
| `decorators.retry` | none | `funcy.retry`, `tenacity` |
| `decorators.ttl_cache` | `functools.lru_cache` has no TTL | `boltons.cacheutils`, rewritten from the vendored tasks copy |
| `functional.compose` | none | `toolz.compose` |
| `functional.curry` | `functools.partial` covers fixed partial application only | `toolz.curry` |

The library reference list comes from the 033-lian prior-art notes
(`boltons`, `toolz`, `funcy`, `more-itertools`, `glom`, `python-dateutil`).
A GitHub search for lodash-like Python libraries also surfaced `pydash`;
none of these are imported. The TTL cache was rewritten because the tasks
copy relied on a time-slice hash plus `sleep(0.1)` and a dead `cache`
branch.
| `strings.slugify` | `unicodedata` + `str.isalnum`; no direct stdlib slugifier | `boltons.strutils.slugify` |
| `strings.truncate` | `textwrap.shorten` for word-aware truncation | character-based helper |
| `strings.bytes2human` | none | `boltons.strutils.bytes2human` |
| `strings.to_snake_case` / `to_kebab_case` / `to_title_case` | `str.lower`/`str.title` split words incompletely | `boltons.strutils.camel2underscore`, `pydash.kebab_case` |
| `time.parse_datetime` | `datetime.fromisoformat`; `strptime` for custom formats | `dateutil.parser.parse` |
| `time.to_timezone` | `datetime.astimezone`, `zoneinfo.ZoneInfo` | `dateutil.tz` |
| `time.relative_time` | none | `dateutil.relativedelta` (fixed-length approximation) |
| `time.get_weekday` / `get_monday` / `get_sunday` / `last_week` / `current_week` / `get_yesterday` / `get_time_str` | `datetime`, `timedelta` | functions added in the vendored tasks copy; naive defaults fixed |
| `singleton.singleton` / `Singleton` | no stdlib singleton; module-level instance or `functools.cache` factory cover common cases | rewritten from lian `singleton.py`; thread-safe lazy wrapper |
