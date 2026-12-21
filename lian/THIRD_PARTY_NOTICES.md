# Third-party notices

lian is distributed under the Apache License 2.0; see [LICENSE](../LICENSE).
Several files under `lian/src/lian/` began as copies of third-party or standard-library
code and were modified afterwards. Each one is listed below with the licence its
upstream declares. The full licence texts are kept next to this file under
[`licenses/`](licenses/).

## Copied and modified code

| File in this repository | Upstream | Licence | Licence text |
| --- | --- | --- | --- |
| `lian/src/lian/config.py` | [ConfigArgParse](https://github.com/bw2/ConfigArgParse) 0.13.0 | MIT | [licenses/configargparse-0.13.0/LICENSE](licenses/configargparse-0.13.0/LICENSE) |
| `lian/src/lian/dispatcher.py` | [Django](https://github.com/django/django) 2.0.7, `django/dispatch/dispatcher.py` | BSD 3-Clause | [licenses/django-2.0.7/LICENSE](licenses/django-2.0.7/LICENSE) |
| `lian/src/lian/utils/inspect.py` | Django 1.11, `django/utils/inspect.py` | BSD 3-Clause | [licenses/django-2.0.7/LICENSE](licenses/django-2.0.7/LICENSE) (the text is identical in 1.11) |
| `lian/src/lian/lib/smtplib3.py` | [CPython](https://github.com/python/cpython) 3.6, `Lib/smtplib.py` | PSF License Version 2 | [licenses/python/LICENSE](licenses/python/LICENSE) |
| `lian/src/lian/lib/smtplib.py` | CPython 2.7, `Lib/smtplib.py` | PSF License Version 2 | [licenses/python/LICENSE](licenses/python/LICENSE) |
| `lian/src/lian/weakref_backports.py` | `weakref.WeakMethod` from CPython 3.4, backported by the `weakrefbackports` project | PSF License Version 2 | [licenses/python/LICENSE](licenses/python/LICENSE) |
| `lian/src/lian/filelock.py` | [py-filelock](https://github.com/benediktschmitt/py-filelock) at commit `eda4768` | Public domain, as stated in the file header; that upstream commit carries no licence file | none |

The changes made to each copy are recorded in the header of the file itself.
`lian/src/lian/dispatcher.py` also carries the notice of PyDispatcher, from which the
Django module was originally derived.

## Adapted from sources that state no licence

These files were adapted from sources without a licence statement. They are
kept as imported and are listed here so the gap is visible.

- `lian/src/lian/utils/tornado_validation.py`: an anonymous GitHub gist.
- `lian/src/lian/utils/thread_context.py`: a GitHub gist by simon-weber.
- `lian/src/lian/daemon.py`: the daemon recipe from *Python Cookbook*, third edition.

## Other attribution

- The word list in `lian/src/lian/utils/random_string.py` comes from a comment by
  `/u/finlay_mcwalter` on Reddit, as noted in the file.
