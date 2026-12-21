"""Optional integrations that need third-party packages.

Each module belongs to an optional dependency group:

- ``crypto`` needs ``lian2[crypto]`` (``cryptography``)
- ``documents`` needs ``lian2[docs]`` (``python-docx``, ``openpyxl``,
  ``pypdf`` and ``reportlab``)
- ``image`` needs ``lian2[image]`` (``Pillow``)
- ``orm`` needs ``lian2[orm]`` (``PyMySQL``)
- ``redis`` needs ``lian2[redis]`` (``redis``)
- ``mongo`` and ``mongo_monitoring`` need ``lian2[mongo]`` (``motor``/``pymongo``)
- ``mq`` needs ``lian2[mq]`` (``pika``)
"""
