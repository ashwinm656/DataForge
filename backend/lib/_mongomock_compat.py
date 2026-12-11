"""Test-only shims so mongomock accepts the keyword arguments newer PyMongo passes.

PyMongo 4.1x passes `sort=` (and other new options) to the bulk builder; mongomock
4.3 predates them. The shim drops unknown keywords. Imported only when
MONGO_URL starts with mongomock:// — never in a real deployment.
"""

from __future__ import annotations

import functools
import inspect

import mongomock.collection as _mc


def _tolerant(fn):
    accepted = set(inspect.signature(fn).parameters)

    @functools.wraps(fn)
    def wrapper(self, *args, **kwargs):
        return fn(self, *args, **{k: v for k, v in kwargs.items() if k in accepted})

    return wrapper


def apply() -> None:
    builder = _mc.BulkOperationBuilder
    if getattr(builder, "_dataforge_patched", False):
        return
    for name in ("add_insert", "add_update", "add_replace", "add_delete"):
        setattr(builder, name, _tolerant(getattr(builder, name)))
    builder._dataforge_patched = True
