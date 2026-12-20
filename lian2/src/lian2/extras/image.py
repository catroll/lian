"""Thin wrappers around Pillow image operations.

Install the optional dependency with ``pip install lian2[image]``.
"""

from __future__ import annotations

import os

try:
    from PIL import Image  # ty: ignore[import-not-found]
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[image] to use lian2.extras.image") from error


def image_size(path: str | os.PathLike[str]) -> tuple[int, int]:
    """Return the image width and height in pixels."""
    with Image.open(str(path)) as image:
        return image.size


def resize_image(
    source: str | os.PathLike[str],
    target: str | os.PathLike[str],
    size: tuple[int, int],
    *,
    image_format: str | None = None,
) -> None:
    """Resize an image to ``size`` and save it to ``target``."""
    with Image.open(str(source)) as image:
        resized = image.resize(size)
        resized.save(str(target), format=image_format)


def thumbnail(
    source: str | os.PathLike[str],
    target: str | os.PathLike[str],
    size: tuple[int, int],
    *,
    image_format: str | None = None,
) -> None:
    """Create a thumbnail that fits inside ``size`` and save it."""
    with Image.open(str(source)) as image:
        copied = image.copy()
        copied.thumbnail(size)
        copied.save(str(target), format=image_format)


def convert_image(
    source: str | os.PathLike[str],
    target: str | os.PathLike[str],
    *,
    image_format: str | None = None,
) -> None:
    """Convert an image to another format based on ``target`` or ``image_format``."""
    with Image.open(str(source)) as image:
        image.save(str(target), format=image_format)
