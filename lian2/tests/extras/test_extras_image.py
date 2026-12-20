import pytest

pytest.importorskip("PIL")

from PIL import Image  # ty: ignore[import-not-found]

from lian2.extras import image


def test_image_helpers(tmp_path):
    source = tmp_path / "source.png"
    Image.new("RGB", (20, 10), "red").save(source)
    assert image.image_size(source) == (20, 10)

    resized = tmp_path / "resized.png"
    image.resize_image(source, resized, (5, 4))
    assert image.image_size(resized) == (5, 4)

    thumb = tmp_path / "thumb.png"
    image.thumbnail(source, thumb, (8, 8))
    assert image.image_size(thumb)[0] <= 8
    assert image.image_size(thumb)[1] <= 8

    converted = tmp_path / "converted.jpg"
    image.convert_image(source, converted, image_format="JPEG")
    with Image.open(converted) as opened:
        assert opened.format == "JPEG"
