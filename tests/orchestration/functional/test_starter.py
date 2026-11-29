"""The starter's lookup of a document's conversion, which decides whether
`start chunk` can chunk it at all."""

import pytest

from orchestration.starter import converted_json_key
from fakes import FakeS3

KEY = "incoming/a.pdf"
PREFIX = "temporal/docling-input/incoming/a.pdf/convert/"


def test_finds_the_conversions_json_among_its_other_outputs(settings):
    s3 = FakeS3(
        [
            f"{PREFIX}0123456789ab/a.md",
            f"{PREFIX}0123456789ab/a.json",
            # A sibling whose key extends this one must not match.
            "temporal/docling-input/incoming/a.pdf.bak/convert/h/a.json",
        ]
    )

    assert converted_json_key(s3, settings, "docling-input", KEY) == (
        f"{PREFIX}0123456789ab/a.json"
    )
    assert s3.calls == [{"Bucket": "out", "Prefix": PREFIX}]


def test_unconverted_document_has_none(settings):
    s3 = FakeS3([f"{PREFIX}0123456789ab/a.md"])

    assert converted_json_key(s3, settings, "docling-input", KEY) is None


def test_two_conversions_are_refused_rather_than_guessed(settings):
    s3 = FakeS3([f"{PREFIX}0123456789ab/a.json", f"{PREFIX}ba9876543210/a.json"])

    with pytest.raises(ValueError, match="several conversions"):
        converted_json_key(s3, settings, "docling-input", KEY)
