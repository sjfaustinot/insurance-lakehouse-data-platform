"""Unit tests for the reviewers' read-only grants."""
import pytest

from src.common.config import PipelineConfig
from src.common.grants import parse_emails, reader_grants


def test_emails_are_validated_before_granting() -> None:
    assert parse_emails(" a@x.com, b.c@y.com.co ,a@x.com") == ["a@x.com", "b.c@y.com.co"]
    for text in ("", " , ", "a@x.com, <evaluador_2>", "a@x.com` ; DROP", "a@x.com b@x.com"):
        with pytest.raises(ValueError):
            parse_emails(text)


def test_grants_are_read_only_and_exclude_personal_data() -> None:
    grants = reader_grants("a@x.com", PipelineConfig.from_params())
    assert all(g.endswith(" TO `a@x.com`") for g in grants)
    assert {g.split(" ON ")[0] for g in grants} == {
        "GRANT USE CATALOG", "GRANT USE SCHEMA", "GRANT READ VOLUME", "GRANT EXECUTE",
        "GRANT SELECT",
    }
    text = "\n".join(grants)
    for private in ("bronze_clientes", "silver_clientes", "silver_cuarentena"):
        assert private not in text
