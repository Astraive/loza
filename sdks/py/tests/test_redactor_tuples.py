from __future__ import annotations

from loza.core import redactor


def _payload() -> dict:
    return {
        "items": ({"password": "secret", "token": "abc", "note": "keep me"},),
        "pair": ({"password": "deep"}, "plain"),
        "mixed": [({"password": "nested"},)],
    }


def test_redact_keys_descends_into_tuples_and_preserves_tuple_type() -> None:
    payload = _payload()
    result = redactor.redact_keys("password", "token")(payload)

    assert isinstance(result["items"], tuple)
    assert result["items"][0]["password"] == redactor.REDACTED_VALUE
    assert result["items"][0]["token"] == redactor.REDACTED_VALUE
    assert result["items"][0]["note"] == "keep me"
    assert result["pair"][0]["password"] == redactor.REDACTED_VALUE
    assert result["pair"][1] == "plain"
    assert isinstance(result["mixed"], list)
    assert result["mixed"][0][0]["password"] == redactor.REDACTED_VALUE
    # Redaction operates on a deep copy and leaves the source untouched.
    assert payload["items"][0]["password"] == "secret"


def test_hash_keys_descends_into_tuples() -> None:
    result = redactor.hash_keys("token")(_payload())

    assert isinstance(result["items"], tuple)
    assert len(result["items"][0]["token"]) == 64
    assert result["items"][0]["token"] != "abc"


def test_drop_keys_descends_into_tuples() -> None:
    result = redactor.drop_keys("password")(_payload())

    assert isinstance(result["items"], tuple)
    assert "password" not in result["items"][0]
    assert "password" not in result["pair"][0]
    assert "password" not in result["mixed"][0][0]


def test_mask_keys_descends_into_tuples() -> None:
    result = redactor.mask_keys("password")(_payload())

    assert isinstance(result["items"], tuple)
    assert "*" in result["items"][0]["password"]
    assert result["items"][0]["password"] != "secret"


def test_redact_patterns_descends_into_tuples() -> None:
    payload = {"items": ({"note": "secret value", "keep": "fine"},)}
    result = redactor.redact_patterns(r"secret")(payload)

    assert isinstance(result["items"], tuple)
    assert result["items"][0]["note"] == redactor.REDACTED_VALUE
    assert result["items"][0]["keep"] == "fine"


def test_redactors_preserve_caller_immutability_for_containers_and_mutable_leaves() -> None:
    def _make_payload() -> dict:
        return {
            "password": "secret",
            "nested": {"list": [1, 2], "tags": {"a", "b"}, "raw": bytearray(b"abc")},
            "tuple_leaves": ({"x"}, bytearray(b"xyz")),
        }

    redactors = (
        redactor.redact_keys("password"),
        redactor.hash_keys("password"),
        redactor.drop_keys("password"),
        redactor.mask_keys("password"),
        redactor.redact_patterns(r"secret"),
    )

    for fn in redactors:
        payload = _make_payload()
        result = fn(payload)

        # Mutate returned containers and mutable leaf objects.
        result["nested"]["list"].append(3)
        result["nested"]["tags"].add("c")
        result["nested"]["raw"].extend(b"def")
        result["tuple_leaves"][0].add("y")
        result["tuple_leaves"][1].extend(b"123")

        # Original payload must remain completely untouched.
        assert payload["password"] == "secret"
        assert payload["nested"]["list"] == [1, 2]
        assert payload["nested"]["tags"] == {"a", "b"}
        assert payload["nested"]["raw"] == bytearray(b"abc")
        assert payload["tuple_leaves"][0] == {"x"}
        assert payload["tuple_leaves"][1] == bytearray(b"xyz")
