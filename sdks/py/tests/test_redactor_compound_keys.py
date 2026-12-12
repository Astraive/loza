"""Regression tests for compound sensitive-key matching in the redactor."""

from loza.core import redactor


COMPOUND_SENSITIVE_KEYS = (
    "new_password",
    "password_confirmation",
    "user_api_key",
    "secret_value",
    "access_token_claims",
)


def _payload() -> dict[str, str]:
    return {key: "cleartext-value" for key in COMPOUND_SENSITIVE_KEYS}


def test_default_redactor_redacts_compound_sensitive_keys() -> None:
    result = redactor.default_redactor()(_payload())
    assert all(result[key] == redactor.REDACTED_VALUE for key in COMPOUND_SENSITIVE_KEYS)


def test_redact_keys_matches_compound_keys_and_custom_terms() -> None:
    payload = {"user_api_key": "v", "password_confirmation": "v", "db.client_secret": "v"}
    result = redactor.redact_keys("api_key", "password", "client_secret")(payload)
    assert all(result[key] == redactor.REDACTED_VALUE for key in payload)


def test_other_redaction_modes_match_compound_keys() -> None:
    payload = _payload()
    assert len(redactor.hash_keys("api_key")(payload)["user_api_key"]) == 64
    assert "new_password" not in redactor.drop_keys("password")(payload)
    assert "password_confirmation" not in redactor.drop_keys("password")(payload)
    assert "*" in redactor.mask_keys("secret")(payload)["secret_value"]


def test_compound_matching_does_not_leak_into_unrelated_keys() -> None:
    payload = {
        "username": "keep",
        "oauth_provider": "keep",
        "account_notes": "keep",
        "public_label": "keep",
    }
    assert redactor.default_redactor()(payload) == payload


def test_exact_and_delimiter_matching_across_underscore_dot_and_hyphen() -> None:
    payload = {
        "token": "v",
        "api_key": "v",
        "user_token": "v",
        "token_id": "v",
        "auth.token.value": "v",
        "x-api-key": "v",
        "header-token-v2": "v",
        "my.api_key-prod": "v",
        "tokenized": "keep",
        "reapi_keyed": "keep",
    }
    result = redactor.redact_keys("token", "api_key", "api-key")(payload)

    for sensitive_key in (
        "token",
        "api_key",
        "user_token",
        "token_id",
        "auth.token.value",
        "x-api-key",
        "header-token-v2",
        "my.api_key-prod",
    ):
        assert result[sensitive_key] == redactor.REDACTED_VALUE
    assert result["tokenized"] == "keep"
    assert result["reapi_keyed"] == "keep"


def test_case_insensitivity_for_terms_and_keys() -> None:
    payload = {
        "PASSWORD": "v",
        "User_API_Key": "v",
        "Db.Client_Secret": "v",
        "X-Auth-Token": "v",
        "SafeKey": "keep",
    }
    result = redactor.redact_keys("PassWord", "API_KEY", "Client_Secret", "TOKEN")(payload)

    assert result["PASSWORD"] == redactor.REDACTED_VALUE
    assert result["User_API_Key"] == redactor.REDACTED_VALUE
    assert result["Db.Client_Secret"] == redactor.REDACTED_VALUE
    assert result["X-Auth-Token"] == redactor.REDACTED_VALUE
    assert result["SafeKey"] == "keep"


def test_empty_key_set_matches_nothing() -> None:
    payload = {"password": "secret", "token": "abc", "nested": {"api_key": "xyz"}}

    assert redactor.redact_keys()(payload) == payload
    assert redactor.hash_keys()(payload) == payload
    assert redactor.drop_keys()(payload) == payload
    assert redactor.mask_keys()(payload) == payload


def test_blank_terms_do_not_match_arbitrary_keys() -> None:
    payload = {"": "empty", "username": "alice", "user_secret": "shh"}

    blank_only = redactor.redact_keys("")(payload)
    assert blank_only[""] == redactor.REDACTED_VALUE
    assert blank_only["username"] == "alice"
    assert blank_only["user_secret"] == "shh"

    blank_and_term = redactor.redact_keys("", "secret")(payload)
    assert blank_and_term[""] == redactor.REDACTED_VALUE
    assert blank_and_term["username"] == "alice"
    assert blank_and_term["user_secret"] == redactor.REDACTED_VALUE


def test_matches_key_helper_remains_functional() -> None:
    assert redactor._matches_key("user_api_key", {"api_key"}) is True
    assert redactor._matches_key("username", {"api_key"}) is False
    assert redactor._matches_key("username", {""}) is False
    assert redactor._matches_key("", {""}) is True
