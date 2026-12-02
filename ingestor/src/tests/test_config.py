import pytest
from pydantic import ValidationError

from ingestor.config import Settings

REQUIRED = {
    "STREAM_URL": "https://stream.wikimedia.org/v2/stream/recentchange",
    "USER_AGENT": "WikiPulse/0.1 (test)",
    "KAFKA_BROKERS": "kafka:9092",
    "KAFKA_TOPIC": "wiki.recentchange",
    "KAFKA_DLQ_TOPIC": "wiki.recentchange.dlq",
}
ALL_KEYS = [*REQUIRED, "STREAM_IDLE_TIMEOUT", "WIKI_FILTER", "LOG_LEVEL", "BACKOFF_MAX"]


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch):
    """Start every test from a clean environment, then apply overrides."""
    for key in ALL_KEYS:
        monkeypatch.delenv(key, raising=False)

    def apply(**overrides: str) -> None:
        for key, value in {**REQUIRED, **overrides}.items():
            monkeypatch.setenv(key, value)

    return apply


def test_defaults(env):
    env()
    s = Settings()
    assert s.stream_idle_timeout == 60.0
    assert s.log_level == "INFO"
    assert s.wikis == frozenset()


def test_overrides(env):
    env(WIKI_FILTER="enwiki, dewiki,,frwiki", LOG_LEVEL="debug", STREAM_IDLE_TIMEOUT="30")
    s = Settings()
    assert s.wikis == {"enwiki", "dewiki", "frwiki"}
    assert s.log_level == "DEBUG"
    assert s.stream_idle_timeout == 30.0


def test_missing_required_lists_every_field(monkeypatch):
    for key in ALL_KEYS:
        monkeypatch.delenv(key, raising=False)
    with pytest.raises(ValidationError) as exc:
        Settings()
    missing = {e["loc"][0] for e in exc.value.errors()}
    assert missing == {
        "stream_url",
        "user_agent",
        "kafka_brokers",
        "kafka_topic",
        "kafka_dlq_topic",
    }


@pytest.mark.parametrize(
    "overrides",
    [
        {"STREAM_URL": "not-a-url"},
        {"KAFKA_DLQ_TOPIC": "wiki.recentchange"},
        {"STREAM_IDLE_TIMEOUT": "0"},
        {"STREAM_IDLE_TIMEOUT": "soon"},
        {"BACKOFF_MAX": "0.5"},
        {"LOG_LEVEL": "loud"},
    ],
)
def test_rejects_bad_values(env, overrides):
    env(**overrides)
    with pytest.raises(ValidationError):
        Settings()