import pytest
from pydantic import ValidationError

from consumer.config import Settings

REQUIRED = {
    "KAFKA_BROKERS": "kafka:9092",
    "KAFKA_TOPIC": "wiki.recentchange",
    "KAFKA_GROUP_ID": "wiki-pulse-consumer",
    "DATABASE_URL": "postgres://u:p@db:5432/x",
}
OPTIONAL = [
    "BATCH_SIZE",
    "BATCH_INTERVAL_SECONDS",
    "RAW_TABLE",
    "DB_RETRY_INITIAL",
    "DB_RETRY_MAX",
    "LOG_LEVEL",
    "PORT",
]


@pytest.fixture
def env(monkeypatch):
    for key in OPTIONAL:
        monkeypatch.delenv(key, raising=False)

    def apply(**overrides):
        for k, v in {**REQUIRED, **overrides}.items():
            monkeypatch.setenv(k, v)

    return apply


def test_defaults(env):
    env()
    s = Settings()
    assert s.batch_size == 500 and s.batch_interval_seconds == 2.0
    assert s.raw_table == "raw.recentchange"
    assert s.log_level == "INFO" and s.port == 8083


def test_overrides(env):
    env(BATCH_SIZE="50", BATCH_INTERVAL_SECONDS="0.5", LOG_LEVEL="debug", RAW_TABLE="x.y")
    s = Settings()
    assert (s.batch_size, s.batch_interval_seconds, s.log_level, s.raw_table) == (
        50,
        0.5,
        "DEBUG",
        "x.y",
    )


def test_missing_required_lists_every_field(monkeypatch):
    for key in [*REQUIRED, *OPTIONAL]:
        monkeypatch.delenv(key, raising=False)
    with pytest.raises(ValidationError) as exc:
        Settings()
    assert {e["loc"][0] for e in exc.value.errors()} == {
        "kafka_brokers",
        "kafka_topic",
        "kafka_group_id",
        "database_url",
    }


@pytest.mark.parametrize(
    "key,value",
    [
        ("BATCH_SIZE", "0"),
        ("BATCH_INTERVAL_SECONDS", "0"),
        ("RAW_TABLE", "recentchange"),  # needs schema.table
        ("RAW_TABLE", "raw.x; DROP TABLE y"),  # never reaches SQL
        ("LOG_LEVEL", "loud"),
    ],
)
def test_rejects_bad_values(env, key, value):
    env(**{key: value})
    with pytest.raises(ValidationError):
        Settings()


def test_retry_max_must_not_be_below_initial(env):
    env(DB_RETRY_INITIAL="10", DB_RETRY_MAX="5")
    with pytest.raises(ValidationError, match="DB_RETRY_MAX"):
        Settings()
