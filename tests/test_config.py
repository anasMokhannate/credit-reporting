from berka_mart.common.config import load_settings


def test_settings_build_connection_urls(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_HOST", "db")
    monkeypatch.setenv("WAREHOUSE_PORT", "5432")
    monkeypatch.setenv("WAREHOUSE_DB", "berka")
    monkeypatch.setenv("WAREHOUSE_USER", "berka")
    monkeypatch.setenv("WAREHOUSE_PASSWORD", "secret")

    settings = load_settings()

    assert settings.jdbc_url == "jdbc:postgresql://db:5432/berka"
    assert settings.sqlalchemy_url == "postgresql+psycopg2://berka:secret@db:5432/berka"
    assert settings.jdbc_properties["driver"] == "org.postgresql.Driver"
