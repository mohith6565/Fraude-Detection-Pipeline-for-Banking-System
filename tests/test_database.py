from app.database import _normalize_database_url


def test_postgresql_url_uses_installed_driver():
    assert (
        _normalize_database_url("postgresql://user:password@localhost/database")
        == "postgresql+psycopg2://user:password@localhost/database"
    )


def test_explicit_database_driver_is_preserved():
    url = "postgresql+psycopg://user:password@localhost/database"
    assert _normalize_database_url(url) == url
