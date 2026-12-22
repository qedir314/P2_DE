"""Applies the SQL files in migrations/."""

from pathlib import Path

# Relative to the working folder: the repository, or /app in the image.
MIGRATIONS = Path("migrations")


def migrate(conn, directory: Path = MIGRATIONS) -> list[str]:
    """Run the files that haven't run yet, in name order, and return their names.

    It all happens in one transaction, so a failing file leaves nothing behind.
    """
    files = sorted(directory.glob("*.sql"))
    if not files:
        raise FileNotFoundError(f"no .sql files in {directory}")
    applied = []
    with conn.transaction():
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY)")
        done = {name for (name,) in conn.execute("SELECT name FROM schema_migrations")}
        for file in files:
            if file.name not in done:
                conn.execute(file.read_text(encoding="utf-8"))
                conn.execute("INSERT INTO schema_migrations (name) VALUES (%s)", [file.name])
                applied.append(file.name)
    return applied
