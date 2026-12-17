import sqlite3

def init(conn):
    conn.execute("CREATE TABLE IF NOT EXISTS events (source TEXT NOT NULL, event_id TEXT NOT NULL, revision INTEGER NOT NULL, reading INTEGER NOT NULL, PRIMARY KEY(source,event_id))")
    conn.execute("CREATE TABLE IF NOT EXISTS checkpoints (source TEXT PRIMARY KEY, revision INTEGER NOT NULL)")
    conn.commit()

def ingest(conn, source, rows):
    """Keep highest revision per event; commit data and checkpoint atomically."""
    if not isinstance(source, str) or not source.strip():
        raise ValueError("source required")
    rows = list(rows)
    for event_id, revision, reading in rows:
        if not isinstance(event_id, str) or not event_id.strip() or type(revision) is not int or revision < 0 or type(reading) is not int:
            raise ValueError("invalid row")
    with conn:
        for event_id, revision, reading in rows:
            previous = conn.execute("SELECT revision, reading FROM events WHERE source=? AND event_id=?", (source,event_id)).fetchone()
            if previous and previous[0] == revision and previous[1] != reading:
                raise ValueError("conflicting revision")
            conn.execute("""INSERT INTO events VALUES (?, ?, ?, ?)
                ON CONFLICT(source,event_id) DO UPDATE SET revision=excluded.revision,reading=excluded.reading
                WHERE excluded.revision > events.revision""", (source,event_id,revision,reading))
        if rows:
            conn.execute("""INSERT INTO checkpoints VALUES (?,?)
                ON CONFLICT(source) DO UPDATE SET revision=max(checkpoints.revision,excluded.revision)""", (source,max(row[1] for row in rows)))
    return conn.execute("SELECT count(*),coalesce(sum(reading),0) FROM events WHERE source=?", (source,)).fetchone()
