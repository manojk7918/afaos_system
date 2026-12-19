"""The permanent record. The worker and the recovery service both save through this file."""
import sqlite3

STREAM_KEY = "afaos:stream:event_ledger"
GROUP_NAME = "afaos:group:orchestrator_workers"
DEAD_LETTER_KEY = "afaos:queue:dead_letter"


def open_ledger(db_path: str) -> sqlite3.Connection:
    # timeout: wait if the other service is writing. WAL: readers do not block the writer.
    conn = sqlite3.connect(db_path, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS execution_audit_logs (
            id TEXT PRIMARY KEY,
            workflow_id TEXT,
            node_key TEXT,
            assigned_agent TEXT,
            completion_status TEXT,
            timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
            instance_id TEXT
        )
    """)
    conn.commit()
    return conn


def save_event(conn: sqlite3.Connection, event_id: str, payload: dict, instance_id: str) -> None:
    """Save one event. Raises an error if it cannot be saved.

    The stream message ID is the primary key, so saving the same event twice
    keeps only one row (this is called idempotency).
    """
    node_key = payload.get("type", "unknown_txn")
    with conn:  # commits on success, rolls back on error
        conn.execute(
            """
            INSERT INTO execution_audit_logs
            (id, workflow_id, node_key, assigned_agent, completion_status, instance_id)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO NOTHING
            """,
            (event_id, payload.get("reference_id", f"WF-{event_id}"), node_key,
             f"{node_key}_agent_node", "COMMITTED", instance_id),
        )
