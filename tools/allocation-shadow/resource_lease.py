"""Small SQLite-backed resource lease ledger for cross-module admission.

Leases are intentionally independent from qB task mutations.  A writer can
reserve bytes before submitting a task and release the lease after a verified
read-back.  The allocator can also consume the active aggregate as a
conservative capacity reservation while the individual executors are still
being migrated.
"""

import json
import sqlite3
import time
from pathlib import Path


ACTIVE = "active"
RELEASED = "released"
EXPIRED = "expired"


class LeaseError(ValueError):
    pass


class CapacityError(LeaseError):
    pass


def _integer(value, name, allow_zero=False):
    if type(value) is not int or value < (0 if allow_zero else 1):
        raise LeaseError("invalid " + name)
    return value


class LeaseStore:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path, timeout=30)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS resource_leases (
            lease_id TEXT PRIMARY KEY,
            owner TEXT NOT NULL,
            volume TEXT NOT NULL,
            site TEXT NOT NULL DEFAULT '',
            purpose TEXT NOT NULL DEFAULT '',
            bytes INTEGER NOT NULL CHECK(bytes > 0),
            created_at INTEGER NOT NULL,
            expires_at INTEGER NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('active', 'released', 'expired')),
            metadata TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX IF NOT EXISTS resource_leases_active_volume
            ON resource_leases(state, volume, expires_at);
        """)

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def _expire(self, now):
        self.db.execute("UPDATE resource_leases SET state=? "
                        "WHERE state=? AND expires_at<=?",
                        (EXPIRED, ACTIVE, now))

    def reserve(self, lease_id, owner, volume, bytes, ttl, *, site="",
                purpose="", capacity_bytes=None, now=None, metadata=None):
        if not isinstance(lease_id, str) or not lease_id.strip():
            raise LeaseError("invalid lease id")
        if not isinstance(owner, str) or not owner.strip():
            raise LeaseError("invalid lease owner")
        if not isinstance(volume, str) or not volume.strip():
            raise LeaseError("invalid lease volume")
        bytes = _integer(bytes, "lease bytes")
        ttl = _integer(ttl, "lease ttl")
        if capacity_bytes is not None:
            capacity_bytes = _integer(capacity_bytes, "lease capacity", allow_zero=True)
        now = int(time.time()) if now is None else _integer(now, "lease time", allow_zero=True)
        metadata = {} if metadata is None else metadata
        if not isinstance(metadata, dict):
            raise LeaseError("invalid lease metadata")
        encoded = json.dumps(metadata, ensure_ascii=False, sort_keys=True)
        expires = now + ttl
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._expire(now)
            existing = self.db.execute(
                "SELECT owner, volume, site, purpose, bytes, state FROM resource_leases "
                "WHERE lease_id=?", (lease_id,)).fetchone()
            if existing:
                if tuple(existing[:4]) != (owner, volume, site, purpose):
                    raise LeaseError("lease id already belongs to another reservation")
                used = self.db.execute(
                    "SELECT COALESCE(SUM(bytes),0) FROM resource_leases "
                    "WHERE volume=? AND state=? AND lease_id<>?",
                    (volume, ACTIVE, lease_id) if existing[-1] == ACTIVE
                    else (volume, ACTIVE, "")).fetchone()[0]
                if capacity_bytes is not None and used + bytes > capacity_bytes:
                    raise CapacityError("resource lease capacity exceeded")
                self.db.execute("UPDATE resource_leases SET bytes=?, created_at=?, expires_at=?, "
                                "state=?, metadata=? WHERE lease_id=?",
                                (bytes, now, expires, ACTIVE, encoded, lease_id))
                self.db.commit()
                return self.get(lease_id)
            used = self.db.execute(
                "SELECT COALESCE(SUM(bytes),0) FROM resource_leases "
                "WHERE volume=? AND state=?", (volume, ACTIVE)).fetchone()[0]
            if capacity_bytes is not None and used + bytes > capacity_bytes:
                raise CapacityError("resource lease capacity exceeded")
            self.db.execute(
                "INSERT OR REPLACE INTO resource_leases "
                "(lease_id,owner,volume,site,purpose,bytes,created_at,expires_at,state,metadata) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (lease_id, owner, volume, site, purpose, bytes, now, expires,
                 ACTIVE, encoded))
            self.db.commit()
            return self.get(lease_id)
        except Exception:
            self.db.rollback()
            raise

    def resize(self, lease_id, bytes, *, capacity_bytes=None, now=None,
               metadata=None):
        """Adjust an active lease after a writer has been observed.

        The identity and expiry of a lease stay unchanged.  Resizing is used
        by the reconciler to replace a writer's upper bound with the actual
        unfinished bytes seen in the validated qB inventory.
        """
        if not isinstance(lease_id, str) or not lease_id.strip():
            raise LeaseError("invalid lease id")
        bytes = _integer(bytes, "lease bytes")
        if capacity_bytes is not None:
            capacity_bytes = _integer(capacity_bytes, "lease capacity", allow_zero=True)
        now = int(time.time()) if now is None else _integer(now, "lease time", allow_zero=True)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._expire(now)
            row = self.db.execute(
                "SELECT volume, state FROM resource_leases WHERE lease_id=?",
                (lease_id,)).fetchone()
            if row is None or row[1] != ACTIVE:
                raise LeaseError("active lease not found")
            volume = row[0]
            used = self.db.execute(
                "SELECT COALESCE(SUM(bytes),0) FROM resource_leases "
                "WHERE volume=? AND state=? AND lease_id<>?",
                (volume, ACTIVE, lease_id)).fetchone()[0]
            if capacity_bytes is not None and used + bytes > capacity_bytes:
                raise CapacityError("resource lease capacity exceeded")
            if metadata is None:
                self.db.execute("UPDATE resource_leases SET bytes=? WHERE lease_id=?",
                                (bytes, lease_id))
            else:
                if not isinstance(metadata, dict):
                    raise LeaseError("invalid lease metadata")
                encoded = json.dumps(metadata, ensure_ascii=False, sort_keys=True)
                self.db.execute("UPDATE resource_leases SET bytes=?, metadata=? WHERE lease_id=?",
                                (bytes, encoded, lease_id))
            self.db.commit()
            return self.get(lease_id)
        except Exception:
            self.db.rollback()
            raise

    def release(self, lease_id, now=None):
        if not isinstance(lease_id, str) or not lease_id.strip():
            raise LeaseError("invalid lease id")
        now = int(time.time()) if now is None else _integer(now, "release time", allow_zero=True)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._expire(now)
            changed = self.db.execute(
                "UPDATE resource_leases SET state=? WHERE lease_id=? AND state=?",
                (RELEASED, lease_id, ACTIVE)).rowcount
            self.db.commit()
            return changed == 1
        except Exception:
            self.db.rollback()
            raise

    def get(self, lease_id):
        row = self.db.execute(
            "SELECT lease_id,owner,volume,site,purpose,bytes,created_at,expires_at,state,metadata "
            "FROM resource_leases WHERE lease_id=?", (lease_id,)).fetchone()
        if row is None:
            return None
        return self._row(row)

    @staticmethod
    def _row(row):
        try:
            metadata = json.loads(row[9])
        except (TypeError, ValueError, json.JSONDecodeError):
            metadata = {}
        return dict(lease_id=row[0], owner=row[1], volume=row[2], site=row[3],
                    purpose=row[4], bytes=row[5], created_at=row[6],
                    expires_at=row[7], state=row[8], metadata=metadata)

    def active_summary(self, now=None):
        now = int(time.time()) if now is None else _integer(now, "summary time", allow_zero=True)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._expire(now)
            rows = self.db.execute(
                "SELECT volume, COALESCE(SUM(bytes),0), COUNT(*) FROM resource_leases "
                "WHERE state=? GROUP BY volume", (ACTIVE,)).fetchall()
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise
        by_volume = {row[0]: {"bytes": int(row[1]), "count": int(row[2])}
                     for row in rows}
        return {"observed_at": now,
                "total_bytes": sum(item["bytes"] for item in by_volume.values()),
                "total_count": sum(item["count"] for item in by_volume.values()),
                "by_volume": by_volume}

    def active(self, now=None):
        """Return active leases after expiring any elapsed reservations."""
        now = int(time.time()) if now is None else _integer(now, "active time", allow_zero=True)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._expire(now)
            rows = self.db.execute(
                "SELECT lease_id,owner,volume,site,purpose,bytes,created_at,expires_at,state,metadata "
                "FROM resource_leases WHERE state=? ORDER BY created_at, lease_id",
                (ACTIVE,)).fetchall()
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise
        return [self._row(row) for row in rows]

