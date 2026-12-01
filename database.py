import os
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone

DB_PATH = os.environ.get("DB_PATH", "/data/cougconnect.db")


def init_db():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS member_links (
                discord_id   TEXT PRIMARY KEY,
                mp_member_id INTEGER,
                mp_email     TEXT,
                tier         TEXT,
                linked_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_synced  TIMESTAMP
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS verify_tokens (
                token       TEXT PRIMARY KEY,
                discord_id  TEXT,
                expires_at  TIMESTAMP,
                used        INTEGER DEFAULT 0
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS tier_changes (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                discord_id   TEXT,
                mp_email     TEXT,
                old_tier     TEXT,
                new_tier     TEXT,
                changed_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                reason       TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS unlinked_members (
                mp_member_id INTEGER PRIMARY KEY,
                first_seen   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_seen    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS expiry_notices (
                discord_id  TEXT,
                expires_at  TEXT,
                notified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (discord_id, expires_at)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS winback_notices (
                discord_id  TEXT,
                changed_at  TEXT,
                notified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (discord_id, changed_at)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS milestone_notices (
                discord_id  TEXT,
                years       INTEGER,
                notified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (discord_id, years)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS stats_snapshots (
                snapshot_date TEXT PRIMARY KEY,
                gold          INTEGER,
                silver        INTEGER,
                insider       INTEGER,
                unsubscribed  INTEGER,
                total         INTEGER
            )
        """)
        # When this member's paid membership actually began. linked_at is the
        # Discord verify date and is NOT a membership start — it clusters around
        # the April 2026 migration for 1,142 members, so it must never be shown
        # as "member since". Filled from the tenure endpoint on the daily pass.
        try:
            conn.execute("ALTER TABLE member_links ADD COLUMN first_paid TEXT")
        except sqlite3.OperationalError:
            pass
        # Royal arrived after launch, so the live table needs the column added.
        # Existing rows keep NULL, which reads as 0 — they predate the tier.
        try:
            conn.execute("ALTER TABLE stats_snapshots ADD COLUMN royal INTEGER DEFAULT 0")
        except sqlite3.OperationalError:
            pass
        conn.execute("""
            CREATE TABLE IF NOT EXISTS upgrade_nudges (
                discord_id  TEXT PRIMARY KEY,
                notified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS flagged_messages (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id     TEXT,
                channel_id     TEXT,
                channel_name   TEXT,
                author_id      TEXT,
                author_name    TEXT,
                content        TEXT,
                flagger_id     TEXT,
                flagger_name   TEXT,
                reason         TEXT,
                flagged_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # AutoMod columns: source = "manual" (🚩 reaction) or "automod";
        # verdict = remove/review; status = open/removed/dismissed/overturned/shadow.
        for col_decl in ("source TEXT DEFAULT 'manual'", "verdict TEXT", "status TEXT", "category TEXT",
                         "card_message_id TEXT"):
            try:
                conn.execute(f"ALTER TABLE flagged_messages ADD COLUMN {col_decl}")
            except sqlite3.OperationalError:
                pass
        conn.execute("""
            CREATE TABLE IF NOT EXISTS news_items (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                source         TEXT NOT NULL,
                guid           TEXT NOT NULL,
                title          TEXT NOT NULL,
                url            TEXT NOT NULL,
                kind           TEXT NOT NULL,
                thumbnail      TEXT,
                published_at   TEXT,
                first_seen_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                discord_posted INTEGER DEFAULT 0,
                UNIQUE (source, guid)
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_news_published ON news_items (published_at DESC)"
        )
        # Columns added after launch; ALTER is a no-op error once they exist.
        for col_decl in ("summary TEXT", "suppressed INTEGER DEFAULT 0"):
            try:
                conn.execute(f"ALTER TABLE news_items ADD COLUMN {col_decl}")
            except sqlite3.OperationalError:
                pass
        # ── Onboarding (new-member journey) ──────────────────────────────────
        # One row per guild join; each step is stamped with a timestamp so the
        # daily report can count what happened in a window.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS discord_joins (
                discord_id            TEXT PRIMARY KEY,
                joined_at             TEXT,
                welcome_dm_sent_at    TEXT,
                welcome_dm_failed_at  TEXT,
                nudged_24h_at         TEXT,
                nudged_72h_at         TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS verify_failures (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                discord_id   TEXT,
                email        TEXT,
                reason       TEXT,
                attempted_at TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS onboarding_notices (
                discord_id  TEXT,
                step        TEXT,
                sent_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (discord_id, step)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS mailchimp_sync (
                mp_member_id INTEGER PRIMARY KEY,
                email        TEXT,
                tags         TEXT,
                synced_at    TEXT
            )
        """)
        # OAuth "Connect Discord" from the account page: one row per started
        # login, consumed exactly once by the callback.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS connect_states (
                state       TEXT PRIMARY KEY,
                email       TEXT,
                wp_user_id  INTEGER,
                created_at  TEXT,
                used        INTEGER DEFAULT 0
            )
        """)
        # /send-jersey-form: one row per DM, keyed by the DM's message id, so a
        # member who wins twice has two independent forms. The DM's buttons are
        # persistent and the picks live here, so a redeploy mid-form loses nothing.
        # claim_id is the site's row once submitted, so an edit updates that jersey.
        # (An earlier per-member jersey_invites table was retired unused.)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS jersey_forms (
                message_id    TEXT PRIMARY KEY,
                discord_id    TEXT,
                email         TEXT,
                sent_by       TEXT,
                sent_at       TEXT,
                jersey_color  TEXT,
                shirt_size    TEXT,
                address       TEXT,
                claim_id      INTEGER,
                completed_at  TEXT
            )
        """)
        # sponsor_watch: one row per (subscription, kind) alert already handled.
        # seeded=1 rows were true when the watch was first armed and never alerted.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS sponsor_notices (
                sub_id   INTEGER,
                kind     TEXT,
                seeded   INTEGER DEFAULT 0,
                sent_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (sub_id, kind)
            )
        """)
        # unlinked_members grew columns so the funnel can tell "never verified"
        # from "verified later" without deleting the signup history.
        for col_decl in ("email TEXT", "registered_at TEXT", "verified_at TEXT"):
            try:
                conn.execute(f"ALTER TABLE unlinked_members ADD COLUMN {col_decl}")
            except sqlite3.OperationalError:
                pass
        conn.commit()


# ── Tokens ────────────────────────────────────────────────────────────────────

def create_token(discord_id: str) -> str:
    token = str(uuid.uuid4())
    expires_at = datetime.utcnow() + timedelta(minutes=15)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT INTO verify_tokens (token, discord_id, expires_at) VALUES (?, ?, ?)",
            (token, discord_id, expires_at.isoformat()),
        )
        conn.commit()
    return token


def consume_token(token: str) -> str | None:
    """Validate and consume a token. Returns discord_id if valid, else None."""
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT discord_id, expires_at, used FROM verify_tokens WHERE token = ?",
            (token,),
        ).fetchone()
        if not row:
            return None
        discord_id, expires_at, used = row
        if used:
            return None
        if datetime.utcnow() > datetime.fromisoformat(expires_at):
            return None
        conn.execute("UPDATE verify_tokens SET used = 1 WHERE token = ?", (token,))
        conn.commit()
    return discord_id


def peek_token(token: str) -> str | None:
    """Validate a token WITHOUT consuming it.

    The verify page checks the token up front but only burns it on success, so
    a member who mistypes their email can correct it on the same 15-minute link
    instead of going back to Discord for a new one.
    """
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT discord_id, expires_at, used FROM verify_tokens WHERE token = ?",
            (token,),
        ).fetchone()
    if not row:
        return None
    discord_id, expires_at, used = row
    if used or datetime.utcnow() > datetime.fromisoformat(expires_at):
        return None
    return discord_id


def cleanup_expired_tokens():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "DELETE FROM verify_tokens WHERE expires_at < ? OR used = 1",
            (datetime.utcnow().isoformat(),),
        )
        conn.execute(
            "DELETE FROM connect_states WHERE created_at < ? OR used = 1",
            ((datetime.utcnow() - timedelta(minutes=30)).isoformat(),),
        )
        conn.commit()


# ── OAuth connect states (account-page "Connect Discord") ────────────────────

def create_connect_state(state: str, email: str, wp_user_id: int):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT INTO connect_states (state, email, wp_user_id, created_at) VALUES (?, ?, ?, ?)",
            (state, email, wp_user_id, datetime.utcnow().isoformat()),
        )
        conn.commit()


def consume_connect_state(state: str, max_age_minutes: int = 15) -> dict | None:
    """Return {email, wp_user_id} once for a fresh, unused state; None otherwise."""
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT email, wp_user_id, created_at, used FROM connect_states WHERE state = ?", (state,)
        ).fetchone()
        if not row:
            return None
        email, wp_user_id, created_at, used = row
        if used or datetime.utcnow() - datetime.fromisoformat(created_at) > timedelta(minutes=max_age_minutes):
            return None
        conn.execute("UPDATE connect_states SET used = 1 WHERE state = ?", (state,))
        conn.commit()
    return {"email": email, "wp_user_id": wp_user_id}


# ── Member links ──────────────────────────────────────────────────────────────

def log_tier_change(discord_id: str, mp_email: str, old_tier: str, new_tier: str, reason: str = "sync"):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT INTO tier_changes (discord_id, mp_email, old_tier, new_tier, reason) VALUES (?, ?, ?, ?, ?)",
            (discord_id, mp_email, old_tier, new_tier, reason),
        )
        conn.commit()


def get_tier_changes_since(hours: int = 24) -> list[dict]:
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT discord_id, mp_email, old_tier, new_tier, changed_at, reason "
            "FROM tier_changes WHERE changed_at >= ? ORDER BY changed_at DESC",
            (cutoff,),
        ).fetchall()
    return [dict(zip(["discord_id", "mp_email", "old_tier", "new_tier", "changed_at", "reason"], row)) for row in rows]


def get_tier_changes(limit: int = 50) -> list[dict]:
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT discord_id, mp_email, old_tier, new_tier, changed_at, reason "
            "FROM tier_changes ORDER BY changed_at DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return [dict(zip(["discord_id", "mp_email", "old_tier", "new_tier", "changed_at", "reason"], row)) for row in rows]


def upsert_member(discord_id: str, mp_member_id: int, mp_email: str, tier: str):
    now = datetime.utcnow().isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            INSERT INTO member_links (discord_id, mp_member_id, mp_email, tier, linked_at, last_synced)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(discord_id) DO UPDATE SET
                mp_member_id = excluded.mp_member_id,
                mp_email     = excluded.mp_email,
                tier         = excluded.tier,
                last_synced  = excluded.last_synced
        """, (discord_id, mp_member_id, mp_email, tier, now, now))
        conn.commit()


def get_member_by_discord(discord_id: str) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT discord_id, mp_member_id, mp_email, tier, linked_at, last_synced, first_paid "
            "FROM member_links WHERE discord_id = ?",
            (discord_id,),
        ).fetchone()
    if not row:
        return None
    return dict(zip(["discord_id", "mp_member_id", "mp_email", "tier", "linked_at", "last_synced", "first_paid"], row))


def get_member_by_email(email: str) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT discord_id, mp_member_id, mp_email, tier, linked_at, last_synced, first_paid "
            "FROM member_links WHERE LOWER(mp_email) = LOWER(?)",
            (email,),
        ).fetchone()
    if not row:
        return None
    return dict(zip(["discord_id", "mp_member_id", "mp_email", "tier", "linked_at", "last_synced", "first_paid"], row))


def get_member_by_mp_id(mp_member_id: int) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT discord_id, mp_member_id, mp_email, tier, linked_at, last_synced, first_paid "
            "FROM member_links WHERE mp_member_id = ?",
            (mp_member_id,),
        ).fetchone()
    if not row:
        return None
    return dict(zip(["discord_id", "mp_member_id", "mp_email", "tier", "linked_at", "last_synced", "first_paid"], row))


def remove_member(discord_id: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("DELETE FROM member_links WHERE discord_id = ?", (discord_id,))
        conn.commit()


def set_first_paid(discord_id: str, first_paid: str):
    """Record when this member's paid membership began (ISO date, may be '')."""
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "UPDATE member_links SET first_paid = ? WHERE discord_id = ?",
            (first_paid[:10] if first_paid else None, str(discord_id)),
        )
        conn.commit()


def get_all_members() -> list[dict]:
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT discord_id, mp_member_id, mp_email, tier, linked_at, last_synced, first_paid "
            "FROM member_links"
        ).fetchall()
    return [dict(zip(["discord_id", "mp_member_id", "mp_email", "tier", "linked_at", "last_synced", "first_paid"], row)) for row in rows]


# ── Unlinked paying members (webhooks from MemberPress accounts with no Discord link) ──

def record_unlinked(mp_member_id: int, email: str | None = None, registered_at: str | None = None):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            INSERT INTO unlinked_members (mp_member_id, email, registered_at) VALUES (?, ?, ?)
            ON CONFLICT(mp_member_id) DO UPDATE SET
                last_seen     = CURRENT_TIMESTAMP,
                email         = COALESCE(excluded.email, unlinked_members.email),
                registered_at = COALESCE(excluded.registered_at, unlinked_members.registered_at)
        """, (mp_member_id, email, registered_at))
        conn.commit()


def get_unlinked_ids() -> list[int]:
    """Webhook-seen MemberPress accounts that still have no Discord link."""
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT mp_member_id FROM unlinked_members WHERE verified_at IS NULL ORDER BY last_seen DESC"
        ).fetchall()
    return [r[0] for r in rows]


def mark_unlinked_verified(mp_member_id: int):
    """Stop reporting a member who has since verified, but keep the row — it
    dates their signup, which the funnel needs to measure time-to-verify."""
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "UPDATE unlinked_members SET verified_at = ? WHERE mp_member_id = ? AND verified_at IS NULL",
            (datetime.utcnow().isoformat(), mp_member_id),
        )
        conn.commit()


def remove_unlinked(mp_member_id: int):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("DELETE FROM unlinked_members WHERE mp_member_id = ?", (mp_member_id,))
        conn.commit()


# ── Expiry notices (one DM per discord_id + expiry date) ─────────────────────

def expiry_notice_sent(discord_id: str, expires_at: str) -> bool:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT 1 FROM expiry_notices WHERE discord_id = ? AND expires_at = ?",
            (discord_id, expires_at),
        ).fetchone()
    return row is not None


def record_expiry_notice(discord_id: str, expires_at: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT OR IGNORE INTO expiry_notices (discord_id, expires_at) VALUES (?, ?)",
            (discord_id, expires_at),
        )
        conn.commit()


# ── Win-back / milestone / upgrade-nudge tracking ────────────────────────────

def get_downgrades_days_ago(days: int) -> list[dict]:
    """Tier changes to unsubscribed that happened `days` to `days+1` days ago."""
    upper = (datetime.utcnow() - timedelta(days=days)).isoformat()
    lower = (datetime.utcnow() - timedelta(days=days + 1)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT discord_id, mp_email, old_tier, changed_at FROM tier_changes "
            "WHERE new_tier = 'unsubscribed' AND changed_at >= ? AND changed_at < ?",
            (lower, upper),
        ).fetchall()
    return [dict(zip(["discord_id", "mp_email", "old_tier", "changed_at"], row)) for row in rows]


def notice_sent(table: str, discord_id: str, key) -> bool:
    assert table in ("winback_notices", "milestone_notices")
    col = "changed_at" if table == "winback_notices" else "years"
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            f"SELECT 1 FROM {table} WHERE discord_id = ? AND {col} = ?",
            (discord_id, key),
        ).fetchone()
    return row is not None


def clear_notices_above(table: str, discord_id: str, years: int) -> int:
    """Drop milestone notices for years the member has not actually reached.

    Needed when tenure is recalculated downward — an over-granted notice would
    silently suppress the real milestone when they genuinely get there.
    """
    assert table in ("winback_notices", "milestone_notices")
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            f"DELETE FROM {table} WHERE discord_id = ? AND years > ?",
            (str(discord_id), int(years)),
        )
        return cur.rowcount or 0


def record_notice(table: str, discord_id: str, key):
    assert table in ("winback_notices", "milestone_notices")
    col = "changed_at" if table == "winback_notices" else "years"
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            f"INSERT OR IGNORE INTO {table} (discord_id, {col}) VALUES (?, ?)",
            (discord_id, key),
        )
        conn.commit()


def upgrade_nudge_sent(discord_id: str) -> bool:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute("SELECT 1 FROM upgrade_nudges WHERE discord_id = ?", (discord_id,)).fetchone()
    return row is not None


def record_upgrade_nudge(discord_id: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("INSERT OR IGNORE INTO upgrade_nudges (discord_id) VALUES (?)", (discord_id,))
        conn.commit()


# ── Weekly stats snapshots ────────────────────────────────────────────────────

def save_stats_snapshot(stats: dict):
    today = datetime.utcnow().strftime("%Y-%m-%d")
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            INSERT OR REPLACE INTO stats_snapshots (snapshot_date, gold, silver, royal, insider, unsubscribed, total)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (today, stats["gold"], stats["silver"], stats["royal"], stats["insider"],
              stats["unsubscribed"], stats["total"]))
        conn.commit()


def get_previous_snapshot() -> dict | None:
    """Most recent snapshot before today."""
    today = datetime.utcnow().strftime("%Y-%m-%d")
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT snapshot_date, gold, silver, COALESCE(royal, 0), insider, unsubscribed, total "
            "FROM stats_snapshots WHERE snapshot_date < ? ORDER BY snapshot_date DESC LIMIT 1",
            (today,),
        ).fetchone()
    if not row:
        return None
    return dict(zip(["snapshot_date", "gold", "silver", "royal", "insider", "unsubscribed", "total"], row))


# ── Churn analysis ────────────────────────────────────────────────────────────

def get_churn_data(months: int = 6) -> dict:
    """Monthly new-link and cancellation counts, plus membership length for churned members."""
    cutoff = (datetime.utcnow() - timedelta(days=months * 31)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        monthly = conn.execute("""
            SELECT substr(changed_at, 1, 7) AS month,
                   SUM(CASE WHEN new_tier = 'unsubscribed' THEN 1 ELSE 0 END) AS cancels,
                   SUM(CASE WHEN old_tier IN ('none', '') OR old_tier IS NULL THEN 1 ELSE 0 END) AS new_links
            FROM tier_changes WHERE changed_at >= ?
            GROUP BY month ORDER BY month
        """, (cutoff,)).fetchall()
        by_tier = conn.execute("""
            SELECT old_tier, COUNT(*) FROM tier_changes
            WHERE new_tier = 'unsubscribed' AND changed_at >= ? AND old_tier IN ('gold', 'silver', 'royal', 'insider')
            GROUP BY old_tier
        """, (cutoff,)).fetchall()
        lengths = conn.execute("""
            SELECT tc.changed_at, ml.linked_at FROM tier_changes tc
            JOIN member_links ml ON ml.discord_id = tc.discord_id
            WHERE tc.new_tier = 'unsubscribed' AND tc.changed_at >= ? AND ml.linked_at IS NOT NULL
        """, (cutoff,)).fetchall()

    days = []
    for changed_at, linked_at in lengths:
        try:
            delta = datetime.fromisoformat(changed_at) - datetime.fromisoformat(linked_at)
            if delta.days >= 0:
                days.append(delta.days)
        except ValueError:
            continue

    return {
        "monthly": [dict(zip(["month", "cancels", "new_links"], row)) for row in monthly],
        "cancels_by_tier": dict(by_tier),
        "avg_days_before_cancel": (sum(days) / len(days)) if days else None,
        "churn_sample_size": len(days),
    }


def get_stats() -> dict:
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT tier, COUNT(*) FROM member_links GROUP BY tier"
        ).fetchall()
    counts = {tier: count for tier, count in rows}
    total = sum(counts.values())
    return {
        "total": total,
        "gold": counts.get("gold", 0),
        "silver": counts.get("silver", 0),
        "royal": counts.get("royal", 0),
        "insider": counts.get("insider", 0),
        "unsubscribed": counts.get("unsubscribed", 0),
    }


# ── Flagged messages (mod moderation log) ─────────────────────────────────────

def log_flagged_message(message_id: str, channel_id: str, channel_name: str,
                        author_id: str, author_name: str, content: str,
                        flagger_id: str, flagger_name: str, source: str = "manual",
                        verdict: str | None = None, status: str | None = None,
                        reason: str | None = None, category: str | None = None) -> int:
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            "INSERT INTO flagged_messages (message_id, channel_id, channel_name, author_id, author_name, content, "
            "flagger_id, flagger_name, source, verdict, status, reason, category) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (message_id, channel_id, channel_name, author_id, author_name, content, flagger_id, flagger_name,
             source, verdict, status, reason, category),
        )
        conn.commit()
        return cur.lastrowid


def set_flag_reason(flag_id: int, reason: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("UPDATE flagged_messages SET reason = ? WHERE id = ?", (reason, flag_id))
        conn.commit()


def set_flag_status(flag_id: int, status: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("UPDATE flagged_messages SET status = ? WHERE id = ?", (status, flag_id))
        conn.commit()


def get_flag(flag_id: int) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM flagged_messages WHERE id = ?", (flag_id,)).fetchone()
    return dict(row) if row else None


# ── AutoMod mod actions (audit log: who pressed which button) ────────────────

def _init_automod_actions(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS automod_actions (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            flag_id     INTEGER,
            action      TEXT,      -- good_flag / false_alarm / ignored / removed / dismissed / restored
            actor_id    TEXT,
            actor_name  TEXT,
            detail      TEXT,
            acted_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)


def log_automod_action(flag_id: int | None, action: str, actor_id: str, actor_name: str, detail: str | None = None):
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_actions(conn)
        conn.execute(
            "INSERT INTO automod_actions (flag_id, action, actor_id, actor_name, detail) VALUES (?, ?, ?, ?, ?)",
            (flag_id, action, actor_id, actor_name, detail),
        )
        conn.commit()


def get_automod_actions(days: int = 7, actor_id: str | None = None, limit: int = 25) -> list[dict]:
    """Newest first, joined to the flag so the audit shows whose message it was."""
    since = (datetime.utcnow() - timedelta(days=days)).isoformat(sep=" ")
    sql = ("SELECT a.*, f.author_id, f.author_name, f.channel_name, f.content, f.verdict "
           "FROM automod_actions a LEFT JOIN flagged_messages f ON f.id = a.flag_id "
           "WHERE a.acted_at >= ?")
    args: list = [since]
    if actor_id:
        sql += " AND a.actor_id = ?"
        args.append(actor_id)
    sql += " ORDER BY a.id DESC LIMIT ?"
    args.append(limit)
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_actions(conn)
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(sql, args).fetchall()]


def get_author_flag_history(author_id: str, days: int = 30) -> dict:
    """What the mods have seen from this member lately, for context on a new AutoMod card."""
    since = (datetime.utcnow() - timedelta(days=days)).isoformat(sep=" ")
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_actions(conn)
        rows = conn.execute(
            "SELECT COALESCE(source, 'manual'), COALESCE(status, '') FROM flagged_messages "
            "WHERE author_id = ? AND flagged_at >= ?", (author_id, since),
        ).fetchall()
        warnings = conn.execute(
            "SELECT COUNT(*) FROM automod_actions a JOIN flagged_messages f ON f.id = a.flag_id "
            "WHERE f.author_id = ? AND a.action = 'warned' AND a.acted_at >= ?", (author_id, since),
        ).fetchone()[0]
        timeouts = conn.execute(
            "SELECT COUNT(*) FROM automod_actions a JOIN flagged_messages f ON f.id = a.flag_id "
            "WHERE f.author_id = ? AND a.action LIKE 'timeout%' AND a.acted_at >= ?", (author_id, since),
        ).fetchone()[0]
    auto = [st for src, st in rows if src == "automod"]
    return {
        "automod": len(auto),
        "confirmed": sum(st in ("shadow_ok", "removed") for st in auto),
        "false_alarms": sum(st in ("shadow_wrong", "dismissed", "overturned") for st in auto),
        "manual": sum(src != "automod" for src, _ in rows),
        "timeouts": timeouts,
        "warnings": warnings,
    }


def set_flag_card(flag_id: int, card_message_id: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("UPDATE flagged_messages SET card_message_id = ? WHERE id = ?", (card_message_id, flag_id))
        conn.commit()


def get_stale_automod_cards(hours: float) -> list[dict]:
    """AutoMod cards nobody handled within `hours` (still shadow/open, card still posted)."""
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat(sep=" ")
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(
            "SELECT id, status, card_message_id FROM flagged_messages WHERE source = 'automod' "
            "AND status IN ('shadow', 'open') AND card_message_id IS NOT NULL AND flagged_at < ?", (cutoff,),
        ).fetchall()]


def get_automod_action_counts(days: int = 7) -> list[tuple[str, str, str, int]]:
    """(actor_id, actor_name, action, count) for the weekly digest."""
    since = (datetime.utcnow() - timedelta(days=days)).isoformat(sep=" ")
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_actions(conn)
        return conn.execute(
            "SELECT actor_id, MAX(actor_name), action, COUNT(*) FROM automod_actions WHERE acted_at >= ? "
            "GROUP BY actor_id, action ORDER BY 4 DESC", (since,),
        ).fetchall()


def get_top_flagged_authors(days: int = 7, min_flags: int = 2) -> list[tuple[str, str, int]]:
    since = (datetime.utcnow() - timedelta(days=days)).isoformat(sep=" ")
    with sqlite3.connect(DB_PATH) as conn:
        return conn.execute(
            "SELECT author_id, MAX(author_name), COUNT(*) FROM flagged_messages WHERE source = 'automod' "
            "AND flagged_at >= ? GROUP BY author_id HAVING COUNT(*) >= ? ORDER BY 3 DESC LIMIT 5",
            (since, min_flags),
        ).fetchall()


def count_recent_flags_for_author(author_id: str, days: int = 7) -> int:
    """Flags that actually counted against the author: manual 🚩 flags and confirmed AutoMod removals."""
    since = (datetime.utcnow() - timedelta(days=days)).isoformat(sep=" ")
    with sqlite3.connect(DB_PATH) as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM flagged_messages WHERE author_id = ? AND flagged_at >= ? "
            "AND COALESCE(status, 'removed') = 'removed'",
            (author_id, since),
        ).fetchone()[0]


def get_automod_stats(days: int = 7) -> dict:
    since = (datetime.utcnow() - timedelta(days=days)).isoformat(sep=" ")
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT verdict, COALESCE(status, ''), COUNT(*) FROM flagged_messages "
            "WHERE source = 'automod' AND flagged_at >= ? GROUP BY verdict, status",
            (since,),
        ).fetchall()
        cats = conn.execute(
            "SELECT COALESCE(category, '?'), COUNT(*) FROM flagged_messages "
            "WHERE source = 'automod' AND flagged_at >= ? GROUP BY category ORDER BY 2 DESC",
            (since,),
        ).fetchall()
    return {"by_verdict_status": [(v, s, n) for v, s, n in rows], "by_category": cats}


# ── AutoMod API spend ─────────────────────────────────────────────────────────

def _init_automod_spend(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS automod_spend (
            day    TEXT PRIMARY KEY,   -- YYYY-MM-DD (UTC)
            calls  INTEGER DEFAULT 0,
            cost   REAL DEFAULT 0
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS automod_budget_alerts (
            month  TEXT,               -- YYYY-MM
            level  TEXT,               -- "warn" / "over"
            sent_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (month, level)
        )
    """)


def add_automod_spend(cost: float) -> float:
    """Record one call; return month-to-date spend (UTC calendar month)."""
    now = datetime.utcnow()
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_spend(conn)
        conn.execute(
            "INSERT INTO automod_spend (day, calls, cost) VALUES (?, 1, ?) "
            "ON CONFLICT(day) DO UPDATE SET calls = calls + 1, cost = cost + excluded.cost",
            (now.strftime("%Y-%m-%d"), cost),
        )
        conn.commit()
        return conn.execute(
            "SELECT COALESCE(SUM(cost), 0) FROM automod_spend WHERE day LIKE ?", (now.strftime("%Y-%m") + "%",)
        ).fetchone()[0]


def get_automod_spend(month: str | None = None) -> dict:
    month = month or datetime.utcnow().strftime("%Y-%m")
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_spend(conn)
        cost, calls = conn.execute(
            "SELECT COALESCE(SUM(cost), 0), COALESCE(SUM(calls), 0) FROM automod_spend WHERE day LIKE ?",
            (month + "%",),
        ).fetchone()
    return {"month": month, "cost": cost, "calls": calls}


def claim_automod_budget_alert(month: str, level: str) -> bool:
    """True the first time (month, level) is claimed, so each alert fires once."""
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_spend(conn)
        cur = conn.execute(
            "INSERT OR IGNORE INTO automod_budget_alerts (month, level) VALUES (?, ?)", (month, level)
        )
        conn.commit()
        return cur.rowcount == 1


# ── Channel mood monitor ──────────────────────────────────────────────────────

def _init_mood(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS mood_events (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            channel_id   TEXT,
            channel_name TEXT,
            mode         TEXT,      -- shadow / live
            messages     INTEGER,
            negative     INTEGER,
            pct          INTEGER,
            triggered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    # One pending slowmode restore per channel; survives bot restarts.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS mood_slowmode (
            channel_id  TEXT PRIMARY KEY,
            prev_delay  INTEGER,
            restore_at  TEXT          -- ISO UTC
        )
    """)


def log_mood_event(channel_id: str, channel_name: str, mode: str, messages: int, negative: int, pct: int) -> int:
    with sqlite3.connect(DB_PATH) as conn:
        _init_mood(conn)
        cur = conn.execute(
            "INSERT INTO mood_events (channel_id, channel_name, mode, messages, negative, pct) VALUES (?, ?, ?, ?, ?, ?)",
            (channel_id, channel_name, mode, messages, negative, pct),
        )
        conn.commit()
        return cur.lastrowid


def count_mood_events(days: int = 7) -> dict:
    since = (datetime.utcnow() - timedelta(days=days)).isoformat(sep=" ")
    with sqlite3.connect(DB_PATH) as conn:
        _init_mood(conn)
        rows = conn.execute(
            "SELECT mode, COUNT(*) FROM mood_events WHERE triggered_at >= ? GROUP BY mode", (since,)
        ).fetchall()
    return dict(rows)


def schedule_slowmode_restore(channel_id: str, prev_delay: int, restore_at: datetime):
    """Keeps the ORIGINAL delay if a restore is already pending (don't 'restore' to our own slowmode)."""
    with sqlite3.connect(DB_PATH) as conn:
        _init_mood(conn)
        conn.execute(
            "INSERT INTO mood_slowmode (channel_id, prev_delay, restore_at) VALUES (?, ?, ?) "
            "ON CONFLICT(channel_id) DO UPDATE SET restore_at = excluded.restore_at",
            (channel_id, prev_delay, restore_at.isoformat()),
        )
        conn.commit()


def due_slowmode_restores() -> list[tuple[str, int]]:
    with sqlite3.connect(DB_PATH) as conn:
        _init_mood(conn)
        return conn.execute(
            "SELECT channel_id, prev_delay FROM mood_slowmode WHERE restore_at <= ?",
            (datetime.utcnow().isoformat(),),
        ).fetchall()


def clear_slowmode_restore(channel_id: str):
    with sqlite3.connect(DB_PATH) as conn:
        _init_mood(conn)
        conn.execute("DELETE FROM mood_slowmode WHERE channel_id = ?", (channel_id,))
        conn.commit()


def get_flagged_messages(limit: int = 20) -> list[dict]:
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT id, channel_name, author_id, author_name, content, flagger_name, reason, flagged_at "
            "FROM flagged_messages WHERE COALESCE(status, 'removed') = 'removed' ORDER BY flagged_at DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return [
        {"id": r[0], "channel_name": r[1], "author_id": r[2], "author_name": r[3], "content": r[4],
         "flagger_name": r[5], "reason": r[6], "flagged_at": r[7]}
        for r in rows
    ]


def count_flags_for_author(author_id: str) -> int:
    with sqlite3.connect(DB_PATH) as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM flagged_messages WHERE author_id = ? AND COALESCE(status, 'removed') = 'removed'", (author_id,)
        ).fetchone()[0]


def get_flag_totals(top: int = 15) -> dict:
    with sqlite3.connect(DB_PATH) as conn:
        total = conn.execute("SELECT COUNT(*) FROM flagged_messages WHERE COALESCE(status, 'removed') = 'removed'").fetchone()[0]
        last30 = conn.execute(
            "SELECT COUNT(*) FROM flagged_messages WHERE flagged_at >= ? AND COALESCE(status, 'removed') = 'removed'",
            ((datetime.utcnow() - timedelta(days=30)).isoformat(sep=" "),),
        ).fetchone()[0]
        rows = conn.execute(
            "SELECT author_id, author_name, COUNT(*) as n FROM flagged_messages "
            "WHERE COALESCE(status, 'removed') = 'removed' "
            "GROUP BY author_id ORDER BY n DESC, MAX(flagged_at) DESC LIMIT ?",
            (top,),
        ).fetchall()
    return {
        "total": total,
        "last30": last30,
        "by_author": [{"author_id": r[0], "author_name": r[1], "count": r[2]} for r in rows],
    }


# ── News aggregator ───────────────────────────────────────────────────────────

def news_source_seeded(source: str) -> bool:
    """True once a source has any rows — its first poll seeds silently."""
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT 1 FROM news_items WHERE source = ? LIMIT 1", (source,)
        ).fetchone()
    return row is not None


def insert_news_item(source: str, guid: str, title: str, url: str, kind: str,
                     thumbnail: str | None, published_at: str,
                     discord_posted: int = 0, summary: str | None = None) -> bool:
    """Insert an item if unseen. Returns True only when the row is new.
    Known rows missing a summary get one backfilled while the feed still
    carries the entry."""
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO news_items "
            "(source, guid, title, url, kind, thumbnail, published_at, discord_posted, summary) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (source, guid, title, url, kind, thumbnail, published_at, discord_posted, summary),
        )
        if cur.rowcount == 0 and summary:
            conn.execute(
                "UPDATE news_items SET summary = ? "
                "WHERE source = ? AND guid = ? AND (summary IS NULL OR summary = '')",
                (summary, source, guid),
            )
        conn.commit()
    return cur.rowcount == 1


def mark_news_suppressed(source: str, guid: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "UPDATE news_items SET suppressed = 1 WHERE source = ? AND guid = ?",
            (source, guid),
        )
        conn.commit()


def get_recent_titles(days: int = 2) -> list[dict]:
    """Titles seen in the last N days (suppressed ones included) — the
    corpus the cross-source duplicate check compares against."""
    cutoff = (datetime.utcnow() - timedelta(days=days)).isoformat(sep=" ")
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT source, title FROM news_items WHERE first_seen_at >= ?",
            (cutoff,),
        ).fetchall()
    return [{"source": r[0], "title": r[1]} for r in rows]


def mark_news_posted(source: str, guid: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "UPDATE news_items SET discord_posted = 1 WHERE source = ? AND guid = ?",
            (source, guid),
        )
        conn.commit()


def get_recent_news(limit: int = 30, include_cougconnect: bool = False) -> list[dict]:
    query = ("SELECT source, title, url, kind, thumbnail, published_at, summary FROM news_items "
             "WHERE suppressed = 0 "
             + ("" if include_cougconnect else "AND kind != 'cougconnect' ")
             + "ORDER BY published_at DESC LIMIT ?")
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(query, (limit,)).fetchall()
    return [
        dict(zip(["source", "title", "url", "kind", "thumbnail", "published_at", "summary"], row))
        for row in rows
    ]


# ── Onboarding (new-member journey) ───────────────────────────────────────────

_JOIN_FLAGS = ("welcome_dm_sent", "welcome_dm_failed", "nudged_24h", "nudged_72h")


def record_join(discord_id: str):
    """A (re)join resets the clock — the nudges are about THIS visit."""
    now = datetime.utcnow().isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            INSERT INTO discord_joins (discord_id, joined_at) VALUES (?, ?)
            ON CONFLICT(discord_id) DO UPDATE SET
                joined_at = excluded.joined_at,
                welcome_dm_sent_at = NULL, welcome_dm_failed_at = NULL,
                nudged_24h_at = NULL, nudged_72h_at = NULL
        """, (discord_id, now))
        conn.commit()


def set_join_flag(discord_id: str, flag: str):
    """Stamp a step as done. Creates the row for members who joined before tracking existed."""
    assert flag in _JOIN_FLAGS
    now = datetime.utcnow().isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("INSERT OR IGNORE INTO discord_joins (discord_id, joined_at) VALUES (?, ?)", (discord_id, now))
        conn.execute(f"UPDATE discord_joins SET {flag}_at = ? WHERE discord_id = ?", (now, discord_id))
        conn.commit()


def get_joins_due(hours: int, flag: str, window_hours: int = 72) -> list[dict]:
    """Joins between `hours` and `hours + window_hours` old that haven't had `flag` yet.

    The window keeps a long-off flag from waking up and nudging months-old rows.
    """
    assert flag in _JOIN_FLAGS
    newest = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    oldest = (datetime.utcnow() - timedelta(hours=hours + window_hours)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            f"SELECT discord_id, joined_at FROM discord_joins "
            f"WHERE {flag}_at IS NULL AND joined_at <= ? AND joined_at >= ? ORDER BY joined_at",
            (newest, oldest),
        ).fetchall()
    return [{"discord_id": r[0], "joined_at": r[1]} for r in rows]


def count_joins_since(hours: int) -> int:
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        return conn.execute("SELECT COUNT(*) FROM discord_joins WHERE joined_at >= ?", (cutoff,)).fetchone()[0]


def count_join_flag_since(flag: str, hours: int) -> int:
    assert flag in _JOIN_FLAGS
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        return conn.execute(f"SELECT COUNT(*) FROM discord_joins WHERE {flag}_at >= ?", (cutoff,)).fetchone()[0]


def count_unverified_joins_older_than(hours: int) -> int:
    """Joined more than `hours` ago and never linked a membership."""
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM discord_joins j LEFT JOIN member_links m ON m.discord_id = j.discord_id "
            "WHERE j.joined_at < ? AND m.discord_id IS NULL",
            (cutoff,),
        ).fetchone()[0]


def record_verify_failure(discord_id: str, email: str, reason: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT INTO verify_failures (discord_id, email, reason, attempted_at) VALUES (?, ?, ?, ?)",
            (discord_id, email, reason, datetime.utcnow().isoformat()),
        )
        conn.commit()


def count_verify_failures(discord_id: str, hours: int = 24) -> int:
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM verify_failures WHERE discord_id = ? AND attempted_at >= ?",
            (discord_id, cutoff),
        ).fetchone()[0]


def get_verify_failures_since(hours: int) -> list[dict]:
    cutoff = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT discord_id, email, reason, attempted_at FROM verify_failures "
            "WHERE attempted_at >= ? ORDER BY attempted_at DESC",
            (cutoff,),
        ).fetchall()
    return [dict(zip(["discord_id", "email", "reason", "attempted_at"], r)) for r in rows]


def onboarding_step_sent(discord_id: str, step: str) -> bool:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT 1 FROM onboarding_notices WHERE discord_id = ? AND step = ?", (discord_id, step)
        ).fetchone()
    return row is not None


def record_onboarding_step(discord_id: str, step: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("INSERT OR IGNORE INTO onboarding_notices (discord_id, step) VALUES (?, ?)", (discord_id, step))
        conn.commit()


def get_members_linked_days_ago(days: int) -> list[dict]:
    """Members whose first verification was `days`..`days+1` days ago."""
    upper = (datetime.utcnow() - timedelta(days=days)).isoformat()
    lower = (datetime.utcnow() - timedelta(days=days + 1)).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT discord_id, mp_member_id, mp_email, tier, linked_at FROM member_links "
            "WHERE linked_at >= ? AND linked_at < ?",
            (lower, upper),
        ).fetchall()
    return [dict(zip(["discord_id", "mp_member_id", "mp_email", "tier", "linked_at"], r)) for r in rows]


def mailchimp_synced(mp_member_id: int, tags: list[str]) -> bool:
    """True when this member was already pushed with exactly these tags."""
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute("SELECT tags FROM mailchimp_sync WHERE mp_member_id = ?", (mp_member_id,)).fetchone()
    return bool(row) and row[0] == ",".join(sorted(tags))


def record_mailchimp_sync(mp_member_id: int, email: str, tags: list[str]):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO mailchimp_sync (mp_member_id, email, tags, synced_at) VALUES (?, ?, ?, ?)",
            (mp_member_id, email, ",".join(sorted(tags)), datetime.utcnow().isoformat()),
        )
        conn.commit()


# ── Jersey forms (/send-jersey-form) ─────────────────────────────────────────

def create_jersey_form(message_id: str, discord_id: str, email: str, sent_by: str, address: str = ""):
    """One giveaway jersey. `address` is the one-line prefill for the modal,
    stored because a modal must open within Discord's 3-second window."""
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO jersey_forms (message_id, discord_id, email, sent_by, sent_at, address) VALUES (?, ?, ?, ?, ?, ?)",
            (message_id, discord_id, email, sent_by, datetime.utcnow().isoformat(), address),
        )
        conn.commit()


def get_jersey_form(message_id: str) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM jersey_forms WHERE message_id = ?", (message_id,)).fetchone()
    return dict(row) if row else None


def set_jersey_pick(message_id: str, field: str, value: str):
    if field not in ("jersey_color", "shirt_size"):
        raise ValueError(field)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(f"UPDATE jersey_forms SET {field} = ? WHERE message_id = ?", (value, message_id))
        conn.commit()


def complete_jersey_form(message_id: str, address: str, claim_id: int | None):
    """Mark submitted, keeping what they typed as the prefill for any edit."""
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "UPDATE jersey_forms SET completed_at = ?, address = ?, claim_id = COALESCE(?, claim_id) WHERE message_id = ?",
            (datetime.utcnow().isoformat(), address, claim_id, message_id),
        )
        conn.commit()


# ── Sponsor watch ─────────────────────────────────────────────────────────────

def sponsor_notices() -> set[tuple[int, str]]:
    with sqlite3.connect(DB_PATH) as conn:
        return {(r[0], r[1]) for r in conn.execute("SELECT sub_id, kind FROM sponsor_notices")}


def record_sponsor_notice(sub_id: int, kind: str, seeded: bool = False):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("INSERT OR IGNORE INTO sponsor_notices (sub_id, kind, seeded) VALUES (?, ?, ?)",
                     (sub_id, kind, 1 if seeded else 0))
        conn.commit()


def forget_sponsor_notice(sub_id: int, kind: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("DELETE FROM sponsor_notices WHERE sub_id = ? AND kind = ?", (sub_id, kind))
        conn.commit()


# ── Game-day channels ─────────────────────────────────────────────────────────
# One row per BYU game the bot has acted on, keyed by ESPN event id. Close only
# ever deletes a channel listed here, so a hand-made channel can never be
# deleted by the scheduler. (The older gameday_channels table from the Sep 2026
# version stays on the volume as a record; this one replaces it.)

def _init_gameday_games(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS gameday_games (
            event_id     TEXT PRIMARY KEY,
            sport        TEXT,
            opponent     TEXT,
            kickoff      TEXT,      -- ISO UTC
            channel_id   TEXT,      -- NULL until opened (or for a dry run)
            opened_at    TEXT,
            ended_at     TEXT,      -- when ESPN first reported it final (or the fallback)
            close_at     TEXT,      -- ISO UTC; set once ended_at is known
            closed_at    TEXT,
            dry_run_note TEXT       -- 'open' / 'close' once a dry-run notice was posted
        )
    """)


def gameday_get(event_id: str) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        _init_gameday_games(conn)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM gameday_games WHERE event_id = ?", (event_id,)).fetchone()
    return dict(row) if row else None


def gameday_upsert(event_id: str, **fields):
    with sqlite3.connect(DB_PATH) as conn:
        _init_gameday_games(conn)
        conn.execute("INSERT OR IGNORE INTO gameday_games (event_id) VALUES (?)", (event_id,))
        if fields:
            cols = ", ".join(f"{k} = ?" for k in fields)
            conn.execute(f"UPDATE gameday_games SET {cols} WHERE event_id = ?", (*fields.values(), event_id))
        conn.commit()


def gameday_open_rows() -> list[dict]:
    """Channels the bot opened that it hasn't closed yet."""
    with sqlite3.connect(DB_PATH) as conn:
        _init_gameday_games(conn)
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT * FROM gameday_games WHERE channel_id IS NOT NULL AND closed_at IS NULL ORDER BY kickoff"
        ).fetchall()
    return [dict(r) for r in rows]


def gameday_row_by_channel(channel_id: str) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        _init_gameday_games(conn)
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            "SELECT * FROM gameday_games WHERE channel_id = ? AND closed_at IS NULL", (str(channel_id),)
        ).fetchone()
    return dict(row) if row else None


def gameday_reset(event_id: str) -> bool:
    """Forget a game so the scheduler opens it again. Refuses while its channel is open."""
    with sqlite3.connect(DB_PATH) as conn:
        _init_gameday_games(conn)
        cur = conn.execute(
            "DELETE FROM gameday_games WHERE event_id = ? AND (channel_id IS NULL OR closed_at IS NOT NULL)",
            (event_id,))
        conn.commit()
        return cur.rowcount > 0


# ── AutoMod strikes (game-day timeout ladder) ────────────────────────────────
# One row per automatic timeout. A mod lifting it voids the strike, so a
# wrong call doesn't push the member up the ladder.

def _init_automod_strikes(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS automod_strikes (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id   TEXT,
            flag_id   INTEGER,
            minutes   INTEGER,
            at        TEXT,      -- ISO UTC
            voided_at TEXT
        )
    """)
    # Football and basketball keep separate ladders (Eric, Nov 29 2026). Rows from before the column are football.
    if "sport" not in [r[1] for r in conn.execute("PRAGMA table_info(automod_strikes)")]:
        conn.execute("ALTER TABLE automod_strikes ADD COLUMN sport TEXT NOT NULL DEFAULT 'football'")


def gameday_sport_of(channel_id) -> str | None:
    """'football' / 'basketball' if this is a game-day channel the bot opened, else None."""
    with sqlite3.connect(DB_PATH) as conn:
        _init_gameday_games(conn)
        row = conn.execute("SELECT sport FROM gameday_games WHERE channel_id = ?", (str(channel_id),)).fetchone()
    return row[0] if row else None


# Everyone's strikes were cleared at this moment (Eric, Nov 28 2026). Older rows
# stay in the table for history but no longer count.
STRIKES_RESET_AT = "2026-11-28T21:40:36"


def _strikes_since(conn, days: float, sport: str) -> str:
    """Strikes count from the latest of: `days` ago, the reset above, and the
    newest game-day channel opening for this sport (every game starts with a clean slate)."""
    since = [(datetime.utcnow() - timedelta(days=days)).isoformat(), STRIKES_RESET_AT]
    try:
        opened = conn.execute("SELECT MAX(opened_at) FROM gameday_games WHERE sport = ?", (sport,)).fetchone()[0]
    except sqlite3.OperationalError:   # table not created yet
        opened = None
    if opened:
        # Same naive-UTC shape as automod_strikes.at, so text comparison is safe.
        since.append(datetime.fromisoformat(opened.replace("Z", "+00:00")).replace(tzinfo=None).isoformat())
    return max(since)


def count_strikes(user_id: str, days: float, sport: str) -> int:
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_strikes(conn)
        since = _strikes_since(conn, days, sport)
        return conn.execute(
            "SELECT COUNT(*) FROM automod_strikes WHERE user_id = ? AND at >= ? AND voided_at IS NULL AND sport = ?",
            (user_id, since, sport)).fetchone()[0]


def count_strikes_of(user_id: str, days: float, minutes: int, sport: str) -> int:
    """Active (non-voided) strikes of exactly this length in the window."""
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_strikes(conn)
        since = _strikes_since(conn, days, sport)
        return conn.execute(
            "SELECT COUNT(*) FROM automod_strikes WHERE user_id = ? AND at >= ? AND voided_at IS NULL AND minutes = ? AND sport = ?",
            (user_id, since, minutes, sport)).fetchone()[0]


def add_strike(user_id: str, flag_id: int, minutes: int, sport: str):
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_strikes(conn)
        conn.execute("INSERT INTO automod_strikes (user_id, flag_id, minutes, at, sport) VALUES (?, ?, ?, ?, ?)",
                     (user_id, flag_id, minutes, datetime.utcnow().isoformat(), sport))
        conn.commit()


def void_strike(flag_id: int) -> dict | None:
    """Void the strike tied to this flag. Returns it (user_id, minutes) or None."""
    with sqlite3.connect(DB_PATH) as conn:
        _init_automod_strikes(conn)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM automod_strikes WHERE flag_id = ? AND voided_at IS NULL",
                           (flag_id,)).fetchone()
        if not row:
            return None
        conn.execute("UPDATE automod_strikes SET voided_at = ? WHERE id = ?",
                     (datetime.utcnow().isoformat(), row["id"]))
        conn.commit()
        return dict(row)


# --- Football 101 weekly breakdown (Monday #general post) -------------------
# One row per ISO week that got a post, so a restart or retry can never post twice
# in the same week, and the next concept is simply the lowest approved queue week
# not in this table.

def _init_f101_weekly(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS f101_weekly (
            iso_week    TEXT PRIMARY KEY,   -- e.g. '2026-W47'
            queue_week  INTEGER NOT NULL,   -- week number in f101_weekly.json
            concept_id  TEXT NOT NULL,
            message_id  TEXT,               -- NULL for a dry run
            posted_at   TEXT NOT NULL
        )
    """)


def f101_weekly_posted(iso_week: str) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        _init_f101_weekly(conn)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM f101_weekly WHERE iso_week = ?", (iso_week,)).fetchone()
    return dict(row) if row else None


def f101_weekly_used() -> set[int]:
    with sqlite3.connect(DB_PATH) as conn:
        _init_f101_weekly(conn)
        return {r[0] for r in conn.execute("SELECT queue_week FROM f101_weekly WHERE message_id IS NOT NULL")}


def f101_weekly_record(iso_week: str, queue_week: int, concept_id: str, message_id: str | None):
    with sqlite3.connect(DB_PATH) as conn:
        _init_f101_weekly(conn)
        conn.execute(
            "INSERT OR REPLACE INTO f101_weekly (iso_week, queue_week, concept_id, message_id, posted_at) VALUES (?, ?, ?, ?, ?)",
            (iso_week, queue_week, concept_id, message_id, datetime.now(timezone.utc).isoformat()),
        )


# ── Sponsor spotlight pins (pinned 24h, unpinned by sponsor_unpin_task) ──────

def _init_sponsor_pins(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS sponsor_pins (
            message_id TEXT PRIMARY KEY,
            channel_id TEXT,
            sponsor    TEXT,
            unpin_at   TEXT,      -- ISO UTC
            done_at    TEXT
        )
    """)


def add_sponsor_pin(message_id: str, channel_id: str, sponsor: str, unpin_at: datetime):
    with sqlite3.connect(DB_PATH) as conn:
        _init_sponsor_pins(conn)
        conn.execute("INSERT OR REPLACE INTO sponsor_pins (message_id, channel_id, sponsor, unpin_at) VALUES (?, ?, ?, ?)",
                     (message_id, channel_id, sponsor, unpin_at.isoformat()))
        conn.commit()


def due_sponsor_pins(now: datetime) -> list[dict]:
    with sqlite3.connect(DB_PATH) as conn:
        _init_sponsor_pins(conn)
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(
            "SELECT * FROM sponsor_pins WHERE done_at IS NULL AND unpin_at <= ?", (now.isoformat(),)).fetchall()]


def finish_sponsor_pin(message_id: str):
    with sqlite3.connect(DB_PATH) as conn:
        _init_sponsor_pins(conn)
        conn.execute("UPDATE sponsor_pins SET done_at = ? WHERE message_id = ?", (datetime.utcnow().isoformat(), message_id))
        conn.commit()


# ── Support tickets (Ticket Tool channels the assistant watches) ─────────────

def _init_support_tickets(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS support_tickets (
            channel_id   TEXT PRIMARY KEY,
            name         TEXT,
            opener_id    TEXT,
            opened_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            bot_replies  INTEGER DEFAULT 0,
            staff_joined INTEGER DEFAULT 0,
            handed_off   INTEGER DEFAULT 0,
            cost         REAL DEFAULT 0
        )
    """)
    try:
        conn.execute("ALTER TABLE support_tickets ADD COLUMN greeted INTEGER DEFAULT 0")
    except sqlite3.OperationalError:
        pass  # already there


def ticket_get(channel_id) -> dict | None:
    with sqlite3.connect(DB_PATH) as conn:
        _init_support_tickets(conn)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM support_tickets WHERE channel_id = ?", (str(channel_id),)).fetchone()
        return dict(row) if row else None


def ticket_open(channel_id, name: str, opener_id=None):
    """Create the row if missing; fill opener_id once known (never overwrite it)."""
    with sqlite3.connect(DB_PATH) as conn:
        _init_support_tickets(conn)
        conn.execute("INSERT OR IGNORE INTO support_tickets (channel_id, name) VALUES (?, ?)", (str(channel_id), name))
        if opener_id:
            conn.execute("UPDATE support_tickets SET opener_id = ? WHERE channel_id = ? AND opener_id IS NULL",
                         (str(opener_id), str(channel_id)))
        conn.commit()


def ticket_update(channel_id, **fields):
    allowed = {"bot_replies", "staff_joined", "handed_off", "greeted"}
    sets = {k: v for k, v in fields.items() if k in allowed}
    with sqlite3.connect(DB_PATH) as conn:
        _init_support_tickets(conn)
        for k, v in sets.items():
            conn.execute(f"UPDATE support_tickets SET {k} = ? WHERE channel_id = ?", (v, str(channel_id)))
        if "add_cost" in fields:
            conn.execute("UPDATE support_tickets SET cost = cost + ? WHERE channel_id = ?",
                         (float(fields["add_cost"]), str(channel_id)))
        conn.commit()


def _init_ticket_usage(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ticket_usage (
            day       TEXT,
            opener_id TEXT,
            calls     INTEGER DEFAULT 0,
            cost      REAL DEFAULT 0,
            PRIMARY KEY (day, opener_id)
        )
    """)


def ticket_record_usage(opener_id, cost: float) -> float:
    """Record one assistant call for this member; return month-to-date assistant spend (UTC)."""
    now = datetime.utcnow()
    with sqlite3.connect(DB_PATH) as conn:
        _init_ticket_usage(conn)
        conn.execute(
            "INSERT INTO ticket_usage (day, opener_id, calls, cost) VALUES (?, ?, 1, ?) "
            "ON CONFLICT(day, opener_id) DO UPDATE SET calls = calls + 1, cost = cost + excluded.cost",
            (now.strftime("%Y-%m-%d"), str(opener_id), float(cost)),
        )
        conn.commit()
        return conn.execute("SELECT COALESCE(SUM(cost), 0) FROM ticket_usage WHERE day LIKE ?",
                            (now.strftime("%Y-%m") + "%",)).fetchone()[0]


def ticket_member_calls_today(opener_id) -> int:
    with sqlite3.connect(DB_PATH) as conn:
        _init_ticket_usage(conn)
        r = conn.execute("SELECT calls FROM ticket_usage WHERE day = ? AND opener_id = ?",
                         (datetime.utcnow().strftime("%Y-%m-%d"), str(opener_id))).fetchone()
        return r[0] if r else 0


def ticket_month_cost() -> float:
    with sqlite3.connect(DB_PATH) as conn:
        _init_ticket_usage(conn)
        return conn.execute("SELECT COALESCE(SUM(cost), 0) FROM ticket_usage WHERE day LIKE ?",
                            (datetime.utcnow().strftime("%Y-%m") + "%",)).fetchone()[0]
