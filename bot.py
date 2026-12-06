"""
CougConnect Discord Membership Bot
-----------------------------------
- Verifies Discord users against MemberPress subscriptions
- Assigns roles: Gold, Silver, Insider, Unsubscribed
- Exposes an aiohttp web server for:
    GET  /verify-page  — serves the verification form to members
    POST /verify-page  — processes email submission, assigns role
    POST /webhook      — MemberPress subscription status webhooks
"""

import asyncio
import base64
import collections
from collections import Counter
import hashlib
import hmac
import html
import io
import json
import logging
import os
import re
import secrets
import sqlite3
import sys
import datetime
from datetime import datetime as dt, timezone
from urllib.parse import urlencode

import aiohttp
import aiohttp.web as web
import discord
from discord import app_commands
from discord.ext import commands, tasks
from dotenv import load_dotenv

import aggregator
import automod
import database as db
import gameday
import mailchimp
import memberpress as mp
import support_tickets as tickets
import ses_mail
import s3_backup
import sponsor_watch
import wp_link

load_dotenv()

# stdout so Railway doesn't tag every INFO line as an error (stderr = error there)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
log = logging.getLogger("cougconnect")

# ── Config ─────────────────────────────────────────────────────────────────────

TOKEN = os.getenv("DISCORD_BOT_TOKEN")
GUILD_ID = int(os.getenv("DISCORD_GUILD_ID", "0"))
# Sponsor spotlight days (weekday -> slot within the week): Monday, Thursday.
SPONSOR_SPOTLIGHT_DAYS = {0: 0, 3: 1}
# Date overrides for the spotlight rotation ("YYYY-MM-DD": sponsor name), e.g. to move a sponsor up for a
# promotion and swap the displaced one into its slot (Eric, Nov 22 2026: EverScent -> Thanksgiving).
SPONSOR_OVERRIDES_PATH = os.path.join(os.path.dirname(__file__), "spotlight_overrides.json")
SPONSOR_PIN_HOURS = float(os.getenv("SPONSOR_PIN_HOURS", "24"))   # 0 = don't pin
VERIFY_CHANNEL_ID = int(os.getenv("DISCORD_VERIFY_CHANNEL_ID", "0"))
UNSUBSCRIBED_CHANNEL_ID = int(os.getenv("DISCORD_UNSUBSCRIBED_CHANNEL_ID", "1360788474374000700"))
ADMIN_LOG_CHANNEL_ID = int(os.getenv("DISCORD_ADMIN_LOG_CHANNEL_ID", "1493610618094227577"))
PORT = int(os.getenv("PORT", "8080"))
BOT_PUBLIC_URL = os.getenv("BOT_PUBLIC_URL", "http://localhost:8080")
MP_WEBHOOK_SECRET = os.getenv("MEMBERPRESS_WEBHOOK_SECRET", "")
BOT_VERIFY_SECRET = os.getenv("BOT_VERIFY_SECRET", "")
# Account-page "Connect Discord": the site mints a token signed with
# BOT_VERIFY_SECRET (Shirt Batches → Settings → Connect secret), /connect
# validates it and runs Discord OAuth (identify + guilds.join). The client
# secret comes from the Developer Portal for the bot application.
DISCORD_CLIENT_ID = os.getenv("DISCORD_CLIENT_ID", "1489119085961809981")
DISCORD_CLIENT_SECRET = os.getenv("DISCORD_CLIENT_SECRET", "")
CONNECT_REDIRECT_PATH = "/connect/callback"
# Random path segment authenticating webhooks (MemberPress can't sign reliably).
# When set, webhooks POST to /webhook/<token>; bare /webhook stays active for the
# transition unless DISABLE_LEGACY_WEBHOOK=1.
WEBHOOK_URL_TOKEN = os.getenv("WEBHOOK_URL_TOKEN", "")
DISABLE_LEGACY_WEBHOOK = os.getenv("DISABLE_LEGACY_WEBHOOK", "") == "1"

# Admin report emails (nightly DB backup + unverified-subscriber report), sent
# through Amazon SES (ses_mail.py). From address must be on cougconnect.com.
REPORT_EMAIL_FROM = os.getenv("REPORT_EMAIL_FROM", "admin@cougconnect.com")
REPORT_EMAIL_TO = os.getenv("REPORT_EMAIL_TO", "eric@serdarconsulting.com")
# Off by default (Eric, Dec 6 2026): the admin log already carries the unverified list,
# and daily backups go to S3. Set either to "1" on Railway to bring the email back.
EMAIL_UNVERIFIED_REPORT = os.getenv("EMAIL_UNVERIFIED_REPORT", "0") == "1"
EMAIL_WEEKLY_BACKUP = os.getenv("EMAIL_WEEKLY_BACKUP", "0") == "1"

ROLE_IDS = {
    "gold":         int(os.getenv("DISCORD_ROLE_GOLD_ID", "0")),
    "silver":       int(os.getenv("DISCORD_ROLE_SILVER_ID", "0")),
    "royal":        int(os.getenv("DISCORD_ROLE_ROYAL_ID", "0")),
    "insider":      int(os.getenv("DISCORD_ROLE_INSIDER_ID", "0")),
    "unsubscribed": int(os.getenv("DISCORD_ROLE_UNSUBSCRIBED_ID", "0")),
}

# Every paying tier. Royal ($20/mo) carries no perks above Insider but is its own
# role and label. Written once here rather than inline so a future tier can never
# be half-added — a missed call site would silently cost members their profile
# strip, welcome DM or milestone credit.
PAID_TIERS = ("gold", "silver", "royal", "insider")

GENERAL_CHANNEL_ID = int(os.getenv("DISCORD_GENERAL_CHANNEL_ID", "1050165331894751314"))

# #byu-news content aggregator. Unset (0) leaves the task idling with a single
# admin-log heads-up, so the code can deploy before the channel exists.
NEWS_CHANNEL_ID = int(os.getenv("DISCORD_NEWS_CHANNEL_ID", "0"))

# Membership milestones post here. Falls back to general so an unset value can
# never silence the feature outright.
MILESTONE_CHANNEL_ID = int(os.getenv("DISCORD_MILESTONE_CHANNEL_ID", "0")) or GENERAL_CHANNEL_ID

# Feature switches read from Railway env vars, so a behaviour flips without a redeploy.
def _flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in ("1", "true", "yes", "on")


# Mods/admins react with this emoji to flag a message: it's logged to the mod
# log channel + DB, then deleted. Only members with Manage Messages can trigger it.
FLAG_EMOJI = os.getenv("FLAG_EMOJI", "🚩")
MOD_LOG_CHANNEL_ID = int(os.getenv("DISCORD_MOD_LOG_CHANNEL_ID", "1189800941793333389"))  # #admin-moderators
# Every bot FLAG (🚩 member flags, AutoMod review cards, mood monitor, AutoMod weekly
# digest) goes to its own admin+mod-only channel so #admin-moderators stays readable.
# Unset -> falls back to #admin-moderators, so nothing is lost before it's configured.
FLAG_LOG_CHANNEL_ID = int(os.getenv("DISCORD_FLAG_LOG_CHANNEL_ID", "0")) or MOD_LOG_CHANNEL_ID

FAQ_PATH = os.path.join(os.path.dirname(__file__), "faq.json")
SPONSORS_PATH = os.path.join(os.path.dirname(__file__), "sponsors.json")
# Football 101 weekly breakdown: one diagram + breakdown every Monday in #general.
# Only queue entries with status "approved" are ever posted (Eric signs off on copy).
F101_WEEKLY_PATH = os.path.join(os.path.dirname(__file__), "f101_weekly.json")
F101_WEEKLY_CHANNEL_ID = int(os.getenv("DISCORD_F101_WEEKLY_CHANNEL_ID", "0")) or GENERAL_CHANNEL_ID
F101_WEEKLY_DRY_RUN = os.getenv("F101_WEEKLY_DRY_RUN", "0") == "1"   # log to admin log instead of posting
F101_WEEKLY_WINDOW_UTC = (15, 18)   # Monday 15:00-18:00 UTC (8am MST / 9am MDT start); retries inside the window only
APARTMENTS_PATH = os.path.join(os.path.dirname(__file__), "apartments.json")

# Maps MemberPress apartment dropdown slug → {label, role_name, role_id}.
# Grants a complex-specific Discord role on top of the tier role. Loaded at import.
def _load_apartments() -> dict:
    try:
        with open(APARTMENTS_PATH) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}

# Big signup days produce big anniversary days exactly a year later, and those
# members have all genuinely earned the shoutout — so a large batch is never a
# reason to hold the run back. This only decides when the admin log gets a
# heads-up, so an unexpected flood is still visible rather than silent.
MILESTONE_BATCH_NOTICE = int(os.getenv("MILESTONE_BATCH_NOTICE", "25"))

# Let the nightly tier sync act on members linked only in WordPress (the
# ExpressTech plugin), not just those in member_links. Off by default: their
# first sync can move many roles at once, so preview with /tier-sync-preview
# before turning it on.
TIER_SYNC_INCLUDE_WP_LINKED = os.getenv("TIER_SYNC_INCLUDE_WP_LINKED", "").strip().lower() in ("1", "true", "yes", "on")

# Sponsor watch (sponsor_watch.py): alerts to the admin log + report email are
# always on. SPONSOR_INTAKE_EMAIL=1 also emails each new sponsor the intake form.
SPONSOR_INTAKE_EMAIL = os.getenv("SPONSOR_INTAKE_EMAIL", "").strip().lower() in ("1", "true", "yes", "on")

UPGRADE_NUDGE_DAYS = 152  # ~5 months as a member before the Insider upgrade nudge
UPGRADE_NUDGE_DAILY_CAP = 50  # spread large cohorts over multiple days
WINBACK_DAYS = 30

# ── Onboarding (new-member journey) ───────────────────────────────────────────
# Copy targets (URLs, channel IDs, per-tier channel lists, ping roles) live in
# onboarding.json so wording and links change without a code edit. Every
# behaviour below ships OFF and is flipped per flag on Railway — no redeploy.
ONBOARDING_PATH = os.path.join(os.path.dirname(__file__), "onboarding.json")



ONBOARDING_JOIN_DM = _flag("ONBOARDING_JOIN_DM")   # DM the 3 steps when someone joins the guild
ONBOARDING_DRIP = _flag("ONBOARDING_DRIP")         # day-1/3 unverified nudges + day-7/30 check-ins
# Appends what a milestone earns to the existing shoutout. Ships off: the
# reward only reads well once the codes are actually going out. Never a second
# post and never a DM — the credit email already tells them directly.
MILESTONE_SHOW_REWARD = _flag("MILESTONE_SHOW_REWARD")
# Two months in the Silver channel, earned at three years. A separate role
# rather than the Silver Subscriber one: these members are guests, the channel
# should be able to tell, and assign_role() must not strip it as a tier role.
SILVER_ACCESS_ROLE_ID = int(os.getenv("DISCORD_ROLE_SILVER_ACCESS_ID", "0"))
# Same idea one tier up: a month in the Gold Lounge, earned by Silver members at
# years three and four on the loyalty clock. Its own role ("Gold Lounge", not
# hoisted), never the Gold Subscriber tier role.
GOLD_LOUNGE_ROLE_ID = int(os.getenv("DISCORD_ROLE_GOLD_LOUNGE_ID", "1552902180405772308"))
# Platinum ($500/mo, MemberPress 35396) resolves as Gold everywhere (MEMBERPRESS_TIER_GOLD_IDS includes it),
# so it gets the Gold role and every Gold/Silver channel. On top of that, platinum_role_task keeps this
# cosmetic+access role (gradient, 💎, above Gold, mirrors Gold's channel overwrites) in step with WordPress.
PLATINUM_ROLE_ID = int(os.getenv("DISCORD_ROLE_PLATINUM_ID", "0"))
ONBOARDING_DRY_RUN = _flag("ONBOARDING_DRY_RUN")   # log/admin-log "would DM …" and send nothing
ONBOARDING_DM_DAILY_CAP = int(os.getenv("ONBOARDING_DM_DAILY_CAP", "50"))
UNVERIFIED_NUDGE_HOURS = (24, 72)   # hours after joining without verifying → nudge 1, nudge 2
CHECKIN_DAYS = (7, 30)              # days after verifying → check-in DMs


def _load_onboarding() -> dict:
    try:
        with open(ONBOARDING_PATH) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


ONBOARDING = _load_onboarding()


def ob_url(key: str) -> str:
    return ONBOARDING.get("urls", {}).get(key, "https://cougconnect.com")


def ob_channel_id(key: str) -> int:
    return int(ONBOARDING.get("channels", {}).get(key, 0) or 0)


def ob_channel(key: str) -> str:
    """Clickable channel mention, falling back to a plain #name if unconfigured."""
    cid = ob_channel_id(key)
    return f"<#{cid}>" if cid else f"#{key}"


def ob_channel_link(key: str) -> str:
    cid = ob_channel_id(key)
    return f"https://discord.com/channels/{GUILD_ID}/{cid}" if cid else ob_url("invite")


def ob_chan_md(key: str) -> str:
    """Channel as a masked link — for DMs and embeds.

    In a DM, a <#id> mention renders as a bulky "Server › #channel" chip, so a
    list of them turns into a wall of badges. A masked link reads like a plain
    channel name and still opens the channel. Falls back to the bare key when
    the channel isn't cached yet (cold start).
    """
    cid = ob_channel_id(key)
    if not cid:
        return f"#{key}"
    ch = bot.get_channel(cid)
    name = ch.name if ch else key.replace("_", "-")
    return f"[#{name}]({ob_channel_link(key)})"


def ping_roles_link() -> str:
    """Discord's Channels & Roles tab, where members pick their ping roles."""
    return f"https://discord.com/channels/{GUILD_ID}/customize-community"


def _load_json(path: str) -> list[dict]:
    try:
        with open(path) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return []


def load_faq() -> list[dict]:
    return _load_json(FAQ_PATH)


APARTMENTS = _load_apartments()

MILESTONES_PATH = os.path.join(os.path.dirname(__file__), "milestones.json")

# [{years, role_name, role_id}] — the tenure roles, highest earned one held.
MILESTONES = sorted(_load_json(MILESTONES_PATH), key=lambda m: int(m.get("years", 0)))


# ── Bot class ──────────────────────────────────────────────────────────────────

class CougConnectBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.members = True
        # Needed to read the content of flagged messages before deleting them.
        # Must also be enabled under Privileged Gateway Intents in the dev portal.
        intents.message_content = True
        # Slash-commands only; when_mentioned avoids needing a command prefix
        super().__init__(command_prefix=commands.when_mentioned, intents=intents)
        self._web_runner: web.AppRunner | None = None
        # Task Board watchdog state (consecutive failures / outage already announced)
        self._taskboard_fails = 0
        self._taskboard_alerted = False

    async def setup_hook(self):
        db.init_db()
        mp.load_tier_ids()
        self.add_view(VerifyView())
        self.add_view(ReSyncView())
        self.add_view(FlagReasonView())
        self.add_view(AutoModRemovedView())
        self.add_view(AutoModReviewView())
        self.add_view(AutoModShadowView())
        self.add_view(AutoModTimeoutView())
        self.add_view(JerseyFormView())
        self.add_view(TicketLinkView())
        await self.tree.sync()
        log.info("Slash commands synced.")
        self.cleanup_tokens_task.start()
        if PLATINUM_ROLE_ID:
            self.platinum_role_task.start()
        self.sync_all_members_task.start()
        self.daily_report_task.start()
        self.backup_db_task.start()
        self.expiry_notice_task.start()
        self.winback_task.start()
        self.milestone_task.start()
        self.upgrade_nudge_task.start()
        self.sponsor_spotlight_task.start()
        self.sponsor_unpin_task.start()
        self.f101_weekly_task.start()
        self.weekly_digest_task.start()
        self.news_task.start()
        self.onboarding_drip_task.start()
        self.sponsor_watch_task.start()
        self.mood_slowmode_restore_task.start()
        self.taskboard_watchdog_task.start()
        self.automod_digest_task.start()
        self.automod_expire_task.start()
        # Game-day channels opened before a restart are still open: put them
        # back on AutoMod's watch list, then resume the schedule loop.
        # GAMEDAY_RESET_EVENTS: ESPN event ids to forget (e.g. a channel closed by
        # hand before the game) so they open again on schedule. Never touches an open channel.
        for eid in filter(None, (x.strip() for x in os.getenv("GAMEDAY_RESET_EVENTS", "").split(","))):
            log.info(f"gameday: reset event {eid}: {'done' if db.gameday_reset(eid) else 'nothing to reset'}")
        for row in db.gameday_open_rows():
            automod.CHANNEL_IDS.add(int(row["channel_id"]))
            GAMEDAY_CHANNEL_IDS.add(int(row["channel_id"]))
        self.gameday_task.start()

    async def on_ready(self):
        log.info(f"Logged in as {self.user} (ID: {self.user.id})")
        await self._post_verify_embed()
        await self._post_unsubscribed_embed()
        await post_admin_log("✅ CougConnect bot online and ready.")

    async def _upsert_button_embed(self, channel_id: int, embed: discord.Embed, view: discord.ui.View, what: str):
        """Keep one button embed per channel across restarts — quietly.

        Editing the existing message in place produces no new message, so no
        unread badge and no push notification for anyone; a fresh send (first
        run, or the old one was deleted) goes out silent (SUPPRESS_NOTIFICATIONS).
        """
        channel = self.get_channel(channel_id)
        if not channel:
            return
        existing = None
        try:
            async for msg in channel.history(limit=20):
                if msg.author == self.user and msg.components:
                    existing = msg
                    break
        except discord.Forbidden:
            log.warning(f"No Read Message History permission in {what} channel {channel_id} — sending fresh")
        if existing:
            try:
                await existing.edit(embed=embed, view=view)
                return
            except discord.HTTPException as e:
                log.warning(f"Could not edit the {what} embed ({e}); sending a fresh one silently")
        await channel.send(embed=embed, view=view, silent=True)

    async def _post_verify_embed(self):
        embed = discord.Embed(
            title="🔐 Verify Your CougConnect Membership",
            description=(
                "Click the button below to link your CougConnect subscription to Discord.\n\n"
                "Use the **email you subscribed with** — your role is assigned automatically "
                "based on your membership tier, and you'll get a DM with a channel guide once you're in.\n\n"
                "**Already verified and just upgraded or renewed?** Your role updates on its own within a few "
                "minutes. If it hasn't, press **Verify Membership** again and it refreshes right away."
            ),
            color=discord.Color.blue(),
        )
        embed.set_footer(text="CougConnect — Insider BYU Athletics Coverage")
        await self._upsert_button_embed(VERIFY_CHANNEL_ID, embed, VerifyView(), "verify")

    async def _post_unsubscribed_embed(self):
        embed = discord.Embed(
            title="🔄 Reactivate Your CougConnect Membership",
            description=(
                "If you've renewed or upgraded your membership, click **Re-sync My Role** "
                "and your Discord role will be updated automatically.\n\n"
                "Not yet a member? Click **Upgrade Membership** to subscribe."
            ),
            color=discord.Color.blue(),
        )
        embed.set_footer(text="CougConnect — Insider BYU Athletics Coverage")
        await self._upsert_button_embed(UNSUBSCRIBED_CHANNEL_ID, embed, ReSyncView(), "unsubscribed")

    @tasks.loop(minutes=5)
    async def platinum_role_task(self):
        """Give the Platinum role to everyone holding Platinum in WordPress, and take it from anyone who doesn't.
        Feed failure = do nothing (never strip on an unknown)."""
        guild = self.get_guild(GUILD_ID)
        role = guild.get_role(PLATINUM_ROLE_ID) if guild else None
        if not role:
            return
        want = await wp_link.platinum_members()
        if want is None:
            return
        want = {int(x) for x in want if str(x).isdigit()}
        changes = []
        for uid in want:
            m = guild.get_member(uid)
            if m is None:
                try:
                    m = await guild.fetch_member(uid)
                except (discord.NotFound, discord.HTTPException):
                    continue
            if role not in m.roles:
                await m.add_roles(role, reason="Platinum member (WordPress)")
                changes.append(f"➕ {m.mention}")
        for m in list(role.members):
            if m.id not in want:
                await m.remove_roles(role, reason="No longer Platinum (WordPress)")
                changes.append(f"➖ {m.mention}")
        if changes:
            log.info(f"platinum role sync: {len(changes)} change(s)")
            await post_admin_log("💎 **Platinum role sync:** " + ", ".join(changes))

    @platinum_role_task.before_loop
    async def _platinum_wait(self):
        await self.wait_until_ready()

    @tasks.loop(hours=1)
    async def cleanup_tokens_task(self):
        db.cleanup_expired_tokens()

    @tasks.loop(minutes=5)
    async def taskboard_watchdog_task(self):
        """Uptime watchdog for the Player Task Board (separate Railway service).
        Alerts #admin-moderators after 3 straight failed checks (~15 min down)
        and posts a recovery note — one alert per outage, no spam."""
        url = os.getenv("TASKBOARD_HEALTH_URL", "https://api.cougconnect.com/healthz")
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
                async with session.get(url) as resp:
                    ok = resp.status == 200
        except Exception:
            ok = False
        if ok:
            if self._taskboard_alerted:
                ch = self.get_channel(MOD_LOG_CHANNEL_ID)
                if ch:
                    await ch.send("✅ **Task Board is back up** — api.cougconnect.com is answering again.")
            self._taskboard_fails = 0
            self._taskboard_alerted = False
            return
        self._taskboard_fails += 1
        log.warning(f"Task Board health check failed ({self._taskboard_fails} in a row)")
        if self._taskboard_fails >= 3 and not self._taskboard_alerted:
            self._taskboard_alerted = True
            ch = self.get_channel(MOD_LOG_CHANNEL_ID)
            if ch:
                await ch.send(
                    "🚨 **Task Board is DOWN** — `api.cougconnect.com/healthz` has failed 3 checks in a row (~15 min). "
                    "Athletes can't load gigs. Check the `cougconnect-task-board` service on Railway."
                )

    @taskboard_watchdog_task.before_loop
    async def before_taskboard_watchdog(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=10, minute=0, tzinfo=datetime.timezone.utc))  # 3am MST (UTC-7)
    async def sync_all_members_task(self):
        members, adopted = await _tier_sync_records()
        if not members:
            return
        if adopted:
            log.info(f"Tier sync: {adopted} member(s) linked in WordPress only, not in member_links — including them")
        elif not TIER_SYNC_INCLUDE_WP_LINKED:
            log.info("Tier sync: WordPress-only members excluded (TIER_SYNC_INCLUDE_WP_LINKED not set)")
        log.info(f"Starting periodic sync for {len(members)} linked members ({adopted} WordPress-only)...")
        changed = await sync_members(members, reason="auto-sync", delay_between=5)
        log.info(f"Periodic sync complete. {changed} role(s) updated out of {len(members)} members.")

    @sync_all_members_task.before_loop
    async def before_sync(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=3, minute=0, tzinfo=datetime.timezone.utc))  # 8pm MST (UTC-7)
    async def daily_report_task(self):
        changes = db.get_tier_changes_since(hours=24)

        reactivations  = [c for c in changes if c["new_tier"] != "unsubscribed" and c["old_tier"] == "unsubscribed" and "webhook" in c.get("reason", "")]
        cancellations  = [c for c in changes if c["new_tier"] == "unsubscribed" and "webhook" in c.get("reason", "")]
        skipped        = [c for c in changes if "skipping downgrade" in c.get("reason", "") or c.get("reason","") == "skipped"]
        new_links      = [c for c in changes if c["old_tier"] in ("none", None) and c["new_tier"] != "unsubscribed"]
        resync         = [c for c in changes if c.get("reason") == "resync-button"]

        needs_attention = skipped  # add more conditions here as needed

        lines = ["**📊 CougConnect Daily Report**"]

        if not changes:
            lines.append("✅ All clear — no tier changes in the last 24 hours.")
        else:
            lines.append(f"✅ **{len(reactivations)}** reactivation(s)  |  ❌ **{len(cancellations)}** cancellation(s)  |  🔗 **{len(new_links)}** new verification(s)  |  🔄 **{len(resync)}** resync(s)")

            if reactivations:
                lines.append("\n**Reactivated:**")
                for c in reactivations:
                    lines.append(f"• <@{c['discord_id']}> (`{c['mp_email']}`) → **{tier_label(c['new_tier'])}** via `{c['reason']}`")

            if cancellations:
                lines.append("\n**Cancelled/Expired:**")
                for c in cancellations:
                    lines.append(f"• <@{c['discord_id']}> (`{c['mp_email']}`) via `{c['reason']}`")

            if new_links:
                lines.append("\n**New Verifications:**")
                for c in new_links:
                    lines.append(f"• <@{c['discord_id']}> (`{c['mp_email']}`) → **{tier_label(c['new_tier'])}**")

        if needs_attention:
            lines.append("\n⚠️ **Needs Attention:**")
            for c in needs_attention:
                lines.append(f"• <@{c['discord_id']}> (`{c['mp_email']}`) — skipped downgrade, use `/sync-member` if confirmed cancelled")

        # Unverified subscribers go to email only, not Discord — but the count
        # belongs in the funnel block so the front door gets watched daily.
        unlinked_lines = await self._check_unlinked_members()
        lines.extend(_onboarding_funnel_lines(verified_24h=len(new_links), never_in_discord=len(unlinked_lines)))
        await post_admin_log("\n".join(lines))

        if unlinked_lines and EMAIL_UNVERIFIED_REPORT:
            body = (
                "These members subscribed on the site but never verified in Discord — worth a nudge email.\n\n"
                + "\n".join(line.replace("• ", "- ").replace("**", "").replace("`", "") for line in unlinked_lines)
            )
            await send_report_email(
                subject=f"CougConnect: {len(unlinked_lines)} paying subscriber(s) not verified in Discord",
                body_text=body,
            )

    async def _check_unlinked_members(self) -> list[str]:
        """Look up webhook-seen MemberPress accounts with no Discord link; return report lines for active payers."""
        report = []
        for mp_id in db.get_unlinked_ids():
            if db.get_member_by_mp_id(mp_id):
                db.mark_unlinked_verified(mp_id)  # linked since we recorded them — keep the row for time-to-verify
                continue
            try:
                member = await mp.get_member_by_id(mp_id)
                if not member:
                    continue
                tier = mp.resolve_tier(mp.active_ids_from_member_object(member))
                if tier == "unsubscribed":
                    db.remove_unlinked(mp_id)  # no longer paying, stop reporting
                    continue
                report.append(f"• `{member.get('email', f'mp_member_id={mp_id}')}` — **{tier_label(tier)}**")
            except Exception as e:
                log.error(f"Unlinked-member check failed for mp_member_id={mp_id}: {e}")
            await asyncio.sleep(2)
        return report

    @daily_report_task.before_loop
    async def before_daily_report(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=9, minute=0, tzinfo=datetime.timezone.utc))  # 2am MST (UTC-7)
    async def backup_db_task(self):
        """Nightly SQLite snapshot to S3 (30-day retention); also emailed to the admin on Sundays."""
        backup_path = "/tmp/cougconnect-backup.db"
        try:
            src = sqlite3.connect(db.DB_PATH)
            dest = sqlite3.connect(backup_path)
            src.backup(dest)
            dest.close()
            src.close()
            now = dt.now(timezone.utc)
            stamp = now.strftime("%Y-%m-%d")

            if s3_backup.configured():
                try:
                    await s3_backup.upload(backup_path, f"membership/cougconnect-{stamp}.db")
                except s3_backup.S3Error as e:
                    log.error(f"DB backup S3 upload failed: {e}")
                    await post_admin_log(f"❌ **Nightly DB backup upload to S3 failed:** `{e}`")
            else:
                log.warning("DB backup not uploaded — BACKUP_S3_BUCKET not set.")

            if EMAIL_WEEKLY_BACKUP and now.weekday() == 6:  # loop fires daily; the email goes out Sundays only
                sent = await send_report_email(
                    subject=f"CougConnect weekly database backup — {stamp}",
                    body_text=f"Attached is the weekly SQLite backup for {stamp}. "
                              "Daily copies for the last 30 days are in S3 (cougconnect-bot-backups/membership/).",
                    attachment_path=backup_path,
                    attachment_name=f"cougconnect-{stamp}.db",
                )
                if not sent:
                    await post_admin_log("❌ **Weekly DB backup email failed to send** — check SES config/logs.")
        except Exception as e:
            log.error(f"DB backup failed: {e}")
            await post_admin_log(f"❌ **Nightly DB backup failed:** `{e}`")
        finally:
            if os.path.exists(backup_path):
                os.remove(backup_path)

    @backup_db_task.before_loop
    async def before_backup(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=16, minute=0, tzinfo=datetime.timezone.utc))  # 9am MST (UTC-7)
    async def expiry_notice_task(self):
        """DM members whose cancelled subscription ends within 3 days (once per expiry date)."""
        members = [m for m in db.get_all_members() if m["tier"] in PAID_TIERS]
        for record in members:
            try:
                mp_data = await mp.get_member_by_id(record["mp_member_id"])
                if not mp_data:
                    continue
                sub = mp.parse_subscription_status(mp_data)
                expires_at = sub.get("expires_at")
                if not expires_at or not sub["status"].startswith("Ending on"):
                    continue
                days_left = (dt.strptime(expires_at, "%m/%d/%Y").date() - dt.now(timezone.utc).date()).days
                if not (0 <= days_left <= 3):
                    continue
                if db.expiry_notice_sent(record["discord_id"], expires_at):
                    continue
                user = await bot.fetch_user(int(record["discord_id"]))
                await user.send(
                    f"👋 Heads up — your CougConnect **{tier_label(record['tier'])}** membership "
                    f"ends on **{expires_at}**.\n\n"
                    "Renew at https://cougconnect.com/account/ to keep your access and Discord role. 🏈"
                )
                db.record_expiry_notice(record["discord_id"], expires_at)
                log.info(f"Expiry notice sent to discord_id={record['discord_id']} (expires {expires_at})")
            except Exception as e:
                log.error(f"Expiry notice error for discord_id={record['discord_id']}: {e}")
            await asyncio.sleep(2)

    @expiry_notice_task.before_loop
    async def before_expiry_notice(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=17, minute=0, tzinfo=datetime.timezone.utc))  # ~10am MT
    async def winback_task(self):
        """DM members 30 days after their downgrade to unsubscribed (once per downgrade)."""
        for row in db.get_downgrades_days_ago(WINBACK_DAYS):
            record = db.get_member_by_discord(row["discord_id"])
            if not record or record["tier"] != "unsubscribed":
                continue  # re-subscribed since, or unlinked
            if db.notice_sent("winback_notices", row["discord_id"], row["changed_at"]):
                continue
            try:
                user = await bot.fetch_user(int(row["discord_id"]))
                await user.send(
                    "👋 It's been a month since your CougConnect membership ended — Cougar "
                    "Nation isn't the same without you.\n\n"
                    "We've kept the insider reports, interviews, and game breakdowns rolling. "
                    "Rejoin anytime at https://cougconnect.com/become-a-subscriber/ and your "
                    "Discord role comes right back with the **Re-sync My Role** button. 🏈"
                )
                db.record_notice("winback_notices", row["discord_id"], row["changed_at"])
                log.info(f"Win-back DM sent to discord_id={row['discord_id']}")
            except Exception as e:
                log.info(f"Win-back DM failed for discord_id={row['discord_id']}: {e}")
            await asyncio.sleep(2)

    @winback_task.before_loop
    async def before_winback(self):
        await self.wait_until_ready()

    async def sync_silver_access(self, targets):
        """Hold the Silver Access role exactly while the window is open."""
        await self._sync_access(targets, SILVER_ACCESS_ROLE_ID, "silver_access_until", "Silver Access")

    async def sync_gold_lounge(self, targets):
        """Hold the Gold Lounge role exactly while the window is open."""
        await self._sync_access(targets, GOLD_LOUNGE_ROLE_ID, "gold_access_until", "Gold Lounge")

    async def _sync_access(self, targets, role_id, field, label):
        """Reconcile an earned-access role against WordPress's end dates.

        Declarative rather than event-driven: WordPress owns the end date and
        this reconciles to it, so a missed run, a rejoin or a manual change all
        self-correct on the next pass. Never touches a tier role.
        """
        if not role_id:
            return

        guild = self.get_guild(GUILD_ID)
        if guild is None:
            return

        role = guild.get_role(role_id)
        if role is None:
            log.warning("%s role %s not found", label, role_id)
            return

        today = dt.now(timezone.utc).strftime("%Y-%m-%d")
        added = removed = 0

        for discord_id, info in targets:
            until = info.get(field) or ""
            # Only while they are still paying. Discord is a members-only
            # benefit, so someone who lapses mid-window loses the channel with
            # everything else rather than keeping a premium room for two more
            # months. WordPress keeps the end date, so resubscribing inside the
            # window restores it on the next pass.
            should_hold = bool(until) and until >= today and bool(info.get("active"))

            member = guild.get_member(int(discord_id))
            if member is None:
                continue

            has = role in member.roles
            if should_hold and not has:
                try:
                    await member.add_roles(role, reason=f"Loyalty milestone: {label}")
                    added += 1
                except Exception as e:
                    log.error(f"{label} grant failed for {discord_id}: {e}")
            elif has and not should_hold:
                try:
                    await member.remove_roles(role, reason=f"{label} window ended")
                    removed += 1
                except Exception as e:
                    log.error(f"{label} removal failed for {discord_id}: {e}")

        if added or removed:
            log.info(f"{label}: +{added} -{removed}")

    @tasks.loop(time=datetime.time(hour=15, minute=0, tzinfo=datetime.timezone.utc))  # ~9am MT
    async def milestone_task(self):
        """Celebrate membership milestones from real paid tenure.

        Tenure comes from WordPress, not from linked_at: someone can pay for
        three years and only link Discord last month, or cancel and resubscribe.
        It counts paid time on ANY tier (Insider/Silver/Gold/Basic) and freezes
        during a lapse, so ten months paid then six months away is still ten.

        Unsubscribed members are never celebrated, and lose the tenure role
        until they come back.
        """
        channel = self.get_channel(MILESTONE_CHANNEL_ID)
        if not channel:
            log.warning(f"Milestone channel {MILESTONE_CHANNEL_ID} not found")
            return

        tenure = await mp.get_tenure_map()
        if tenure is None:
            # None means the fetch failed. Acting on that would strip roles from
            # everyone, so do nothing at all.
            log.warning("Milestone run skipped: tenure unavailable")
            return

        # Count first, so a big batch can be flagged in the admin log before the
        # posts start landing. It never blocks the run: 30 people who signed up
        # on the same day a year ago all deserve the shoutout on the same day.
        targets = _milestone_targets(tenure)

        pending = 0
        for discord_id, info in targets:
            if not info["active"] or info["years"] < 1:
                continue
            if not db.notice_sent("milestone_notices", discord_id, info["years"]):
                pending += 1

        if pending > MILESTONE_BATCH_NOTICE:
            log.info(f"Milestone run: large batch of {pending} pending")
            await post_admin_log(
                f"📣 Heads up — today's milestone run is announcing **{pending}** members. "
                f"A big signup day a year ago will do that. If this looks wrong, the usual "
                f"cause is milestone_notices having been lost; `/seed-milestones` re-records "
                f"everyone silently."
            )

        # Keep "member since" current. The tenure map is already in hand here,
        # so this costs nothing extra and saves /profile a round trip.
        for discord_id, info in targets:
            if info.get("first_paid"):
                try:
                    db.set_first_paid(discord_id, info["first_paid"])
                except Exception as e:
                    log.error(f"first_paid store failed for {discord_id}: {e}")

        await self.sync_silver_access(targets)
        await self.sync_gold_lounge(targets)

        announced = 0
        for discord_id, info in targets:
            # Not currently paying: no announcement, and take the badge back.
            if not info["active"]:
                try:
                    await assign_milestone_role(int(discord_id), None)
                except Exception as e:
                    log.error(f"Milestone role clear failed for discord_id={discord_id}: {e}")
                continue

            years = info["years"]
            if years < 1 or db.notice_sent("milestone_notices", discord_id, years):
                # Already recorded — this also restores a returning member's
                # role below without re-announcing.
                if years >= 1:
                    try:
                        await assign_milestone_role(int(discord_id), years)
                    except Exception as e:
                        log.error(f"Milestone role restore failed for discord_id={discord_id}: {e}")
                continue

            label = "1 year" if years == 1 else f"{years} years"
            try:
                await assign_milestone_role(int(discord_id), years)
                await channel.send(
                    f"🎉 Shoutout to <@{discord_id}> — **{label}** with CougConnect "
                    f"as a **{tier_label(info['tier'])}** member! "
                    f"Thanks for backing the Cougs with us. 🏈"
                    + (
                        f"\nThat unlocks **{info['reward']}** — it is on your account page."
                        if MILESTONE_SHOW_REWARD and info.get("reward")
                        else ""
                    )
                )
                announced += 1
            except Exception as e:
                log.error(f"Milestone post failed for discord_id={discord_id}: {e}")
            finally:
                # Recorded either way — a member whose DM/role/post fails must
                # not be retried every day forever (same call as upgrade nudges).
                db.record_notice("milestone_notices", discord_id, years)
            await asyncio.sleep(2)

        if announced:
            await post_admin_log(f"🎉 Posted {announced} membership milestone(s).")

    @milestone_task.before_loop
    async def before_milestone(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=17, minute=30, tzinfo=datetime.timezone.utc))  # ~10:30am MT
    async def upgrade_nudge_task(self):
        """One-time DM to Insider/Royal members of 5+ months about upgrading."""
        cutoff = dt.now(timezone.utc).replace(tzinfo=None) - datetime.timedelta(days=UPGRADE_NUDGE_DAYS)
        sent = 0
        for record in db.get_all_members():
            if sent >= UPGRADE_NUDGE_DAILY_CAP:
                log.info(f"Upgrade nudge daily cap ({UPGRADE_NUDGE_DAILY_CAP}) reached — resuming tomorrow.")
                break
            if record["tier"] not in ("insider", "royal") or not record["linked_at"]:
                continue
            if db.upgrade_nudge_sent(record["discord_id"]):
                continue
            try:
                linked = dt.fromisoformat(record["linked_at"])
            except ValueError:
                continue
            if linked > cutoff:
                continue
            try:
                user = await bot.fetch_user(int(record["discord_id"]))
                await user.send(
                    "👋 You've been part of CougConnect for 5 months now — thanks for riding with us!\n\n"
                    "Ready for the full experience? **Silver** and **Gold** members get the "
                    "CougConnect swag bag — exclusive gear you can't buy anywhere — and Gold "
                    "includes a custom jersey. Plus insider reports, AMAs, and voice chats with players.\n\n"
                    "Upgrade anytime at https://cougconnect.com/account/ — your Discord role "
                    "updates automatically. 🏈"
                )
                db.record_upgrade_nudge(record["discord_id"])
                sent += 1
                log.info(f"Upgrade nudge sent to discord_id={record['discord_id']} ({sent}/{UPGRADE_NUDGE_DAILY_CAP})")
            except Exception as e:
                # Mark attempted so closed-DM members aren't retried daily forever
                db.record_upgrade_nudge(record["discord_id"])
                log.info(f"Upgrade nudge failed for discord_id={record['discord_id']} (marked attempted): {e}")
            await asyncio.sleep(2)

    @upgrade_nudge_task.before_loop
    async def before_upgrade_nudge(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=16, minute=0, tzinfo=datetime.timezone.utc))  # ~10am MT
    async def sponsor_spotlight_task(self):
        """Sponsor spotlight in the general channel, twice a week (Mon + Thu), rotating.

        Each week has two slots; slot n = week*2 + (0 Mon | 1 Thu), so consecutive
        spotlights walk sponsors.json in order with no repeats until the list wraps.
        """
        today = dt.now(timezone.utc)
        slot_of_day = SPONSOR_SPOTLIGHT_DAYS.get(today.weekday())
        if slot_of_day is None:
            return
        sponsors = _load_json(SPONSORS_PATH)
        channel = self.get_channel(GENERAL_CHANNEL_ID)
        if not sponsors or not channel:
            return
        sponsor = _spotlight_sponsor_for(today.date(), sponsors)
        content, embed, view = _sponsor_spotlight_message(sponsor, today.date())
        try:
            msg = await channel.send(content=content, embed=embed, view=view)
            log.info(f"Sponsor spotlight posted: {sponsor['name']}")
        except Exception as e:
            log.error(f"Sponsor spotlight failed: {e}")
            return
        if SPONSOR_PIN_HOURS > 0:
            await _pin_spotlight(msg, sponsor["name"])

    @sponsor_spotlight_task.before_loop
    async def before_sponsor_spotlight(self):
        await self.wait_until_ready()

    @tasks.loop(minutes=15)
    async def sponsor_unpin_task(self):
        """Unpin sponsor spotlights once their SPONSOR_PIN_HOURS are up (restart-safe: due times live in the DB)."""
        for row in db.due_sponsor_pins(dt.now(timezone.utc).replace(tzinfo=None)):
            channel = self.get_channel(int(row["channel_id"]))
            try:
                if channel:
                    msg = await channel.fetch_message(int(row["message_id"]))
                    if msg.pinned:
                        await msg.unpin(reason="Sponsor spotlight: pin time is up")
                        log.info(f"spotlight unpinned: {row['sponsor']}")
            except discord.NotFound:
                pass   # message deleted by hand: nothing to unpin
            except (discord.Forbidden, discord.HTTPException) as e:
                log.error(f"spotlight unpin failed for {row['message_id']}: {e}")
                continue   # retry next pass
            db.finish_sponsor_pin(row["message_id"])

    @sponsor_unpin_task.before_loop
    async def before_sponsor_unpin(self):
        await self.wait_until_ready()

    @tasks.loop(minutes=30)
    async def f101_weekly_task(self):
        """Football 101 weekly breakdown: the next approved concept, Mondays in #general.

        Runs every 30 minutes but only acts on Mondays inside F101_WEEKLY_WINDOW_UTC.
        The ISO week is recorded BEFORE moving on, so a restart, a retry or a second
        replica can never post twice in one week. Posts are silent (no pings) and the
        lesson link is wrapped in <> so Discord shows the GIF, not a link card.
        """
        now = dt.now(timezone.utc)
        if now.weekday() != 0 or not (F101_WEEKLY_WINDOW_UTC[0] <= now.hour < F101_WEEKLY_WINDOW_UTC[1]):
            return
        y, w, _ = now.isocalendar()
        iso_week = f"{y}-W{w:02d}"
        if db.f101_weekly_posted(iso_week):
            return
        try:
            with open(F101_WEEKLY_PATH) as fh:
                queue = json.load(fh).get("weeks", [])
        except Exception as e:
            log.error(f"F101 weekly: can't read queue: {e}")
            return
        used = db.f101_weekly_used()
        item = next((q for q in sorted(queue, key=lambda q: q["week"]) if q.get("status") == "approved" and q["week"] not in used), None)
        admin = self.get_channel(ADMIN_LOG_CHANNEL_ID)
        if not item:
            db.f101_weekly_record(iso_week, 0, "queue-empty", None)
            if admin:
                await admin.send("📚 Football 101 weekly: no approved breakdowns left in the queue, nothing posted this Monday.")
            return
        text = re.sub(r"(https?://\S+)\s*$", r"<\1>", item["text"].strip())
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(item["gif_url"], timeout=aiohttp.ClientTimeout(total=60)) as resp:
                    resp.raise_for_status()
                    gif = await resp.read()
        except Exception as e:
            log.error(f"F101 weekly: GIF download failed for {item['id']}: {e}")
            return   # try again in 30 minutes, still inside the window
        if F101_WEEKLY_DRY_RUN:
            db.f101_weekly_record(iso_week, item["week"], item["id"], None)
            if admin:
                await admin.send(f"📚 F101 weekly DRY RUN, would post week {item['week']} ({item['id']}) to <#{F101_WEEKLY_CHANNEL_ID}>:\n\n{text}",
                                 file=discord.File(io.BytesIO(gif), filename=f"{item['id']}.gif"), silent=True)
            return
        channel = self.get_channel(F101_WEEKLY_CHANNEL_ID)
        if not channel:
            log.error("F101 weekly: channel not found")
            return
        try:
            msg = await channel.send(text, file=discord.File(io.BytesIO(gif), filename=f"{item['id']}.gif"),
                                     silent=True, allowed_mentions=discord.AllowedMentions.none())
        except Exception as e:
            log.error(f"F101 weekly: post failed for {item['id']}: {e}")
            return
        db.f101_weekly_record(iso_week, item["week"], item["id"], str(msg.id))
        log.info(f"F101 weekly posted week {item['week']} ({item['id']}) msg {msg.id}")
        if admin:
            await admin.send(f"📚 Football 101 weekly posted: **{item['name']}** (queue week {item['week']}) {msg.jump_url}", silent=True)

    @f101_weekly_task.before_loop
    async def before_f101_weekly(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=14, minute=0, tzinfo=datetime.timezone.utc))  # ~8am MT
    async def weekly_digest_task(self):
        """Monday stats digest with week-over-week deltas, posted to admin log."""
        if dt.now(timezone.utc).weekday() != 0:  # Monday
            return
        stats = db.get_stats()
        prev = db.get_previous_snapshot()
        db.save_stats_snapshot(stats)

        def delta(key):
            if not prev:
                return ""
            d = stats[key] - prev[key]
            return f" ({'+' if d >= 0 else ''}{d})" if d != 0 else " (—)"

        new_links = [c for c in db.get_tier_changes_since(hours=168)
                     if c["old_tier"] in ("none", None, "") and c["new_tier"] != "unsubscribed"]
        cancels = [c for c in db.get_tier_changes_since(hours=168) if c["new_tier"] == "unsubscribed"]

        lines = [
            "**📈 CougConnect Weekly Digest**",
            f"🥇 Gold: **{stats['gold']}**{delta('gold')}  |  🥈 Silver: **{stats['silver']}**{delta('silver')}  |  "
            f"👑 Royal: **{stats['royal']}**{delta('royal')}  |  "
            f"🔵 Insider: **{stats['insider']}**{delta('insider')}",
            f"Total verified: **{stats['total']}**{delta('total')}  |  Unsubscribed: {stats['unsubscribed']}{delta('unsubscribed')}",
            f"This week: 🔗 {len(new_links)} new verification(s), ❌ {len(cancels)} cancellation(s)",
        ]
        joins_7d = db.count_joins_since(hours=168)
        rate = f"{len(new_links) / joins_7d * 100:.0f}%" if joins_7d else "—"
        nudges = db.count_join_flag_since("nudged_24h", 168) + db.count_join_flag_since("nudged_72h", 168)
        lines.append(
            f"🚪 Onboarding: {joins_7d} joined → {len(new_links)} verified ({rate})  |  "
            f"🔔 ping-role holders: {_count_ping_role_holders()}  |  nudges sent: {nudges}  |  "
            f"verify failures: {len(db.get_verify_failures_since(168))}"
        )

        # Chapter goals. Silent when no chapter is configured, and silent on a
        # failed fetch — a digest that reported Idaho at zero because the site
        # was briefly down would read as a chapter losing everyone.
        chapters = await mp.get_chapters()
        if chapters:
            lines.append("")
            lines.append("**🗺️ Chapters**")
            for ch in chapters:
                if ch.get("next"):
                    goal = (
                        f"{ch['points']}/{ch['next']['points']} pts "
                        f"— {ch['remaining']} to go for _{ch['next']['reward']}_"
                    )
                else:
                    goal = f"{ch['points']} pts — every reward earned"
                lines.append(
                    f"• **{ch['name']}**: {goal}  "
                    f"({ch['members']} member(s), {ch['clicks']} click(s))"
                )

        # Store credit. The programme's whole point is that members spend it;
        # nothing reported that until now, and it ran 641 issued / 7 spent for
        # months without anyone noticing. Silent on a failed fetch and on a
        # plugin too old to serve the route.
        credit = await mp.get_credit_stats()
        if credit and credit.get("issued"):
            lines.append("")
            lines.append("**💳 Store credit**")
            lines.append(
                f"• {credit['redeemed']}/{credit['issued']} redeemed "
                f"({credit['rate'] * 100:.1f}%) — "
                f"${credit['value']['redeemed']:,.0f} back of "
                f"${credit['value']['issued']:,.0f} out"
            )
            if credit.get("unnotified"):
                lines.append(
                    f"• ⚠️ {credit['unnotified']} issued but never announced — "
                    "those members do not know they have a code"
                )
            for c in credit.get("cohorts", [])[:2]:
                lines.append(
                    f"• told {c['notified']} ({c['days_since']}d ago): "
                    f"{c['redeemed']}/{c['told']} spent ({c['rate'] * 100:.1f}%)"
                )

        if prev:
            lines.append(f"_Compared to {prev['snapshot_date']}_")
        await post_admin_log("\n".join(lines))

    @weekly_digest_task.before_loop
    async def before_weekly_digest(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=17, minute=45, tzinfo=datetime.timezone.utc))  # ~10:45am MT
    async def onboarding_drip_task(self):
        """New-member journey DMs: nudge joiners who never verified, check in on those who did.

        Nothing here re-sends. Unverified nudges are stamped on discord_joins and
        check-ins are recorded in onboarding_notices; a failed DM counts as sent,
        because closed DMs would otherwise be retried daily forever (same rule as
        the upgrade nudge). Capped per day so a backlog can never flood, and gated
        by ONBOARDING_DRIP — with ONBOARDING_DRY_RUN it only reports what it would do.
        """
        if not ONBOARDING_DRIP:
            return
        guild = get_guild()
        if not guild:
            return
        tier_role_ids = {rid for rid in ROLE_IDS.values() if rid}
        sent = 0

        # 1) Joined, still here, no tier role, never verified → nudge at 24h, then 72h.
        for hours, flag in zip(UNVERIFIED_NUDGE_HOURS, ("nudged_24h", "nudged_72h")):
            for row in db.get_joins_due(hours, flag):
                if sent >= ONBOARDING_DM_DAILY_CAP:
                    break
                discord_id = int(row["discord_id"])
                member = guild.get_member(discord_id)
                verified = db.get_member_by_discord(row["discord_id"]) is not None
                if not member or verified or any(r.id in tier_role_ids for r in member.roles):
                    db.set_join_flag(row["discord_id"], flag)  # verified since, or left — nothing to nudge
                    continue
                await _dm_member(discord_id, _unverified_nudge_text(), view=_join_dm_view(), what=f"unverified nudge ({hours}h)")
                db.set_join_flag(row["discord_id"], flag)
                sent += 1
                await asyncio.sleep(2)

        # 2) Verified and still paying → day-7 and day-30 check-ins.
        for days in CHECKIN_DAYS:
            step = f"checkin_d{days}"
            for record in db.get_members_linked_days_ago(days):
                if sent >= ONBOARDING_DM_DAILY_CAP:
                    break
                if record["tier"] not in PAID_TIERS:
                    continue
                if db.onboarding_step_sent(record["discord_id"], step):
                    continue
                await _dm_member(int(record["discord_id"]), _checkin_dm_text(days, record["tier"]), what=f"day-{days} check-in")
                db.record_onboarding_step(record["discord_id"], step)
                sent += 1
                await asyncio.sleep(2)

        if sent >= ONBOARDING_DM_DAILY_CAP:
            log.info(f"Onboarding drip daily cap ({ONBOARDING_DM_DAILY_CAP}) reached — resuming tomorrow.")
        if sent:
            log.info(f"Onboarding drip: {sent} DM(s) {'simulated' if ONBOARDING_DRY_RUN else 'sent'}")

    @onboarding_drip_task.before_loop
    async def before_onboarding_drip(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=15, minute=30, tzinfo=datetime.timezone.utc))  # ~9:30am MT
    async def sponsor_watch_task(self):
        """Daily backstop for sponsor alerts — catches missed webhooks and silent lapses."""
        await run_sponsor_watch("daily")

    @sponsor_watch_task.before_loop
    async def before_sponsor_watch(self):
        await self.wait_until_ready()
        await run_sponsor_watch("startup")  # arms the watch on first deploy; a no-op after that

    @tasks.loop(minutes=1)
    async def mood_slowmode_restore_task(self):
        """Put slowmode back the way it was once the mood monitor's window ends."""
        try:
            for channel_id, prev_delay in db.due_slowmode_restores():
                channel = self.get_channel(int(channel_id))
                if isinstance(channel, discord.TextChannel):
                    try:
                        await channel.edit(slowmode_delay=prev_delay, reason="Mood monitor: slowmode window ended")
                        log.info(f"mood: restored slowmode={prev_delay}s in #{channel.name}")
                    except (discord.Forbidden, discord.HTTPException) as e:
                        log.error(f"mood: couldn't restore slowmode in {channel_id}: {e}")
                        continue
                db.clear_slowmode_restore(channel_id)
        except Exception as e:
            log.error(f"mood: restore loop failed: {e}")

    @mood_slowmode_restore_task.before_loop
    async def _before_mood_restore(self):
        await self.wait_until_ready()

    @tasks.loop(minutes=20)
    async def news_task(self):
        """Poll BYU content feeds and post new items to #byu-news."""
        try:
            await aggregator.poll_feeds(self, NEWS_CHANNEL_ID, post_admin_log)
        except Exception as e:
            log.error(f"News aggregator cycle failed: {e}")

    @news_task.before_loop
    async def before_news(self):
        await self.wait_until_ready()

    @tasks.loop(hours=1)
    async def automod_expire_task(self):
        """Clear AutoMod cards nobody handled in AUTOMOD_CARD_EXPIRE_H hours. Counted as 'expired', never graded."""
        if automod.CARD_EXPIRE_H <= 0:
            return
        # Cards posted before flags moved to their own channel still sit in
        # #admin-moderators — try the flag channel first, then the old one.
        channels = [c for c in (self.get_channel(FLAG_LOG_CHANNEL_ID), self.get_channel(MOD_LOG_CHANNEL_ID)) if c is not None]
        channels = list({c.id: c for c in channels}.values())
        if not channels:
            return
        for row in db.get_stale_automod_cards(automod.CARD_EXPIRE_H):
            failed = False
            for channel in channels:
                try:
                    await channel.get_partial_message(int(row["card_message_id"])).delete()
                    break
                except discord.NotFound:
                    continue
                except (discord.Forbidden, discord.HTTPException) as e:
                    log.error(f"automod: couldn't clear stale card for flag #{row['id']}: {e}")
                    failed = True
                    break
            if failed:
                continue
            db.set_flag_status(row["id"], "shadow_expired" if row["status"] == "shadow" else "expired")
            db.log_automod_action(row["id"], "expired", str(self.user.id), "AutoMod (no one handled it)",
                                  f"{automod.CARD_EXPIRE_H:g}h")
            await asyncio.sleep(1)

    @automod_expire_task.before_loop
    async def before_automod_expire(self):
        await self.wait_until_ready()

    @tasks.loop(time=datetime.time(hour=16, minute=0, tzinfo=datetime.timezone.utc))  # 9am MST / 10am MDT
    async def automod_digest_task(self):
        """Monday AutoMod recap to the bot-flags channel."""
        if dt.now(timezone.utc).weekday() != 0 or not automod.ENABLED:
            return
        channel = self.get_channel(FLAG_LOG_CHANNEL_ID)
        if channel is None:
            return
        try:
            await channel.send(embed=_automod_digest_embed(7), allowed_mentions=discord.AllowedMentions.none())
        except Exception as e:
            log.error(f"automod: weekly digest failed: {e}")

    @automod_digest_task.before_loop
    async def before_automod_digest(self):
        await self.wait_until_ready()

    @tasks.loop(minutes=5)
    async def gameday_task(self):
        """Open game-day channels before kickoff; close them a day after the final."""
        if not gameday.ENABLED:
            return
        try:
            await run_gameday_cycle()
        except Exception as e:
            log.exception(f"gameday: cycle failed: {e}")
            await gameday_alert("cycle", f"the scheduler crashed (`{type(e).__name__}: {e}`). Channels may not "
                                "open or close until this is fixed; check Railway logs.")

    @gameday_task.before_loop
    async def before_gameday(self):
        await self.wait_until_ready()


bot = CougConnectBot()


# ── Helpers ────────────────────────────────────────────────────────────────────

def get_guild() -> discord.Guild | None:
    return bot.get_guild(GUILD_ID)


async def post_admin_log(message: str):
    """Post a message to the admin log channel."""
    channel = bot.get_channel(ADMIN_LOG_CHANNEL_ID)
    if channel:
        try:
            await channel.send(message)
        except Exception as e:
            log.error(f"Failed to post admin log: {e}")


# ── Game-day channels ─────────────────────────────────────────────────────────
# gameday.py knows the schedule and the clock; this section does the Discord
# side. A channel copies its access rules from the sport's main channel, so it
# is visible to exactly the people who can see #🏈-byufootball / #🏀-byubasketball,
# and it's added to AutoMod's watch list for as long as it exists.

# Opt-in "🏟️ GAME DAY" section (Eric, Nov 24 2026): game channels open in their own category and only
# the "Game Day" role (+ Admin/Mod) can see them; members toggle it in Channels & Roles. Off while either
# id is 0 (old behaviour: placed under the sport channel, same access as it).
GAMEDAY_ROLE_ID = int(os.getenv("GAMEDAY_ROLE_ID", "0"))
GAMEDAY_CATEGORY_ID = int(os.getenv("GAMEDAY_CATEGORY_ID", "0"))
# roles that keep seeing game channels without the Game Day role (Admin, Moderator)
GAMEDAY_KEEP_VIEW_ROLE_IDS = {int(x) for x in os.getenv(
    "GAMEDAY_KEEP_VIEW_ROLE_IDS", "1050102845866778734,1189796886073327616").split(",") if x.strip().isdigit()}
# paid-like roles that may hold Game Day besides the PAID_TIERS roles (Legacy Cougar Insider)
GAMEDAY_EXTRA_ELIGIBLE_ROLE_IDS = {int(x) for x in os.getenv(
    "GAMEDAY_EXTRA_ELIGIBLE_ROLE_IDS", "1359536444451983400").split(",") if x.strip().isdigit()}
VIEW_CHANNEL_BIT = 1 << 10


def gameday_section_on() -> bool:
    return bool(GAMEDAY_ROLE_ID and GAMEDAY_CATEGORY_ID)


def _gameday_eligible_role_ids() -> set[int]:
    return ({ROLE_IDS[t] for t in PAID_TIERS if ROLE_IDS.get(t)} | GAMEDAY_EXTRA_ELIGIBLE_ROLE_IDS
            | GAMEDAY_KEEP_VIEW_ROLE_IDS)


GAMEDAY_REF_CHANNEL_IDS = {
    "football": int(os.getenv("GAMEDAY_REF_FOOTBALL_ID", "1050091238730236055")),      # #🏈-byufootball
    "basketball": int(os.getenv("GAMEDAY_REF_BASKETBALL_ID", "1050104741692178432")),  # #🏀-byubasketball
}


# Failures go to #logging-bot-errors. The loop retries every 5 minutes, so the
# same failure is re-posted at most once an hour instead of on every retry.
GAMEDAY_ALERT_CHANNEL_ID = int(os.getenv("GAMEDAY_ALERT_CHANNEL_ID", "1493610618094227577"))  # #logging-bot-errors
GAMEDAY_ALERT_REPEAT_S = 3600
_gameday_alerted: dict[str, float] = {}

# AutoMod mode inside game-day channels, independent of AUTOMOD_MODE elsewhere.
# "live" (default) = over-the-line posts are deleted on the spot, member gets a DM,
# mods get a card with ↩️ Restore. Borderline ones stay up as review cards.
GAMEDAY_AUTOMOD_MODE = os.getenv("GAMEDAY_AUTOMOD_MODE", "live").strip().lower()
GAMEDAY_CHANNEL_IDS: set[int] = set()   # open game-day channels (kept with automod.CHANNEL_IDS)
# Automatic timeouts in game-day channels climb this ladder (minutes), one step
# per strike in the last GAMEDAY_STRIKE_WINDOW_DAYS; the last step repeats.
GAMEDAY_TIMEOUT_LADDER = [int(x) for x in os.getenv("GAMEDAY_TIMEOUT_LADDER", "1,5,5,15,15,15,30,60").split(",") if x.strip().isdigit()] or [1]
GAMEDAY_STRIKE_WINDOW_DAYS = float(os.getenv("GAMEDAY_STRIKE_WINDOW_DAYS", "7"))
# Vent server (Eric, Nov 21 2026): repeat offenders get pointed at an UNMODERATED server to let off steam.
# DM with their 2nd 5-min timeout; public @mention in the same channel on any timeout >= VENT_PUBLIC_MIN.
# Empty VENT_SERVER_INVITE = off (the card notes what it would have done).
VENT_SERVER_INVITE = os.getenv("VENT_SERVER_INVITE", "").strip()
VENT_DM_AFTER_5MIN = int(os.getenv("VENT_DM_AFTER_5MIN", "2"))
VENT_PUBLIC_MIN = int(os.getenv("VENT_PUBLIC_MIN", "15"))
VENT_DM = ("Hey, that's your second 5-minute timeout. If you need to let off some steam, there's a separate, unaffiliated "
           "server with no moderation where you can vent all you want: {link}\n\nCome back here whenever you're ready. 💙")
VENT_PUBLIC = ("{mention}, sounds like you need to let off some steam. Head over to {link} (no mods over there) "
               "and come back when you're ready. 💙")
# A removed post is a strike too (delete + timeout). 0 = removals only delete.
GAMEDAY_TIMEOUT_ON_REMOVE = os.getenv("GAMEDAY_TIMEOUT_ON_REMOVE", "1").strip().lower() in ("1", "true", "yes", "on")

# One ping per opening, in #cougconnect-announcements: @everyone while
# GAMEDAY_ANNOUNCE_EVERYONE=1, otherwise the opt-in Game Day Pings role
# (onboarding.json ping_roles.gameday). Everything else about an opening is silent.
GAMEDAY_ANNOUNCE_EVERYONE = os.getenv("GAMEDAY_ANNOUNCE_EVERYONE", "0").strip().lower() in ("1", "true", "yes", "on")

# ESPN event ids to open NOW, for real, even in dry run (manual test / early open).
GAMEDAY_FORCE_OPEN = {x.strip() for x in os.getenv("GAMEDAY_FORCE_OPEN", "").split(",") if x.strip()}


async def gameday_alert(key: str, message: str):
    """Post a game-day failure to #logging-bot-errors (deduped per key, hourly)."""
    now = dt.now(timezone.utc).timestamp()
    if now - _gameday_alerted.get(key, 0) < GAMEDAY_ALERT_REPEAT_S:
        return
    _gameday_alerted[key] = now
    log.error(f"gameday ALERT [{key}]: {message}")
    channel = bot.get_channel(GAMEDAY_ALERT_CHANNEL_ID)
    if not channel:
        log.error("gameday: alert channel not in cache; alert only in Railway logs")
        return
    try:
        await channel.send(f"🚨 **Game-day failure:** {message}", allowed_mentions=discord.AllowedMentions.none())
    except Exception as e:
        log.error(f"gameday: couldn't post alert: {e}")


def gameday_alert_clear(key: str):
    _gameday_alerted.pop(key, None)


def _iso(t: datetime.datetime) -> str:
    return t.astimezone(timezone.utc).isoformat()


def _from_iso(s: str | None) -> datetime.datetime | None:
    return dt.fromisoformat(s) if s else None


def _mt(t: datetime.datetime) -> str:
    return t.astimezone(gameday.MOUNTAIN).strftime("%a %b %-d, %-I:%M %p MT")


def _gameday_overwrites(guild: discord.Guild, ref: discord.TextChannel | None) -> dict:
    """The reference channel's ROLE overwrites (not one-off member overrides),
    plus the bot itself so it can always post, pin and delete."""
    overwrites = {}
    if ref and not gameday_section_on():
        for target, ow in ref.overwrites.items():
            if isinstance(target, discord.Role):
                overwrites[target] = ow
    if not overwrites:
        # Never open a channel visible to everyone (Discord is paid-only).
        overwrites[guild.default_role] = discord.PermissionOverwrite(view_channel=False)
    overwrites[guild.me] = discord.PermissionOverwrite(
        view_channel=True, send_messages=True, manage_channels=True,
        manage_messages=True, read_message_history=True, attach_files=True,
    )
    return overwrites


def _gameday_opener(game: dict) -> str:
    tv = f"\n📺 **{game['tv']}**" if game.get("tv") else ""
    return (
        f"{gameday.EMOJI.get(game['sport'], '')} **Game day: {gameday.matchup(game)}**\n"
        f"🕐 {gameday.kickoff_text(game)}{tv}\n\n"
        f"Live reactions, takes and celebrating all go here. This channel closes "
        f"{gameday.hours_text(gameday.CLOSE_HOURS_AFTER)} after the final whistle.\n\n"
        f"**Games get heated. The rules don't change.** Players and their families read this "
        f"server, so no shots at them or at each other. Criticize the play-calling all you "
        f"want, but keep it about the game. The full list is in {ob_channel('rules')}.\n\n"
        f"Go Cougs!"
    )


def _gameday_target_roles(ref_roles: dict) -> dict:
    """The role overwrites a game channel should have. Section off: the reference channel's, verbatim.
    Section on: same posting rules, but VIEW is stripped from every role except the bot's own roles,
    Admin and Moderator, and granted to the Game Day role instead (@everyone stays denied)."""
    if not gameday_section_on():
        return ref_roles
    guild = get_guild()
    keep = set(GAMEDAY_KEEP_VIEW_ROLE_IDS) | ({r.id for r in guild.me.roles} if guild else set())
    out = {}
    for rid, (allow, deny) in ref_roles.items():
        a, d = int(allow), int(deny)
        if guild and int(rid) == guild.id:
            d |= VIEW_CHANNEL_BIT
        elif int(rid) not in keep:
            a &= ~VIEW_CHANNEL_BIT
        if a or d:
            out[rid] = (str(a), str(d))
    a, d = (int(x) for x in out.get(str(GAMEDAY_ROLE_ID), ("0", "0")))
    out[str(GAMEDAY_ROLE_ID)] = (str(a | VIEW_CHANNEL_BIT), str(d & ~VIEW_CHANNEL_BIT))
    return out


async def _gameday_sync_raw_overwrites(channel_id: int, ref_id: int) -> list[str]:
    """Make channel_id's ROLE overwrites bit-for-bit equal to _gameday_target_roles(ref_id's). Returns problems left."""
    def roles_of(raw):
        return {o["id"]: (str(o["allow"]), str(o["deny"])) for o in raw["permission_overwrites"] if o["type"] == 0}
    want = _gameday_target_roles(roles_of(await bot.http.get_channel(ref_id)))
    got = roles_of(await bot.http.get_channel(channel_id))
    for rid, (allow, deny) in want.items():
        if got.get(rid) != (allow, deny):
            await bot.http.edit_channel_permissions(channel_id, rid, allow, deny, 0,
                                                    reason="Match reference channel access")
    for rid in set(got) - set(want):
        await bot.http.delete_channel_permissions(channel_id, rid, reason="Match reference channel access")
    after = roles_of(await bot.http.get_channel(channel_id))
    guild = get_guild()
    return [f"access differs for role `{guild.get_role(int(r)).name if guild and guild.get_role(int(r)) else r}`"
            for r in set(want) | set(after) if want.get(r) != after.get(r)]


async def open_gameday_channel(game: dict, force: bool = False) -> discord.TextChannel | None:
    """Create this game's channel. Safe to call twice: the DB row short-circuits.
    force=True creates it for real even in dry run."""
    akey = f"open:{game['event_id']}"
    guild = get_guild()
    if not guild:
        await gameday_alert(akey, f"couldn't open the {gameday.matchup(game)} channel: server not in the bot's cache.")
        return None
    row = db.gameday_get(game["event_id"]) or {}
    if row.get("channel_id"):
        return guild.get_channel(int(row["channel_id"]))

    name = gameday.channel_name(game)
    ref = guild.get_channel(GAMEDAY_REF_CHANNEL_IDS.get(game["sport"], 0))
    category = ref.category if ref else None
    if gameday_section_on():
        category = guild.get_channel(GAMEDAY_CATEGORY_ID)
        if not isinstance(category, discord.CategoryChannel) or not guild.get_role(GAMEDAY_ROLE_ID):
            await gameday_alert(akey, f"`#{name}` NOT created: the Game Day category `{GAMEDAY_CATEGORY_ID}` or role "
                                f"`{GAMEDAY_ROLE_ID}` is missing.")
            return None
    if not ref or not category:
        # Without the reference channel we can't copy its access rules; refuse
        # rather than guess who should see a paid-members channel.
        await gameday_alert(akey, f"`#{name}` NOT created: reference channel "
                            f"`{GAMEDAY_REF_CHANNEL_IDS.get(game['sport'])}` or its category is missing, "
                            "so its access rules can't be copied.")
        return None

    if gameday.DRY_RUN and not force:
        if row.get("dry_run_note") != "open":
            await post_admin_log(
                f"🧪 **Game-day DRY RUN, would open** `#{name}` ({gameday.matchup(game)}, {gameday.kickoff_text(game)})\n"
                f"• Category: **{category.name if category else '⚠️ none'}**, access copied from "
                f"{ref.mention if ref else '⚠️ missing reference channel'}\n"
                f"• AutoMod would watch it; it would close {gameday.hours_text(gameday.CLOSE_HOURS_AFTER)} after the final.\n"
                f"• Nothing was created."
            )
            db.gameday_upsert(game["event_id"], sport=game["sport"], opponent=game["opponent_full"],
                              kickoff=_iso(game["kickoff"]), dry_run_note="open")
        return None

    try:
        extra = {"position": ref.position + 1} if ref and not gameday_section_on() else {}
        channel = await guild.create_text_channel(
            name=name,
            category=category,
            overwrites=_gameday_overwrites(guild, ref),
            **extra,
            topic=f"{gameday.matchup(game)} · {gameday.kickoff_text(game)}. "
                  f"Closes {gameday.hours_text(gameday.CLOSE_HOURS_AFTER)} after the game ends.",
            reason="CougConnect game-day channel",
        )
    except Exception as e:
        await gameday_alert(akey, f"`#{name}` ({gameday.matchup(game)}) was NOT created: `{e}`. "
                            "Retrying every 5 minutes.")
        return None
    gameday_alert_clear(akey)

    db.gameday_upsert(game["event_id"], sport=game["sport"], opponent=game["opponent_full"],
                      kickoff=_iso(game["kickoff"]), channel_id=str(channel.id),
                      opened_at=_iso(dt.now(timezone.utc)))
    automod.CHANNEL_IDS.add(channel.id)
    GAMEDAY_CHANNEL_IDS.add(channel.id)

    # discord.py 2.3 drops permission bits it doesn't know (Pin Messages, Bypass
    # Slowmode, Send Polls), so re-apply the reference channel's role overwrites
    # from raw API values, then check the result against them.
    problems = []
    if channel.category_id != category.id:
        problems.append(f"landed in category `{channel.category}` instead of `{category.name}`")
    try:
        problems += await _gameday_sync_raw_overwrites(channel.id, ref.id)
    except Exception as e:
        problems.append(f"couldn't verify its access rules (`{e}`)")
    if problems:
        await gameday_alert(f"verify:{channel.id}", f"{channel.mention} opened but " + "; ".join(problems) + ".")

    try:
        msg = await channel.send(_gameday_opener(game), silent=True,
                                 allowed_mentions=discord.AllowedMentions.none())
        await msg.pin(reason="Game-day opener")
    except Exception as e:
        await gameday_alert(f"opener:{channel.id}", f"{channel.mention} opened, but its pinned welcome failed: `{e}`")

    # Point the sport's main channel at it, silently: no push to anyone.
    if ref:
        try:
            await ref.send(
                f"{gameday.EMOJI.get(game['sport'], '')} Game-day chat for **{gameday.matchup(game)}** "
                f"is open: {channel.mention}"
                + ("\n-# Don't see it? Server name → **Channels & Roles** → turn on **Game-day channels**."
                   if gameday_section_on() else ""),
                silent=True, allowed_mentions=discord.AllowedMentions.none(),
            )
        except Exception as e:
            log.error(f"gameday: pointer post failed in #{ref.name}: {e}")

    await _gameday_announce(channel, game)

    log.info(f"gameday: opened #{name} ({channel.id})")
    await post_admin_log(f"{gameday.EMOJI.get(game['sport'], '')} **Game-day channel opened**: {channel.mention} "
                         f"({gameday.matchup(game)}). AutoMod: **{GAMEDAY_AUTOMOD_MODE}**"
                         + (" (over-the-line posts are deleted automatically)." if GAMEDAY_AUTOMOD_MODE == "live" else "."))
    return channel


async def _gameday_announce(channel: discord.TextChannel, game: dict):
    """The one ping for an opening. Never fatal: the channel is already open."""
    ann = bot.get_channel(ob_channel_id("announcements"))
    role_id = int(ONBOARDING.get("ping_roles", {}).get("gameday", 0) or 0)
    if GAMEDAY_ANNOUNCE_EVERYONE:
        ping, allowed = "@everyone", discord.AllowedMentions(everyone=True, roles=False, users=False)
    elif role_id:
        ping, allowed = f"<@&{role_id}>", discord.AllowedMentions(everyone=False, roles=[discord.Object(role_id)], users=False)
    else:
        return
    if not ann:
        await gameday_alert(f"announce:{channel.id}", f"{channel.mention} opened, but the announcement wasn't sent: "
                            "#cougconnect-announcements isn't in the bot's cache.")
        return
    emoji = gameday.EMOJI.get(game["sport"], "")
    tv = f" · 📺 {game['tv']}" if game.get("tv") else ""
    optin = (f"\n-# Want only game-day pings? Pick **Game-day pings** in [Channels & Roles]({ping_roles_link()})."
             if GAMEDAY_ANNOUNCE_EVERYONE and role_id else "")
    try:
        await ann.send(
            f"{ping} {emoji} **Game day: {gameday.matchup(game)}**\n"
            f"🕐 {gameday.kickoff_text(game)}{tv}\n"
            f"Game-day chat is open: {channel.mention}{optin}",
            allowed_mentions=allowed,
        )
    except Exception as e:
        await gameday_alert(f"announce:{channel.id}", f"{channel.mention} opened, but the announcement failed: `{e}`")


async def _gameday_transcript(channel: discord.TextChannel) -> tuple[str, int]:
    """Whole history, oldest first, as plain text. Deletion is permanent, so this
    runs first and any failure aborts the delete."""
    lines = [f"# {channel.name}", f"# {channel.topic or ''}",
             f"# archived {dt.now(gameday.MOUNTAIN).strftime('%Y-%m-%d %H:%M %Z')}", ""]
    count = 0
    async for m in channel.history(limit=None, oldest_first=True):
        stamp = m.created_at.astimezone(gameday.MOUNTAIN).strftime("%m/%d %H:%M")
        body = m.clean_content or ""
        for a in m.attachments:
            body += f"\n    [attachment] {a.filename}: {a.url}"
        for e in m.embeds:
            if e.title or e.description:
                body += f"\n    [embed] {e.title or ''} {(e.description or '')[:200]}"
        lines.append(f"[{stamp}] {m.author.display_name}: {body}".rstrip())
        count += 1
    return "\n".join(lines), count


async def close_gameday_channel(row: dict, force: bool = False) -> bool:
    """Archive the transcript to the admin log, then delete the channel.
    Only ever runs on a channel recorded in gameday_games; no transcript, no delete."""
    guild = get_guild()
    channel = guild.get_channel(int(row["channel_id"])) if guild else None
    label = f"BYU / {row['opponent']}"
    akey = f"close:{row['channel_id']}"
    if not guild:
        await gameday_alert(akey, f"couldn't close <#{row['channel_id']}>: server not in the bot's cache.")
        return False

    if not channel:
        automod.CHANNEL_IDS.discard(int(row["channel_id"]))
        GAMEDAY_CHANNEL_IDS.discard(int(row["channel_id"]))
        db.gameday_upsert(row["event_id"], closed_at=_iso(dt.now(timezone.utc)))
        log.info(f"gameday: channel {row['channel_id']} ({label}) already gone; marked closed")
        return True

    if gameday.DRY_RUN and not force:
        if row.get("dry_run_note") != "close":
            _, count = await _gameday_transcript(channel)
            await post_admin_log(f"🧪 **Game-day DRY RUN, would archive and delete** {channel.mention} "
                                 f"({label}, {count} message(s)). Nothing was deleted.")
            db.gameday_upsert(row["event_id"], dry_run_note="close")
        return False

    try:
        transcript, count = await _gameday_transcript(channel)
    except Exception as e:
        await gameday_alert(akey, f"{channel.mention} NOT deleted: couldn't read its history (`{e}`). Retrying.")
        return False

    admin = bot.get_channel(ADMIN_LOG_CHANNEL_ID)
    if not admin:
        await gameday_alert(akey, f"{channel.mention} NOT deleted: the archive channel isn't available.")
        return False
    try:
        await admin.send(
            f"🗄️ **Game-day archive: {label}** (`#{channel.name}`, {count} message(s)). Deleting the channel now.",
            file=discord.File(io.BytesIO(transcript.encode("utf-8")),
                              filename=f"{(row.get('kickoff') or '')[:10]}-{channel.name}.txt"),
        )
    except Exception as e:
        await gameday_alert(akey, f"{channel.mention} NOT deleted: transcript upload failed (`{e}`). Retrying.")
        return False

    try:
        await channel.delete(reason="CougConnect game day over, transcript archived")
    except Exception as e:
        await gameday_alert(akey, f"{channel.mention} archived but NOT deleted: `{e}`. Retrying.")
        return False
    gameday_alert_clear(akey)

    automod.CHANNEL_IDS.discard(channel.id)
    GAMEDAY_CHANNEL_IDS.discard(channel.id)
    db.gameday_upsert(row["event_id"], closed_at=_iso(dt.now(timezone.utc)))
    log.info(f"gameday: deleted #{channel.name} ({count} messages archived)")
    await post_admin_log(f"✅ **Game day closed**: `#{channel.name}` deleted, {count} message(s) archived above.")
    return True


_gameday_fetch_failed = False


async def run_gameday_cycle():
    """One pass: refresh the schedule, open what's due, mark finals, close what's due."""
    global _gameday_fetch_failed
    now = dt.now(timezone.utc)
    games: dict[str, dict] = {}
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            games = {g["event_id"]: g for g in await gameday.fetch_schedule(session)}
        if _gameday_fetch_failed:
            _gameday_fetch_failed = False
            await post_admin_log("✅ Game-day schedule: ESPN is answering again.")
    except Exception as e:
        log.error(f"gameday: schedule fetch failed: {e}")
        if not _gameday_fetch_failed:
            _gameday_fetch_failed = True
            await post_admin_log(f"⚠️ Game-day schedule fetch from ESPN failed (`{e}`). Open channels will "
                                 "still close on the fallback clock; new ones wait until ESPN answers.")

    # 1. Open. Only games kicking off in the next OPEN_HOURS_BEFORE; never one already final.
    for g in games.values():
        if not gameday.is_plausible(g, now) and g["state"] != "post":
            # Bad ESPN date (e.g. 1993 on Nov 17 2026): never act on it, flag it.
            await gameday_alert(f"implausible:{g['event_id']}",
                                f"ESPN sent an implausible kickoff for {gameday.matchup(g)} "
                                f"(event `{g['event_id']}`): **{_mt(g['kickoff'])} {g['kickoff'].year}**. "
                                "Skipped; it opens normally once ESPN corrects the date.")
            continue
        if g["event_id"] in GAMEDAY_FORCE_OPEN and g["state"] != "post":
            row = db.gameday_get(g["event_id"]) or {}
            if not row.get("channel_id") and not row.get("closed_at"):
                await open_gameday_channel(g, force=True)
            continue
        if gameday.should_open(g, now):
            row = db.gameday_get(g["event_id"]) or {}
            if not row.get("closed_at"):
                await open_gameday_channel(g)

    # 2. Work out when each open channel closes.
    for row in db.gameday_open_rows():
        if row.get("close_at"):
            continue
        g = games.get(row["event_id"])
        kickoff = _from_iso(row["kickoff"])
        if g and (g["state"] == "post" or gameday.is_called_off(g)):
            close_at = gameday.close_at_from_end(now)
            db.gameday_upsert(row["event_id"], ended_at=_iso(now), close_at=_iso(close_at))
            why = "is final" if g["state"] == "post" else f"was called off ({g['status_name']})"
            await post_admin_log(f"🏁 {row['opponent']} game {why}; <#{row['channel_id']}> closes **{_mt(close_at)}**.")
        elif kickoff and now > gameday.fallback_end(row["sport"], kickoff) + datetime.timedelta(hours=8):
            # ESPN never said final (outage / bot asleep): fall back to an assumed game length.
            end = gameday.fallback_end(row["sport"], kickoff)
            close_at = gameday.close_at_from_end(end)
            db.gameday_upsert(row["event_id"], ended_at=_iso(end), close_at=_iso(close_at))
            await post_admin_log(f"⚠️ ESPN never reported the {row['opponent']} game final; "
                                 f"<#{row['channel_id']}> closes on the fallback clock, **{_mt(close_at)}**.")

    # 3. Close. A channel still up an hour past its close time gets its own alert,
    # whatever the reason (dry run excepted).
    for row in db.gameday_open_rows():
        close_at = _from_iso(row.get("close_at"))
        if close_at and close_at <= now:
            ok = await close_gameday_channel(row)
            if not ok and not gameday.DRY_RUN and now - close_at > datetime.timedelta(hours=1):
                await gameday_alert(f"overdue:{row['channel_id']}",
                                    f"<#{row['channel_id']}> should have closed {_mt(close_at)} and is still up.")


async def send_report_email(subject: str, body_text: str, attachment_path: str | None = None, attachment_name: str | None = None) -> bool:
    """Send an admin report email via SES. Returns True on success."""
    if not ses_mail.configured() or not REPORT_EMAIL_FROM or not REPORT_EMAIL_TO:
        log.error("Report email not sent — SES_ACCESS_KEY_ID / SES_SECRET_ACCESS_KEY / REPORT_EMAIL_FROM / REPORT_EMAIL_TO not all configured.")
        return False
    try:
        await ses_mail.send_email(REPORT_EMAIL_FROM, "CougConnect Bot", REPORT_EMAIL_TO, subject, body_text,
                                  attachment_path, attachment_name)
    except Exception as e:
        log.error(f"Report email failed: {e}")
        return False
    return True


# ── Sponsor watch ─────────────────────────────────────────────────────────────

_sponsor_watch_lock = asyncio.Lock()
_sponsor_watch_pending = False


async def run_sponsor_watch(reason: str) -> list[str]:
    """Sweep sponsor subscriptions and act on anything new. Returns one line per action."""
    async with _sponsor_watch_lock:
        try:
            subs = await sponsor_watch.fetch_sponsor_subs()
        except Exception as e:
            log.error(f"Sponsor watch ({reason}): MemberPress fetch failed — {e}")
            return [f"⚠️ MemberPress fetch failed: {e}"]

        conditions = sponsor_watch.evaluate(subs)
        seen = db.sponsor_notices()
        if not seen:
            # First run: everything already true is history, not news. Record it
            # silently so arming the watch doesn't email past sponsors or Eric.
            for kind, s in conditions:
                db.record_sponsor_notice(s["id"], sponsor_watch.notice_key(kind, s), seeded=True)
            msg = (f"🛡️ Sponsor watch armed — tracking {len(subs)} sponsor subscription(s); "
                   f"{len(conditions)} existing condition(s) recorded without alerts.")
            await post_admin_log(msg)
            return [msg]

        done = []
        for kind, s in conditions:
            key = sponsor_watch.notice_key(kind, s)
            if (s["id"], key) in seen:
                continue
            # Record before acting: a send that times out may still have gone
            # out, and a repeat intake email is worse than a missing one.
            db.record_sponsor_notice(s["id"], key)
            intake_sent = None
            if kind == "welcome" and SPONSOR_INTAKE_EMAIL and not sponsor_watch.returning(s, subs):
                intake_sent = await send_sponsor_intake(s)
            subject, body = sponsor_watch.admin_message(kind, s, subs, intake_sent)
            await post_admin_log(f"**{subject}**\n{body[:1800]}")
            await send_report_email(f"[CougConnect] {subject}", body)
            log.info(f"Sponsor watch ({reason}): {kind} sub={s['id']} {s['email']}")
            done.append(f"{kind}: {s['name'] or s['email']} (sub {s['id']})")
        return done


async def send_sponsor_intake(s: dict) -> bool:
    if not ses_mail.configured() or not s.get("email"):
        log.error(f"Sponsor intake not sent for sub {s['id']} — SES not configured or no email")
        return False
    subject, text, body_html = sponsor_watch.intake_email(s)
    try:
        await ses_mail.send_email(REPORT_EMAIL_FROM, "CougConnect", s["email"], subject, text, body_html=body_html)
    except Exception as e:
        log.error(f"Sponsor intake email to {s['email']} failed: {e}")
        return False
    return True


async def _sponsor_watch_soon(event: str):
    """Run the sweep shortly after a sponsor webhook (MemberPress commits late), and once more later."""
    global _sponsor_watch_pending
    if _sponsor_watch_pending:
        return  # a burst of webhooks for one checkout → one sweep
    _sponsor_watch_pending = True
    try:
        await asyncio.sleep(90)
    finally:
        _sponsor_watch_pending = False
    await run_sponsor_watch(f"webhook:{event}")
    await asyncio.sleep(600)
    await run_sponsor_watch(f"webhook:{event}:recheck")


# ── Onboarding helpers ────────────────────────────────────────────────────────

# MemberPress shirt-size dropdown values → the Mailchimp tag names already in use.
# ("mediuk" is the live option value for Medium — a typo frozen into the field.)
SIZE_LABELS = {"x-small": "XS", "small": "Small", "mediuk": "Medium", "medium": "Medium",
               "large": "Large", "x-large": "XL", "xxl": "XXL", "3xl": "3XL"}


async def _dm_member(
    discord_id: int,
    content: str,
    view: discord.ui.View | None = None,
    what: str = "DM",
    embeds: list[discord.Embed] | None = None,
    ignore_dry_run: bool = False,
) -> bool:
    """Send a DM, honouring ONBOARDING_DRY_RUN. Returns True if it went out (or would have).

    Link previews are suppressed on plain-text DMs so a YouTube or shop URL
    doesn't unfurl into a second screen of cards; DMs that carry their own
    embeds can't use the flag (it would hide those too), so their content
    never contains a bare URL.
    """
    if ONBOARDING_DRY_RUN and not ignore_dry_run:
        log.info(f"[dry-run] would send {what} to discord_id={discord_id}")
        await post_admin_log(f"🧪 [dry-run] would send **{what}** to <@{discord_id}>")
        return True
    try:
        user = await bot.fetch_user(discord_id)
        if embeds:
            await user.send(content, embeds=embeds, view=view)
        else:
            await user.send(content, view=view, suppress_embeds=True)
        return True
    except Exception as e:
        log.info(f"{what} to discord_id={discord_id} not delivered (DMs likely closed): {e}")
        return False


def _join_dm_text() -> str:
    return (
        "👋 **Welcome to the CougConnect Discord!**\n\n"
        "Right now you can only see a couple of channels — that changes in 30 seconds:\n"
        f"1️⃣ Tap **Verify Membership** below (or in {ob_chan_md('verification')}) and enter the **email you subscribed with**.\n"
        f"2️⃣ Read the rules in {ob_chan_md('rules')}.\n"
        f"3️⃣ Pick your pings in [Channels & Roles]({ping_roles_link()}) so you know when we go live.\n\n"
        f"Not a member yet? The Discord is part of a [CougConnect membership]({ob_url('subscribe')}).\n\n"
        "Go Cougs 🤙"
    )


def _join_dm_view() -> discord.ui.View:
    """The persistent Verify button plus link buttons — works from a DM."""
    view = VerifyView()
    view.add_item(discord.ui.Button(label="#verification", url=ob_channel_link("verification"), style=discord.ButtonStyle.link, emoji="📍"))
    view.add_item(discord.ui.Button(label="Rules", url=ob_channel_link("rules"), style=discord.ButtonStyle.link, emoji="📜"))
    return view


def _unverified_nudge_text() -> str:
    return (
        "👋 Still on the outside? Verifying takes 30 seconds — tap **Verify Membership** below and enter the "
        f"**email you subscribed with**. If it says 'not found', open a ticket in {ob_chan_md('support')} and "
        "we'll sort it same day.\n\n"
        f"Not a member yet? The Discord is part of a [CougConnect membership]({ob_url('subscribe')}).\n\n"
        "Go Cougs 🤙"
    )


def _welcome_dm_text(tier: str, apartment_slug: str | None = None) -> str:
    tier_perks = {
        "gold": "As a **Gold** member you have the full run of the place — player reports, the Gold lounge, AMAs and "
                "voice chats, plus your custom jersey and $55 in store credit every year you stay.",
        "silver": "As a **Silver** member you get the player reports, the Silver channels and community events, the swag "
                  "box, and $25 in store credit every year you stay.",
        # Royal is Insider's perks at a higher price — members choose it to give
        # more, so the copy thanks them for that rather than listing extras.
        "royal": "As a **Royal** member you get the player reports and the community channels — everything the crew "
                 "talks about all week. Thank you for choosing to back the program at a higher level.",
        "insider": "As an **Insider** you get the player reports and the community channels — everything the crew talks about all week.",
    }
    apartment_line = ""
    cfg = APARTMENTS.get(apartment_slug) if apartment_slug else None
    if cfg:
        apartment_line = (f"\n\n🏠 We also gave you the **{cfg.get('label', apartment_slug)}** role — "
                          "your complex has its own channel for meeting neighbors.")
    return f"{tier_perks.get(tier, '')}{apartment_line}"


def _discord_tips_embed() -> discord.Embed:
    """Five Discord habits that keep a busy server pleasant. Reused by /faq."""
    tips = discord.Embed(
        title="🔕 Discord tips — it can get noisy",
        colour=discord.Colour(0x4E5058),
        description=(
            "**Mute a channel** — right-click it (phone: press and hold) → **Mute Channel** → pick how long. "
            "You can still read it; it just stops badging you.\n\n"
            "**Only get pinged when it matters** — click the server name at the top → **Notification Settings** → "
            f"**Only @mentions**. The pings you pick in [Channels & Roles]({ping_roles_link()}) still come through.\n\n"
            "**Hide what you never open** — right-click the server → **Hide Muted Channels**. "
            "Click a category name to collapse it.\n\n"
            "**Someone's a problem** — right-click their name → **Block**; their messages collapse for you. "
            f"Then tell us in {ob_chan_md('support')} — we'd rather know.\n\n"
            "**Too many red badges?** — **Shift+Esc** marks the whole server read."
        ),
    )
    return tips


def _welcome_dm_parts(tier: str, apartment_slug: str | None = None) -> tuple[str, list[discord.Embed], discord.ui.View]:
    """Welcome DM v3: one-line headline, a "Start here" card, the tips card, four link buttons.

    Everything lives in embeds + buttons so nothing unfurls and channel names
    read as names instead of "Server › #channel" chips.
    """
    tier_keys = ONBOARDING.get("tier_channels", {}).get(tier, [])
    blurbs = {
        "general": "the daily conversation",
        "news": "every BYU story, auto-posted as it breaks",
        "player_reports": "what you subscribed for",
        "player_ama": "ask the players directly during AMAs",
        "insider_info": "notes and nuggets between reports",
        "vc_recaps": "catch up on any voice chat you missed",
        "gold_lounge": "the Gold lounge",
        "silver": "Silver & Gold members' channel",
    }
    order = ["general", "news", "player_reports", "player_ama", "gold_lounge", "silver", "insider_info", "vc_recaps"]
    keys = ["general", "news"] + [k for k in order if k in tier_keys and k not in ("general", "news")]
    channel_lines = "\n".join(f"{ob_chan_md(k)} — {blurbs.get(k, '')}".rstrip(" —") for k in keys if ob_channel_id(k))

    start = discord.Embed(
        title="Start here",
        colour=discord.Colour(0x1A3EF0),
        description=_welcome_dm_text(tier, apartment_slug),
    )
    start.add_field(name="Your channels", value=channel_lines or "Open the server and look around.", inline=False)
    start.add_field(
        name="🎙️ Voice chats & AMAs",
        value=(f"Announced in {ob_chan_md('announcements')}. Turn on **VC & AMA Pings** in "
               f"[Channels & Roles]({ping_roles_link()}) so you get a heads-up before we go live."),
        inline=False,
    )
    start.add_field(
        name="🏈 Game days & Pick'em",
        value=f"A **BYU vs [opponent]** channel opens {gameday.hours_text(gameday.OPEN_HOURS_BEFORE)} before every "
              f"football and basketball game and closes {gameday.hours_text(gameday.CLOSE_HOURS_AFTER)} after it ends"
              + (" (turn **Game-day channels** off or on in Channels & Roles)" if gameday_section_on() else "")
              + f" · Pick'em runs in {ob_chan_md('pickem')}.",
        inline=False,
    )
    start.add_field(
        name="▶️ Podcast · 🛍️ Gear",
        value=(f"New episodes land in {ob_chan_md('youtube')} almost every day — subscribe on YouTube so they hit "
               "your feed too. Player tees (Kyler Kasper, Royal Nights) are in the shop."),
        inline=False,
    )
    start.set_footer(text="Questions? Open a ticket in #support-ticket or just reply here. Go Cougs! 🏈")

    view = discord.ui.View(timeout=None)
    if ob_url("welcome_video"):
        view.add_item(discord.ui.Button(label="Watch Jake's welcome (0:40)", url=ob_url("welcome_video"), style=discord.ButtonStyle.link, emoji="🎬"))
    view.add_item(discord.ui.Button(label="Open your channels", url=ob_channel_link("general"), style=discord.ButtonStyle.link, emoji="💬"))
    view.add_item(discord.ui.Button(label="Pick your pings", url=ping_roles_link(), style=discord.ButtonStyle.link, emoji="🔔"))
    view.add_item(discord.ui.Button(label="Subscribe on YouTube", url=ob_url("youtube"), style=discord.ButtonStyle.link, emoji="▶️"))
    view.add_item(discord.ui.Button(label="Shop player tees", url=ob_url("shop"), style=discord.ButtonStyle.link, emoji="🛍️"))

    content = f"🎉 **You're verified — your {tier_label(tier)} role is on.**"
    return content, [start, _discord_tips_embed()], view


def _checkin_dm_text(days: int, tier: str) -> str:
    credit = tier in ("silver", "gold")
    if days == 7:
        return (
            "👋 **One week in — here's how to get the most out of CougConnect:**\n"
            f"🔔 Pick your pings in [Channels & Roles]({ping_roles_link()}) — VC & AMA · Pick'em.\n"
            f"🏈 Game days: a **BYU vs [opponent]** channel opens before every football and basketball game "
            f"and closes {gameday.hours_text(gameday.CLOSE_HOURS_AFTER)} after it ends"
            + (" (don't want them? turn off **Game-day channels** in Channels & Roles)" if gameday_section_on() else "")
            + f". Pick'em is in {ob_chan_md('pickem')}.\n"
            f"📰 {ob_chan_md('news')} pulls every BYU story into one feed; voice-chat recaps land on the site.\n"
            f"▶️ The daily podcast is on YouTube — [subscribe]({ob_url('youtube')}) so episodes hit your feed.\n"
            f"🛍️ Gear: player tees (Kyler Kasper, Royal Nights, more) in [the shop]({ob_url('shop')})."
            + (" Silver and Gold members earn store credit every year they stay." if credit else "")
            + "\n🔕 Getting noisy? Right-click any channel → **Mute Channel**. Server name → **Notification Settings** → "
            "**Only @mentions** keeps just the pings you picked."
            + f"\n\nAnything confusing? Reply here or open a ticket in {ob_chan_md('support')}. Go Cougs!"
        )
    return (
        "🙏 **A month with us — thank you.** Your membership is what pays the players who show up here.\n\n"
        "One question: what's the one thing you'd like more of? Reply to this message — a human reads every one.\n\n"
        f"Heading to a game? [Wear the crew's colors]({ob_url('shop')})."
        + (" Your yearly store credit unlocks at 12 months." if credit else "")
        + "\n\nGo Cougs 🤙"
    )


def _count_ping_role_holders() -> int:
    """Members holding at least one opt-in ping role (Channels & Roles uptake)."""
    guild = get_guild()
    ids = {int(v) for v in ONBOARDING.get("ping_roles", {}).values() if v}
    if not guild or not ids:
        return 0
    return sum(1 for m in guild.members if not m.bot and any(r.id in ids for r in m.roles))


def _onboarding_funnel_lines(verified_24h: int, never_in_discord: int) -> list[str]:
    """Daily-report block: is the front door working?"""
    joins = db.count_joins_since(hours=24)
    stale = db.count_unverified_joins_older_than(hours=72)
    dm_failed = db.count_join_flag_since("welcome_dm_failed", hours=24)
    failures = db.get_verify_failures_since(hours=24)
    lines = [
        "\n**🚪 Onboarding funnel (24h)**",
        f"👋 Joined Discord: **{joins}**  |  🔗 Verified: **{verified_24h}**  |  ⏳ Joined >72h ago, still unverified: **{stale}**",
        f"💸 Paying, never in Discord: **{never_in_discord}**  |  📪 Welcome DMs undeliverable: **{dm_failed}**  |  ❌ Verify failures: **{len(failures)}**",
    ]
    if failures:
        tops = Counter(f"{f['email']} ({f['reason']})" for f in failures).most_common(5)
        lines.append("Failed attempts: " + ", ".join(f"`{k}` ×{n}" for k, n in tops))
    return lines


async def _mailchimp_sync_member(mp_member_id: int, event: str):
    """Upsert a member into the Mailchimp audience with tier/size tags (flag-gated).

    Replaces two older paths that both wrote to Mailchimp on signup — the
    MemberPress Mailchimp-Tags plugin (which sent a double-opt-in confirmation
    email nobody needed) and a Zap that flipped them to subscribed a minute
    later. One writer, no confirmation email, and tags the email journey can
    branch on (`tier:*`, later `discord-verified`).
    """
    if not mailchimp.SYNC_ENABLED:
        return
    await asyncio.sleep(20)  # let MemberPress commit the signup before reading it back
    try:
        member = await mp.get_member_by_id(mp_member_id)
        if not member:
            return
        email = (member.get("email") or "").strip().lower()
        if not email:
            return
        tier = mp.resolve_tier(mp.active_ids_from_member_object(member))
        tags = ["Customer"]
        if tier in PAID_TIERS:
            tags.append(f"tier:{tier}")
            # One umbrella trigger for the Mailchimp journeys: the plan caps a journey at
            # four points, so the drip is three short journeys that all start here.
            tags.append("new-member")
        size = ((member.get("profile") or {}).get("mepr_what_is_your_t_shirt_size") or "").strip().lower()
        if SIZE_LABELS.get(size):
            tags.append(SIZE_LABELS[size])
        if db.mailchimp_synced(mp_member_id, tags):
            return
        ok = await mailchimp.upsert_member(email, member.get("first_name") or "", member.get("last_name") or "", tags)
        if ok:
            db.record_mailchimp_sync(mp_member_id, email, tags)
            log.info(f"Mailchimp synced {email} tags={tags} via {event}")
    except Exception as e:
        log.error(f"Mailchimp sync failed for mp_member_id={mp_member_id}: {e}")


async def assign_role(discord_id: int, tier: str) -> bool:
    """Remove all tier roles and assign the correct one. Returns True on success."""
    guild = get_guild()
    if not guild:
        return False
    member = guild.get_member(discord_id)
    if not member:
        try:
            member = await guild.fetch_member(discord_id)
        except discord.NotFound:
            log.warning(f"Member {discord_id} not found in guild — cannot assign role")
            return False

    tier_roles = [guild.get_role(rid) for rid in ROLE_IDS.values()]
    roles_to_remove = [r for r in tier_roles if r and r in member.roles]
    new_role = guild.get_role(ROLE_IDS.get(tier, 0))
    if not new_role:
        log.warning(f"Role ID not configured for tier '{tier}'")
        return False

    eligible = _gameday_eligible_role_ids()
    was_eligible = any(r.id in eligible for r in member.roles)
    if roles_to_remove:
        await member.remove_roles(*roles_to_remove, reason="CougConnect sync")
    await member.add_roles(new_role, reason=f"CougConnect tier: {tier}")
    await _gameday_role_follow_tier(member, tier, was_eligible)
    return True


async def _gameday_role_follow_tier(member: discord.Member, tier: str, was_eligible: bool):
    """Game Day role: given once when someone BECOMES paid (so a re-sync never re-adds it for a member who
    turned it off); taken away when they drop to a non-paid tier. Never fatal."""
    if not GAMEDAY_ROLE_ID:
        return
    role = member.guild.get_role(GAMEDAY_ROLE_ID)
    if not role:
        return
    try:
        if tier in PAID_TIERS and not was_eligible and role not in member.roles:
            await member.add_roles(role, reason="Game Day chats on by default for new paid members")
        elif tier not in PAID_TIERS and role in member.roles and not any(
                r.id in (GAMEDAY_EXTRA_ELIGIBLE_ROLE_IDS | GAMEDAY_KEEP_VIEW_ROLE_IDS) for r in member.roles):
            await member.remove_roles(role, reason=f"Game Day chats are for paid members (now {tier})")
    except Exception as e:
        log.error(f"gameday role follow-tier failed for {member.id}: {e}")


def _resolve_apartment_role(guild: discord.Guild, cfg: dict) -> discord.Role | None:
    """Resolve an apartment role by ID (preferred) or exact name."""
    rid = cfg.get("role_id") or 0
    if rid:
        role = guild.get_role(int(rid))
        if role:
            return role
    name = cfg.get("role_name")
    if name:
        return discord.utils.get(guild.roles, name=name)
    return None


async def assign_apartment_role(discord_id: int, slug: str | None) -> None:
    """Grant the Discord role for a member's BYU apartment complex.

    Adds the role matching `slug` (a MemberPress dropdown slug) and removes any
    other apartment role the member holds. A None/unknown/non-housing slug clears
    all apartment roles. Never touches tier roles.
    """
    if not APARTMENTS:
        return
    guild = get_guild()
    if not guild:
        return
    member = guild.get_member(discord_id)
    if not member:
        try:
            member = await guild.fetch_member(discord_id)
        except discord.NotFound:
            return

    # Resolve every configured apartment role once.
    slug_to_role: dict[str, discord.Role] = {}
    for s, cfg in APARTMENTS.items():
        role = _resolve_apartment_role(guild, cfg)
        if role:
            slug_to_role[s] = role
        else:
            log.warning(f"Apartment role for slug '{s}' not found in guild (role_id={cfg.get('role_id')}, role_name={cfg.get('role_name')!r})")

    target_role = slug_to_role.get(slug) if slug else None
    apartment_roles = set(slug_to_role.values())
    to_remove = [r for r in member.roles if r in apartment_roles and r != target_role]

    if to_remove:
        await member.remove_roles(*to_remove, reason="CougConnect apartment sync")
    if target_role and target_role not in member.roles:
        await member.add_roles(target_role, reason=f"CougConnect apartment: {slug}")


def _milestone_targets(tenure: dict) -> list[tuple[str, dict]]:
    """Everyone we can reach on Discord, from BOTH linking systems.

    CougConnect links members to Discord two independent ways and neither is
    complete: the ExpressTech MemberPress-Discord plugin writes
    _ets_memberpress_discord_user_id in WordPress (and the tenure endpoint hands
    that back as discord_id), while the bot keeps its own member_links from the
    verify button. Iterating member_links alone loses everyone in the first
    group — they hold a tier role granted by the WordPress plugin but the bot
    has never heard of them, so they never get a tenure role.

    Keyed by EMAIL rather than discord_id on purpose: if the two systems
    disagree about someone's Discord account, a discord_id key would role both
    of them. This way each member resolves to exactly one ID.

    Returns [(discord_id, tenure_info), ...].
    """
    by_email: dict[str, tuple[str, dict]] = {}

    for email, info in tenure.items():
        discord_id = str(info.get("discord_id") or "")
        if discord_id:
            by_email[email] = (discord_id, info)

    # The bot's own link wins on conflict — the member made it themselves, it is
    # what /get-info reports, and it is the more recently confirmed of the two.
    for record in db.get_all_members():
        email = (record.get("mp_email") or "").strip().lower()
        if not email:
            continue
        info = tenure.get(email)
        if info:
            by_email[email] = (str(record["discord_id"]), info)

    return list(by_email.values())


async def _tier_sync_records(force_adopt: bool = False) -> tuple[list[dict], int]:
    """Members for the nightly tier sync, from BOTH Discord linking systems.

    Same gap as _milestone_targets, but for tier roles: db.get_all_members()
    only knows members who pressed the verify button. Members linked by the
    ExpressTech MemberPress-Discord plugin hold tier roles the bot has never
    seen, so the bot never downgrades them when they stop paying and never
    upgrades them when they change tier — the plugin's own sync is the only
    thing touching them.

    Strictly additive: every existing db record is returned untouched, plus a
    synthesised record for each tenure entry whose email AND discord_id the db
    doesn't already have. The discord_id check matters as much as the email one:
    when an admin /link-member points a Discord user at a different MemberPress
    account than the WordPress-side link knows about (duplicate accounts), the
    old email stops matching any db record — adopting it would synthesise a
    stale record for the same discord_id that runs after the good one and
    overwrites both the role and the stored link. The bot's own link always
    wins. Synthesised records carry mp_member_id=0 (sync
    falls back to the email lookup, then persists the real ID) and the tier the
    tenure endpoint reports, so a member who currently looks paid still gets the
    30-second double-check before any downgrade.

    Adoption is OFF until TIER_SYNC_INCLUDE_WP_LINKED is set — these members have
    never been synced by the bot, so their first pass can move a lot of roles at
    once. Preview it with /tier-sync-preview (which passes force_adopt=True and
    writes nothing), then set the env var to let the nightly sync act on it.

    Returns (records, adopted_count).
    """
    records = list(db.get_all_members())
    if not (force_adopt or TIER_SYNC_INCLUDE_WP_LINKED):
        return records, 0

    known = {(r.get("mp_email") or "").strip().lower() for r in records}
    known.discard("")
    known_ids = {str(r.get("discord_id") or "") for r in records}
    known_ids.discard("")

    tenure = await mp.get_tenure_map()
    if tenure is None:
        # Endpoint down — sync the members we do know rather than skipping the
        # night entirely. Same convention as everywhere else: None changes nothing.
        log.warning("Tier sync: tenure unavailable, syncing bot-linked members only")
        return records, 0

    adopted = 0
    for email, info in tenure.items():
        discord_id = str(info.get("discord_id") or "")
        if not discord_id or email in known or discord_id in known_ids:
            continue
        tier = info.get("tier") or ""
        records.append({
            "discord_id": discord_id,
            "mp_member_id": 0,
            "mp_email": email,
            "tier": tier if tier in PAID_TIERS else "none",
        })
        adopted += 1

    return records, adopted


def _resolve_milestone_role(guild: discord.Guild, cfg: dict) -> discord.Role | None:
    """Resolve a tenure role by ID (preferred) or exact name."""
    rid = cfg.get("role_id") or 0
    if rid:
        role = guild.get_role(int(rid))
        if role:
            return role
    name = cfg.get("role_name")
    if name:
        return discord.utils.get(guild.roles, name=name)
    return None


async def assign_milestone_role(discord_id: int, years: int | None) -> bool:
    """Grant the tenure role for `years` and remove any other tenure role.

    Modelled on assign_apartment_role, NOT assign_role: assign_role deliberately
    strips every role in ROLE_IDS before adding one, so a tenure role placed
    there would be wiped by the 3am sync. This only ever touches roles listed in
    milestones.json.

    years=None clears every tenure role — used when a member is no longer
    subscribed, so nobody wears a badge they aren't currently paying for.

    Returns True if Discord roles were actually changed, False if the member
    already had exactly the right role. Callers use this to skip their rate-limit
    sleep when no API call was made — a repeat seed over ~700 already-correct
    members otherwise spends minutes sleeping between no-ops.
    """
    if not MILESTONES:
        return False
    guild = get_guild()
    if not guild:
        return False
    member = guild.get_member(discord_id)
    if not member:
        try:
            member = await guild.fetch_member(discord_id)
        except discord.NotFound:
            return False

    years_to_role: dict[int, discord.Role] = {}
    for cfg in MILESTONES:
        role = _resolve_milestone_role(guild, cfg)
        if role:
            years_to_role[int(cfg["years"])] = role
        else:
            log.warning(
                f"Milestone role for {cfg.get('years')} years not found in guild "
                f"(role_id={cfg.get('role_id')}, role_name={cfg.get('role_name')!r})"
            )

    # Award the highest configured milestone they have reached.
    target_role = None
    if years:
        earned = [y for y in years_to_role if y <= years]
        if earned:
            target_role = years_to_role[max(earned)]

    milestone_roles = set(years_to_role.values())
    to_remove = [r for r in member.roles if r in milestone_roles and r != target_role]

    changed = False
    if to_remove:
        await member.remove_roles(*to_remove, reason="CougConnect tenure sync")
        changed = True
    if target_role and target_role not in member.roles:
        await member.add_roles(target_role, reason=f"CougConnect tenure: {years} years")
        changed = True
    return changed


async def sync_members(members: list, reason: str, delay_between: float) -> int:
    """Re-check each linked member against MemberPress and update tier/role.

    A member whose MemberPress record can't be fetched (transient rest_no_route
    404 / API failure) is SKIPPED — their role is left untouched — rather than
    being treated as unsubscribed. Downgrades are only applied when we get a real
    member object showing no active memberships, and are double-checked after 30s.

    Records may come from member_links or, via _tier_sync_records(), from the
    WordPress-side link with mp_member_id=0 — those resolve by email on the first
    pass and store their real ID.

    Returns the number of roles changed.
    """
    changed = 0
    skipped = 0
    for record in members:
        try:
            new_tier, member_obj = await mp.resolve_tier_or_none(record["mp_member_id"], record["mp_email"])
            if new_tier is None:
                # Couldn't reach MemberPress for this member — do NOT downgrade.
                skipped += 1
                log.warning(f"{reason}: discord_id={record['discord_id']} ({record['mp_email']}) unreachable in MemberPress — skipping, role unchanged")
                await asyncio.sleep(delay_between)
                continue
            apartment_slug = mp.get_apartment_slug(member_obj) if member_obj else None
            # Members adopted from the WordPress-only link arrive with
            # mp_member_id=0 and were resolved by email. Persist the real ID so
            # the next sync hits /members/{id} directly instead of searching.
            mp_id = record["mp_member_id"]
            if member_obj and member_obj.get("id"):
                mp_id = int(member_obj["id"])
            if new_tier != record["tier"]:
                # Double-check EVERY downgrade, including records adopted from the
                # WordPress-side link (tier "none") — those used to skip this guard,
                # so one transiently-empty active_memberships response demoted them.
                if new_tier == "unsubscribed" and record["tier"] != "unsubscribed":
                    await asyncio.sleep(30)
                    verify_tier, _ = await mp.resolve_tier_or_none(record["mp_member_id"], record["mp_email"])
                    if verify_tier is None:
                        skipped += 1
                        log.warning(f"{reason}: discord_id={record['discord_id']} showed unsubscribed then unreachable on recheck — transient API issue, skipping")
                    elif verify_tier == "unsubscribed":
                        log.info(f"{reason} confirmed downgrade for discord_id={record['discord_id']} ({record['mp_email']}) — tier {record['tier']} → unsubscribed")
                        db.log_tier_change(record["discord_id"], record["mp_email"], record["tier"], "unsubscribed", reason=f"{reason}:confirmed")
                        db.upsert_member(record["discord_id"], mp_id, record["mp_email"], "unsubscribed")
                        await assign_role(int(record["discord_id"]), "unsubscribed")
                        await assign_apartment_role(int(record["discord_id"]), None)
                        changed += 1
                    else:
                        log.warning(f"{reason}: discord_id={record['discord_id']} showed unsubscribed then {verify_tier} — transient API issue, skipping")
                else:
                    log.info(f"{reason}: discord_id={record['discord_id']} tier {record['tier']} → {new_tier}")
                    db.log_tier_change(record["discord_id"], record["mp_email"], record["tier"], new_tier, reason=reason)
                    db.upsert_member(record["discord_id"], mp_id, record["mp_email"], new_tier)
                    await assign_role(int(record["discord_id"]), new_tier)
                    await assign_apartment_role(int(record["discord_id"]), apartment_slug)
                    changed += 1
            else:
                db.upsert_member(record["discord_id"], mp_id, record["mp_email"], new_tier)
                # Keep apartment role in sync even when tier is unchanged (member may
                # have set/changed their housing on the website since last sync).
                if new_tier in PAID_TIERS:
                    await assign_apartment_role(int(record["discord_id"]), apartment_slug)
        except Exception as e:
            log.error(f"{reason} error for discord_id={record['discord_id']}: {e}")
        await asyncio.sleep(delay_between)
    if skipped:
        log.warning(f"{reason}: {skipped} member(s) skipped due to MemberPress API failures (roles left unchanged).")
    return changed


def tier_label(tier: str) -> str:
    return {"gold": "Gold", "silver": "Silver", "royal": "Royal", "insider": "Insider",
            "unsubscribed": "Unsubscribed"}.get(tier, tier.title())


async def send_welcome_dm(discord_id: int, tier: str, apartment_slug: str | None = None, email: str | None = None):
    """Welcome DM after a successful verification: tier perks + a linked channel guide.

    A failed DM is recorded (not just logged) so the daily report can count
    members who got a role but no orientation. Also tags the member
    `discord-verified` in Mailchimp (flag-gated) so the email journey stops
    nudging them to verify.
    """
    content, embeds, view = _welcome_dm_parts(tier, apartment_slug)
    sent = await _dm_member(discord_id, content, view=view, embeds=embeds, what="welcome DM")
    db.set_join_flag(str(discord_id), "welcome_dm_sent" if sent else "welcome_dm_failed")
    if email:
        try:
            await mailchimp.tag_verified(email)
        except Exception as e:
            log.info(f"Mailchimp verified-tag failed for {email}: {e}")


def add_active_subscriptions_field(embed: discord.Embed, mp_member: dict | None):
    """List all active MemberPress subscriptions on the embed when there's more than one."""
    if not mp_member:
        return
    active_memberships = mp_member.get("active_memberships", [])
    if len(active_memberships) > 1:
        names = [m.get("title", f"ID {m.get('id')}") if isinstance(m, dict) else f"ID {m}" for m in active_memberships]
        embed.add_field(name="Active Subscriptions", value="\n".join(f"• {n}" for n in names), inline=False)


def tier_color(tier: str) -> discord.Color:
    return {
        "gold": discord.Color.gold(),
        "silver": discord.Color.light_grey(),
        "royal": discord.Color(0x1A3AFF),   # CougConnect brand royal blue
        "insider": discord.Color.blue(),
        "unsubscribed": discord.Color.dark_grey(),
    }.get(tier, discord.Color.default())


# ── Verify button (self-service) ───────────────────────────────────────────────

class VerifyView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Verify Membership", style=discord.ButtonStyle.primary, emoji="🔐", custom_id="verify_membership")
    async def verify_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            discord_id = str(interaction.user.id)
            existing = db.get_member_by_discord(discord_id)
            if existing:
                # Already linked: re-check MemberPress and fix the role right here, so a member
                # who just upgraded or renewed never has to find another channel.
                await interaction.response.defer(ephemeral=True)
                embed = await resync_member_role(discord_id, existing, reason="verify-button-resync")
                await interaction.followup.send(embed=embed, ephemeral=True)
                return
            token = db.create_token(discord_id)
            url = f"{BOT_PUBLIC_URL}/verify-page?token={token}&discord_id={discord_id}"
            embed = discord.Embed(
                title="Verify Your Membership",
                description=(
                    "Click the button below to verify your CougConnect subscription.\n\n"
                    "You'll enter your CougConnect email address to confirm your subscription. "
                    "This link expires in **15 minutes**."
                ),
                color=discord.Color.blue(),
            )
            view = discord.ui.View()
            view.add_item(discord.ui.Button(label="Verify My Membership", url=url, style=discord.ButtonStyle.link, emoji="🔗"))
            await interaction.response.send_message(embed=embed, view=view, ephemeral=True)
        except Exception as e:
            log.error(f"Error in verify_button: {e}")
            try:
                await interaction.response.send_message("Something went wrong. Please try again in a moment.", ephemeral=True)
            except Exception:
                pass


async def resync_member_role(discord_id: str, record: dict, reason: str) -> discord.Embed:
    """Re-read MemberPress for a linked member and fix their tier role. Returns the reply embed."""
    member_obj, active_ids = await mp.get_member_and_active_ids(record["mp_member_id"], record["mp_email"])
    new_tier = mp.resolve_tier(active_ids)

    if new_tier == "unsubscribed":
        return discord.Embed(
            title="No Active Subscription Found",
            description=(
                f"We checked your account (`{record['mp_email']}`) but couldn't find an active membership.\n\n"
                "If you just subscribed or upgraded, it can take a few minutes. Try again shortly. "
                "Still wrong after that? Open a ticket in " + ob_channel("support") + "."
            ),
            color=discord.Color.dark_grey(),
        )

    old_tier = record["tier"]
    if new_tier != old_tier:
        db.log_tier_change(discord_id, record["mp_email"], old_tier, new_tier, reason=reason)
        db.upsert_member(discord_id, record["mp_member_id"], record["mp_email"], new_tier)
    await assign_role(int(discord_id), new_tier)
    apartment_slug = mp.get_apartment_slug(member_obj) if member_obj else None
    await assign_apartment_role(int(discord_id), apartment_slug)
    log.info(f"Resync ({reason}): discord_id={discord_id} {old_tier} → {new_tier}")

    if new_tier != old_tier:
        return discord.Embed(
            title="✅ Role Updated!",
            description=f"Your membership was confirmed and you now have the **{tier_label(new_tier)}** role.",
            color=tier_color(new_tier),
        )
    return discord.Embed(
        title="✅ You're all set",
        description=(
            f"Your account (`{record['mp_email']}`) is linked and your **{tier_label(new_tier)}** role is up to date.\n\n"
            f"Wrong email on file? Open a ticket in {ob_channel('support')}."
        ),
        color=tier_color(new_tier),
    )


# ── Re-sync button (unsubscribed channel) ─────────────────────────────────────

class ReSyncView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        self.add_item(discord.ui.Button(
            label="Upgrade Membership",
            url="https://cougconnect.com/account/",
            style=discord.ButtonStyle.link,
            emoji="⬆️",
        ))

    @discord.ui.button(label="Re-sync My Role", style=discord.ButtonStyle.success, emoji="🔄", custom_id="resync_role")
    async def resync_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer(ephemeral=True)
        discord_id = str(interaction.user.id)
        record = db.get_member_by_discord(discord_id)
        if not record:
            embed = discord.Embed(
                title="Not Verified",
                description=(
                    "Your Discord account isn't linked to a CougConnect membership yet.\n\n"
                    "Head to the verify channel and click **Verify Membership** to get started."
                ),
                color=discord.Color.red(),
            )
            await interaction.followup.send(embed=embed, ephemeral=True)
            return

        embed = await resync_member_role(discord_id, record, reason="resync-button")
        await interaction.followup.send(embed=embed, ephemeral=True)


# ── Message flagging (mods react 🚩 → log + delete) ───────────────────────────

class FlagReasonModal(discord.ui.Modal, title="Flag Reason"):
    reason = discord.ui.TextInput(
        label="Why was this message flagged?",
        style=discord.TextStyle.paragraph,
        required=True,
        max_length=500,
    )

    def __init__(self, flag_id: int, log_message: discord.Message):
        super().__init__()
        self.flag_id = flag_id
        self.log_message = log_message

    async def on_submit(self, interaction: discord.Interaction):
        db.set_flag_reason(self.flag_id, str(self.reason))
        embed = self.log_message.embeds[0]
        embed.add_field(name="Reason", value=str(self.reason), inline=False)
        await self.log_message.edit(embed=embed, view=None)
        await interaction.response.send_message("Reason saved.", ephemeral=True)


class FlagReasonView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Add Reason", style=discord.ButtonStyle.secondary, emoji="📝", custom_id="flag_add_reason")
    async def add_reason(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Flag id is carried in the log embed footer ("Flag #<id>") so the
        # button survives bot restarts without per-message state.
        try:
            flag_id = int(interaction.message.embeds[0].footer.text.split("#")[1])
        except (IndexError, ValueError, AttributeError):
            await interaction.response.send_message("Couldn't find the flag record for this log entry.", ephemeral=True)
            return
        await interaction.response.send_modal(FlagReasonModal(flag_id, interaction.message))


# ── AutoMod (AI tone moderation in selected channels) ─────────────────────────
# automod.py decides allow/review/remove; this section acts on it. In "log"
# (shadow) mode nothing is deleted and nobody is DMed — mods just see what the
# bot WOULD have done and mark it right/wrong so the rubric can be tuned.

_automod_sem = asyncio.Semaphore(4)


def _automod_record_spend(cost: float, usage):
    """automod.on_usage hook: log spend; fire the budget alert once per level per month."""
    month_total = db.add_automod_spend(cost)
    budget = automod.MONTHLY_BUDGET_USD
    if budget <= 0:
        return
    month = dt.now(timezone.utc).strftime("%Y-%m")
    if month_total >= budget:
        level = "over"
    elif month_total >= budget * automod.WARN_PCT / 100:
        level = "warn"
    else:
        return
    if db.claim_automod_budget_alert(month, level):
        asyncio.create_task(_automod_budget_alert(level, month_total, budget))


async def _automod_budget_alert(level: str, spent: float, budget: float):
    spend = db.get_automod_spend()
    day = dt.now(timezone.utc).day
    projected = spent / day * 30 if day else spent
    head = ("🚨 **AutoMod is over its monthly API budget**" if level == "over"
            else f"⚠️ **AutoMod has used {round(100 * spent / budget)}% of its monthly API budget**")
    body = (
        f"Month-to-date: **${spent:.2f}** of ${budget:.2f} ({spend['calls']:,} checks, "
        f"model `{automod.MODEL}`). On pace for about **${projected:.2f}** this month.\n"
        "AutoMod keeps running; nothing was turned off. To stop it, set `AUTOMOD_ENABLED=0` on Railway. "
        "To change the budget, set `AUTOMOD_MONTHLY_BUDGET_USD`."
    )
    await post_admin_log(f"{head}\n{body}")
    try:
        await send_report_email(
            f"CougConnect AutoMod: API spend {'over' if level == 'over' else 'nearing'} ${budget:.0f}/month",
            f"{head.replace('*', '')}\n\n{body.replace('*', '').replace('`', '')}\n",
        )
    except Exception as e:
        log.error(f"automod: budget alert email failed: {e}")


automod.on_usage = _automod_record_spend

AUTOMOD_MOD_REMOVED_DM = (
    "Hey, a moderator removed your message in **#{channel}** because it crossed from criticism "
    "into going after people. Criticism of the team is always welcome here; personal attacks aren't."
)

_CATEGORY_LABELS = {
    "personal_attack": "Personal attack", "athlete_attack": "Attack on an athlete",
    "member_attack": "Attack on a member", "trolling": "Trolling / baiting",
    "doom_spiral": "Doom-spiral", "pile_on": "Pile-on", "harassment": "Harassment",
    "borderline": "Borderline", "coach_insult": "Insult of a BYU coach",
    "team_shaming": "Shaming the team", "team_hate": "Hating on the team", "personnel_call": "Firing/benching call", "none": "—",
}


def _automod_applies(message: discord.Message) -> bool:
    if not automod.ENABLED or message.guild is None or message.guild.id != GUILD_ID:
        return False
    if message.author.bot or message.webhook_id or not message.content:
        return False
    ch = message.channel
    if ch.id not in automod.CHANNEL_IDS and getattr(ch, "parent_id", None) not in automod.CHANNEL_IDS:
        return False
    # Mods/admins are exempt.
    if isinstance(message.author, discord.Member) and ch.permissions_for(message.author).manage_messages:
        return False
    return automod.worth_checking(message.content)


def _automod_flag_id(interaction: discord.Interaction) -> int | None:
    try:
        return int(interaction.message.embeds[0].footer.text.split("#")[1].split()[0])
    except (IndexError, ValueError, AttributeError):
        return None


async def _automod_mod_only(interaction: discord.Interaction) -> bool:
    perms = getattr(interaction.user, "guild_permissions", None)
    if perms and perms.manage_messages:
        return True
    await interaction.response.send_message("Mods only.", ephemeral=True)
    return False


def _automod_audit(interaction: discord.Interaction, flag_id: int | None, action: str, detail: str | None = None):
    """Record which mod pressed which AutoMod button. Never let a logging failure break the button."""
    try:
        db.log_automod_action(flag_id, action, str(interaction.user.id), str(interaction.user), detail)
    except Exception as e:
        log.error(f"automod: audit log failed for flag_id={flag_id} action={action}: {e}")
    log.info(f"automod audit: {interaction.user} ({interaction.user.id}) -> {action} on flag #{flag_id}")


async def _automod_close_log(interaction: discord.Interaction, note: str):
    """Mark the card resolved: who/when, greyed out, buttons removed so it can't be pressed twice."""
    embed = interaction.message.embeds[0]
    embed.remove_field(next((i for i, f in enumerate(embed.fields) if f.name == "How to grade"), len(embed.fields)))
    when = discord.utils.format_dt(discord.utils.utcnow(), "R")
    embed.add_field(name="Resolved", value=f"{note} by {interaction.user.mention} {when}", inline=False)
    embed.color = discord.Color.dark_grey()
    await interaction.message.edit(embed=embed, view=None)


async def _automod_ignore(interaction: discord.Interaction, status: str | None):
    """Delete the card from the mod channel. No reply, no DM, nothing posted; only the audit log keeps it."""
    if not await _automod_mod_only(interaction):
        return
    flag_id = _automod_flag_id(interaction)
    if flag_id and status:
        db.set_flag_status(flag_id, status)
    _automod_audit(interaction, flag_id, "ignored")
    await interaction.response.defer()
    try:
        await interaction.message.delete()
    except discord.NotFound:
        pass


async def _automod_timeout(interaction: discord.Interaction, minutes: int):
    """Time out the card's author. The card stays open; the timeout is noted on it and in the audit log."""
    perms = getattr(interaction.user, "guild_permissions", None)
    if not (perms and perms.moderate_members):
        await interaction.response.send_message("You need **Timeout Members** permission for this.", ephemeral=True)
        return
    flag_id = _automod_flag_id(interaction)
    row = db.get_flag(flag_id) if flag_id else None
    if not row:
        await interaction.response.send_message("Couldn't find the record for this entry.", ephemeral=True)
        return
    label = f"{minutes} min" if minutes < 60 else f"{minutes // 60} hr"
    guild = interaction.guild
    member = guild.get_member(int(row["author_id"])) if guild else None
    if member is None and guild:
        try:
            member = await guild.fetch_member(int(row["author_id"]))
        except discord.NotFound:
            member = None
    if member is None:
        await interaction.response.send_message("That member isn't in the server anymore.", ephemeral=True)
        return
    try:
        await member.timeout(datetime.timedelta(minutes=minutes),
                             reason=f"AutoMod #{flag_id}: {label} timeout by {interaction.user}")
    except discord.Forbidden:
        await interaction.response.send_message(
            "I couldn't time them out. The bot needs **Timeout Members**, and its role has to sit above theirs.",
            ephemeral=True)
        return
    except discord.HTTPException as e:
        await interaction.response.send_message(f"Timeout failed: {e}", ephemeral=True)
        return
    _automod_audit(interaction, flag_id, "timeout", label)
    embed = interaction.message.embeds[0]
    note = f"⏱️ {label} by {interaction.user.mention} {discord.utils.format_dt(discord.utils.utcnow(), 'R')}"
    idx = next((i for i, f in enumerate(embed.fields) if f.name == "Timeouts"), None)
    if idx is None:
        embed.add_field(name="Timeouts", value=note, inline=False)
    else:
        embed.set_field_at(idx, name="Timeouts", value=(embed.fields[idx].value + "\n" + note)[:1024], inline=False)
    await interaction.response.edit_message(embed=embed)
    await interaction.followup.send(f"{member.mention} timed out for {label}.", ephemeral=True,
                                    allowed_mentions=discord.AllowedMentions.none())


AUTOMOD_WARN_DM = (
    "Hey, quick note from the CougConnect mods about your message in **#{channel}**. "
    "Criticism of the team is always welcome here; just keep it about the play, not the people. "
    "Thanks for being part of the community. 💙"
)


async def _automod_warn(interaction: discord.Interaction):
    """DM the author a friendly heads-up. Nothing is removed; the card stays open."""
    if not await _automod_mod_only(interaction):
        return
    flag_id = _automod_flag_id(interaction)
    row = db.get_flag(flag_id) if flag_id else None
    if not row:
        await interaction.response.send_message("Couldn't find the record for this entry.", ephemeral=True)
        return
    embed = interaction.message.embeds[0]
    if any(f.name == "Warned" for f in embed.fields):
        await interaction.response.send_message("They were already warned for this message.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    sent = await _dm_member(int(row["author_id"]), AUTOMOD_WARN_DM.format(channel=row["channel_name"]),
                            what="automod warning", ignore_dry_run=True)
    _automod_audit(interaction, flag_id, "warned", "DM sent" if sent else "DM failed (DMs closed?)")
    when = discord.utils.format_dt(discord.utils.utcnow(), "R")
    embed.add_field(name="Warned", value=(f"⚠️ by {interaction.user.mention} {when}" if sent else
                                          f"⚠️ by {interaction.user.mention} {when}, but the DM didn't go through (DMs closed?)"),
                    inline=False)
    await interaction.message.edit(embed=embed)
    await interaction.followup.send("Warning sent." if sent else "Couldn't DM them; they may have DMs off.", ephemeral=True)


def _add_timeout_buttons(view: discord.ui.View, prefix: str):
    """Second row of every AutoMod card: ⚠️ Warn, ⏱️ 10 min, ⏱️ 1 hr. custom_ids are per view so persistence works."""
    warn = discord.ui.Button(label="Warn", emoji="⚠️", style=discord.ButtonStyle.secondary,
                             custom_id=f"automod_{prefix}_warn", row=1)

    async def warn_cb(interaction: discord.Interaction):
        await _automod_warn(interaction)
    warn.callback = warn_cb
    view.add_item(warn)
    for minutes, label in ((10, "10 min"), (60, "1 hr")):
        btn = discord.ui.Button(label=f"Timeout {label}", emoji="⏱️", style=discord.ButtonStyle.secondary,
                                custom_id=f"automod_{prefix}_to{minutes}", row=1)

        async def cb(interaction: discord.Interaction, minutes=minutes):
            await _automod_timeout(interaction, minutes)
        btn.callback = cb
        view.add_item(btn)


async def _automod_delete(row: dict) -> str:
    """Delete the original message. Returns a short status for the log."""
    channel = bot.get_channel(int(row["channel_id"]))
    if channel is None:
        return "channel not found"
    try:
        msg = await channel.fetch_message(int(row["message_id"]))
        await msg.delete()
        return "deleted"
    except discord.NotFound:
        return "already gone"
    except discord.Forbidden:
        return "missing Manage Messages permission"



def _spotlight_sponsor_for(day: datetime.date, sponsors: list[dict]) -> dict:
    """Rotation by ISO week (2 slots/week), unless spotlight_overrides.json names a sponsor for this date."""
    name = (_load_json(SPONSOR_OVERRIDES_PATH) or {}).get(day.isoformat())
    if name:
        hit = next((s for s in sponsors if s.get("name") == name), None)
        if hit:
            return hit
        log.warning(f"spotlight override {day}: no sponsor named {name!r}; using the normal rotation")
    slot = SPONSOR_SPOTLIGHT_DAYS.get(day.weekday(), 0)
    return sponsors[(day.isocalendar().week * 2 + slot) % len(sponsors)]


async def _pin_spotlight(msg: discord.Message, sponsor_name: str):
    """Pin for SPONSOR_PIN_HOURS, drop Discord's 'pinned a message' notice, and record the unpin time."""
    try:
        await msg.pin(reason=f"Sponsor spotlight ({sponsor_name}), {SPONSOR_PIN_HOURS:g}h")
    except (discord.Forbidden, discord.HTTPException) as e:
        log.error(f"spotlight pin failed: {e}")
        return
    db.add_sponsor_pin(str(msg.id), str(msg.channel.id), sponsor_name,
                       dt.now(timezone.utc).replace(tzinfo=None) + datetime.timedelta(hours=SPONSOR_PIN_HOURS))
    try:   # the system "pinned a message" line is noise in #general
        async for m in msg.channel.history(limit=10, after=msg):
            if m.type == discord.MessageType.pins_add and m.reference and m.reference.message_id == msg.id:
                await m.delete()
                break
    except (discord.Forbidden, discord.HTTPException) as e:
        log.warning(f"spotlight: couldn't remove the pin notice: {e}")


def _sponsor_spotlight_message(sponsor: dict, today: datetime.date | None = None) -> tuple[str | None, discord.Embed, discord.ui.View | None]:
    """Build the Sponsor Spotlight: the OFFER leads (Eric, Nov 22 2026: 'we want people to click the link
    and buy stuff'), then the code, the sponsor's offer card image, and a Shop button straight to the link.
    Sponsors with no offer (Western Hearth asked for name only) keep the plain blurb."""
    url = (sponsor.get("url") or "").strip() or None
    offer = (sponsor.get("offer") or "").strip()
    # An offer with a deadline shows "⏳ <deadline_label>" and disappears (code, card, button too) once it passes.
    deadline = sponsor.get("deadline")
    if offer and deadline and (today or dt.now(timezone.utc).date()).isoformat() > deadline:
        offer = ""
    parts = []
    if offer:
        parts.append(f"**🎁 {offer}**")
        if sponsor.get("offer_detail"):
            parts.append(sponsor["offer_detail"])
        if deadline and sponsor.get("deadline_label"):
            parts.append(f"⏳ **{sponsor['deadline_label']}**")
        parts.append("")
    parts.append(sponsor.get("blurb", ""))
    if url:
        display = re.sub(r"^https?://(www\.)?", "", url).rstrip("/")
        parts.append(f"\n🔗 [{display}]({url})")
    embed = discord.Embed(
        title=f"🤝 Sponsor Spotlight: {sponsor['name']}",
        description="\n".join(parts).strip(),
        url=url,  # embed title links to the sponsor too
        color=discord.Color.from_rgb(26, 62, 240),
    )
    if offer and sponsor.get("code"):
        embed.add_field(name="Promo code", value=f"`{sponsor['code']}`", inline=True)
    if offer and sponsor.get("image"):
        embed.set_image(url=sponsor["image"])
    embed.set_footer(text="CougConnect sponsors keep this community running. Show them some love!")
    view = None
    if url and offer:
        view = discord.ui.View(timeout=None)
        view.add_item(discord.ui.Button(style=discord.ButtonStyle.link, label=sponsor.get("cta") or f"Shop {sponsor['name']}",
                                        url=url, emoji="🛒"))
    # Tag the sponsor in the message content (embed mentions don't ping)
    content = None
    if sponsor.get("discord_id"):
        content = f"Say thanks to <@{sponsor['discord_id']}>! 👏"
    elif sponsor.get("email"):
        record = db.get_member_by_email(sponsor["email"])
        if record:
            content = f"Say thanks to <@{record['discord_id']}>! 👏"
    return content, embed, view

async def _automod_dm(author_id: int, text: str, content: str):
    quoted = "\n".join("> " + line for line in content[:400].splitlines() or [""])
    await _dm_member(author_id, f"{text}\n\nYour message:\n{quoted}", what="automod DM", ignore_dry_run=True)


class AutoModTimeoutView(discord.ui.View):
    """Game-day auto timeout (message still up): lift it, remove the post, or clear the card."""
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Lift timeout", style=discord.ButtonStyle.secondary, emoji="↩️", custom_id="automod_lift_timeout")
    async def lift(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await _automod_mod_only(interaction):
            return
        flag_id = _automod_flag_id(interaction)
        row = db.get_flag(flag_id) if flag_id else None
        if not row:
            await interaction.response.send_message("Couldn't find the record for this entry.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        result = await _automod_lift_strike(interaction, flag_id, row)
        db.set_flag_status(flag_id, "overturned")
        _automod_audit(interaction, flag_id, "timeout_lifted", result)
        await _automod_close_log(interaction, f"↩️ {result}")
        await interaction.followup.send(result.capitalize() + ".", ephemeral=True)

    @discord.ui.button(label="Remove post", style=discord.ButtonStyle.danger, emoji="🗑️", custom_id="automod_timeout_remove")
    async def remove(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await _automod_mod_only(interaction):
            return
        flag_id = _automod_flag_id(interaction)
        row = db.get_flag(flag_id) if flag_id else None
        if not row:
            await interaction.response.send_message("Couldn't find the record for this entry.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        result = await _automod_delete(row)
        if result in ("deleted", "already gone"):
            db.set_flag_status(flag_id, "removed")
        _automod_audit(interaction, flag_id, "removed", result)
        await _automod_close_log(interaction, f"🗑️ Removed ({result})")
        await interaction.followup.send(f"Message {result}.", ephemeral=True)

    @discord.ui.button(label="Ignore", style=discord.ButtonStyle.secondary, emoji="🙈", custom_id="automod_timeout_ignore")
    async def ignore(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _automod_ignore(interaction, None)  # timeout stands; just clear the card


class AutoModRemovedView(discord.ui.View):
    """On a live removal: let a mod undo it."""
    def __init__(self):
        super().__init__(timeout=None)
        _add_timeout_buttons(self, "removed")

    @discord.ui.button(label="Restore", style=discord.ButtonStyle.secondary, emoji="↩️", custom_id="automod_restore")
    async def restore(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await _automod_mod_only(interaction):
            return
        flag_id = _automod_flag_id(interaction)
        row = db.get_flag(flag_id) if flag_id else None
        if not row:
            await interaction.response.send_message("Couldn't find the record for this entry.", ephemeral=True)
            return
        channel = bot.get_channel(int(row["channel_id"]))
        if channel is None:
            await interaction.response.send_message("Original channel not found.", ephemeral=True)
            return
        author = bot.get_user(int(row["author_id"]))
        embed = discord.Embed(description=row["content"][:4000], color=discord.Color.blurple())
        embed.set_author(name=f"{row['author_name']} (restored)",
                         icon_url=author.display_avatar.url if author else None)
        embed.set_footer(text="This message was removed by mistake and has been restored.")
        await channel.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())
        db.set_flag_status(flag_id, "overturned")
        # A wrong removal shouldn't leave the member timed out or up a ladder step.
        lifted = await _automod_lift_strike(interaction, flag_id, row)
        _automod_audit(interaction, flag_id, "restored", lifted)
        await _automod_close_log(interaction, "↩️ Restored" + ("" if lifted.startswith("no automatic") else f" ({lifted})"))
        await interaction.response.send_message("Restored.", ephemeral=True)

    @discord.ui.button(label="Ignore", style=discord.ButtonStyle.secondary, emoji="🙈", custom_id="automod_removed_ignore")
    async def ignore(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _automod_ignore(interaction, None)  # removal stands; just clear the card


class AutoModReviewView(discord.ui.View):
    """Borderline (message still up): mod removes or dismisses."""
    def __init__(self):
        super().__init__(timeout=None)
        _add_timeout_buttons(self, "review")

    @discord.ui.button(label="Remove", style=discord.ButtonStyle.danger, emoji="🗑️", custom_id="automod_review_remove")
    async def remove(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await _automod_mod_only(interaction):
            return
        flag_id = _automod_flag_id(interaction)
        row = db.get_flag(flag_id) if flag_id else None
        if not row:
            await interaction.response.send_message("Couldn't find the record for this entry.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        result = await _automod_delete(row)
        if result in ("deleted", "already gone"):
            db.set_flag_status(flag_id, "removed")
        if result == "deleted":
            await _automod_dm(int(row["author_id"]), AUTOMOD_MOD_REMOVED_DM.format(channel=row["channel_name"]), row["content"])
        _automod_audit(interaction, flag_id, "removed", result)
        await _automod_close_log(interaction, f"🗑️ Removed ({result})")
        await interaction.followup.send(f"Message {result}.", ephemeral=True)

    @discord.ui.button(label="Dismiss", style=discord.ButtonStyle.secondary, emoji="✅", custom_id="automod_review_dismiss")
    async def dismiss(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await _automod_mod_only(interaction):
            return
        flag_id = _automod_flag_id(interaction)
        if flag_id:
            db.set_flag_status(flag_id, "dismissed")
        _automod_audit(interaction, flag_id, "dismissed")
        await _automod_close_log(interaction, "✅ Dismissed (fine as-is)")
        await interaction.response.send_message("Dismissed.", ephemeral=True)

    @discord.ui.button(label="Ignore", style=discord.ButtonStyle.secondary, emoji="🙈", custom_id="automod_review_ignore")
    async def ignore(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _automod_ignore(interaction, "ignored")


class AutoModShadowView(discord.ui.View):
    """Shadow mode: nothing happened; mods grade the call so we can tune it."""
    def __init__(self):
        super().__init__(timeout=None)
        _add_timeout_buttons(self, "shadow")

    async def _grade(self, interaction: discord.Interaction, status: str, action: str, note: str):
        if not await _automod_mod_only(interaction):
            return
        flag_id = _automod_flag_id(interaction)
        if flag_id:
            db.set_flag_status(flag_id, status)
        _automod_audit(interaction, flag_id, action)
        await _automod_close_log(interaction, note)
        await interaction.response.send_message("Thanks, noted.", ephemeral=True)

    # custom_ids kept from the old "Right call / Wrong call" buttons so cards already posted still work.
    @discord.ui.button(label="Good flag", style=discord.ButtonStyle.success, emoji="👍", custom_id="automod_shadow_ok")
    async def ok(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._grade(interaction, "shadow_ok", "good_flag", "👍 Good flag")

    @discord.ui.button(label="False alarm", style=discord.ButtonStyle.secondary, emoji="👎", custom_id="automod_shadow_wrong")
    async def wrong(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._grade(interaction, "shadow_wrong", "false_alarm", "👎 False alarm")

    @discord.ui.button(label="Ignore", style=discord.ButtonStyle.secondary, emoji="🙈", custom_id="automod_shadow_ignore")
    async def ignore(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _automod_ignore(interaction, "shadow_ignored")


# message_id -> text we last classified. Lets the edit handler skip edits that
# didn't change the text (link unfurls, pins) even after the cache drops the message.
_automod_checked: "collections.OrderedDict[int, str]" = collections.OrderedDict()


def _automod_remember(message_id: int, content: str):
    _automod_checked[message_id] = content
    _automod_checked.move_to_end(message_id)
    while len(_automod_checked) > 5000:
        _automod_checked.popitem(last=False)


async def _automod_reply_target(message: discord.Message) -> tuple[str, str] | None:
    """(author, text) of the message this one replies to, so the classifier knows who's being answered."""
    ref = message.reference
    if ref is None or ref.message_id is None:
        return None
    target = ref.resolved if isinstance(ref.resolved, discord.Message) else None
    if target is None:
        try:
            target = await message.channel.fetch_message(ref.message_id)
        except (discord.NotFound, discord.Forbidden, discord.HTTPException):
            return None
    text = target.content or ("(" + ", ".join(a.filename for a in target.attachments) + ")" if target.attachments else "")
    return (target.author.display_name, text) if text else None


async def _automod_check(message: discord.Message, edited_from: str | None = None):
    """edited_from is set when this is a re-check after an edit ("" = original text unknown)."""
    _automod_remember(message.id, message.content)
    async with _automod_sem:
        try:
            context = []
            async for m in message.channel.history(limit=5, before=message):
                if m.content:
                    context.append((m.author.display_name, m.content))
            context.reverse()
        except (discord.Forbidden, discord.HTTPException):
            context = []
        reply_to = await _automod_reply_target(message)
        hot = _is_hot(message.channel)
        result = await automod.classify(
            message.content, message.author.display_name, getattr(message.channel, "name", "?"), context, reply_to,
            gameday=_is_gameday_channel(message.channel), heat=hot,
        )
        if result is not None:
            result["_heat"] = hot
    # Edits don't feed the mood monitor: the message was already counted once.
    if result and automod.MOOD_ENABLED and edited_from is None:
        target = message.channel if isinstance(message.channel, discord.TextChannel) else getattr(message.channel, "parent", None)
        if isinstance(target, discord.TextChannel) and target.id not in automod.MOOD_EXCLUDE_CHANNEL_IDS:
            hit = _mood_tracker.record(target.id, message.created_at.timestamp(), result.get("tone"))
            if hit:
                asyncio.create_task(_mood_act(target, hit))
    if not result or result["verdict"] == "allow":
        return
    await _automod_act(message, result, edited_from)


_mood_tracker = automod.MoodTracker()

# Heat mode: channel id -> unix time the heat ends. Set when the mood monitor trips LIVE (Eric, Nov 21 2026).
_heat_until: dict[int, float] = {}


def _heat_key(channel) -> int | None:
    """Threads share their parent channel's heat."""
    if isinstance(channel, discord.Thread):
        return channel.parent_id
    return getattr(channel, "id", None)


def _is_hot(channel) -> bool:
    if not automod.HEAT_ENABLED:
        return False
    k = _heat_key(channel)
    return k is not None and k not in automod.MOOD_EXCLUDE_CHANNEL_IDS and _heat_until.get(k, 0) > dt.now(timezone.utc).timestamp()


async def _mood_act(channel: discord.TextChannel, hit: dict):
    live = automod.MOOD_MODE == "live"
    db.log_mood_event(str(channel.id), channel.name, "live" if live else "shadow", hit["messages"], hit["negative"], hit["pct"])
    stats = (f"{hit['pct']}% of the last {hit['messages']} messages in {int(automod.MOOD_WINDOW_MIN)} min were frustrated "
             f"or hostile ({hit['hostile']} hostile).")
    reminder = secrets.choice(automod.MOOD_REMINDERS)
    heat_on = live and automod.HEAT_ENABLED
    slow = live and automod.MOOD_SLOWMODE_S and channel.slowmode_delay < automod.MOOD_SLOWMODE_S
    if heat_on:
        _heat_until[channel.id] = dt.now(timezone.utc).timestamp() + automod.HEAT_MIN * 60
        reminder += "\n\n" + automod.MOOD_HEAT_LINE.format(mins=int(automod.HEAT_MIN))
    if slow:
        reminder += ("\n" if heat_on else "\n\n") + automod.MOOD_SLOWMODE_LINE
    did = []
    if heat_on:
        did.append(f"🌡️ heat mode ON for {int(automod.HEAT_MIN)} min (1-min cooldowns instead of review flags)")
    if live:
        try:
            await channel.send(reminder, silent=True, allowed_mentions=discord.AllowedMentions.none())
            did.append("posted reminder")
        except (discord.Forbidden, discord.HTTPException) as e:
            did.append(f"⚠️ couldn't post reminder ({e})")
        if slow:
            try:
                prev = channel.slowmode_delay
                await channel.edit(slowmode_delay=automod.MOOD_SLOWMODE_S, reason="Mood monitor: channel heating up")
                db.schedule_slowmode_restore(
                    str(channel.id), prev,
                    dt.now(timezone.utc).replace(tzinfo=None) + datetime.timedelta(minutes=automod.MOOD_SLOWMODE_MIN),
                )
                did.append(f"slowmode {automod.MOOD_SLOWMODE_S}s for {int(automod.MOOD_SLOWMODE_MIN)} min")
            except discord.Forbidden:
                did.append("⚠️ couldn't set slowmode (bot needs **Manage Channel** here)")
            except discord.HTTPException as e:
                did.append(f"⚠️ slowmode failed ({e})")
    embed = discord.Embed(
        title=("🌡️ Mood monitor: channel heating up" if live else "[SHADOW] 🌡️ Mood monitor would step in"),
        description=stats, color=discord.Color.orange() if live else discord.Color.light_grey(),
        timestamp=discord.utils.utcnow(),
    )
    embed.add_field(name="Channel", value=channel.mention, inline=True)
    embed.add_field(name="Action", value=", ".join(did) if live else
                    "Would post a reminder" + (f" + {automod.MOOD_SLOWMODE_S}s slowmode for {int(automod.MOOD_SLOWMODE_MIN)} min" if automod.MOOD_SLOWMODE_S else "")
                    + (f" + turn on heat mode for {int(automod.HEAT_MIN)} min" if automod.HEAT_ENABLED else ""), inline=True)
    embed.add_field(name="Reminder text", value=reminder[:1024], inline=False)
    embed.set_footer(text=f"Won't fire again in this channel for {int(automod.MOOD_COOLDOWN_MIN)} min")
    log_channel = bot.get_channel(FLAG_LOG_CHANNEL_ID)
    if log_channel:
        try:
            await log_channel.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())
        except Exception as e:
            log.error(f"mood: failed to post mod log: {e}")
    log.info(f"mood: {'live' if live else 'shadow'} trigger in #{channel.name}: {stats}")


def _history_line(h: dict) -> str:
    if not (h["automod"] or h["manual"] or h["timeouts"] or h.get("warnings")):
        return "First flag. Nothing else in the last 30 days."
    parts = [f"**{h['automod']}** earlier AutoMod flag{'s' if h['automod'] != 1 else ''}"]
    if h["automod"]:
        parts.append(f"{h['confirmed']} confirmed by mods · {h['false_alarms']} false alarm{'s' if h['false_alarms'] != 1 else ''}")
    if h["manual"]:
        parts.append(f"🚩 {h['manual']} member flag{'s' if h['manual'] != 1 else ''}")
    if h.get("warnings"):
        parts.append(f"⚠️ {h['warnings']} warning{'s' if h['warnings'] != 1 else ''}")
    if h["timeouts"]:
        parts.append(f"⏱️ {h['timeouts']} timeout{'s' if h['timeouts'] != 1 else ''}")
    return " · ".join(parts)


def _is_gameday_channel(channel) -> bool:
    return getattr(channel, "id", None) in GAMEDAY_CHANNEL_IDS or getattr(channel, "parent_id", None) in GAMEDAY_CHANNEL_IDS


def _mins_label(m: int) -> str:
    return f"{m} min" if m < 60 else f"{m // 60} hr" if m % 60 == 0 else f"{m} min"


BASKETBALL_CHANNEL_IDS = {1050104741692178432}   # #🏀-byubasketball


def _strike_sport(channel) -> str:
    """Which ladder a strike in this channel counts on. Threads follow their parent;
    anything that isn't basketball (rivalry, college football) counts as football."""
    for cid in (getattr(channel, "id", None), getattr(channel, "parent_id", None)):
        if cid is None:
            continue
        sport = "basketball" if cid in BASKETBALL_CHANNEL_IDS else db.gameday_sport_of(cid)
        if sport:
            return sport
    return "football"


async def _gameday_strike(member, flag_id: int, reason: str, sport: str, min_step: int = 0) -> tuple[int | None, int, str | None]:
    """Next step on the timeout ladder. Returns (minutes or None if it failed, strike number, problem).
    min_step skips the bottom of the ladder (a firing call starts at step 1 = 5 min)."""
    prior = db.count_strikes(str(member.id), GAMEDAY_STRIKE_WINDOW_DAYS, sport)
    minutes = GAMEDAY_TIMEOUT_LADDER[min(max(prior, min_step), len(GAMEDAY_TIMEOUT_LADDER) - 1)]
    if not isinstance(member, discord.Member):
        return None, prior + 1, "author isn't a server member anymore"
    try:
        await member.timeout(datetime.timedelta(minutes=minutes), reason=f"AutoMod #{flag_id} (game day, strike {prior + 1}): {reason}"[:500])
    except discord.Forbidden:
        return None, prior + 1, "couldn't time them out (their role is above the bot's, or Timeout Members is missing)"
    except discord.HTTPException as e:
        return None, prior + 1, f"timeout failed: {e}"
    db.add_strike(str(member.id), flag_id, minutes, sport)
    db.log_automod_action(flag_id, "auto_timeout", str(bot.user.id), "AutoMod (game day)", f"{minutes} min, strike {prior + 1}")
    return minutes, prior + 1, None


async def _vent_nudge(message: discord.Message, minutes: int) -> str | None:
    """After a ladder timeout: DM on the Nth 5-min timeout, public @mention on long ones. Returns a card note."""
    author = message.author
    if minutes == 5 and db.count_strikes_of(str(author.id), GAMEDAY_STRIKE_WINDOW_DAYS, 5, _strike_sport(message.channel)) == VENT_DM_AFTER_5MIN:
        if not VENT_SERVER_INVITE:
            return f"Would DM the vent-server invite (2nd 5-min timeout), but VENT_SERVER_INVITE isn't set."
        sent = await _dm_member(author.id, VENT_DM.format(link=VENT_SERVER_INVITE), what="AutoMod vent-server DM", ignore_dry_run=True)
        return "DM'd the vent-server invite (2nd 5-min timeout)." if sent else "⚠️ Couldn't DM the vent-server invite (DMs closed?)."
    if minutes >= VENT_PUBLIC_MIN:
        if not VENT_SERVER_INVITE:
            return f"Would post the vent-server invite publicly ({_mins_label(minutes)} timeout), but VENT_SERVER_INVITE isn't set."
        try:
            await message.channel.send(VENT_PUBLIC.format(mention=author.mention, link=VENT_SERVER_INVITE), silent=True,
                                       allowed_mentions=discord.AllowedMentions(users=[author], everyone=False, roles=False))
            return f"Posted the vent-server invite in {message.channel.mention} ({_mins_label(minutes)} timeout)."
        except (discord.Forbidden, discord.HTTPException) as e:
            return f"⚠️ Couldn't post the vent-server invite: {e}"
    return None


async def _automod_lift_strike(interaction: discord.Interaction, flag_id: int, row: dict) -> str:
    """Void the strike for this flag and end the member's timeout if it's still running."""
    strike = db.void_strike(flag_id)
    member = interaction.guild.get_member(int(row["author_id"])) if interaction.guild else None
    if not strike:
        # Heat-mode cooldowns have no strike; still end the timeout if it's running.
        if member and member.is_timed_out() and row.get("status") == "timeout":
            try:
                await member.timeout(None, reason=f"AutoMod #{flag_id}: lifted by {interaction.user}")
            except discord.HTTPException as e:
                return f"lifting the timeout failed: {e}"
            return "timeout lifted (no strike on this one)"
        return "no automatic timeout on this one"
    if member and member.is_timed_out():
        try:
            await member.timeout(None, reason=f"AutoMod #{flag_id}: lifted by {interaction.user}")
        except discord.HTTPException as e:
            return f"strike voided, but lifting the timeout failed: {e}"
        return "timeout lifted, strike voided"
    return "strike voided (timeout had already ended)"


def _automod_mode_for(channel) -> str:
    """Game-day channels run GAMEDAY_AUTOMOD_MODE; everything else runs AUTOMOD_MODE."""
    cid = getattr(channel, "id", None)
    pid = getattr(channel, "parent_id", None)
    if cid in GAMEDAY_CHANNEL_IDS or pid in GAMEDAY_CHANNEL_IDS:
        return GAMEDAY_AUTOMOD_MODE
    return automod.MODE


async def _automod_act(message: discord.Message, result: dict, edited_from: str | None = None):
    verdict = result["verdict"]
    mode = _automod_mode_for(message.channel)
    # Calls to fire/bench/cut someone are deleted + timed out in EVERY watched
    # channel, even where AutoMod is otherwise shadow-only (Eric, Nov 7 2026).
    # Same for "I hate this team"-type posts (Eric, Nov 14 2026).
    firing = verdict == "remove" and result.get("category") in ("personnel_call", "team_hate")
    live = mode in ("live", "review") or firing    # real cards (not [SHADOW])
    auto_remove = mode == "live" or firing         # only "live" (or a firing call) deletes on its own
    history = db.get_author_flag_history(str(message.author.id), days=30)  # before this flag is logged
    channel = message.channel
    attachments = ", ".join(a.url for a in message.attachments)
    content = message.content + (f"\n[attachments: {attachments}]" if attachments else "")
    gameday_live = auto_remove and _is_gameday_channel(channel)
    # Heat mode: a "timeout" outside live game-day chat is a flat HEAT_TIMEOUT_MIN cooldown, no strike (Eric, Nov 21 2026).
    heat_timeout = bool(result.get("_heat")) and verdict == "timeout" and not gameday_live
    if heat_timeout:
        live = True
    if verdict == "timeout" and not gameday_live and not heat_timeout:
        verdict = "review"   # timeouts are only automatic in live game-day chat (or a hot channel)
    status = ("removed" if verdict == "remove" and auto_remove else
              "timeout" if verdict == "timeout" else "open") if live else "shadow"
    flag_id = db.log_flagged_message(
        str(message.id), str(channel.id), getattr(channel, "name", "?"),
        str(message.author.id), str(message.author), content,
        str(bot.user.id), "AutoMod (AI)",
        source="automod", verdict=verdict, status=status,
        reason=result.get("reason"), category=result.get("category"),
    )

    if heat_timeout:
        title, color = "🌡️ Heat-mode cooldown: message still up, author sits out a minute", discord.Color.gold()
    elif verdict == "timeout":
        title, color = "🤖 AutoMod Timeout: message still up, author on cooldown", discord.Color.gold()
    elif verdict == "remove" and auto_remove:
        title, color = "🤖 AutoMod Removed", discord.Color.red()
    elif verdict == "remove":
        title, color = "🤖 AutoMod: likely over the line, still up, needs a mod", discord.Color.red()
    else:
        title, color = "🤖 AutoMod Review: still up, needs a look", discord.Color.orange()
    if not live:
        title = f"[SHADOW] 🤖 Would {'remove' if verdict == 'remove' else 'flag for review'}"
        color = discord.Color.light_grey()
    if edited_from is not None:
        title += " (✏️ after an edit)"

    embed = discord.Embed(title=title, color=color, timestamp=discord.utils.utcnow())
    embed.add_field(name="Author", value=f"{message.author.mention} ({message.author})", inline=True)
    embed.add_field(name="Channel", value=f"{channel.mention} · [jump]({message.jump_url})", inline=True)
    embed.add_field(name="Category", value=_CATEGORY_LABELS.get(result.get("category"), result.get("category") or "—"), inline=True)
    embed.add_field(name="Why", value=(result.get("reason") or "—")[:1024], inline=False)
    embed.add_field(name="Content" if edited_from is None else "Content (after edit)",
                    value=(message.content or "(no text)")[:1024], inline=False)
    if edited_from is not None:
        embed.add_field(name="Before the edit",
                        value=(edited_from or "(original text not in the bot's memory)")[:1024], inline=False)
    if attachments:
        embed.add_field(name="Attachments", value=attachments[:1024], inline=False)
    embed.add_field(name="Author history (30 days)", value=_history_line(history), inline=False)

    note = None
    # Game-day strike: timeouts always, removals too unless GAMEDAY_TIMEOUT_ON_REMOVE=0.
    # An edit never adds a second strike for the same message.
    timeout_line = ""
    if edited_from is None and (firing or (gameday_live and (verdict == "timeout" or (verdict == "remove" and GAMEDAY_TIMEOUT_ON_REMOVE)))):
        sport = _strike_sport(channel)
        minutes, strike_no, problem = await _gameday_strike(message.author, flag_id, result.get("reason") or verdict, sport,
                                                            min_step=1 if result.get("category") == "personnel_call" else 0)
        if minutes:
            embed.add_field(name="⏱️ Auto timeout", value=f"**{_mins_label(minutes)}** ({sport} strike {strike_no} in "
                            f"{GAMEDAY_STRIKE_WINDOW_DAYS:g} days). **Lift timeout** voids the strike.", inline=False)
            vent = await _vent_nudge(message, minutes)
            if vent:
                embed.add_field(name="🌋 Vent server", value=vent[:1024], inline=False)
            # A 1-minute timeout is over before the DM is read, so it gets no DM
            # (Eric, Nov 6). A removal still DMs about the removal, minus this line.
            if minutes > 1:
                timeout_line = (f"\n\n⏱️ You're on a **{_mins_label(minutes)} timeout** in the server. "
                                "Timeouts get longer each time it happens.")
            else:
                embed.add_field(name="DM", value="No timeout DM (1 min).", inline=False)
        else:
            note = f"⚠️ Auto timeout not applied: {problem}."
    elif heat_timeout and edited_from is None:
        mins = automod.HEAT_TIMEOUT_MIN
        try:
            await message.author.timeout(datetime.timedelta(minutes=mins), reason=f"AutoMod #{flag_id} (heat mode cooldown, no strike)"[:500])
            db.log_automod_action(flag_id, "heat_timeout", str(bot.user.id), "AutoMod (heat mode)", f"{mins} min, no strike")
            embed.add_field(name="🌡️ Heat-mode cooldown", value=f"**{_mins_label(mins)}**, no strike (channel is in heat mode). "
                            "**Lift timeout** ends it early.", inline=False)
            if mins > 1:
                timeout_line = f"\n\n⏱️ You're on a **{_mins_label(mins)} cooldown** while the channel cools off."
        except (discord.Forbidden, discord.HTTPException, AttributeError) as e:
            note = f"⚠️ Heat-mode cooldown not applied: {e}."
    if verdict == "timeout":
        dm_text = (result.get("dm_text") or "").strip() or (
            f"Hey, quick cooldown in **#{getattr(channel, 'name', '?')}**. Game-day chat is for reacting to the game; "
            "keep the frustration on specific plays instead of shaming the team.")
        if timeout_line:
            await _automod_dm(message.author.id, dm_text + timeout_line, message.content)
    if auto_remove and verdict == "remove":
        try:
            await message.delete()
        except discord.Forbidden:
            note = "⚠️ Couldn't delete: missing **Manage Messages** in this channel."
            db.set_flag_status(flag_id, "open")
        except discord.NotFound:
            pass
        else:
            dm_text = (result.get("dm_text") or "").strip() or AUTOMOD_MOD_REMOVED_DM.format(channel=getattr(channel, "name", "?"))
            await _automod_dm(message.author.id, dm_text + timeout_line, message.content)
        recent = db.count_recent_flags_for_author(str(message.author.id), days=7)
        if recent >= 3:
            embed.add_field(name="⚠️ Repeat", value=f"{recent} removals in the last 7 days. Mods may want a timeout.", inline=False)
    if note:
        embed.add_field(name="Problem", value=note, inline=False)
    if not live:
        good = "you'd have removed it too" if verdict == "remove" else "worth a mod's look"
        bad = "it should stay up" if verdict == "remove" else "it's fine, shouldn't have been flagged"
        embed.add_field(name="How to grade", value=(
            f"👍 **Good flag**: {good}\n👎 **False alarm**: {bad}\n"
            "🙈 **Ignore**: delete this card without grading (still in `/automod-audit`)"
        ), inline=False)
    embed.set_footer(text=f"AutoMod #{flag_id} · {automod.MODEL}")

    if not live:
        view = AutoModShadowView()
    elif verdict == "timeout":
        view = AutoModTimeoutView()
    elif auto_remove and verdict == "remove" and not note:
        view = AutoModRemovedView()
    else:
        view = AutoModReviewView()

    log_channel = bot.get_channel(FLAG_LOG_CHANNEL_ID)
    if log_channel:
        try:
            card = await log_channel.send(embed=embed, view=view, allowed_mentions=discord.AllowedMentions.none())
            db.set_flag_card(flag_id, str(card.id))
        except Exception as e:
            log.error(f"automod: failed to post mod log for flag_id={flag_id}: {e}")
    log.info(f"automod: {'live' if live else 'shadow'} {verdict} message {message.id} in #{getattr(channel, 'name', '?')} (flag_id={flag_id})")


# ── Jersey form (admin sends via /send-jersey-form, member fills it in a DM) ──

# Only used to register the persistent view at startup. The DM itself is built
# from the lists WordPress returns, and WordPress validates every pick — these
# just have to be non-empty for discord.py to accept the selects.
JERSEY_COLORS_FALLBACK = ["Royal Blue", "Navy", "White"]
JERSEY_SIZES_FALLBACK = [
    "Youth S", "Youth M", "Youth L", "Youth XL",
    "Adult S", "Adult M", "Adult L", "Adult XL", "Adult 2XL", "Adult 3XL",
    "Women's S", "Women's M", "Women's L", "Women's XL", "Women's XXL",
]


# Forms whose submit is mid-flight to WordPress, so a second modal sent in the
# same few seconds can't slip past the completed_at check.
_jersey_submitting: set[str] = set()


class JerseyDetailsModal(discord.ui.Modal, title="Your CougConnect jersey"):
    number = discord.ui.TextInput(label="Number (0–99)", min_length=1, max_length=2, placeholder="47")
    name_on_back = discord.ui.TextInput(label="Name on the back (up to 15 letters)", max_length=15, placeholder="BACHMEIER")
    address = discord.ui.TextInput(
        label="Shipping address",
        style=discord.TextStyle.paragraph,
        max_length=200,
        placeholder="123 N Main St Apt 4, Provo, UT 84604",
    )

    def __init__(self, form: dict):
        super().__init__()
        self.form = form
        if form.get("address"):
            self.address.default = form["address"]

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(thinking=True)
        form = self.form
        discord_id = str(interaction.user.id)

        # The details window can be opened twice before either is sent; only the
        # first submit counts. Re-read, because self.form is from button time.
        latest = db.get_jersey_form(form["message_id"]) or {}
        if latest.get("completed_at") or form["message_id"] in _jersey_submitting:
            await interaction.followup.send("This jersey form was already submitted. Need a change? Message an admin.")
            await close_jersey_form_message(interaction.message)
            return
        _jersey_submitting.add(form["message_id"])
        try:
            await self._submit(interaction, form, discord_id)
        finally:
            _jersey_submitting.discard(form["message_id"])

    async def _submit(self, interaction: discord.Interaction, form: dict, discord_id: str):
        status, body = await wp_link.jersey_claim(
            discord_id,
            form.get("email") or "",
            jersey_color=form.get("jersey_color"),
            shirt_size=form.get("shirt_size"),
            jersey_number=str(self.number).strip(),
            name_on_back=str(self.name_on_back).strip(),
            address=str(self.address).strip(),
            sent_by=form.get("sent_by") or "",
            claim_id=form.get("claim_id"),
        )

        if status == 0:
            await interaction.followup.send("⚠️ Couldn't reach the site just now. Nothing was saved — press the button and try again in a minute.")
            return
        if status != 200:
            msg = body.get("message") or "That didn't go through. Nothing was saved."
            await interaction.followup.send(f"⚠️ {msg}\n\nPress **Enter number, name & address** to try again — your picks are kept.")
            return

        claim = body.get("claim") or {}
        db.complete_jersey_form(form["message_id"], str(self.address).strip(), int(body.get("id") or 0) or None)
        where = f"{claim.get('addr1', '')}, {claim.get('city', '')}, {claim.get('state', '')} {claim.get('zip', '')}"
        embed = discord.Embed(
            title="✅ Your giveaway jersey is in the queue" if body.get("status") == "created" else "✅ Jersey details updated",
            description=(
                f"**{claim.get('jersey_color')} · {claim.get('shirt_size')}**\n"
                f"#{claim.get('jersey_number')} {claim.get('name_on_back')}\n\n"
                f"Shipping to: {where}\n\n"
                "It goes in with the next supplier order. Need to change something? Message an admin "
                "before it's ordered. You can also follow it on your CougConnect account page."
            ),
            color=discord.Color(0x1A3AFF),
        )
        await interaction.followup.send(embed=embed)
        await close_jersey_form_message(interaction.message)
        log.info(f"Jersey form {body.get('status')}: discord_id={discord_id} {claim.get('jersey_color')} {claim.get('shirt_size')} #{claim.get('jersey_number')}")
        if body.get("status") == "created":
            await post_admin_log(
                f"👕 **{interaction.user}** filled in their giveaway jersey form (sent by {form.get('sent_by') or 'an admin'}): "
                f"{claim.get('jersey_color')} {claim.get('shirt_size')} · #{claim.get('jersey_number')} {claim.get('name_on_back')} "
                f"— {body.get('queued')} waiting for an order."
            )


async def close_jersey_form_message(message: discord.Message | None):
    """Strip the menus and button off a submitted form so it can't be sent
    again. A new giveaway means a new DM from /send-jersey-form."""
    if not message:
        return
    embed = discord.Embed(
        title="👕 Your CougConnect jersey — submitted",
        description="This form is closed. Your details are in the message below.\n\nNeed a change? Message an admin before it's ordered.",
        color=discord.Color(0x1A3AFF),
    )
    embed.set_footer(text="CougConnect")
    try:
        await message.edit(embed=embed, view=None)
    except discord.HTTPException as e:
        log.warning(f"Couldn't close jersey form message {message.id}: {e}")


class JerseyFormView(discord.ui.View):
    """Persistent: every DM shares these custom_ids, and the picks are read back
    from jersey_forms by the DM's message id, so a redeploy mid-form is harmless
    and a member with two giveaway DMs has two separate jerseys."""

    def __init__(self, colors: list[str] | None = None, sizes: list[str] | None = None):
        super().__init__(timeout=None)
        colors = (colors or JERSEY_COLORS_FALLBACK)[:25]
        sizes = (sizes or JERSEY_SIZES_FALLBACK)[:25]
        self.color_select.options = [discord.SelectOption(label=c, value=c) for c in colors]
        self.size_select.options = [discord.SelectOption(label=z, value=z) for z in sizes]

    async def _form(self, interaction: discord.Interaction) -> dict | None:
        form = db.get_jersey_form(str(interaction.message.id)) if interaction.message else None
        if not form or form["discord_id"] != str(interaction.user.id):
            await interaction.response.send_message("This jersey form isn't open anymore — ask an admin to send a new one.", ephemeral=True)
            return None
        if form.get("completed_at"):
            # Forms submitted before closing existed still show their controls.
            await interaction.response.send_message("This jersey form was already submitted. Need a change? Message an admin.", ephemeral=True)
            await close_jersey_form_message(interaction.message)
            return None
        return form

    @discord.ui.select(placeholder="1. Pick a color", custom_id="jersey_form_color", options=[discord.SelectOption(label="-")], row=0)
    async def color_select(self, interaction: discord.Interaction, select: discord.ui.Select):
        if not await self._form(interaction):
            return
        db.set_jersey_pick(str(interaction.message.id), "jersey_color", select.values[0])
        await interaction.response.defer()

    @discord.ui.select(placeholder="2. Pick a size", custom_id="jersey_form_size", options=[discord.SelectOption(label="-")], row=1)
    async def size_select(self, interaction: discord.Interaction, select: discord.ui.Select):
        if not await self._form(interaction):
            return
        db.set_jersey_pick(str(interaction.message.id), "shirt_size", select.values[0])
        await interaction.response.defer()

    @discord.ui.button(label="3. Enter number, name & address", style=discord.ButtonStyle.primary, emoji="👕", custom_id="jersey_form_details", row=2)
    async def details_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        form = await self._form(interaction)
        if not form:
            return
        missing = [label for key, label in (("jersey_color", "a color"), ("shirt_size", "a size")) if not form.get(key)]
        if missing:
            await interaction.response.send_message(f"Pick {' and '.join(missing)} from the menus first.", ephemeral=True)
            return
        await interaction.response.send_modal(JerseyDetailsModal(form))


@bot.listen("on_member_update")
async def _gameday_role_guard(before: discord.Member, after: discord.Member):
    """Channels & Roles lets anyone tick "Game day chats". Only paid members keep it: if the role was JUST
    added and the member holds no paid/eligible role, take it back (the channels are paid-only)."""
    if not GAMEDAY_ROLE_ID or after.bot:
        return
    if any(r.id == GAMEDAY_ROLE_ID for r in before.roles) or not any(r.id == GAMEDAY_ROLE_ID for r in after.roles):
        return
    if any(r.id in _gameday_eligible_role_ids() for r in after.roles):
        return
    try:
        await after.remove_roles(discord.Object(GAMEDAY_ROLE_ID), reason="Game Day chats are for paid members")
        log.info(f"gameday: removed self-assigned Game Day role from unpaid member {after.id}")
    except Exception as e:
        log.error(f"gameday role guard failed for {after.id}: {e}")


@bot.event
async def on_member_join(member: discord.Member):
    """First contact. A new joiner can only see three channels, so say the one
    thing that matters — verify — and hand them the button to do it from the DM."""
    if member.bot or member.guild.id != GUILD_ID:
        return
    db.record_join(str(member.id))
    existing = db.get_member_by_discord(str(member.id))
    if existing and existing["tier"] in PAID_TIERS:
        # A rejoin: restore the role they already earned and skip the tour.
        try:
            await assign_role(member.id, existing["tier"])
        except Exception as e:
            log.error(f"Role restore on rejoin failed for discord_id={member.id}: {e}")
        if ONBOARDING_JOIN_DM:
            # Members who connected from the website arrive here already linked
            # but without the guide — send the full welcome, not a "welcome back".
            await send_welcome_dm(member.id, existing["tier"], None, existing.get("mp_email"))
        return
    if not ONBOARDING_JOIN_DM:
        return
    sent = await _dm_member(member.id, _join_dm_text(), view=_join_dm_view(), what="join DM")
    log.info(f"Join DM {'sent' if sent else 'not delivered'} to discord_id={member.id}")


@bot.event
async def on_message(message: discord.Message):
    # The onboarding DMs say "reply here" — route those replies to the admin log
    # so a human actually sees them. Guild messages pass straight through.
    if message.guild is None and not message.author.bot and message.content:
        await post_admin_log(f"💬 **DM reply from** <@{message.author.id}> ({message.author}): {message.content[:1500]}")
    elif _automod_applies(message):
        # Background task: the classifier call must never delay command handling.
        asyncio.create_task(_automod_check(message))
    elif tickets.ENABLED and message.guild and message.guild.id == GUILD_ID and tickets.is_ticket_channel(message.channel):
        asyncio.create_task(_ticket_on_message(message))
    await bot.process_commands(message)


@bot.event
async def on_guild_channel_create(channel):
    """Ticket Tool just opened a ticket: start tracking it (the opener is filled in from its welcome message)."""
    if tickets.ENABLED and channel.guild.id == GUILD_ID and tickets.is_ticket_channel(channel):
        db.ticket_open(channel.id, channel.name)
        log.info(f"tickets: watching new ticket #{channel.name}")


@bot.event
async def on_raw_message_edit(payload: discord.RawMessageUpdateEvent):
    """Re-run AutoMod when a message's text changes in a watched channel."""
    if not (automod.ENABLED and automod.CHECK_EDITS) or payload.guild_id != GUILD_ID:
        return
    data = payload.data
    # Link unfurls also arrive as edits; a real text edit carries edited_timestamp.
    if "content" not in data or not data.get("edited_timestamp"):
        return
    new_text = data["content"]
    before = payload.cached_message.content if payload.cached_message else _automod_checked.get(payload.message_id)
    if before is not None and before == new_text:
        return
    channel = bot.get_channel(payload.channel_id)
    if channel is None or (channel.id not in automod.CHANNEL_IDS
                           and getattr(channel, "parent_id", None) not in automod.CHANNEL_IDS):
        return
    try:
        message = await channel.fetch_message(payload.message_id)
    except (discord.NotFound, discord.Forbidden, discord.HTTPException):
        return
    if _automod_applies(message):
        asyncio.create_task(_automod_check(message, edited_from=before or ""))


@bot.event
async def on_raw_reaction_add(payload: discord.RawReactionActionEvent):
    if payload.guild_id != GUILD_ID or str(payload.emoji) != FLAG_EMOJI:
        return
    guild = get_guild()
    if not guild:
        return
    flagger = guild.get_member(payload.user_id)
    if not flagger or flagger.bot or not flagger.guild_permissions.manage_messages:
        return
    channel = guild.get_channel(payload.channel_id) or bot.get_channel(payload.channel_id)
    if not channel:
        return
    try:
        message = await channel.fetch_message(payload.message_id)
    except (discord.NotFound, discord.Forbidden):
        return

    content = message.content or "(no text — embed/attachment only)"
    attachments = ", ".join(a.url for a in message.attachments)
    flag_id = db.log_flagged_message(
        str(message.id), str(channel.id), getattr(channel, "name", "?"),
        str(message.author.id), str(message.author),
        message.content + (f"\n[attachments: {attachments}]" if attachments else ""),
        str(flagger.id), str(flagger),
    )

    embed = discord.Embed(
        title="🚩 Message Flagged & Deleted",
        color=discord.Color.red(),
        timestamp=discord.utils.utcnow(),
    )
    author_flags = db.count_flags_for_author(str(message.author.id))
    embed.add_field(name="Author", value=f"{message.author.mention} ({message.author})", inline=True)
    embed.add_field(name="Author's Flag Count", value=f"{author_flags} total", inline=True)
    embed.add_field(name="Channel", value=channel.mention, inline=True)
    embed.add_field(name="Flagged by", value=flagger.mention, inline=True)
    embed.add_field(name="Content", value=content[:1024], inline=False)
    if attachments:
        embed.add_field(name="Attachments", value=attachments[:1024], inline=False)
    embed.set_footer(text=f"Flag #{flag_id}")

    log_channel = bot.get_channel(FLAG_LOG_CHANNEL_ID)
    if log_channel:
        try:
            await log_channel.send(embed=embed, view=FlagReasonView())
        except Exception as e:
            log.error(f"Failed to post flag log for flag_id={flag_id}: {e}")

    try:
        await message.delete()
        log.info(f"Flagged message {message.id} in #{getattr(channel, 'name', '?')} deleted (flag_id={flag_id}, by {flagger})")
    except discord.Forbidden:
        log.error(f"Missing permission to delete flagged message {message.id} in #{getattr(channel, 'name', '?')} (flag_id={flag_id})")
        if log_channel:
            await log_channel.send(f"⚠️ Flag #{flag_id}: I couldn't delete the message — missing **Manage Messages** in {channel.mention}.")
    except discord.NotFound:
        pass


# ── Slash commands ─────────────────────────────────────────────────────────────

async def _link_member_core(user: discord.Member, email: str) -> tuple[bool, str, str | None]:
    """Link a Discord member to a MemberPress account by email. Returns (ok, staff message, tier)."""
    mp_member = await mp.get_member_by_email(email)
    if not mp_member:
        return False, f"❌ No MemberPress account found for `{email}`.", None

    mp_id = mp_member.get("id")
    active_ids = mp.active_ids_from_member_object(mp_member)
    if not active_ids:
        # Email search showed no active memberships. Confirm with a direct fetch
        # before trusting it — a flaky by-id lookup must not fabricate an unsubscribe.
        confirm_tier, _ = await mp.resolve_tier_or_none(mp_id, email)
        if confirm_tier is None:
            log.warning(f"link-member: {email} found by email but status unconfirmable — aborting to avoid false downgrade")
            return False, (f"⚠️ Found `{email}` but couldn't confirm their membership status right now "
                           "(MemberPress API error). **No role assigned.** Try again in a minute."), None
        tier = confirm_tier
    else:
        tier = mp.resolve_tier(active_ids)

    existing = db.get_member_by_discord(str(user.id))
    old_tier = existing["tier"] if existing else "none"
    db.log_tier_change(str(user.id), email, old_tier, tier, reason="link-member")
    db.upsert_member(str(user.id), mp_id, email, tier)
    db.mark_unlinked_verified(mp_id)
    success = await assign_role(user.id, tier)
    asyncio.create_task(wp_link.push_link(email, user.id, user.display_name))
    if success:
        return True, f"✅ Linked **{user.display_name}** to `{email}` — assigned **{tier_label(tier)}** role.", tier
    return False, "⚠️ Saved link but couldn't assign role — check role IDs in config.", tier


# ── Support tickets: answer members in Ticket Tool channels (support_tickets.py) ──

_ticket_timers: dict[int, asyncio.Task] = {}
TICKET_LINK_FOOTER = "ticket-link"


def _ticket_staff_channel():
    return bot.get_channel(tickets.STAFF_CHANNEL_ID or ADMIN_LOG_CHANNEL_ID)


def _ticket_is_staff(user, channel) -> bool:
    return isinstance(user, discord.Member) and channel.permissions_for(user).manage_messages


async def _ticket_find_opener(channel) -> int | None:
    """Ticket Tool's welcome message @mentions the member who opened the ticket."""
    try:
        async for m in channel.history(limit=10, oldest_first=True):
            if m.author.bot and m.author.id != bot.user.id and m.mentions:
                return m.mentions[0].id
    except (discord.Forbidden, discord.HTTPException):
        pass
    return None


async def _ticket_on_message(message: discord.Message):
    ch = message.channel
    if message.author.id == bot.user.id:
        return
    row = db.ticket_get(ch.id)
    if message.author.bot:  # Ticket Tool's welcome: remember who opened it, then greet them
        if message.mentions and not (row and row.get("opener_id")):
            db.ticket_open(ch.id, ch.name, message.mentions[0].id)
        if message.mentions:
            await _ticket_greet(ch, message.mentions[0])
        return
    if not (row and row.get("opener_id")):
        db.ticket_open(ch.id, ch.name, await _ticket_find_opener(ch))
        row = db.ticket_get(ch.id)
    if _ticket_is_staff(message.author, ch):
        # A person is on it: the assistant steps out of this ticket for good.
        if not row["staff_joined"]:
            db.ticket_update(ch.id, staff_joined=1)
            t = _ticket_timers.pop(ch.id, None)
            if t:
                t.cancel()
        return
    if not row.get("opener_id") or str(message.author.id) != row["opener_id"]:
        return
    if row["staff_joined"] or row["handed_off"] or row["bot_replies"] >= tickets.MAX_REPLIES:
        return
    t = _ticket_timers.pop(ch.id, None)
    if t:
        t.cancel()
    _ticket_timers[ch.id] = asyncio.create_task(_ticket_respond_later(ch, message.author))


def _ticket_budget_check(month_total: float):
    budget = tickets.MONTHLY_BUDGET_USD
    if budget <= 0:
        return
    if month_total >= budget:
        level = "over"
    elif month_total >= budget * tickets.BUDGET_WARN_PCT / 100:
        level = "warn"
    else:
        return
    if db.claim_automod_budget_alert("tickets:" + dt.now(timezone.utc).strftime("%Y-%m"), level):
        asyncio.create_task(_ticket_budget_alert(level, month_total, budget))


async def _ticket_budget_alert(level: str, spent: float, budget: float):
    if level == "over":
        head = f"🚨 **Support-ticket assistant hit its ${budget:.0f}/month budget**"
        body = ("It now hands every ticket to staff without calling Claude, until the month resets. "
                "To raise the cap, set `TICKETS_MONTHLY_BUDGET_USD` on Railway.")
    else:
        head = f"⚠️ **Support-ticket assistant has used {round(100 * spent / budget)}% of its ${budget:.0f}/month budget**"
        body = f"Month-to-date: **${spent:.2f}**. Still answering. At ${budget:.0f} it switches to hand-off only."
    await post_admin_log(f"{head}\n{body}")
    try:
        await send_report_email(f"CougConnect ticket assistant: {'over' if level == 'over' else 'nearing'} ${budget:.0f}/month",
                                f"{head.replace('*', '')}\n\n{body.replace('*', '').replace('`', '')}\n")
    except Exception as e:
        log.error(f"tickets: budget alert email failed: {e}")


TICKET_GREETING = (
    "Hey {mention} 👋 Thanks for reaching out! What can we help you with? Tell me what's going on and I'll "
    "answer right here.\n\nIf it's about getting into the Discord or verifying, include the **email you used "
    "at checkout** on cougconnect.com."
)


async def _ticket_greet(ch, opener):
    """Greet the member the moment Ticket Tool opens the ticket (live mode, members only, once)."""
    if not tickets.LIVE:
        return
    row = db.ticket_get(ch.id)
    if not row or row.get("greeted") or row.get("staff_joined"):
        return
    member = ch.guild.get_member(opener.id) if getattr(ch, "guild", None) else None
    if member is None or _ticket_is_staff(member, ch):
        return  # staff opening a ticket as a group chat: stay out
    db.ticket_update(ch.id, greeted=1)
    try:
        await ch.send(TICKET_GREETING.format(mention=member.mention),
                      allowed_mentions=discord.AllowedMentions(users=[member]))
    except (discord.Forbidden, discord.HTTPException) as e:
        log.error(f"tickets: couldn't greet in #{ch.name}: {e}")


async def _ticket_member_status(opener: discord.abc.User) -> str:
    rec = db.get_member_by_discord(str(opener.id))
    if rec:
        return (f"This Discord account IS linked to a CougConnect membership; the bot's records say tier "
                f"'{tier_label(rec['tier'])}'. If they say they renewed/upgraded and the role is wrong, pressing Verify Membership in #verification re-checks and fixes it.")
    return "This Discord account is NOT linked to a CougConnect membership yet (not verified)."


async def _ticket_email_lookup(email: str) -> tuple[str, bool]:
    """Read-only MemberPress check for the staff card. Returns (summary, has_active_membership)."""
    try:
        m = await mp.get_member_by_email(email)
    except Exception as e:
        return f"MemberPress lookup failed ({e!r})", False
    if not m:
        return "No CougConnect account with this email", False
    active = mp.active_ids_from_member_object(m)
    if not active:
        return f"Account found (MP #{m.get('id')}), **no active membership**", False
    return f"Active **{tier_label(mp.resolve_tier(active))}** membership (MP #{m.get('id')})", True


async def _ticket_respond_later(ch, opener):
    try:
        await asyncio.sleep(tickets.DEBOUNCE_S)
    except asyncio.CancelledError:
        return
    _ticket_timers.pop(ch.id, None)
    row = db.ticket_get(ch.id)
    if not row or row["staff_joined"] or row["handed_off"] or row["bot_replies"] >= tickets.MAX_REPLIES:
        return
    try:
        history = [m async for m in ch.history(limit=40, oldest_first=True)]
    except (discord.Forbidden, discord.HTTPException) as e:
        log.warning(f"tickets: can't read #{ch.name}: {e}")
        return
    transcript, member_text = [], []
    for m in history:
        if m.author.id == bot.user.id:
            who = "CougConnect assistant"
        elif m.author.bot:
            continue  # Ticket Tool boilerplate
        elif str(m.author.id) == row["opener_id"]:
            who = "Member"
        else:
            who = "Staff" if _ticket_is_staff(m.author, ch) else "Other"
        text = m.content or ""
        if m.attachments:
            text += f" [attached {len(m.attachments)} file(s)/screenshot(s) — you can't see them]"
        if text.strip():
            transcript.append((who, text))
            if who == "Member":
                member_text.append(m.content or "")
    if not transcript or transcript[-1][0] != "Member":
        return

    over_member = db.ticket_member_calls_today(row["opener_id"]) >= tickets.MEMBER_DAILY_MAX
    over_budget = tickets.MONTHLY_BUDGET_USD > 0 and db.ticket_month_cost() >= tickets.MONTHLY_BUDGET_USD
    if over_member or over_budget:
        # No Claude call: hand straight to a person.
        result = {**tickets.FALLBACK, "staff_note": (
            f"Member hit the assistant's daily limit ({tickets.MEMBER_DAILY_MAX} answers/day)." if over_member
            else f"Assistant is over its ${tickets.MONTHLY_BUDGET_USD:.0f}/month budget, so every ticket goes to staff.")}
        log.warning(f"tickets: #{ch.name} capped ({'member daily' if over_member else 'monthly budget'}), handing off")
    else:
        result = await tickets.draft_reply(transcript, await _ticket_member_status(opener))
        _ticket_budget_check(db.ticket_record_usage(row["opener_id"], result.get("cost", 0.0)))
    db.ticket_update(ch.id, add_cost=result.get("cost", 0.0))
    handoff = result["action"] == "handoff"
    emails = tickets.find_emails("\n".join(member_text))
    staff_ch = _ticket_staff_channel()

    if tickets.LIVE:
        try:
            await ch.send(result["reply"], allowed_mentions=discord.AllowedMentions.none())
        except (discord.Forbidden, discord.HTTPException) as e:
            log.error(f"tickets: couldn't post in #{ch.name}: {e}")
            return
        db.ticket_update(ch.id, bot_replies=row["bot_replies"] + 1, handed_off=1 if handoff else 0)
    else:
        db.ticket_update(ch.id, bot_replies=row["bot_replies"] + 1, handed_off=1 if handoff else 0)

    if not staff_ch:
        return
    color = discord.Color.orange() if handoff else discord.Color.green()
    if tickets.LIVE:
        title = f"🙋 Ticket needs a person: #{ch.name}" if handoff else f"🤖 Answered ticket #{ch.name}"
    else:
        title = f"[SHADOW] #{ch.name}: would {'hand off' if handoff else 'answer'}"
    embed = discord.Embed(title=title, url=ch.jump_url, color=color)
    embed.add_field(name="Member asked", value=("\n".join(member_text)[-900:] or "—"), inline=False)
    embed.add_field(name="Assistant reply" + ("" if tickets.LIVE else " (NOT sent)"),
                    value=result["reply"][:1000], inline=False)
    if result.get("staff_note"):
        embed.add_field(name="Note", value=result["staff_note"][:500], inline=False)
    embed.set_footer(text=f"{result.get('topic')} · {tickets.MODEL} · ${result.get('cost', 0):.3f}")
    # Only shout for hand-offs in live mode; answered tickets and shadow drafts are quiet.
    await staff_ch.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())

    # Verification with an email: give staff a one-tap link instead of typing /link-member.
    if emails and result.get("topic") == "verification" and not db.get_member_by_discord(str(opener.id)):
        email = emails[-1]
        summary, active = await _ticket_email_lookup(email)
        card = discord.Embed(title=f"🔗 Link this member? #{ch.name}", url=ch.jump_url,
                             color=discord.Color.blue() if active else discord.Color.dark_grey())
        card.add_field(name="Discord", value=f"<@{opener.id}>", inline=True)
        card.add_field(name="Email they gave", value=f"`{email}`", inline=True)
        card.add_field(name="MemberPress", value=summary, inline=False)
        card.set_footer(text=f"{TICKET_LINK_FOOTER}|{opener.id}|{email}|{ch.id}")
        await staff_ch.send(embed=card, view=TicketLinkView() if active else None,
                            allowed_mentions=discord.AllowedMentions.none())


class TicketLinkView(discord.ui.View):
    """Staff button on the 'Link this member?' card. Same work as /link-member."""
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Link them", style=discord.ButtonStyle.success, emoji="🔗", custom_id="ticket_link_member")
    async def link(self, interaction: discord.Interaction, button: discord.ui.Button):
        perms = getattr(interaction.user, "guild_permissions", None)
        if not (perms and perms.manage_roles):
            await interaction.response.send_message("Staff only.", ephemeral=True)
            return
        try:
            tag, uid, email, chan_id = interaction.message.embeds[0].footer.text.split("|")
            assert tag == TICKET_LINK_FOOTER
        except Exception:
            await interaction.response.send_message("Couldn't read this card.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        guild = get_guild()
        member = guild.get_member(int(uid)) if guild else None
        if not member:
            await interaction.followup.send("That member isn't in the server anymore.", ephemeral=True)
            return
        ok, msg, tier = await _link_member_core(member, email)
        await interaction.followup.send(msg, ephemeral=True)
        if not ok:
            return
        try:
            await interaction.message.edit(view=None, content=f"✅ Linked by {interaction.user.mention}")
        except discord.HTTPException:
            pass
        ticket_ch = bot.get_channel(int(chan_id))
        if ticket_ch:
            try:
                await ticket_ch.send(
                    f"<@{uid}> you're all set! Your Discord is now linked to your CougConnect membership "
                    f"and you have the **{tier_label(tier)}** role. Your channels should show up now.")
            except discord.HTTPException:
                pass


@bot.tree.command(name="link-member", description="Manually link a Discord user to their CougConnect account")
@app_commands.describe(user="Discord member to link", email="Their CougConnect email address")
@app_commands.default_permissions(manage_roles=True)
async def link_member(interaction: discord.Interaction, user: discord.Member, email: str):
    await interaction.response.defer(ephemeral=True)
    _, msg, _ = await _link_member_core(user, email)
    await interaction.followup.send(msg, ephemeral=True)


@bot.tree.command(name="send-jersey-form", description="Giveaway: DM a member a form to pick a jersey — adds an extra one to the site's jersey queue")
@app_commands.describe(user="Giveaway winner to send the jersey form to")
@app_commands.default_permissions(administrator=True)
async def send_jersey_form(interaction: discord.Interaction, user: discord.Member):
    await interaction.response.defer(ephemeral=True)
    if user.bot:
        await interaction.followup.send("❌ That's a bot.", ephemeral=True)
        return

    record = db.get_member_by_discord(str(user.id))
    email = record["mp_email"] if record else ""
    status, body = await wp_link.jersey_claim(user.id, email, check=True)

    if status == 0:
        await interaction.followup.send("⚠️ Couldn't reach the site (or CCSB_TENURE_URL/KEY aren't set). Nothing sent.", ephemeral=True)
        return
    if status == 404 and body.get("code") == "rest_no_route":
        await interaction.followup.send("⚠️ The site doesn't have the jersey route yet — cc-shirt-batches 1.26.1 needs to be installed. Nothing sent.", ephemeral=True)
        return
    if status == 404:
        await interaction.followup.send(
            f"❌ {user.mention} isn't linked to a CougConnect account, so there's no queue entry to attach a jersey to. "
            "Link them with `/link-member` first. Nothing sent.",
            ephemeral=True,
        )
        return
    if status != 200:
        await interaction.followup.send(f"⚠️ Site said HTTP {status}: {body.get('message') or body}. Nothing sent.", ephemeral=True)
        return

    if "jerseys" not in body:
        # cc-shirt-batches 1.26.0 would file this as their free Gold jersey.
        await interaction.followup.send("⚠️ The site is on an older cc-shirt-batches — install 1.26.1 so this counts as an extra giveaway jersey. Nothing sent.", ephemeral=True)
        return

    # Giveaways are always an EXTRA jersey (source 'giveaway' on the site), so
    # nothing they already hold — free Gold claim, purchase, earlier win — blocks it.
    sent_by = interaction.user.display_name

    embed = discord.Embed(
        title="👕 Pick your CougConnect jersey",
        description=(
            "You won a custom BYU replica jersey! 🎉 Three quick steps:\n\n"
            "**1.** Pick a color\n**2.** Pick a size\n**3.** Hit the button and add your number, "
            "the name for the back, and where to ship it\n\n"
            "The form closes once you submit, so double-check your picks first."
        ),
        color=discord.Color(0x1A3AFF),
    )
    embed.set_footer(text="CougConnect")

    try:
        dm = await user.send(embed=embed, view=JerseyFormView(body.get("colors"), body.get("sizes")))
    except discord.Forbidden:
        await interaction.followup.send(f"❌ {user.mention} has DMs from server members turned off, so the form couldn't be delivered.", ephemeral=True)
        return
    except discord.HTTPException as e:
        await interaction.followup.send(f"❌ Couldn't DM {user.mention}: {e}", ephemeral=True)
        return

    db.create_jersey_form(str(dm.id), str(user.id), body.get("email") or email, sent_by, body.get("address") or "")
    have = int(body.get("jerseys") or 0)
    note = f" They already have {have} jersey{'s' if have != 1 else ''} on the site; this adds another." if have else ""
    await interaction.followup.send(f"✅ Sent the jersey form to {user.mention} ({body.get('name')}, {body.get('tier') or 'no tier'}).{note}", ephemeral=True)
    log.info(f"/send-jersey-form: {sent_by} -> discord_id={user.id} ({body.get('email')})")


@bot.tree.command(name="unlink-member", description="Remove a member's CougConnect link and set to Unsubscribed")
@app_commands.describe(user="Discord member to unlink")
@app_commands.default_permissions(administrator=True)
async def unlink_member(interaction: discord.Interaction, user: discord.Member):
    await interaction.response.defer(ephemeral=True)
    existing = db.get_member_by_discord(str(user.id))
    if not existing:
        await interaction.followup.send(f"❌ {user.display_name} has no linked account.", ephemeral=True)
        return
    db.remove_member(str(user.id))
    await assign_role(user.id, "unsubscribed")
    asyncio.create_task(wp_link.push_unlink(existing["mp_email"]))
    await interaction.followup.send(f"✅ Unlinked **{user.display_name}** and set role to Unsubscribed.", ephemeral=True)


@bot.tree.command(name="sync-member", description="Re-fetch membership status from MemberPress and update role")
@app_commands.describe(user="Discord member to sync")
@app_commands.default_permissions(manage_roles=True)
async def sync_member(interaction: discord.Interaction, user: discord.Member):
    await interaction.response.defer(ephemeral=True)
    existing = db.get_member_by_discord(str(user.id))
    if not existing:
        await interaction.followup.send(f"❌ {user.display_name} has no linked account. Use `/link-member` first.", ephemeral=True)
        return

    tier, member_obj = await mp.resolve_tier_or_none(existing["mp_member_id"], existing["mp_email"])
    if tier is None:
        await interaction.followup.send(
            f"⚠️ Couldn't reach MemberPress for **{user.display_name}** (`{existing['mp_email']}`) right now — "
            "the API returned an error. **Role left unchanged.** Try again in a minute.",
            ephemeral=True,
        )
        log.warning(f"sync-member: {existing['mp_email']} unreachable in MemberPress — role left unchanged")
        return
    if tier != existing["tier"]:
        db.log_tier_change(str(user.id), existing["mp_email"], existing["tier"], tier, reason="sync-member")
    db.upsert_member(str(user.id), existing["mp_member_id"], existing["mp_email"], tier)
    await assign_role(user.id, tier)
    apartment_slug = mp.get_apartment_slug(member_obj) if member_obj else None
    if tier in PAID_TIERS:
        await assign_apartment_role(user.id, apartment_slug)
    else:
        await assign_apartment_role(user.id, None)
    await interaction.followup.send(
        f"✅ Synced **{user.display_name}** — current tier: **{tier_label(tier)}**", ephemeral=True
    )


# ── /upgrade (member-facing) ──────────────────────────────────────────────────

# Cheapest first. Royal sits between Insider and Silver at $20/mo and carries no
# perks above Insider, so it is only ever offered UPWARD — a Silver or Gold
# member is never shown it. Nobody gets nudged into paying less by accident.
UPGRADE_LADDER = ("insider", "royal", "silver", "gold")

# What each rung adds over the one below it, in the member's own terms. Royal's
# copy has to be honest that it adds nothing but the gesture — that IS the tier.
UPGRADE_PITCH = {
    "royal": ("👑", "Royal", "$20/mo",
              "Everything you have now, nothing taken away. It exists for members who want to put "
              "more behind the athletes — and you get your own role and colour in here for it."),
    "silver": ("🥈", "Silver", "$39.99/mo",
               "Adds the Silver & Gold channel, a swag box, the $55 member jersey price, and $25 in "
               "store credit every year you stay."),
    "gold": ("🥇", "Gold", "$99.99/mo",
             "Everything in Silver, plus the Gold lounge, your own custom jersey free, and $55 in "
             "store credit every year you stay."),
}

# Annual levels (Basic / Silver / Gold annual). Switching plans inside the
# MemberPress upgrade group CANCELS the old subscription outright — no proration,
# no credit for the rest of a paid year — so annual members are pointed at a
# human before they click anything. Env override so a new annual level can be
# added without a deploy.
ANNUAL_MEMBERSHIP_IDS = {
    int(x) for x in os.getenv("MEMBERPRESS_ANNUAL_IDS", "6698,6699,6700").split(",") if x.strip().isdigit()
}


def change_plan_url() -> str:
    """MemberPress's own change-plan popup, on the account page.

    Deliberately NOT a direct /register/ link. A member who registers for a
    second level while one is still live ends up holding BOTH subscriptions and
    paying for both, with no sign anything is wrong — the bot resolves their role
    from the highest tier and they look fine. The account page routes through the
    upgrade group, which cancels the old subscription as part of the switch.
    """
    return f"{ob_url('account').rstrip('/')}/?action=subscriptions"


@bot.tree.command(name="upgrade", description="See what the tiers above yours add, and change your plan")
async def upgrade_cmd(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)

    record = db.get_member_by_discord(str(interaction.user.id))
    if not record:
        await interaction.followup.send(
            "Your Discord account isn't linked to a CougConnect membership yet. Head to "
            f"{ob_chan_md('verification')}, click **Verify Membership**, and this will work.",
            ephemeral=True,
        )
        return

    # Read the tier live rather than trusting the cached role. Someone who
    # upgraded on the site an hour ago must not be pitched what they just bought,
    # and a member object we cannot fetch means "don't know" — never "unsubscribed".
    member_obj, active_ids = await mp.get_member_and_active_ids(record["mp_member_id"], record["mp_email"])
    if member_obj is None:
        await interaction.followup.send(
            "⚠️ Couldn't reach the site just now, so I can't tell what you're on. "
            "Nothing changed — try again in a minute.",
            ephemeral=True,
        )
        return

    tier = mp.resolve_tier(active_ids)

    view = discord.ui.View(timeout=None)
    view.add_item(discord.ui.Button(
        label="Change my plan", url=change_plan_url(), style=discord.ButtonStyle.link, emoji="⬆️",
    ))

    if tier == "unsubscribed":
        await interaction.followup.send(
            f"Your account (`{record['mp_email']}`) doesn't have an active membership right now. "
            "You can start one again from your account page — the years you already put in are still on it.",
            view=view,
            ephemeral=True,
        )
        return

    above = list(UPGRADE_LADDER[UPGRADE_LADDER.index(tier) + 1:]) if tier in UPGRADE_LADDER else []

    if not above:
        await interaction.followup.send(
            "You're on **Gold** — the top of the ladder, and the tier that makes most of this possible. "
            "There's nothing above it to sell you. Thank you.",
            ephemeral=True,
        )
        return

    annual = bool(set(active_ids) & ANNUAL_MEMBERSHIP_IDS)
    description = "Here's what the tiers above yours add. Nothing changes until you confirm it on the account page."
    if annual:
        # Ahead of the button, not below it — by the time they have clicked
        # through and confirmed, the paid term is already gone.
        description = (
            "**You're on an annual plan.** Switching cancels the rest of your paid year with no refund, "
            f"so ask in {ob_chan_md('support')} first and we'll work it out properly.\n\n" + description
        )

    embed = discord.Embed(
        title=f"You're on {tier_label(tier)}",
        description=description,
        color=tier_color(tier),
    )
    for slug in above:
        emoji, name, price, blurb = UPGRADE_PITCH[slug]
        embed.add_field(name=f"{emoji} {name} — {price}", value=blurb, inline=False)

    await interaction.followup.send(embed=embed, view=view, ephemeral=True)
    log.info(f"/upgrade shown to discord_id={interaction.user.id} tier={tier} annual={annual}")


ACCESS_KINDS = {
    "silver": {"room": "the Silver channel", "earned": "They're earned at three years with CougConnect.", "field": "silver_access_until"},
    "gold": {"room": "the Gold Lounge", "earned": "Silver members earn them at three and four years with CougConnect.", "field": "gold_access_until"},
}


async def _access_command(interaction: discord.Interaction, kind: str):
    """Show, and on a confirmed click spend, an earned month of access."""
    k = ACCESS_KINDS[kind]
    await interaction.response.defer(ephemeral=True)

    status, body = await wp_link.silver_access(interaction.user.id, check=True, kind=kind)

    if status == 0:
        await interaction.followup.send("⚠️ Couldn't reach the site just now. Nothing changed — try again in a minute.", ephemeral=True)
        return
    if status == 404:
        await interaction.followup.send(
            "You don't have a CougConnect account linked to Discord yet. Link it from your account page and this will work.",
            ephemeral=True,
        )
        return

    passes = int(body.get("passes") or 0)
    until = str(body.get("until") or "")
    days = int(body.get("days") or 30)

    if until:
        extra = f" You have **{passes}** more saved for another time." if passes else ""
        await interaction.followup.send(f"You're in {k['room']} until **{until}**.{extra}", ephemeral=True)
        return

    if passes < 1:
        await interaction.followup.send(
            f"You don't have a month in {k['room']} saved right now. {k['earned']}",
            ephemeral=True,
        )
        return

    # Spending it is deliberate — confirm rather than burning it on a mistyped
    # command, since the whole point is choosing the moment.
    view = discord.ui.View(timeout=120)
    button = discord.ui.Button(label=f"Start my {days} days", style=discord.ButtonStyle.primary)

    async def on_click(click: discord.Interaction):
        if click.user.id != interaction.user.id:
            await click.response.send_message("That isn't yours to spend.", ephemeral=True)
            return
        st, bd = await wp_link.silver_access(click.user.id, kind=kind)
        if st == 200:
            await click.response.edit_message(
                content=f"Done — you're in {k['room']} until **{bd.get('until')}**. "
                        f"It may take a minute for the channel to appear.",
                view=None,
            )
            try:
                target = [(str(click.user.id), {k["field"]: bd.get("until") or "", "active": True})]
                if kind == "gold":
                    await bot.sync_gold_lounge(target)
                else:
                    await bot.sync_silver_access(target)
            except Exception as e:
                log.error(f"immediate {kind} access role add failed for {click.user.id}: {e}")
        else:
            await click.response.edit_message(content=f"⚠️ {bd.get('message') or 'That did not go through. Nothing was used.'}", view=None)

    button.callback = on_click
    view.add_item(button)

    await interaction.followup.send(
        f"You have **{passes}** month{'s' if passes != 1 else ''} in {k['room']} saved. "
        f"It doesn't expire, so there's no rush — start it when there's something worth being in there for.",
        view=view,
        ephemeral=True,
    )


@bot.tree.command(name="silver-access", description="Start your earned month in the Silver channel, or see what you have saved")
async def silver_access_cmd(interaction: discord.Interaction):
    await _access_command(interaction, "silver")


@bot.tree.command(name="gold-lounge", description="Start your earned month in the Gold Lounge, or see what you have saved")
async def gold_lounge_cmd(interaction: discord.Interaction):
    await _access_command(interaction, "gold")


@bot.tree.command(name="sync-access", description="Reconcile Silver Access and Gold Lounge roles against WordPress now")
@app_commands.default_permissions(administrator=True)
async def sync_access(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)

    if not SILVER_ACCESS_ROLE_ID:
        await interaction.followup.send("❌ DISCORD_ROLE_SILVER_ACCESS_ID is not set.", ephemeral=True)
        return

    tenure = await mp.get_tenure_map()
    if tenure is None:
        # None means "could not fetch", never "nobody qualifies" — acting on it
        # would strip the role from everyone who has it.
        await interaction.followup.send("⚠️ Couldn't reach the tenure endpoint. **Nothing changed.**", ephemeral=True)
        return

    targets = _milestone_targets(tenure)
    await bot.sync_silver_access(targets)
    await bot.sync_gold_lounge(targets)

    holders = [m.display_name for m in interaction.guild.members
               if any(r.id == SILVER_ACCESS_ROLE_ID for r in m.roles)]
    lounge = [m.display_name for m in interaction.guild.members
              if any(r.id == GOLD_LOUNGE_ROLE_ID for r in m.roles)]
    await interaction.followup.send(
        f"✅ Reconciled against {len(targets)} linked members. "
        f"Silver Access is held by **{len(holders)}**"
        + (": " + ", ".join(holders[:15]) if holders else "")
        + f". Gold Lounge (earned) by **{len(lounge)}**"
        + (": " + ", ".join(lounge[:15]) if lounge else "."),
        ephemeral=True,
    )


@bot.tree.command(name="sponsor-watch", description="Show sponsor subscriptions and run the sponsor alert check now")
@app_commands.default_permissions(administrator=True)
async def sponsor_watch_cmd(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    actions = await run_sponsor_watch("manual")
    try:
        subs = await sponsor_watch.fetch_sponsor_subs()
    except Exception as e:
        await interaction.followup.send(f"⚠️ MemberPress fetch failed: {e}", ephemeral=True)
        return
    lines = [f"`{s['id']}` {s['name'] or s['email']} — {sponsor_watch.tier_name(s['membership_id'])}, "
             f"{s['status']}, paid through {s['paid_through'].strftime('%b %-d') if s['paid_through'] else '—'}"
             for s in sorted(subs, key=lambda s: s["status"] != "active")
             if s["has_payment"]]
    await interaction.followup.send(
        ("**Actions this run:**\n" + "\n".join(actions) if actions else "No new sponsor alerts.")
        + f"\nIntake email to new sponsors: **{'ON' if SPONSOR_INTAKE_EMAIL else 'OFF'}**\n\n"
        + "\n".join(lines)[:1700],
        ephemeral=True,
    )


@bot.tree.command(name="lookup-email", description="Find which Discord account is linked to an email address")
@app_commands.describe(email="The CougConnect email to look up")
@app_commands.default_permissions(manage_roles=True)
async def lookup_email(interaction: discord.Interaction, email: str):
    record = db.get_member_by_email(email.strip().lower())
    if not record:
        await interaction.response.send_message(f"❌ No Discord account is linked to `{email}`.", ephemeral=True)
        return
    try:
        user = await bot.fetch_user(int(record["discord_id"]))
        user_display = f"{user.mention} (`{user.name}` — ID: `{record['discord_id']}`)"
    except Exception:
        user_display = f"Unknown user (ID: `{record['discord_id']}`)"
    embed = discord.Embed(title="Email Lookup", color=tier_color(record["tier"]))
    embed.add_field(name="Email", value=record["mp_email"], inline=False)
    embed.add_field(name="Discord Account", value=user_display, inline=False)
    embed.add_field(name="Tier", value=tier_label(record["tier"]), inline=True)
    embed.add_field(name="Member since", value=(record.get("first_paid") or "—"), inline=True)
    embed.add_field(name="Discord linked", value=record["linked_at"][:10] if record["linked_at"] else "—", inline=True)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="get-info", description="Show the email address tied to a Discord user")
@app_commands.describe(user="Discord member to look up")
@app_commands.default_permissions(manage_roles=True)
async def get_info(interaction: discord.Interaction, user: discord.Member):
    await interaction.response.defer(ephemeral=True)
    record = db.get_member_by_discord(str(user.id))
    if not record:
        await interaction.followup.send(f"❌ **{user.display_name}** has not verified their membership.", ephemeral=True)
        return
    embed = discord.Embed(title="Member Info", color=discord.Color.blue())
    embed.add_field(name="Discord", value=f"{user.mention} (`{user.id}`)", inline=False)
    embed.add_field(name="Email", value=record["mp_email"], inline=False)
    embed.add_field(name="Tier", value=tier_label(record["tier"]), inline=True)
    embed.add_field(name="Linked", value=record["linked_at"][:10] if record["linked_at"] else "—", inline=True)

    mp_member = await mp.get_member_by_id(record["mp_member_id"])
    add_active_subscriptions_field(embed, mp_member)

    await interaction.followup.send(embed=embed, ephemeral=True)


@bot.tree.command(name="profile", description="Full membership profile for a Discord user")
@app_commands.describe(user="Discord member to look up")
@app_commands.default_permissions(manage_roles=True)
async def profile(interaction: discord.Interaction, user: discord.Member):
    await interaction.response.defer(ephemeral=True)
    record = db.get_member_by_discord(str(user.id))
    if not record:
        await interaction.followup.send(f"❌ **{user.display_name}** has not verified their membership.", ephemeral=True)
        return

    mp_data = await mp.get_member_by_id(record["mp_member_id"])
    sub_status = mp.parse_subscription_status(mp_data) if mp_data else {"status": "Unknown", "expires_at": None}

    embed = discord.Embed(
        title=f"Profile — {user.display_name}",
        color=tier_color(record["tier"]),
    )
    embed.set_thumbnail(url=user.display_avatar.url)
    embed.add_field(name="Email", value=record["mp_email"], inline=False)
    embed.add_field(name="Tier", value=tier_label(record["tier"]), inline=True)
    embed.add_field(name="Status", value=sub_status["status"], inline=True)
    if sub_status.get("expires_at"):
        embed.add_field(name="Expires", value=sub_status["expires_at"], inline=True)
    embed.add_field(name="Member since", value=(record.get("first_paid") or "—"), inline=True)
    embed.add_field(name="Discord linked", value=record["linked_at"][:10] if record["linked_at"] else "—", inline=True)
    embed.add_field(name="Last Synced", value=record["last_synced"][:10] if record["last_synced"] else "—", inline=True)

    apartment_slug = mp.get_apartment_slug(mp_data) if mp_data else None
    if apartment_slug:
        cfg = APARTMENTS.get(apartment_slug)
        embed.add_field(name="Apartment", value=cfg.get("label", apartment_slug) if cfg else apartment_slug, inline=True)

    add_active_subscriptions_field(embed, mp_data)

    embed.set_footer(text="CougConnect Membership Bot")
    await interaction.followup.send(embed=embed, ephemeral=True)


VENMO_HANDLE = os.getenv("VENMO_HANDLE", "cougconnect")


@bot.tree.command(name="donate", description="Support CougConnect with a donation on Venmo")
@app_commands.describe(amount="Optional: pre-fill an amount in dollars (you can change it in Venmo)")
async def donate(interaction: discord.Interaction, amount: app_commands.Range[float, 1, 10000] | None = None):
    from urllib.parse import urlencode as _ue
    params = {"txn": "pay", "recipients": VENMO_HANDLE, "note": "Donation to CougConnect"}
    if amount:
        params["amount"] = f"{amount:.2f}".rstrip("0").rstrip(".")
    url = "https://venmo.com/?" + _ue(params)
    embed = discord.Embed(
        title="💙 Support CougConnect",
        description=(
            "Thank you! Every bit helps us pay athletes and keep the content coming.\n\n"
            f"Tap the button to send a donation to **@{VENMO_HANDLE}** on Venmo"
            + (f" (**${params['amount']}** filled in, change it if you like)." if amount else ", then enter any amount.")
            + f"\n\nButton not opening Venmo? Use https://venmo.com/u/{VENMO_HANDLE}"
        ),
        color=discord.Color.blue(),
    )
    embed.set_footer(text="CougConnect LLC isn't a nonprofit, so donations aren't tax-deductible.")
    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Donate on Venmo", url=url, style=discord.ButtonStyle.link, emoji="💸"))
    await interaction.response.send_message(embed=embed, view=view, ephemeral=True)


@bot.tree.command(name="faq", description="View CougConnect FAQs")
@app_commands.describe(number="Optional: enter a question number to see just that answer")
async def faq(interaction: discord.Interaction, number: int | None = None):
    faqs = load_faq()
    if not faqs:
        await interaction.response.send_message("❌ No FAQs configured yet.", ephemeral=True)
        return

    if number is not None:
        idx = number - 1
        if idx < 0 or idx >= len(faqs):
            await interaction.response.send_message(f"❌ No FAQ #{number}. There are {len(faqs)} FAQs.", ephemeral=True)
            return
        item = faqs[idx]
        embed = discord.Embed(
            title=f"FAQ #{number}: {item['q']}",
            description=item["a"],
            color=discord.Color.blue(),
        )
        await interaction.response.send_message(embed=embed, ephemeral=True)
        return

    # Ephemeral: a new member running /faq in a busy channel shouldn't dump
    # thirteen answers on everyone else.
    embed = discord.Embed(title="CougConnect FAQ", color=discord.Color.blue())
    for i, item in enumerate(faqs, 1):
        embed.add_field(name=f"{i}. {item['q']}", value=item["a"], inline=False)
    embed.set_footer(text="Use /faq <number> to view a specific answer")
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="sync-all", description="Manually trigger a full membership sync against MemberPress")
@app_commands.default_permissions(administrator=True)
async def sync_all(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    members = db.get_all_members()
    if not members:
        await interaction.followup.send("No linked members to sync.", ephemeral=True)
        return
    changed = await sync_members(members, reason="sync-all", delay_between=0.5)
    await interaction.followup.send(
        f"✅ Sync complete — checked **{len(members)}** members, updated **{changed}** role(s).",
        ephemeral=True,
    )


@bot.tree.command(name="seed-milestones", description="Backfill tenure roles silently — assigns roles, announces nobody")
@app_commands.default_permissions(administrator=True)
async def seed_milestones(interaction: discord.Interaction):
    """Bring existing members up to date without spamming the channel.

    Hundreds of members are already years in. Running milestone_task cold would
    announce every one of them, so this records their milestones as already
    handled and applies the roles quietly.

    Notices are written for EVERY year up to their current one, so a member at
    three years never later triggers a "1 year" post. Roles go only to members
    who are currently subscribed; lapsed members still get their notices
    recorded so they are never retro-announced if they return.
    """
    await interaction.response.defer(ephemeral=True)

    tenure = await mp.get_tenure_map()
    if tenure is None:
        await interaction.followup.send(
            "❌ Could not reach the tenure endpoint — nothing was changed. "
            "Check CCSB_TENURE_URL and CCSB_TENURE_KEY.",
            ephemeral=True,
        )
        return

    seeded = 0
    roled = 0
    already_correct = 0
    skipped_lapsed = 0
    corrected = 0

    for discord_id, info in _milestone_targets(tenure):
        if info["years"] < 1:
            continue

        # Tenure can be recalculated downward — overlapping memberships used to
        # be double-counted — so drop notices for years they have not actually
        # reached. Leaving them would silently suppress the real milestone.
        corrected += db.clear_notices_above("milestone_notices", discord_id, info["years"])

        for year in range(1, info["years"] + 1):
            if not db.notice_sent("milestone_notices", discord_id, year):
                db.record_notice("milestone_notices", discord_id, year)
        seeded += 1

        if not info["active"]:
            skipped_lapsed += 1
            continue

        try:
            # Only sleep when the call actually hit the Discord API. A repeat seed
            # is almost entirely no-ops, and sleeping through those turned a fast
            # re-run into a five-minute one for nothing.
            if await assign_milestone_role(int(discord_id), info["years"]):
                roled += 1
                await asyncio.sleep(0.5)
            else:
                already_correct += 1
        except Exception as e:
            log.error(f"Seed role failed for discord_id={discord_id}: {e}")
            await asyncio.sleep(0.5)

    await post_admin_log(
        f"🌱 Milestone seed: {seeded} member(s) recorded, {roled} role(s) applied, "
        f"{already_correct} already correct, "
        f"{skipped_lapsed} lapsed skipped, {corrected} stale notice(s) cleared. "
        f"No announcements sent."
    )
    await interaction.followup.send(
        f"✅ Seeded **{seeded}** member(s) — **{roled}** role(s) applied, "
        f"**{already_correct}** already correct, "
        f"**{skipped_lapsed}** lapsed skipped, **{corrected}** stale notice(s) cleared.\n"
        f"Nothing was announced. The next milestone run will only post genuinely new ones.",
        ephemeral=True,
    )


@bot.tree.command(name="tier-sync-preview", description="Dry run: what the nightly tier sync would change (writes nothing)")
@app_commands.default_permissions(administrator=True)
@app_commands.describe(only_new="Only check members the bot has never synced (WordPress-linked only). Default true.")
async def tier_sync_preview(interaction: discord.Interaction, only_new: bool = True):
    """Report what sync_all_members_task would do, without touching anything.

    Exists because _tier_sync_records() adopts members the bot has never seen —
    their first sync could move a lot of roles at once, and that deserves eyes on
    it before it runs unattended at 3am. Deliberately does no db writes and no
    role changes: it only reads MemberPress.
    """
    await interaction.response.defer(ephemeral=True)

    records, adopted = await _tier_sync_records(force_adopt=True)
    if adopted == 0 and only_new:
        await interaction.followup.send(
            "✅ No WordPress-only members to adopt — `member_links` already covers "
            "everyone the tenure endpoint knows about. Run with `only_new: False` "
            "to preview the full sync.",
            ephemeral=True,
        )
        return

    # Adopted records are the tail of the list, in the order _tier_sync_records
    # appended them.
    targets = records[len(records) - adopted:] if only_new else records

    # A deferred interaction can only be followed up for 15 minutes and each
    # member costs ~0.7s, so cap the walk and say so rather than timing out
    # halfway with a report that looks complete.
    PREVIEW_CAP = 900
    truncated = max(0, len(targets) - PREVIEW_CAP)
    targets = targets[:PREVIEW_CAP]

    changes: list[str] = []
    unreachable = 0
    unchanged = 0
    counts: dict[str, int] = {}

    for record in targets:
        try:
            new_tier, _ = await mp.resolve_tier_or_none(record["mp_member_id"], record["mp_email"])
        except Exception as e:
            log.error(f"tier-sync-preview error for {record['mp_email']}: {e}")
            unreachable += 1
            continue
        if new_tier is None:
            unreachable += 1
        elif new_tier != record["tier"]:
            counts[f"{record['tier']} → {new_tier}"] = counts.get(f"{record['tier']} → {new_tier}", 0) + 1
            changes.append(f"{record['mp_email']} <@{record['discord_id']}> {record['tier']} → {new_tier}")
        else:
            unchanged += 1
        await asyncio.sleep(0.3)

    summary = (
        f"**Tier sync dry run** — {'WordPress-only members' if only_new else 'all linked members'}\n"
        f"Checked **{len(targets)}** · **{len(changes)}** would change · "
        f"**{unchanged}** already correct · **{unreachable}** unreachable (would be skipped)\n"
    )
    if counts:
        summary += "\n".join(f"• `{k}` — **{v}**" for k, v in sorted(counts.items(), key=lambda kv: -kv[1]))
    if truncated:
        summary += f"\n⚠️ Stopped after {PREVIEW_CAP} — **{truncated}** member(s) not checked."
    summary += "\n\n_Nothing was changed._"

    if changes:
        buf = io.BytesIO("\n".join(changes).encode("utf-8"))
        await interaction.followup.send(
            summary,
            file=discord.File(buf, filename="tier-sync-preview.txt"),
            ephemeral=True,
        )
    else:
        await interaction.followup.send(summary, ephemeral=True)


@bot.tree.command(name="sync-links-to-wp", description="Push every Discord link the bot knows to WordPress (account-page status)")
@app_commands.default_permissions(administrator=True)
async def sync_links_to_wp(interaction: discord.Interaction):
    """One-time backfill so the account page can show 'Verified' for members who
    linked through the bot before WordPress kept a copy. Safe to re-run."""
    await interaction.response.defer(ephemeral=True)
    if not wp_link.configured():
        await interaction.followup.send("❌ CCSB_TENURE_URL / CCSB_TENURE_KEY are not set — nothing sent.", ephemeral=True)
        return
    guild = get_guild()
    links = []
    for r in db.get_all_members():
        if r["tier"] not in PAID_TIERS or not r.get("mp_email"):
            continue
        m = guild.get_member(int(r["discord_id"])) if guild else None
        links.append({"email": r["mp_email"], "discord_id": str(r["discord_id"]), "username": m.display_name if m else ""})
    totals = await wp_link.push_links(links)
    await interaction.followup.send(
        f"✅ Sent **{len(links)}** link(s) to WordPress — stored: **{totals.get('ok', 0)}**, "
        f"no matching WP user: {totals.get('no-user', 0)}, invalid: {totals.get('invalid', 0)}, failed: {totals.get('failed', 0)}.",
        ephemeral=True,
    )


@bot.tree.command(name="preview-onboarding-dm", description="DM yourself one of the onboarding messages to check the copy")
@app_commands.default_permissions(administrator=True)
@app_commands.describe(kind="Which message", tier="Tier to render the welcome / day-7 copy for")
@app_commands.choices(
    kind=[
        app_commands.Choice(name="Welcome DM (after verifying)", value="welcome"),
        app_commands.Choice(name="Join DM (on joining the server)", value="join"),
        app_commands.Choice(name="Unverified nudge (day 1 / 3)", value="nudge"),
        app_commands.Choice(name="Day-7 check-in", value="day7"),
        app_commands.Choice(name="Day-30 check-in", value="day30"),
        app_commands.Choice(name="Discord tips only", value="tips"),
    ],
    tier=[
        app_commands.Choice(name="Gold", value="gold"),
        app_commands.Choice(name="Silver", value="silver"),
        app_commands.Choice(name="Insider", value="insider"),
    ],
)
async def preview_onboarding_dm(interaction: discord.Interaction, kind: app_commands.Choice[str], tier: app_commands.Choice[str] | None = None):
    """Sends the real message to the admin who ran it — bypasses dry-run, touches no member state."""
    await interaction.response.defer(ephemeral=True)
    t = tier.value if tier else "insider"
    k = kind.value
    if k == "welcome":
        content, embeds, view = _welcome_dm_parts(t)
    elif k == "join":
        content, embeds, view = _join_dm_text(), None, _join_dm_view()
    elif k == "nudge":
        content, embeds, view = _unverified_nudge_text(), None, _join_dm_view()
    elif k == "day7":
        content, embeds, view = _checkin_dm_text(7, t), None, None
    elif k == "day30":
        content, embeds, view = _checkin_dm_text(30, t), None, None
    else:
        content, embeds, view = "🔕 **Discord tips**", [_discord_tips_embed()], None
    ok = await _dm_member(interaction.user.id, content, view=view, embeds=embeds, what=f"preview {k}", ignore_dry_run=True)
    await interaction.followup.send(
        f"{'📬 Sent — check your DMs.' if ok else '❌ Could not DM you (DMs closed?).'} `{k}` / `{t}`",
        ephemeral=True,
    )


@bot.tree.command(name="pending-links", description="List paying MemberPress accounts not linked to Discord")
@app_commands.default_permissions(manage_roles=True)
async def pending_links(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    lines = await bot._check_unlinked_members()
    if not lines:
        await interaction.followup.send("✅ No unlinked paying members — everyone the bot has seen is verified.", ephemeral=True)
        return
    embed = discord.Embed(
        title="💸 Paying but not in Discord",
        description="\n".join(lines),
        color=discord.Color.orange(),
    )
    embed.set_footer(text="Seen via MemberPress webhooks · use /link-member to link manually")
    await interaction.followup.send(embed=embed, ephemeral=True)


@bot.tree.command(name="flag-history", description="Show recently flagged (and deleted) messages")
@app_commands.default_permissions(manage_messages=True)
@app_commands.describe(limit="How many entries to show (default 10)")
async def flag_history(interaction: discord.Interaction, limit: int = 10):
    flags = db.get_flagged_messages(limit=min(limit, 25))
    if not flags:
        await interaction.response.send_message("No flagged messages on record.", ephemeral=True)
        return
    embed = discord.Embed(title="🚩 Flagged Message History", color=discord.Color.red())
    # Group by author, worst offenders first
    by_author: dict[str, list[dict]] = {}
    for f in flags:
        by_author.setdefault(f["author_id"], []).append(f)
    for author_id, items in sorted(by_author.items(), key=lambda kv: len(kv[1]), reverse=True):
        total = db.count_flags_for_author(author_id)
        lines = []
        for f in items:
            content = (f["content"] or "")[:100] or "(no text)"
            reason = f" — {f['reason']}" if f["reason"] else ""
            lines.append(f"`#{f['id']}` {f['flagged_at']} · #{f['channel_name']}: {content}{reason}")
        embed.add_field(
            name=f"{items[0]['author_name']} — {total} flag{'s' if total != 1 else ''}",
            value="\n".join(lines)[:1024],
            inline=False,
        )
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="flag-stats", description="Running totals of flagged messages, by author")
@app_commands.default_permissions(manage_messages=True)
async def flag_stats(interaction: discord.Interaction):
    stats = db.get_flag_totals()
    embed = discord.Embed(
        title="🚩 Flagged Message Totals",
        description=f"**{stats['total']}** all-time · **{stats['last30']}** in the last 30 days",
        color=discord.Color.red(),
    )
    if stats["by_author"]:
        lines = [
            f"**{i}.** {a['author_name']} (<@{a['author_id']}>) — **{a['count']}**"
            for i, a in enumerate(stats["by_author"], 1)
        ]
        embed.add_field(name="By Author", value="\n".join(lines)[:1024], inline=False)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="automod-stats", description="What AutoMod has flagged lately, and how often mods disagreed")
@app_commands.default_permissions(manage_messages=True)
@app_commands.describe(days="Look-back window in days (default 7)")
async def automod_stats(interaction: discord.Interaction, days: int = 7):
    days = max(1, min(days, 90))
    stats = db.get_automod_stats(days=days)
    rows = stats["by_verdict_status"]
    total = sum(n for _, _, n in rows)
    def n(verdict=None, status=None):
        return sum(c for v, s, c in rows if (verdict is None or v == verdict) and (status is None or s == status))
    mode = {"live": "LIVE (auto-removes)", "review": "REVIEW (mods decide, nothing auto-removed)"}.get(
        automod.MODE, "SHADOW (log only)")
    embed = discord.Embed(
        title="🤖 AutoMod Stats",
        description=(f"Mode: **{mode}** · {'enabled' if automod.ENABLED else '**disabled**'} · `{automod.MODEL}`\n"
                     f"**{total}** flagged in the last {days} day{'s' if days != 1 else ''}"),
        color=discord.Color.blurple(),
    )
    embed.add_field(name="Live", value=(
        f"Removed: **{n('remove', 'removed') + n('remove', 'overturned')}** "
        f"(restored by mods: **{n(status='overturned')}**)\n"
        f"Review: **{n('review', 'open')}** open · **{n('review', 'removed')}** removed · **{n(status='dismissed')}** dismissed · **{n(status='ignored')}** ignored"
    ), inline=False)
    graded_ok, graded_wrong = n(status="shadow_ok"), n(status="shadow_wrong")
    graded = graded_ok + graded_wrong
    shadow_statuses = ("shadow", "shadow_ok", "shadow_wrong", "shadow_ignored", "shadow_expired")
    embed.add_field(name="Shadow", value=(
        f"Would remove: **{sum(n('remove', st) for st in shadow_statuses)}** · "
        f"would review: **{sum(n('review', st) for st in shadow_statuses)}**\n"
        f"Mods graded {graded}: 👍 good flag {graded_ok} · 👎 false alarm {graded_wrong}"
        + (f" (**{round(100 * graded_ok / graded)}%** good)" if graded else "")
        + f" · 🙈 ignored {n(status='shadow_ignored')} · ⌛ expired {n(status='shadow_expired')} · ungraded {n(status='shadow')}"
    ), inline=False)
    moods = db.count_mood_events(days=days)
    embed.add_field(name="Mood monitor", value=(
        f"{'enabled' if automod.MOOD_ENABLED else 'disabled'} · mode **{automod.MOOD_MODE}** · "
        f"stepped in **{moods.get('live', 0)}**x live, **{moods.get('shadow', 0)}**x shadow"
    ), inline=False)
    spend = db.get_automod_spend()
    day = dt.now(timezone.utc).day
    embed.add_field(name="API spend (this month, UTC)", value=(
        f"**${spend['cost']:.2f}** of ${automod.MONTHLY_BUDGET_USD:.2f} budget · {spend['calls']:,} checks · "
        f"on pace for ~${spend['cost'] / day * 30:.2f}"
    ), inline=False)
    if stats["by_category"]:
        embed.add_field(name="By category", value="\n".join(
            f"{_CATEGORY_LABELS.get(c, c)}: **{k}**" for c, k in stats["by_category"])[:1024], inline=False)
    await interaction.response.send_message(embed=embed, ephemeral=True)


def _automod_digest_embed(days: int = 7) -> discord.Embed:
    stats = db.get_automod_stats(days=days)
    rows = stats["by_verdict_status"]
    def n(verdict=None, status=None):
        return sum(c for v, s_, c in rows if (verdict is None or v == verdict) and (status is None or s_ == status))
    total = n()
    end = dt.now(timezone.utc)
    start = end - datetime.timedelta(days=days)
    mode = {"live": "LIVE (auto-removes)", "review": "REVIEW (mods decide)"}.get(automod.MODE, "SHADOW (log only)")
    embed = discord.Embed(
        title=f"🤖 AutoMod weekly recap: {start:%b %-d} to {end:%b %-d}",
        description=f"Mode: **{mode}** · **{total}** message{'s' if total != 1 else ''} flagged",
        color=discord.Color.blurple(),
    )
    good, wrong = n(status="shadow_ok") + n(status="removed"), n(status="shadow_wrong") + n(status="dismissed") + n(status="overturned")
    graded = good + wrong
    ignored = n(status="shadow_ignored") + n(status="ignored")
    waiting = n(status="shadow") + n(status="open")
    expired = n(status="shadow_expired") + n(status="expired")
    rate = f" → **{round(100 * good / graded)}%** good" if graded else ""
    embed.add_field(name="How the flags held up", value=(
        f"👍 {good} good · 👎 {wrong} false alarm{'s' if wrong != 1 else ''}{rate}\n"
        f"🙈 {ignored} ignored · ⌛ {expired} expired unhandled · ⏳ {waiting} waiting"
    ), inline=False)

    by_mod: dict[str, dict] = {}
    for actor_id, _name, action, count in db.get_automod_action_counts(days):
        if action == "expired":
            continue
        by_mod.setdefault(actor_id, {})[action] = count
    if by_mod:
        icons = {"good_flag": "👍", "false_alarm": "👎", "ignored": "🙈", "removed": "🗑️",
                 "dismissed": "✅", "restored": "↩️", "timeout": "⏱️", "warned": "⚠️", "expired": "⌛"}
        lines = []
        for actor_id, acts in sorted(by_mod.items(), key=lambda kv: -sum(kv[1].values()))[:10]:
            lines.append(f"<@{actor_id}>: **{sum(acts.values())}** · " +
                         " ".join(f"{icons.get(a, a)}{c}" for a, c in sorted(acts.items(), key=lambda kv: -kv[1])))
        embed.add_field(name="Who handled cards", value="\n".join(lines)[:1024], inline=False)
    else:
        embed.add_field(name="Who handled cards", value="No one pressed an AutoMod button this week.", inline=False)

    repeat = db.get_top_flagged_authors(days)
    if repeat:
        embed.add_field(name="Flagged more than once", value="\n".join(
            f"<@{aid}> ({name}): {k} flags" for aid, name, k in repeat)[:1024], inline=False)
    if stats["by_category"]:
        embed.add_field(name="Categories", value=" · ".join(
            f"{_CATEGORY_LABELS.get(c, c)} {k}" for c, k in stats["by_category"])[:1024], inline=False)
    moods = db.count_mood_events(days=days)
    spend = db.get_automod_spend()
    embed.add_field(name="Mood monitor · API spend", value=(
        f"Stepped in {moods.get('live', 0)}x live, {moods.get('shadow', 0)}x shadow · "
        f"${spend['cost']:.2f} of ${automod.MONTHLY_BUDGET_USD:.0f} this month ({spend['calls']:,} checks)"
    ), inline=False)
    if automod.MODE == "log":
        if graded < 15:
            nxt = f"Keep grading: {graded} graded so far, about 15 gives a fair read."
        elif good / graded >= 0.8:
            nxt = "Most flags are holding up. Ready to talk about moving to **review** mode (real cards, nothing auto-removed)."
        else:
            nxt = "Too many false alarms to go live. Worth another rubric pass on the 👎 cards."
        embed.add_field(name="Next step", value=nxt, inline=False)
    embed.set_footer(text="Every button press: /automod-audit · Full numbers: /automod-stats")
    return embed


@bot.tree.command(name="automod-digest", description="Preview the weekly AutoMod recap (only you see it)")
@app_commands.default_permissions(manage_messages=True)
@app_commands.describe(days="Look-back window in days (default 7)")
async def automod_digest(interaction: discord.Interaction, days: int = 7):
    await interaction.response.send_message(embed=_automod_digest_embed(max(1, min(days, 90))), ephemeral=True,
                                            allowed_mentions=discord.AllowedMentions.none())


_AUDIT_LABELS = {
    "good_flag": "👍 Good flag", "false_alarm": "👎 False alarm", "ignored": "🙈 Ignored",
    "removed": "🗑️ Removed", "dismissed": "✅ Dismissed", "restored": "↩️ Restored", "timeout": "⏱️ Timeout",
    "warned": "⚠️ Warned", "expired": "⌛ Expired (no one handled it)",
}


@bot.tree.command(name="automod-audit", description="Which mod pressed which AutoMod button")
@app_commands.default_permissions(manage_messages=True)
@app_commands.describe(days="Look-back window in days (default 7)", mod="Only show this mod's actions")
async def automod_audit(interaction: discord.Interaction, days: int = 7, mod: discord.Member | None = None):
    days = max(1, min(days, 90))
    rows = db.get_automod_actions(days=days, actor_id=str(mod.id) if mod else None, limit=25)
    who = f" by {mod.display_name}" if mod else ""
    embed = discord.Embed(title=f"🧾 AutoMod Audit Log{who}", color=discord.Color.blurple())
    if not rows:
        embed.description = f"No AutoMod button presses{who} in the last {days} day{'s' if days != 1 else ''}."
        await interaction.response.send_message(embed=embed, ephemeral=True)
        return
    lines = []
    for r in rows:
        try:
            ts = discord.utils.format_dt(dt.fromisoformat(r["acted_at"]).replace(tzinfo=timezone.utc), "f")
        except (TypeError, ValueError):
            ts = r["acted_at"] or "?"
        snippet = (r.get("content") or "").replace("\n", " ")
        snippet = discord.utils.escape_markdown(snippet[:80] + ("…" if len(snippet) > 80 else ""))
        detail = f" ({r['detail']})" if r.get("detail") else ""
        lines.append(
            f"{ts} <@{r['actor_id']}> **{_AUDIT_LABELS.get(r['action'], r['action'])}**{detail} · #{r['flag_id']} "
            f"<@{r['author_id']}> in #{r.get('channel_name') or '?'}\n> {snippet or '(no text)'}"
        )
    desc = ""
    for line in lines:
        if len(desc) + len(line) + 2 > 4000:
            break
        desc += line + "\n\n"
    embed.description = desc
    embed.set_footer(text=f"Newest {len(rows)} in the last {days} day{'s' if days != 1 else ''} · up to 25 shown")
    await interaction.response.send_message(embed=embed, ephemeral=True, allowed_mentions=discord.AllowedMentions.none())


@bot.tree.command(name="gameday-status", description="Show open game-day channels and the next games")
@app_commands.default_permissions(administrator=True)
async def gameday_status(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    state = "🟢 on" if gameday.ENABLED else "🔴 off (GAMEDAY_CHANNELS)"
    if gameday.ENABLED and gameday.DRY_RUN:
        state += " · 🧪 dry run"
    embed = discord.Embed(title="🏟️ Game-day channels", color=discord.Color.blue())
    embed.add_field(name="Status", value=f"{state}\nOpens {gameday.hours_text(gameday.OPEN_HOURS_BEFORE)} before, "
                    f"closes {gameday.hours_text(gameday.CLOSE_HOURS_AFTER)} after the final.", inline=False)
    rows = db.gameday_open_rows()
    embed.add_field(name="Open now", value="\n".join(
        f"<#{r['channel_id']}> · " + (f"closes **{_mt(_from_iso(r['close_at']))}**" if r.get("close_at") else "game not final yet")
        for r in rows) or "None.", inline=False)
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            games = await gameday.fetch_schedule(session)
        now = dt.now(timezone.utc)
        nxt = [g for g in games if g["state"] == "pre" and g["kickoff"] > now][:6]
        upcoming = "\n".join(f"`{gameday.channel_name(g)}` · {gameday.kickoff_text(g)} · opens {_mt(gameday.open_at(g))}"
                             for g in nxt) or "No upcoming games on ESPN."
    except Exception as e:
        upcoming = f"⚠️ ESPN schedule fetch failed: `{e}`"
    embed.add_field(name="Next up", value=upcoming[:1024], inline=False)
    await interaction.followup.send(embed=embed, ephemeral=True)


@bot.tree.command(name="gameday-open", description="Open the next game's channel now (catch-up or early open)")
@app_commands.default_permissions(administrator=True)
@app_commands.describe(sport="Which sport's next game")
@app_commands.choices(sport=[app_commands.Choice(name="Football", value="football"),
                             app_commands.Choice(name="Basketball", value="basketball")])
async def gameday_open(interaction: discord.Interaction, sport: app_commands.Choice[str]):
    await interaction.response.defer(ephemeral=True)
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            games = await gameday.fetch_schedule(session)
    except Exception as e:
        await interaction.followup.send(f"ESPN schedule fetch failed: `{e}`", ephemeral=True)
        return
    nxt = next((g for g in games if g["sport"] == sport.value and g["state"] in ("pre", "in")), None)
    if not nxt:
        await interaction.followup.send(f"No upcoming {sport.name.lower()} game on ESPN.", ephemeral=True)
        return
    # An admin asking explicitly opens it for real, even in dry run.
    channel = await open_gameday_channel(nxt, force=True)
    await interaction.followup.send(
        f"Opened {channel.mention}." if channel else "Not opened; the admin log says why (dry run?).", ephemeral=True)


@bot.tree.command(name="gameday-close", description="Archive and delete a game-day channel now")
@app_commands.default_permissions(administrator=True)
@app_commands.describe(channel="The game-day channel to archive and delete")
async def gameday_close(interaction: discord.Interaction, channel: discord.TextChannel):
    await interaction.response.defer(ephemeral=True)
    row = db.gameday_row_by_channel(str(channel.id))
    if not row:
        await interaction.followup.send(f"{channel.mention} isn't a game-day channel this bot opened, so it "
                                        "won't be touched.", ephemeral=True)
        return
    # An admin asking explicitly closes it for real, even in dry run.
    ok = await close_gameday_channel(row, force=True)
    await interaction.followup.send("Archived and deleted; transcript is in the admin log." if ok
                                    else "Not deleted. The admin log says why.", ephemeral=True)


@bot.tree.command(name="tier-history", description="Show recent tier changes")
@app_commands.default_permissions(administrator=True)
async def tier_history(interaction: discord.Interaction):
    changes = db.get_tier_changes(limit=20)
    if not changes:
        await interaction.response.send_message("No tier changes recorded yet.", ephemeral=True)
        return
    embed = discord.Embed(title="📋 Recent Tier Changes", color=discord.Color.blurple())
    lines = []
    for c in changes:
        lines.append(
            f"`{c['changed_at'][:16]}` **{c['mp_email']}** — "
            f"{tier_label(c['old_tier'])} → {tier_label(c['new_tier'])} *(_{c['reason']}_)*"
        )
    embed.description = "\n".join(lines)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="stats", description="Membership stats breakdown")
@app_commands.default_permissions(administrator=True)
async def stats(interaction: discord.Interaction):
    s = db.get_stats()
    embed = discord.Embed(title="📊 CougConnect Member Stats", color=discord.Color.gold())
    embed.add_field(name="Total Verified", value=str(s["total"]), inline=False)
    embed.add_field(name="🥇 Gold", value=str(s["gold"]), inline=True)
    embed.add_field(name="🥈 Silver", value=str(s["silver"]), inline=True)
    embed.add_field(name="👑 Royal", value=str(s["royal"]), inline=True)
    embed.add_field(name="🔵 Insider", value=str(s["insider"]), inline=True)
    embed.add_field(name="❌ Unsubscribed", value=str(s["unsubscribed"]), inline=True)
    embed.set_footer(text=f"As of {dt.now(timezone.utc).strftime('%m/%d/%Y %H:%M')} UTC")
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="apartment-stats", description="How many members chose each BYU apartment complex")
@app_commands.default_permissions(administrator=True)
async def apartment_stats(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    members, failed = await mp.get_all_members_paged()

    tally = Counter()
    for m in members:
        slug = mp.get_apartment_slug(m)
        if slug and slug != "not-applicable":
            tally[slug] += 1

    guild = get_guild()
    # Combine complexes people actually chose with the ones we've configured,
    # so admins see both real demand and which configured roles are still empty.
    all_slugs = set(tally) | set(APARTMENTS)
    rows = []  # (count, has_role, label, line)
    for slug in all_slugs:
        count = tally.get(slug, 0)
        cfg = APARTMENTS.get(slug)
        if cfg:
            role = _resolve_apartment_role(guild, cfg) if guild else None
            marker = "" if role else " ⚠️ _role missing_"
            label = cfg.get("label", slug)
            rows.append((count, f"**{label}** — {count}{marker}"))
        else:
            # A complex members selected that has no Discord role/channel yet.
            rows.append((count, f"`{slug}` — {count}  🆕 _no role yet_"))
    rows.sort(key=lambda r: (-r[0], r[1].lower()))

    embed = discord.Embed(
        title="🏠 Apartment Complex Breakdown",
        description="\n".join(r[1] for r in rows) or "No members have selected an apartment yet.",
        color=discord.Color.blue(),
    )
    embed.add_field(name="Members scanned", value=str(len(members)), inline=True)
    embed.add_field(name="With a complex set", value=str(sum(tally.values())), inline=True)
    footer = f"As of {dt.now(timezone.utc).strftime('%m/%d/%Y %H:%M')} UTC"
    if failed:
        footer += f" · ⚠️ {failed} page(s) failed to load — counts may be low"
    embed.set_footer(text=footer)
    await interaction.followup.send(embed=embed, ephemeral=True)


@bot.tree.command(name="churn", description="Churn analysis — cancellations vs new members over recent months")
@app_commands.default_permissions(administrator=True)
async def churn(interaction: discord.Interaction):
    data = db.get_churn_data(months=6)
    if not data["monthly"]:
        await interaction.response.send_message("No tier-change data recorded yet.", ephemeral=True)
        return

    embed = discord.Embed(title="📉 Churn Report — Last 6 Months", color=discord.Color.red())

    month_lines = []
    for m in data["monthly"]:
        net = m["new_links"] - m["cancels"]
        month_lines.append(f"`{m['month']}` — 🔗 {m['new_links']} new, ❌ {m['cancels']} cancelled, net **{'+' if net >= 0 else ''}{net}**")
    embed.add_field(name="By Month", value="\n".join(month_lines), inline=False)

    if data["cancels_by_tier"]:
        tier_lines = [f"**{tier_label(t)}**: {n}" for t, n in sorted(data["cancels_by_tier"].items())]
        embed.add_field(name="Cancellations by Tier", value="  |  ".join(tier_lines), inline=False)

    if data["avg_days_before_cancel"] is not None:
        months_avg = data["avg_days_before_cancel"] / 30.4
        embed.add_field(
            name="Avg Membership Length Before Cancelling",
            value=f"**{data['avg_days_before_cancel']:.0f} days** (~{months_avg:.1f} months, n={data['churn_sample_size']})",
            inline=False,
        )

    embed.set_footer(text="Source: tier_changes audit log · new = first verification, cancelled = downgrade to Unsubscribed")
    await interaction.response.send_message(embed=embed, ephemeral=True)


# ── aiohttp web server ─────────────────────────────────────────────────────────

def _page(title: str, body: str) -> web.Response:
    """Render a simple branded HTML page."""
    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>{title} — CougConnect</title>
  <style>
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      background: #0f1117;
      color: #fff;
      font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
      display: flex;
      align-items: center;
      justify-content: center;
      min-height: 100vh;
      padding: 24px;
    }}
    .card {{
      background: #1a1d27;
      border: 1px solid #2a2d3a;
      border-radius: 16px;
      padding: 48px 40px;
      max-width: 480px;
      width: 100%;
      text-align: center;
    }}
    .logo {{ font-size: 14px; color: #6b7280; letter-spacing: 2px; text-transform: uppercase; margin-bottom: 32px; }}
    h1 {{ font-size: 24px; font-weight: 700; margin-bottom: 12px; }}
    p {{ color: #9ca3af; font-size: 15px; line-height: 1.6; margin-bottom: 24px; }}
    input[type=email] {{
      width: 100%;
      padding: 12px 16px;
      border-radius: 8px;
      border: 1px solid #374151;
      background: #111827;
      color: #fff;
      font-size: 15px;
      margin-bottom: 16px;
      outline: none;
    }}
    input[type=email]:focus {{ border-color: #3b82f6; }}
    button {{
      width: 100%;
      padding: 13px;
      background: #2563eb;
      color: #fff;
      border: none;
      border-radius: 8px;
      font-size: 16px;
      font-weight: 600;
      cursor: pointer;
    }}
    button:hover {{ background: #1d4ed8; }}
    .back {{ display: inline-block; margin-top: 24px; color: #6b7280; font-size: 13px; text-decoration: none; }}
    .back:hover {{ color: #9ca3af; }}
  </style>
</head>
<body>
  <div class="card">
    <div class="logo">CougConnect</div>
    {body}
    <a href="https://cougconnect.com" class="back">← Back to CougConnect</a>
  </div>
</body>
</html>"""
    return web.Response(text=html, content_type="text/html")


LINK_STYLE = 'style="color:#3b82f6;"'
NOTICE_STYLE = ('style="background:#3b1d1d;border:1px solid #7f1d1d;border-radius:8px;padding:12px 14px;'
                'color:#fecaca;font-size:14px;line-height:1.5;margin-bottom:16px;text-align:left"')
BTN_PRIMARY = ('style="display:block;padding:12px;margin:8px 0;background:#2563eb;color:#fff;border-radius:8px;'
               'text-decoration:none;font-weight:600"')
BTN_SECONDARY = ('style="display:block;padding:12px;margin:8px 0;background:#1f2937;color:#fff;border-radius:8px;'
                 'text-decoration:none;font-weight:600"')


def _verify_form(token: str, discord_id: str, notice: str = "", email: str = "") -> str:
    return f"""
        <h1>🔐 Verify Membership</h1>
        {notice}
        <p>Enter the email you used when you subscribed on cougconnect.com — that's the only one that will match.</p>
        <form method="POST" action="/verify-page">
          <input type="hidden" name="token" value="{html.escape(token, quote=True)}">
          <input type="hidden" name="discord_id" value="{html.escape(discord_id, quote=True)}">
          <input type="email" name="email" placeholder="your@email.com" value="{html.escape(email, quote=True)}" required autofocus>
          <button type="submit">Verify My Membership</button>
        </form>
    """


def _verify_failure_page(token: str, discord_id: str, email: str, reason: str, title: str, message_html: str) -> web.Response:
    """Re-render the form with the error so a wrong email can be corrected on the same link.

    Records the attempt; a second failure inside 24h adds the support-ticket
    escape hatch and pings the admin log, so nobody bounces off silently.
    """
    db.record_verify_failure(discord_id, email, reason)
    failures = db.count_verify_failures(discord_id, hours=24)
    extra = ""
    if failures >= 2:
        extra = (f'<p style="font-size:13px">Still stuck? <a href="{ob_channel_link("support")}" {LINK_STYLE}>Open a '
                 f'support ticket</a> and we\'ll link you by hand — usually same day.</p>')
        asyncio.create_task(post_admin_log(
            f"⚠️ Verify failed {failures}× in 24h — <@{discord_id}> tried `{email}` ({reason})"
        ))
    notice = f"<div {NOTICE_STYLE}>{message_html}</div>{extra}"
    return _page(title, _verify_form(token, discord_id, notice=notice, email=email))


async def handle_verify_page_get(request: web.Request) -> web.Response:
    """Serve the email entry form."""
    token = request.rel_url.query.get("token", "")
    discord_id = request.rel_url.query.get("discord_id", "")

    if not token or not discord_id:
        return _page("Error", """
            <h1>❌ Invalid Link</h1>
            <p>This verification link is invalid. Please click the button in Discord again.</p>
        """)

    return _page("Verify Membership", _verify_form(token, discord_id))


async def handle_verify_page_post(request: web.Request) -> web.Response:
    """Process the submitted email, look up MemberPress, assign role."""
    try:
        data = await request.post()
    except Exception:
        return _page("Error", "<h1>❌ Bad Request</h1><p>Something went wrong. Please try again.</p>")

    token = data.get("token", "")
    discord_id = data.get("discord_id", "")
    email = data.get("email", "").strip().lower()
    safe_email = html.escape(email)

    if not all([token, discord_id, email]):
        return _page("Error", "<h1>❌ Missing Info</h1><p>Please go back and fill in your email address.</p>")

    # Validate the token without burning it — it's only consumed on success, so a
    # mistyped email can be retried on the same link inside the 15 minutes.
    stored_discord_id = db.peek_token(token)
    if not stored_discord_id:
        return _page("Link Expired", """
            <h1>⏰ Link Expired</h1>
            <p>This verification link has expired or already been used.</p>
            <p>Click the <strong>Verify Membership</strong> button in Discord to get a new link.</p>
        """)
    if stored_discord_id != discord_id:
        return _page("Error", "<h1>❌ Invalid Link</h1><p>This link is not valid for your account.</p>")

    # Email already linked to a different Discord account
    existing_link = db.get_member_by_email(email)
    if existing_link and existing_link["discord_id"] != discord_id:
        return _verify_failure_page(token, discord_id, email, "already-linked", "Already Linked",
            f"<strong>{safe_email}</strong> is already connected to a different Discord account. "
            f"If that's you on another account, <a href=\"{ob_channel_link('support')}\" {LINK_STYLE}>open a support ticket</a> "
            "and we'll move it. Otherwise try a different email below.")

    # Look up member in MemberPress
    mp_member = await mp.get_member_by_email(email)
    if not mp_member:
        return _verify_failure_page(token, discord_id, email, "not-found", "Not Found",
            f"No CougConnect account was found for <strong>{safe_email}</strong>. Double-check the email you used at "
            f"checkout — it's on your welcome email and your <a href=\"{ob_url('account')}\" {LINK_STYLE}>account page</a>. "
            f"Not a member yet? <a href=\"{ob_url('subscribe')}\" {LINK_STYLE}>Subscribe here</a>.")

    mp_id = mp_member.get("id")
    active_ids = mp.active_ids_from_member_object(mp_member)
    if not active_ids:
        active_ids = await mp.get_active_membership_ids(mp_id)
    tier = mp.resolve_tier(active_ids)

    if tier == "unsubscribed":
        return _verify_failure_page(token, discord_id, email, "no-active-sub", "No Active Subscription",
            f"The account for <strong>{safe_email}</strong> doesn't have an active CougConnect membership. "
            "Just paid? Give it two minutes and try again. Otherwise "
            f"<a href=\"{ob_url('subscribe')}\" {LINK_STYLE}>subscribe here</a> or check your "
            f"<a href=\"{ob_url('account')}\" {LINK_STYLE}>account page</a>.")

    db.consume_token(token)
    db.upsert_member(discord_id, mp_id, email, tier)
    db.mark_unlinked_verified(mp_id)
    success = await assign_role(int(discord_id), tier)

    if not success:
        log.error(f"Role assignment failed for discord_id={discord_id}")
        return _page("Error", f"""
            <h1>⚠️ Role Assignment Failed</h1>
            <p>We verified your membership but couldn't assign your Discord role.
               Please <a href="{ob_channel_link('support')}" {LINK_STYLE}>open a support ticket</a> and we'll fix it by hand.</p>
        """)

    apartment_slug = mp.get_apartment_slug(mp_member)
    await assign_apartment_role(int(discord_id), apartment_slug)

    log.info(f"Verified discord_id={discord_id} email={email} tier={tier} apartment={apartment_slug}")
    asyncio.create_task(send_welcome_dm(int(discord_id), tier, apartment_slug, email))
    asyncio.create_task(wp_link.push_link(email, discord_id, _display_name(int(discord_id))))
    return _success_page(tier)


# ── Account-page "Connect Discord" (OAuth) ────────────────────────────────────

def _display_name(discord_id: int) -> str:
    guild = get_guild()
    member = guild.get_member(discord_id) if guild else None
    if member:
        return member.display_name or member.name
    user = bot.get_user(discord_id)
    return user.name if user else ""


def _success_page(tier: str, in_server: bool = True) -> web.Response:
    """Shared 'you're verified' page for the verify form and the OAuth connect."""
    tier_display = tier_label(tier)
    home_key = {"gold": "gold_lounge", "silver": "silver", "royal": "insider_info",
                "insider": "insider_info"}.get(tier, "general")
    if in_server:
        note = "We also sent you a Discord DM with a channel guide."
        first = f'<a href="{ob_channel_link(home_key)}" {BTN_PRIMARY}>Open your channels</a>'
    else:
        note = "One more step: join the server with the invite below — your role applies the moment you're in."
        first = f'<a href="{ob_url("invite")}" {BTN_PRIMARY}>Join the Discord</a>'
    return _page("Verified!", f"""
        <h1>✅ You're Verified!</h1>
        <p>Your <strong>{tier_display}</strong> role is on. {note}</p>
        {first}
        <a href="{ping_roles_link()}" {BTN_SECONDARY}>Pick your pings (Channels &amp; Roles)</a>
        <a href="{ob_channel_link('rules')}" {BTN_SECONDARY}>Read the rules</a>
        <a href="{ob_url('youtube')}" {BTN_SECONDARY}>▶ Subscribe on YouTube — daily podcast</a>
    """)


def _parse_connect_token(token: str) -> dict | None:
    """Validate a site-minted Connect token: base64url(JSON) '.' hex(HMAC-SHA256 with BOT_VERIFY_SECRET).

    The email inside a valid token is the ONLY identity we trust — never a query
    parameter — so a URL can't be edited to link someone else's membership.
    """
    if not BOT_VERIFY_SECRET or "." not in token:
        return None
    encoded, sig = token.rsplit(".", 1)
    expected = hmac.new(BOT_VERIFY_SECRET.encode(), encoded.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, sig):
        return None
    try:
        payload = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
    except Exception:
        return None
    if not isinstance(payload, dict) or int(payload.get("exp") or 0) < int(dt.now(timezone.utc).timestamp()):
        return None
    email = str(payload.get("email") or "").strip().lower()
    if "@" not in email:
        return None
    return {"email": email, "uid": int(payload.get("uid") or 0)}


def _parse_access_token(token: str) -> dict | None:
    """Validate a site-minted access-sync token (same format and secret as Connect).

    Payload: {"purpose": "access", "kind": "silver"|"gold", "discord_id", "until": "Y-m-d", "exp"}.
    """
    if not BOT_VERIFY_SECRET or "." not in token:
        return None
    encoded, sig = token.rsplit(".", 1)
    expected = hmac.new(BOT_VERIFY_SECRET.encode(), encoded.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, sig):
        return None
    try:
        payload = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
    except Exception:
        return None
    if not isinstance(payload, dict) or payload.get("purpose") != "access":
        return None
    if int(payload.get("exp") or 0) < int(dt.now(timezone.utc).timestamp()):
        return None
    kind = payload.get("kind")
    discord_id = str(payload.get("discord_id") or "")
    until = str(payload.get("until") or "")
    if kind not in ("silver", "gold") or not discord_id.isdigit() or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", until):
        return None
    return {"kind": kind, "discord_id": discord_id, "until": until}


async def handle_access_sync(request: web.Request) -> web.Response:
    """Site → bot: a member just started a Silver/Gold month on the website.

    Adds the access role now instead of at the next daily sync. Add-only: an
    open window is the only thing this can act on, and the daily reconcile
    still owns removals.
    """
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"error": "Invalid JSON"}, status=400)
    payload = _parse_access_token(str((data or {}).get("t") or ""))
    if not payload:
        return web.json_response({"error": "Invalid token"}, status=403)
    today = dt.now(timezone.utc).strftime("%Y-%m-%d")
    if payload["until"] < today:
        return web.json_response({"status": "ignored — window already ended"})
    field = "gold_access_until" if payload["kind"] == "gold" else "silver_access_until"
    target = [(payload["discord_id"], {field: payload["until"], "active": True})]
    try:
        if payload["kind"] == "gold":
            await bot.sync_gold_lounge(target)
        else:
            await bot.sync_silver_access(target)
    except Exception as e:
        log.error(f"access-sync {payload['kind']} failed for {payload['discord_id']}: {e}")
        return web.json_response({"error": "sync failed"}, status=500)
    log.info(f"access-sync: {payload['kind']} role for {payload['discord_id']} until {payload['until']}")
    return web.json_response({"status": "ok"})


def _connect_expired_page() -> web.Response:
    return _page("Link expired", f"""
        <h1>⏰ This link has expired</h1>
        <p>Connect links last 15 minutes. Go back to your account page and click <strong>Connect Discord</strong> again.</p>
        <a href="{ob_url('account')}" {BTN_PRIMARY}>Back to my account</a>
    """)


def _connect_problem_page(message_html: str) -> web.Response:
    return _page("Not connected", f"""
        <h1>⚠️ We couldn't finish that</h1>
        <p>{message_html}</p>
        <a href="{ob_channel_link('support')}" {BTN_PRIMARY}>Open a support ticket</a>
        <a href="{ob_url('account')}" {BTN_SECONDARY}>Back to my account</a>
    """)


async def _guild_join(discord_id: str, access_token: str) -> bool:
    """Add the member to the server via guilds.join. True if they end up in it.

    Needs "Create Invite" on the bot's role; without it Discord answers 403 and
    the success page falls back to the invite link.
    """
    guild = get_guild()
    if guild and guild.get_member(int(discord_id)):
        return True
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            async with session.put(
                f"https://discord.com/api/v10/guilds/{GUILD_ID}/members/{discord_id}",
                json={"access_token": access_token},
                headers={"Authorization": f"Bot {TOKEN}"},
            ) as resp:
                if resp.status in (201, 204):
                    return True
                log.warning(f"Connect: guilds.join returned {resp.status}: {(await resp.text())[:200]}")
    except Exception as e:
        log.warning(f"Connect: guilds.join failed: {e}")
    return False


async def handle_connect(request: web.Request) -> web.Response:
    """Site → bot hand-off. Validates the signed token, parks the email behind a
    one-time state, and sends the member to Discord's login."""
    if not DISCORD_CLIENT_SECRET or not BOT_VERIFY_SECRET or not BOT_PUBLIC_URL.startswith("http"):
        return _page("Connect", f"""
            <h1>Connect isn't switched on yet</h1>
            <p>Use the invite and the <strong>Verify Membership</strong> button in #verification instead.</p>
            <a href="{ob_url('invite')}" {BTN_PRIMARY}>Join the Discord</a>
        """)
    payload = _parse_connect_token(request.rel_url.query.get("t", ""))
    if not payload:
        return _connect_expired_page()
    state = secrets.token_urlsafe(24)
    db.create_connect_state(state, payload["email"], payload["uid"])
    params = {
        "client_id": DISCORD_CLIENT_ID,
        "response_type": "code",
        "redirect_uri": BOT_PUBLIC_URL + CONNECT_REDIRECT_PATH,
        "scope": "identify guilds.join",
        "state": state,
        "prompt": "consent",
    }
    raise web.HTTPFound("https://discord.com/oauth2/authorize?" + urlencode(params))


async def handle_connect_callback(request: web.Request) -> web.Response:
    """Discord → bot: exchange the code, confirm the membership, link, join, role, DM."""
    q = request.rel_url.query
    ctx = db.consume_connect_state(q.get("state", ""))
    if not ctx:
        return _connect_expired_page()
    if q.get("error") or not q.get("code"):
        return _page("Not connected", f"""
            <h1>No problem</h1>
            <p>You cancelled the Discord login, so nothing was linked. Whenever you're ready, click
               <strong>Connect Discord</strong> on your account page again.</p>
            <a href="{ob_url('account')}" {BTN_PRIMARY}>Back to my account</a>
        """)
    email = ctx["email"]

    # 1) Authorization code → access token → who is this?
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            async with session.post(
                "https://discord.com/api/oauth2/token",
                data={
                    "client_id": DISCORD_CLIENT_ID,
                    "client_secret": DISCORD_CLIENT_SECRET,
                    "grant_type": "authorization_code",
                    "code": q["code"],
                    "redirect_uri": BOT_PUBLIC_URL + CONNECT_REDIRECT_PATH,
                },
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            ) as resp:
                tok = await resp.json(content_type=None)
                access = tok.get("access_token") if resp.status == 200 and isinstance(tok, dict) else None
            if not access:
                log.warning(f"Connect: token exchange failed for {email}: {resp.status} {str(tok)[:200]}")
                return _connect_problem_page("Discord didn't complete the login. Try <strong>Connect Discord</strong> again from your account page.")
            async with session.get("https://discord.com/api/users/@me", headers={"Authorization": f"Bearer {access}"}) as resp:
                me = await resp.json(content_type=None)
    except Exception as e:
        log.error(f"Connect: Discord API error for {email}: {e}")
        return _connect_problem_page("Discord didn't answer. Give it a minute and try again from your account page.")

    discord_id = str((me or {}).get("id") or "")
    username = (me or {}).get("global_name") or (me or {}).get("username") or ""
    if not discord_id:
        return _connect_problem_page("Discord didn't tell us who you are. Try again from your account page.")

    # 2) The membership behind the token's email.
    mp_member = await mp.get_member_by_email(email)
    if not mp_member:
        return _connect_problem_page(f"We couldn't find a CougConnect account for <strong>{html.escape(email)}</strong>.")
    mp_id = mp_member.get("id")
    active_ids = mp.active_ids_from_member_object(mp_member) or await mp.get_active_membership_ids(mp_id)
    tier = mp.resolve_tier(active_ids)
    if tier == "unsubscribed":
        return _page("No Active Subscription", f"""
            <h1>⚠️ No active membership</h1>
            <p>The account for <strong>{html.escape(email)}</strong> doesn't have an active CougConnect membership.
               Just paid? Give it two minutes and try again.</p>
            <a href="{ob_url('subscribe')}" {BTN_PRIMARY}>See memberships</a>
            <a href="{ob_url('account')}" {BTN_SECONDARY}>Back to my account</a>
        """)

    # 3) Conflicts — the same guards the verify form applies.
    by_email = db.get_member_by_email(email)
    if by_email and by_email["discord_id"] != discord_id:
        db.record_verify_failure(discord_id, email, "already-linked")
        return _connect_problem_page(
            f"<strong>{html.escape(email)}</strong> is already linked to a different Discord account. "
            "If that's you on another account, open a support ticket and we'll move it."
        )
    by_discord = db.get_member_by_discord(discord_id)
    if by_discord and (by_discord.get("mp_email") or "").lower() != email:
        db.record_verify_failure(discord_id, email, "discord-already-linked")
        return _connect_problem_page(
            "This Discord account is already verified for a different CougConnect account. "
            "Open a support ticket and we'll sort out which one should be linked."
        )

    # 4) Into the server (best effort), then link, role, guide.
    in_server = await _guild_join(discord_id, access)
    old_tier = by_email["tier"] if by_email else "none"
    if old_tier != tier:
        db.log_tier_change(discord_id, email, old_tier, tier, reason="connect-oauth")
    db.upsert_member(discord_id, mp_id, email, tier)
    db.mark_unlinked_verified(mp_id)

    role_ok = False
    if in_server:
        role_ok = await assign_role(int(discord_id), tier)
        if not role_ok:
            await asyncio.sleep(2)  # freshly joined members can lag the cache
            role_ok = await assign_role(int(discord_id), tier)
        if role_ok:
            await assign_apartment_role(int(discord_id), mp.get_apartment_slug(mp_member))
            asyncio.create_task(send_welcome_dm(int(discord_id), tier, mp.get_apartment_slug(mp_member), email))
    # Not in the server yet: on_member_join restores the role and sends the guide when they arrive.
    asyncio.create_task(wp_link.push_link(email, discord_id, username or _display_name(int(discord_id))))
    if email and not (in_server and role_ok):  # send_welcome_dm tags the rest
        asyncio.create_task(mailchimp.tag_verified(email))
    log.info(f"Connect: linked discord_id={discord_id} email={email} tier={tier} in_server={in_server} role={role_ok}")
    return _success_page(tier, in_server=in_server and role_ok)


INACTIVE_EVENTS = {
    "subscription-expired",
    "member-account-expired",
    # A gifted membership (MemberPress Gifting) is a subscription-less free
    # transaction, so when it runs out MemberPress fires this instead of
    # subscription-expired. Same verify-before-demote path as the others.
    "non-recurring-transaction-expired",
    # NOTE: subscription-stopped and subscription-cancelled are NOT here.
    # Those fire when auto-renewal is cancelled but access continues until the
    # paid period ends. We re-fetch from MemberPress to get the real current tier
    # rather than immediately demoting. The member will be downgraded when
    # subscription-expired fires at the end of their paid period.
}
REACTIVATE_EVENTS = {
    "subscription-resumed", "subscription-renewed", "subscription-upgraded",
    "subscription-created", "transaction-completed",
    "member-signup-completed", "subscription-paused",
    "subscription-stopped", "subscription-cancelled",
}

# Signup / tier-change events that (re)sync the member into the Mailchimp audience.
MAILCHIMP_SYNC_EVENTS = {
    "member-signup-completed", "subscription-created",
    "subscription-upgraded", "subscription-downgraded",
}

# MemberPress fires the same event in bursts; drop repeats seen within this window
WEBHOOK_DEDUPE_SECONDS = 30
_recent_webhooks: dict[tuple[int, str], float] = {}

# Reactivation lookups retry on this schedule before giving up
REACTIVATE_RETRY_DELAYS = [15, 60, 300]


# ── Upgrade notice (DM, email fallback) ──────────────────────────────────────

UPGRADE_DM = """🎉 **Your {tier} upgrade went through!**
You already have the {tier} role, so your new channels should be showing in the CougConnect server now.

Don't see them? Go to {verification} and press **Verify Membership**. It re-checks your membership and fixes your role on the spot.

Thanks for upgrading! 🏈"""
UPGRADE_EMAIL_SUBJECT = "Your CougConnect {tier} upgrade is live"
UPGRADE_EMAIL_BODY = """Hi {first},

Your upgrade to {tier} went through, and you already have the {tier} role on Discord, so your new channels should be showing in the CougConnect server now.

Don't see them? Go to the #verification channel and press Verify Membership. It re-checks your membership and fixes your role on the spot.

Thanks for upgrading!
CougConnect"""
_upgrade_notified: dict[tuple[int, str], float] = {}


def _is_upgrade(old_tier: str, new_tier: str) -> bool:
    ladder = UPGRADE_LADDER
    return old_tier in ladder and new_tier in ladder and ladder.index(new_tier) > ladder.index(old_tier)


async def notify_upgrade(discord_id: int, email: str, tier: str, member_obj: dict | None) -> None:
    """Tell a member their upgrade is live and how to fix it if channels don't show. Once per (member, tier) per day."""
    now = asyncio.get_event_loop().time()
    key = (discord_id, tier)
    if now - _upgrade_notified.get(key, -1e9) < 86400:
        return
    _upgrade_notified[key] = now
    label = tier_label(tier)
    try:
        user = await bot.fetch_user(discord_id)
        await user.send(UPGRADE_DM.replace("{tier}", label).replace("{verification}", ob_channel("verification")))
        log.info(f"Upgrade DM sent: discord_id={discord_id} tier={tier}")
        await post_admin_log(f"⬆️ Upgrade: <@{discord_id}> is now **{label}** (DM sent)")
        return
    except Exception as e:
        log.info(f"Upgrade DM failed for {discord_id} ({e}); trying email")
    if not ses_mail.configured() or not email:
        await post_admin_log(f"⬆️ Upgrade: <@{discord_id}> is now **{label}** (DMs closed, no email sent)")
        return
    first = ((member_obj or {}).get("first_name") or "").strip() or "there"
    try:
        await ses_mail.send_email(REPORT_EMAIL_FROM, "CougConnect", email,
                                  UPGRADE_EMAIL_SUBJECT.replace("{tier}", label),
                                  UPGRADE_EMAIL_BODY.replace("{tier}", label).replace("{first}", first))
        await post_admin_log(f"⬆️ Upgrade: <@{discord_id}> is now **{label}** (DMs closed, emailed)")
    except Exception as e:
        log.error(f"Upgrade email failed for {discord_id}: {e}")
        await post_admin_log(f"⬆️ Upgrade: <@{discord_id}> is now **{label}** (DM and email both failed)")


async def process_webhook_event(event: str, mp_member_id: int, record: dict):
    """Apply a MemberPress webhook in the background (handler already returned 200)."""
    discord_id = int(record["discord_id"])

    if event in INACTIVE_EVENTS:
        # "Expired" does not always mean "no longer paying": a tier upgrade
        # creates the new subscription and then expires the OLD one, so this
        # event fires minutes after an upgrade for a member who is actively
        # paying. Verify against MemberPress before demoting.
        current_tier, member_obj = await mp.resolve_tier_or_none(mp_member_id, record["mp_email"])
        if current_tier is None:
            log.warning(f"Webhook {event} for discord_id={discord_id}: MemberPress unreachable — leaving role unchanged")
            await post_admin_log(
                f"⚠️ **Expiry webhook unverifiable** — <@{discord_id}> (`{record['mp_email']}`)\n"
                f"Event `{event}` fired but MemberPress could not be reached to confirm. "
                f"Role left unchanged; use `/sync-member` to re-check."
            )
            return
        if current_tier != "unsubscribed":
            # Still holds an active membership (e.g. the expired sub was
            # replaced by an upgrade). Record the real tier instead of demoting.
            db.log_tier_change(record["discord_id"], record["mp_email"], record["tier"], current_tier, reason=f"webhook:{event}:still-active")
            db.upsert_member(record["discord_id"], mp_member_id, record["mp_email"], current_tier)
            await assign_role(discord_id, current_tier)
            await assign_apartment_role(discord_id, mp.get_apartment_slug(member_obj) if member_obj else None)
            log.info(f"Webhook {event} for discord_id={discord_id}: still {current_tier} in MemberPress — not demoting")
            return
        if record["tier"] == "unsubscribed":
            # Nothing to demote and no "your membership expired" DM for a
            # membership they did not have. Happens when a lapsed, still-linked
            # member buys someone a gift: MemberPress Gifting records the buyer's
            # payment with expires_at = created_at, and that row hits the expiry
            # sweep 12 hours later.
            log.info(f"Webhook {event} for discord_id={discord_id}: already unsubscribed — no-op")
            return
        db.log_tier_change(record["discord_id"], record["mp_email"], record["tier"], "unsubscribed", reason=f"webhook:{event}")
        db.upsert_member(record["discord_id"], mp_member_id, record["mp_email"], "unsubscribed")
        await assign_role(discord_id, "unsubscribed")
        await assign_apartment_role(discord_id, None)
        log.info(f"Set discord_id={discord_id} to unsubscribed via event={event}")
        try:
            user = await bot.fetch_user(discord_id)
            await user.send(
                "Your CougConnect membership has expired or been cancelled. "
                "Renew at https://cougconnect.com to restore your access. 🏈"
            )
        except Exception:
            pass

    elif event in REACTIVATE_EVENTS:
        # Webhooks fire before MemberPress commits the subscription, so retry
        # with backoff until the API reflects an active membership.
        tier = "unsubscribed"
        member_obj = None
        for attempt, delay in enumerate(REACTIVATE_RETRY_DELAYS, 1):
            await asyncio.sleep(delay)
            member_obj, active_ids = await mp.get_member_and_active_ids(mp_member_id, record["mp_email"])
            tier = mp.resolve_tier(active_ids)
            if tier != "unsubscribed":
                break
            log.info(f"Webhook {event} for discord_id={discord_id}: still unsubscribed after attempt {attempt}/{len(REACTIVATE_RETRY_DELAYS)}")

        if tier == "unsubscribed":
            log.warning(f"Webhook {event} for discord_id={discord_id} resolved to unsubscribed after all retries.")
            await post_admin_log(
                f"⚠️ **Webhook race condition** — <@{discord_id}> (`{record['mp_email']}`)\n"
                f"Event `{event}` fired but MemberPress still shows no active membership after "
                f"{len(REACTIVATE_RETRY_DELAYS)} retries over ~6 minutes.\n"
                f"Use `/sync-member` to retry manually."
            )
            return
        # Re-read the stored tier: one upgrade fires 2-3 webhooks, each holding the
        # record as it was before any of them ran. No await between this read and
        # the upsert, so only the first task to get here sees the old tier.
        fresh = db.get_member_by_discord(record["discord_id"])
        prev_tier = fresh["tier"] if fresh else record["tier"]
        db.log_tier_change(record["discord_id"], record["mp_email"], record["tier"], tier, reason=f"webhook:{event}")
        db.upsert_member(record["discord_id"], mp_member_id, record["mp_email"], tier)
        await assign_role(discord_id, tier)
        apartment_slug = mp.get_apartment_slug(member_obj) if member_obj else None
        await assign_apartment_role(discord_id, apartment_slug)
        log.info(f"Re-activated discord_id={discord_id} as tier={tier} apartment={apartment_slug} via event={event}")
        if _is_upgrade(prev_tier, tier):
            await notify_upgrade(discord_id, record["mp_email"], tier, member_obj)


async def handle_webhook(request: web.Request) -> web.Response:
    """
    MemberPress subscription webhook.
    Fired on: subscription-expired, subscription-cancelled, subscription-stopped,
              subscription-resumed, subscription-upgraded, etc.

    Validates and returns 200 immediately; the actual processing (which may wait
    minutes for MemberPress to commit) runs as a background task.
    """
    body = await request.read()

    # Validate HMAC if secret is configured
    if MP_WEBHOOK_SECRET:
        sig = request.headers.get("X-Memberpress-Signature", "")
        expected = hmac.new(
            MP_WEBHOOK_SECRET.encode(),
            body,
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(sig, expected):
            return web.json_response({"error": "Invalid signature"}, status=403)

    try:
        data = json.loads(body)
    except Exception:
        return web.json_response({"error": "Invalid JSON"}, status=400)

    event = data.get("event", "")
    payload = data.get("data") if isinstance(data.get("data"), dict) else {}
    member_data = payload.get("member") or data.get("member") or {}
    if not member_data and data.get("type") == "member":
        member_data = payload  # member-* events carry the member object itself
    mp_member_id = member_data.get("id") or payload.get("member_id")

    # Sponsors are rarely linked to Discord, so check them before the
    # unlinked-member early return below.
    if sponsor_watch.membership_id_of(payload) in sponsor_watch.SPONSOR_MEMBERSHIP_IDS:
        asyncio.create_task(_sponsor_watch_soon(event))

    if not mp_member_id:
        return web.json_response({"status": "ignored — no member_id"})

    mp_member_id = int(mp_member_id)
    if event in MAILCHIMP_SYNC_EVENTS:
        asyncio.create_task(_mailchimp_sync_member(mp_member_id, event))
    record = db.get_member_by_mp_id(mp_member_id)
    if not record:
        db.record_unlinked(mp_member_id, member_data.get("email"), member_data.get("registered_at"))
        log.info(f"Webhook for unlinked mp_member_id={mp_member_id} — recorded for daily report.")
        return web.json_response({"status": "ignored — member not linked"})

    now = asyncio.get_event_loop().time()
    key = (mp_member_id, event)
    if now - _recent_webhooks.get(key, 0) < WEBHOOK_DEDUPE_SECONDS:
        return web.json_response({"status": "ignored — duplicate"})
    _recent_webhooks[key] = now
    for k in [k for k, t in _recent_webhooks.items() if now - t > WEBHOOK_DEDUPE_SECONDS]:
        del _recent_webhooks[k]

    asyncio.create_task(process_webhook_event(event, mp_member_id, record))
    return web.json_response({"status": "accepted"})


async def handle_legacy_webhook(request: web.Request) -> web.Response:
    """Bare /webhook — kept during the move to the tokened URL, then disabled."""
    if DISABLE_LEGACY_WEBHOOK:
        return web.json_response({"error": "Gone — webhook URL has changed"}, status=410)
    if WEBHOOK_URL_TOKEN:
        log.warning("Webhook received on legacy /webhook path — update the MemberPress webhook URL to the tokened path.")
    return await handle_webhook(request)


async def start_web_server():
    app = web.Application(client_max_size=50*1024*1024)
    app.router.add_get("/verify-page", handle_verify_page_get)
    app.router.add_post("/verify-page", handle_verify_page_post)
    app.router.add_post("/webhook", handle_legacy_webhook)
    app.router.add_get("/news.json", aggregator.handle_news_json)
    app.router.add_get("/connect", handle_connect)
    app.router.add_post("/access-sync", handle_access_sync)
    app.router.add_get(CONNECT_REDIRECT_PATH, handle_connect_callback)
    if WEBHOOK_URL_TOKEN:
        app.router.add_post(f"/webhook/{WEBHOOK_URL_TOKEN}", handle_webhook)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    log.info(f"Web server listening on port {PORT}")


# ── Entry point ────────────────────────────────────────────────────────────────

async def main():
    async with bot:
        await start_web_server()
        await bot.start(TOKEN)


if __name__ == "__main__":
    asyncio.run(main())
