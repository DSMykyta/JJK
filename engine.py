#!/usr/bin/env python3
"""
Persistent RPG Engine v4.4
SQLite + Full Event Sourcing + Per-Entity Observed Memory Isolation + Temporal Monotonicity + PC Camera Invariants
+ Closed-world knowledge: secrets registry, acquaintances, runtime NPC view filter, lint for drafted NPC text
Zero external dependencies — pure Python 3 + sqlite3 (FTS5 unicode61).
"""

import argparse
import flow
from contextlib import nullcontext

import hashlib
import json
import os
import re
import sqlite3
import sys
SELF = sys.modules[__name__]
import zipfile
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "database", "campaign.sqlite")

# Dynamic character layers (Layer 2): change during play via commit payload 'layer_updates'.
NPC_LAYERS = ("GOALS", "SECRETS", "PC_STANCE", "ARC")
LAYER_TITLES = {
    "GOALS": "ЦІЛІ ТА ПОРЯДОК ДЕННИЙ",
    "SECRETS": "ТАЄМНИЦІ (ЩО ПРИХОВУЄ, ВІД КОГО, ЯК БЕРЕЖЕ)",
    "PC_STANCE": "СТАВЛЕННЯ ДО ПЕРСОНАЖА ГРАВЦЯ",
    "ARC": "АРКА В КАМПАНІЇ",
}
# An NPC thought must be something the NPC could think: no narrator omniscience about what they did NOT perceive.
THOUGHT_OMNISCIENCE_RE = re.compile(
    r"(не знаючи, що|ще не знаючи|так і не (?:почув|помітив|дізна|побачи)|не має жодного уявлення|"
    r"не помітивши|не підозрюючи|ніяк не пов'язав|поки не знає, що|без його відома|без її відома)",
    re.I,
)
# Layer-1 core must be timeless: no event refs, dates, clock times, checkpoints or knowledge-status tokens.
CORE_TIME_BOUND_RE = re.compile(
    r"(\b[EO]-\d{3}|\bC-\d{3}|День\s*\d|\b\d{1,2}:\d{2}\b|KNOWN_DIRECT|KNOWN_REPORTED|FALSE_BELIEF|SUSPICION|\bUNKNOWN\b)"
)

# Closed world: an NPC may name only people it has MET or HEARD of. SEEN = knows the face, not the name.
ACQ_LEVELS = ("MET", "HEARD", "SEEN")
NAMED_LEVELS = ("MET", "HEARD")
SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?…])\s+")

# Writing skills the GM loads for each kind of work (same names in every assistant that has the pinguin-* set).
SKILL_GUIDE = [
    ("Хід гри загалом: живий світ, агентність гравця, межі знань NPC", "living-rp-gm"),
    ("Грати NPC як людину: бажання, рана, суперечність, автономія", "pinguin-characterdepth, pinguin-characterlogic"),
    ("Хто що може знати, бачити й чути; камера Мікати", "pinguin-viewpoint, pinguin-continuity"),
    ("Репліки, голоси, неназване в розмові", "pinguin-dialoguecraft, pinguin-subtext"),
    ("Емоційна вага сцени без мелодрами", "pinguin-emotionalcraft"),
    ("Статус, ієрархія школи й кланів, репутація", "pinguin-socialdynamics"),
    ("Розкриття таємниці, поворот, момент упізнавання", "pinguin-revelations, pinguin-foreshadowing, pinguin-cluecraft"),
    ("Наслідки дій і позасценові ходи NPC (advance)", "pinguin-consequences"),
    ("Бої та техніки", "pinguin-fightcraft, pinguin-magiccraft, pinguin-spatialprose"),
    ("Напруга й очікування", "pinguin-suspense"),
    ("Комічні персонажі (Ґоджо, Панда, Нобара)", "pinguin-comiccharacters"),
    ("Проза ходу: голос оповідача, щільність", "pinguin-prose, pinguin-narrativevoice, pinguin-proseprecision"),
]


def get_conn(db_path=DB_PATH):
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_db(conn):
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS events (
            event_id TEXT PRIMARY KEY,
            seq INTEGER NOT NULL,
            day INTEGER NOT NULL,
            time_jst TEXT NOT NULL,
            abs_min INTEGER NOT NULL,
            location_id TEXT NOT NULL,
            event_type TEXT NOT NULL, -- SCENE | OFFSCREEN | SYSTEM
            participants TEXT NOT NULL, -- JSON list of direct participants/witnesses
            summary TEXT NOT NULL,      -- Objective GM-truth summary
            consequences TEXT DEFAULT '',
            causal_tags TEXT DEFAULT '',
            is_active INTEGER NOT NULL DEFAULT 1,
            checkpoint_id TEXT DEFAULT ''
        );

        -- Strict epistemic access control + per-entity personal observation per event.
        -- Only PARTICIPANT / WITNESS / RECIPIENT grant recall access.
        -- MENTIONED never grants recall access.
        -- observed_summary stores ONLY what THIS entity personally saw/heard/received.
        CREATE TABLE IF NOT EXISTS event_access (
            event_id TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            access_role TEXT NOT NULL, -- PARTICIPANT | WITNESS | RECIPIENT | MENTIONED
            observed_summary TEXT NOT NULL DEFAULT '',
            PRIMARY KEY (event_id, entity_id),
            FOREIGN KEY (event_id) REFERENCES events(event_id) ON DELETE CASCADE
        );

        CREATE INDEX IF NOT EXISTS idx_event_access_entity ON event_access(entity_id, access_role);

        -- GM-level FTS index over objective events
        CREATE VIRTUAL TABLE IF NOT EXISTS events_fts USING fts5(
            event_id UNINDEXED,
            participants,
            summary,
            consequences,
            causal_tags,
            tokenize = 'unicode61'
        );

        -- Per-entity epistemic FTS index: indexes ONLY what each entity actually observed!
        -- Prevents an NPC query from matching hidden GM-only words in events.summary.
        CREATE VIRTUAL TABLE IF NOT EXISTS observations_fts USING fts5(
            event_id UNINDEXED,
            entity_id UNINDEXED,
            observed_text,
            tokenize = 'unicode61'
        );

        CREATE TABLE IF NOT EXISTS event_links (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            from_event_id TEXT NOT NULL,
            to_event_id TEXT NOT NULL,
            relation_type TEXT NOT NULL,
            entity_id TEXT DEFAULT '',
            weight REAL NOT NULL DEFAULT 1.0,
            UNIQUE(from_event_id, to_event_id, relation_type, entity_id),
            FOREIGN KEY (from_event_id) REFERENCES events(event_id) ON DELETE CASCADE,
            FOREIGN KEY (to_event_id) REFERENCES events(event_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS entities (
            entity_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            role TEXT NOT NULL,
            location_id TEXT NOT NULL,
            activity_mode TEXT NOT NULL DEFAULT 'DAILY',
            check_interval_min INTEGER NOT NULL DEFAULT 180,
            last_updated_abs_min INTEGER NOT NULL DEFAULT 0,
            current_goal TEXT DEFAULT '',
            canonical_core_text TEXT NOT NULL,
            canonical_core_hash TEXT NOT NULL,
            character_evolution TEXT DEFAULT '',
            situational_state TEXT DEFAULT '',
            source_file TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS knowledge (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_id TEXT NOT NULL,
            fact_id TEXT NOT NULL,
            plane TEXT NOT NULL DEFAULT 'NPC', -- WORLD | GM | NPC | PC_CAMERA
            status TEXT NOT NULL, -- KNOWN_DIRECT | KNOWN_REPORTED | SUSPICION | FALSE_BELIEF | UNKNOWN
            source TEXT DEFAULT '',
            confidence REAL NOT NULL DEFAULT 1.0,
            learned_at_event TEXT DEFAULT '',
            summary TEXT NOT NULL,
            UNIQUE(entity_id, fact_id)
        );

        CREATE TABLE IF NOT EXISTS threads (
            thread_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            participants TEXT NOT NULL,
            status TEXT NOT NULL,
            next_trigger TEXT DEFAULT '',
            summary TEXT NOT NULL,
            updated_at TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS items (
            item_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            owner_entity TEXT NOT NULL,
            location_id TEXT NOT NULL,
            state TEXT NOT NULL,
            notes TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS pc_blindspots (
            rule_id TEXT PRIMARY KEY,
            category TEXT NOT NULL,
            description TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS cancelled_events (
            event_id TEXT PRIMARY KEY,
            reason TEXT NOT NULL DEFAULT '',
            cancelled_by TEXT NOT NULL DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS npc_layers (
            entity_id TEXT NOT NULL,
            layer TEXT NOT NULL,          -- GOALS | SECRETS | PC_STANCE | ARC
            text TEXT NOT NULL,
            updated_event TEXT DEFAULT '',
            updated_abs_min INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (entity_id, layer)
        );

        -- NPC's own thoughts (diary + autonomous inner life). seq = event seq that added it (0 = migrated canon).
        CREATE TABLE IF NOT EXISTS npc_thoughts (
            thought_id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_id TEXT NOT NULL,
            ref TEXT DEFAULT '',
            day INTEGER,
            abs_min INTEGER,
            kind TEXT NOT NULL DEFAULT 'DIARY',   -- DIARY | AUTONOMOUS
            text TEXT NOT NULL,
            seq INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_npc_thoughts_entity ON npc_thoughts(entity_id, thought_id);

        CREATE VIRTUAL TABLE IF NOT EXISTS thoughts_fts USING fts5(
            thought_id UNINDEXED,
            entity_id UNINDEXED,
            text,
            tokenize = 'unicode61'
        );

        -- Closed-world layer: name forms per entity, who knows whom, and the registry of world secrets.
        CREATE TABLE IF NOT EXISTS name_patterns (
            entity_id TEXT PRIMARY KEY,
            pattern TEXT NOT NULL          -- regex of the entity's name forms (all grammatical cases)
        );

        CREATE TABLE IF NOT EXISTS acquaintances (
            entity_id TEXT NOT NULL,       -- who knows
            other_id TEXT NOT NULL,        -- whom
            level TEXT NOT NULL,           -- MET | HEARD | SEEN (face without a name)
            note TEXT NOT NULL DEFAULT '', -- for SEEN: how this NPC would describe the person
            source TEXT NOT NULL DEFAULT '',
            PRIMARY KEY (entity_id, other_id)
        );

        CREATE TABLE IF NOT EXISTS secrets (
            secret_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,           -- GM-facing statement of the secret (never printed for non-knowers)
            pattern TEXT NOT NULL,         -- regex that detects the secret in NPC-facing text
            knowers TEXT NOT NULL DEFAULT '[]',
            exempt TEXT NOT NULL DEFAULT '[]',  -- entities for whom the pattern is meaningless (e.g. knows the boy alive, never heard he died)
            note TEXT NOT NULL DEFAULT '',
            updated_event TEXT NOT NULL DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS checkpoints (
            checkpoint_id TEXT PRIMARY KEY,
            max_seq INTEGER NOT NULL,
            day INTEGER NOT NULL,
            time_jst TEXT NOT NULL,
            abs_min INTEGER NOT NULL,
            pc_location TEXT NOT NULL,
            snapshot_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        """
    )
    conn.commit()


def to_abs_min(day: int, time_jst: str, strict: bool = False) -> int:
    if day < 1:
        raise ValueError(f"INVALID_DAY: day must be >= 1, got {day}")
    m = re.fullmatch(r"\s*(\d{1,2}):(\d{2})\s*", time_jst or "") if strict else re.search(r"(\d{1,2}):(\d{2})", time_jst or "00:00")
    if not m:
        if strict:
            raise ValueError(f"INVALID_TIME: '{time_jst}' must be HH:MM (00:00..23:59)")
        return (day - 1) * 1440
    h, mn = int(m.group(1)), int(m.group(2))
    if not (0 <= h <= 23 and 0 <= mn <= 59):
        raise ValueError(f"INVALID_TIME: '{time_jst}' out of valid range 00:00..23:59")
    return (day - 1) * 1440 + h * 60 + mn


def core_hash(text: str) -> str:
    return hashlib.sha256(text.strip().encode("utf-8")).hexdigest()[:16]


def get_meta(conn, key: str, default: str = "") -> str:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def set_meta(conn, key: str, value: str):
    conn.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )


def index_observation_fts(conn, event_id: str, entity_id: str, access_role: str, observed_summary: str, fallback_summary: str):
    """Index only authorized personal observation text into observations_fts."""
    conn.execute("DELETE FROM observations_fts WHERE event_id = ? AND entity_id = ?", (event_id, entity_id))
    if access_role in ("PARTICIPANT", "WITNESS", "RECIPIENT"):
        obs = (observed_summary or "").strip() or fallback_summary
        conn.execute(
            "INSERT INTO observations_fts(event_id, entity_id, observed_text) VALUES(?, ?, ?)",
            (event_id, entity_id, obs),
        )


def index_thought_fts(conn, thought_id: int, entity_id: str, text: str):
    conn.execute("DELETE FROM thoughts_fts WHERE thought_id = ?", (thought_id,))
    conn.execute("INSERT INTO thoughts_fts(thought_id, entity_id, text) VALUES(?, ?, ?)", (thought_id, entity_id, text))


def build_fts_query(query: str) -> str:
    """Safe FTS5 query with Ukrainian stem / consonant-alternation expansion ('усмішка' -> 'усміш*' OR 'усміх*')."""
    tokens = re.findall(r"[\w\u0400-\u04FF]+", query or "")
    fts_terms = []
    fts_reserved = {"AND", "OR", "NOT", "NEAR"}
    alt_map = {"ш": "х", "ч": "к", "ж": "г", "ц": "к", "з": "г", "х": "ш", "к": "ч", "г": "ж"}
    suffixes = (
        "нулася", "нулися", "нувся", "нутися", "ами", "ями", "ові", "еві",
        "ою", "ею", "ом", "ем", "ах", "ях", "ка", "ку", "ки", "ці", "ті",
        "ся", "ти", "ла", "ло", "ли", "а", "я", "у", "ю", "і", "ї", "и", "о", "е",
    )
    for t in tokens:
        clean = t.replace('"', '').strip()
        if not clean:
            continue
        fts_terms.append('"' + clean + '"')
        low = clean.lower()
        if clean.upper() not in fts_reserved and re.fullmatch(r"[\u0400-\u04FF]{5,}", low):
            stem = low
            for suf in suffixes:
                if low.endswith(suf) and len(low) - len(suf) >= 4:
                    stem = low[:-len(suf)]
                    break
            if len(stem) >= 4:
                fts_terms.append(f"{stem}*")
                last_ch = stem[-1]
                if last_ch in alt_map:
                    fts_terms.append(f"{stem[:-1]}{alt_map[last_ch]}*")
                if len(stem) >= 5:
                    fts_terms.append(f"{stem[:-1]}*")
    return " OR ".join(dict.fromkeys(fts_terms))


def thoughts_for_npc(conn, npc_id: str, query: str = "", recent: int | None = 5, matched: int = 4):
    """NPC's own inner thoughts: all thoughts when `recent is None`, otherwise latest `recent` plus FTS hits."""
    if recent is None:
        rows = conn.execute(
            "SELECT thought_id, ref, kind, text FROM npc_thoughts WHERE entity_id = ? ORDER BY COALESCE(abs_min, -1) ASC, thought_id ASC",
            (npc_id,),
        ).fetchall()
        out = [(r, "recent") for r in rows]
    else:
        rows = conn.execute(
            "SELECT thought_id, ref, kind, text FROM npc_thoughts WHERE entity_id = ? ORDER BY COALESCE(abs_min, -1) DESC, thought_id DESC LIMIT ?",
            (npc_id, recent),
        ).fetchall()
        out = [(r, "recent") for r in reversed(rows)]  # chronological order, newest last
    seen = {r["thought_id"] for r in rows}
    q = build_fts_query(query)
    if q:
        hits = conn.execute(
            """SELECT t.thought_id, t.ref, t.kind, t.text FROM thoughts_fts f
               JOIN npc_thoughts t ON t.thought_id = f.thought_id
               WHERE f.entity_id = ? AND thoughts_fts MATCH ? ORDER BY rank LIMIT ?""",
            (npc_id, q, matched + (recent or 0)),
        ).fetchall()
        for r in hits:
            if r["thought_id"] not in seen and len([x for x in out if x[1] == "query"]) < matched:
                out.append((r, "query"))
                seen.add(r["thought_id"])
    return out


def npc_layers(conn, npc_id: str) -> dict:
    return {r["layer"]: r["text"] for r in conn.execute("SELECT layer, text FROM npc_layers WHERE entity_id = ?", (npc_id,))}


# ---------------------------------------------------------------------------
# Closed world: the NPC knows only what is recorded for it. Anything else does not exist for it.
# ---------------------------------------------------------------------------
def load_name_patterns(conn) -> dict:
    return {r["entity_id"]: re.compile(r["pattern"]) for r in conn.execute("SELECT entity_id, pattern FROM name_patterns")}


def load_secrets(conn) -> list:
    out = []
    for r in conn.execute("SELECT * FROM secrets ORDER BY secret_id"):
        out.append(
            {
                "secret_id": r["secret_id"],
                "title": r["title"],
                "rx": re.compile(r["pattern"], re.I),
                "pattern": r["pattern"],
                "knowers": set(json.loads(r["knowers"] or "[]")),
                "exempt": set(json.loads(r["exempt"] or "[]")),
            }
        )
    return out


def acquaintances_of(conn, npc_id: str) -> dict:
    return {
        r["other_id"]: (r["level"], r["note"])
        for r in conn.execute("SELECT other_id, level, note FROM acquaintances WHERE entity_id = ?", (npc_id,))
    }


class NpcView:
    """What one NPC is allowed to see: used both to check drafted text and to filter what the brief prints."""

    def __init__(self, conn, npc_id: str, extra_knows=None, extra_acq=None):
        self.npc = npc_id
        self.names = load_name_patterns(conn)
        self.secrets = load_secrets(conn)
        self.acq = acquaintances_of(conn, npc_id)
        for sid in extra_knows or ():
            for s in self.secrets:
                if s["secret_id"] == sid:
                    s["knowers"].add(npc_id)
        for other, level in (extra_acq or {}).items():
            self.acq[other] = (level, self.acq.get(other, ("", ""))[1])

    def hidden_secrets(self):
        return [s for s in self.secrets if self.npc not in s["knowers"] and self.npc not in s["exempt"]]

    def known_secrets(self):
        return [s for s in self.secrets if self.npc in s["knowers"]]

    def findings(self, text: str, thought: bool = False, check_names: bool = True) -> list:
        text = text or ""
        out = []
        for s in self.hidden_secrets():
            m = s["rx"].search(text)
            if m:
                out.append(("SECRET_LEAK", f"{s['secret_id']}: «{m.group(0)}»"))
        if check_names:
            for other, rx in self.names.items():
                if other == self.npc:
                    continue
                m = rx.search(text)
                if not m:
                    continue
                level, note = self.acq.get(other, ("", ""))
                if level not in NAMED_LEVELS:
                    hint = f" (знає лише в обличчя: {note})" if level == "SEEN" and note else ""
                    out.append(("UNMET_NAME", f"{other}: «{m.group(0)}»{hint}"))
        if thought and THOUGHT_OMNISCIENCE_RE.search(text):
            out.append(("THOUGHT_OMNISCIENCE", THOUGHT_OMNISCIENCE_RE.search(text).group(0)))
        return out

    def render(self, text: str) -> str:
        """NPC-facing rendering: sentences carrying a secret it does not hold are cut; names it never learned are masked."""
        text = text or ""
        hidden = self.hidden_secrets()
        kept, cut = [], False
        for sent in SENTENCE_SPLIT_RE.split(text):
            if any(s["rx"].search(sent) for s in hidden):
                cut = True
                continue
            kept.append(sent)
        res = " ".join(kept).strip()
        for other, rx in self.names.items():
            if other == self.npc:
                continue
            level, note = self.acq.get(other, ("", ""))
            if level not in NAMED_LEVELS:
                res = rx.sub(f"[{note}]" if (level == "SEEN" and note) else "[незнайома людина]", res)
        res = re.sub(r"(\[[^\]]+\])(?:\s+\1)+", r"\1", res)
        if cut:
            res = (res + " […]").strip()
        return res or "[…подробиці поза його знанням…]"


def rebuild_derived_markdown(conn, base_dir: str = BASE_DIR):
    """Generates STATE.md, WORLD_CLOCK.md, CHARACTERS.md, GM_THREADS.md, and ITEMS_T011.md from SQLite."""
    cp = get_meta(conn, "current_checkpoint", "C-214")
    w_day = get_meta(conn, "world_day", "7")
    w_time = get_meta(conn, "world_time_jst", "10:37")
    pc_loc = get_meta(conn, "pc_location", "L-019")
    weather = get_meta(conn, "weather", "спекотний сонячний серпневий ранок")
    scene_sum = get_meta(conn, "pc_scene_summary", "")
    present = get_meta(conn, "pc_present_entities", "")
    next_point = get_meta(conn, "pc_continuation_point", "")

    state_md = f"""# STATE — Актуальна контрольна точка

## {cp}
- Світовий час: День {w_day}, {w_time} (JST).
- Локація PC: {pc_loc}.
- Активна сцена PC: {scene_sum}
- Присутні в сцені PC: {present}
- Точка продовження: {next_point}
"""
    with open(os.path.join(base_dir, "STATE.md"), "w", encoding="utf-8") as f:
        f.write(state_md)

    threads = conn.execute("SELECT * FROM threads ORDER BY thread_id").fetchall()
    wc_lines = [
        "# WORLD_CLOCK — Світовий годинник",
        "",
        f"- Поточний день кампанії: День {w_day}",
        f"- Поточний час: {w_time} (JST)",
        f"- Погода: {weather}",
        "- Активні заплановані лінії та тригери:",
    ]
    for t in threads:
        if not str(t["status"]).startswith("resolved"):
            wc_lines.append(f"  - `{t['thread_id']}` ({t['status']}): {t['title']} — {t['next_trigger']}")
    with open(os.path.join(base_dir, "WORLD_CLOCK.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(wc_lines) + "\n")

    th_lines = [
        f"# GM_THREADS — Зведений реєстр сюжетних ліній (День {w_day}, {w_time} JST)",
        "",
        "| ID | Статус | Учасники | Назва | Наступний тригер | Суть |",
        "|---|---|---|---|---|---|",
    ]
    for t in threads:
        th_lines.append(
            f"| {t['thread_id']} | {t['status']} | {t['participants']} | {t['title']} | {t['next_trigger']} | {t['summary']} |"
        )
    with open(os.path.join(base_dir, "GM_THREADS.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(th_lines) + "\n")

    ents = conn.execute("SELECT * FROM entities WHERE entity_id != 'PC-MIKATA' ORDER BY entity_id").fetchall()
    ch_lines = [
        f"# CHARACTERS — Центральний індекс NPC (День {w_day}, {w_time} JST)",
        "",
        "Повні профілі ведуться у `characters/<id>.md`, а структурований стан і персональні спостереження — у `database/campaign.sqlite`.",
        "",
        "| ID | Ім'я | Файл профілю | Локація | Режим | Активна арка / ціль |",
        "|---|---|---|---|---|---|",
    ]
    for e in ents:
        ch_lines.append(
            f"| {e['entity_id']} | {e['name']} | `{e['source_file']}` | {e['location_id']} | {e['activity_mode']} | {e['current_goal']} |"
        )
    with open(os.path.join(base_dir, "CHARACTERS.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(ch_lines) + "\n")

    items = conn.execute("SELECT * FROM items ORDER BY item_id").fetchall()
    it_lines = [
        f"# ITEMS_REGISTRY — Реєстр предметів та 12 об'єктів T-011 (День {w_day}, {w_time} JST)",
        "",
        "| ID | Назва | Власник | Локація | Стан | Примітки |",
        "|---|---|---|---|---|---|",
    ]
    for it in items:
        it_lines.append(
            f"| {it['item_id']} | {it['name']} | {it['owner_entity']} | {it['location_id']} | {it['state']} | {it['notes']} |"
        )
    with open(os.path.join(base_dir, "ITEMS_REGISTRY.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(it_lines) + "\n")


    flow.journals(conn,base_dir)

def gm_agenda(conn, until):
    """Dated next actions from the live thread register. No event or memory writes."""
    agenda = []
    for row in conn.execute("SELECT thread_id, next_trigger FROM threads WHERE lower(status) IN ('active','latent','open')"):
        m = re.match(r"^Д([1-9]\d*) ([0-2]\d:[0-5]\d) · (.+)", row["next_trigger"] or "")
        if m and int(m[2][:2]) < 24:
            agenda.append((to_abs_min(int(m[1]), m[2]), row["thread_id"], row["next_trigger"]))
    if not agenda:
        return
    print("\n--- ІНІЦІАТИВА ГМ · GM_PLOTS.md · можливості, не спогади ---")
    for when, tid, body in sorted(agenda):
        flag = "РОЗІГРАТИ" if when <= until else "ДАЛІ"
        print(f"  {flag} {tid} {body}")
        if when > until:
            break
    print("Після зміни обставин онови next_trigger або заверши лінію через thread_updates.")

def cmd_resume(conn, _args):
    cp = get_meta(conn, "current_checkpoint")
    w_day = get_meta(conn, "world_day")
    w_time = get_meta(conn, "world_time_jst")
    pc_loc = get_meta(conn, "pc_location")
    scene_sum = get_meta(conn, "pc_scene_summary")
    present = get_meta(conn, "pc_present_entities")
    next_point = get_meta(conn, "pc_continuation_point")

    print(f"=== RESUME CAMPAIGN ({cp} | Світовий час: День {w_day}, {w_time} JST | Камера PC: {pc_loc}) ===")
    print(f"Активна сцена PC: {scene_sum}")
    print(f"Присутні біля PC: {present}")
    print(f"Точка продовження: {next_point}\n")

    if flow.read(SELF,conn): flow.now(SELF,conn)
    else: gm_agenda(conn, to_abs_min(int(w_day), w_time))
    print("--- PC CAMERA & BLINDSPOTS (НЕ ПОРУШУВАТИ) ---")
    for r in conn.execute("SELECT rule_id, description FROM pc_blindspots ORDER BY rule_id"):
        print(f"  [{r['rule_id']}] {r['description']}")

    print("\n--- АКТИВНІ СЮЖЕТНІ ЛІНІЇ ---")
    for t in conn.execute("SELECT thread_id, title, status, next_trigger FROM threads WHERE status NOT LIKE 'resolved%' ORDER BY thread_id"):
        print(f"  {t['thread_id']} [{t['status']}]: {t['title']} -> {t['next_trigger']}")

    print("\n--- ОСТАННІ 5 СЦЕН PC ---")
    rows = conn.execute(
        "SELECT event_id, day, time_jst, location_id, summary FROM events WHERE is_active = 1 AND event_type = 'SCENE' ORDER BY seq DESC LIMIT 5"
    ).fetchall()
    for r in reversed(rows):
        print(f"  [{r['event_id']} | Д{r['day']} {r['time_jst']} | {r['location_id']}] {r['summary']}")

    print("\n--- АДАПТИВНИЙ ПЛАНУВАЛЬНИК (DUE NPC) ---")
    cur_abs = to_abs_min(int(w_day), w_time)
    for e in conn.execute("SELECT entity_id, name, activity_mode, check_interval_min, last_updated_abs_min, location_id, current_goal FROM entities WHERE entity_id != 'PC-MIKATA'"):
        elapsed = cur_abs - e["last_updated_abs_min"]
        if elapsed >= e["check_interval_min"]:
            print(f"  [DUE +{elapsed}m / int {e['check_interval_min']}m] {e['name']} ({e['activity_mode']} @ {e['location_id']}): {e['current_goal']}")


def recall_for_npc(conn, npc_id: str, query: str = "", limit: int = 8):
    """
    Strictly epistemically isolated personal-observation recall:
    1. ONLY events where npc_id has access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT').
    2. Returns ea.observed_summary (personal perspective), falling back to e.summary only if no custom observation is set.
    3. FTS5 searches ONLY observations_fts for THIS entity_id — hidden GM details in e.summary can NEVER match!
    4. Full untruncated memory text is preserved (no lossy slicing of older memories).
    """
    results = {}

    # 1. Direct authorized observations
    ev_rows = conn.execute(
        """
        SELECT e.event_id, e.seq, e.day, e.time_jst, e.location_id, e.event_type,
               CASE WHEN length(trim(ea.observed_summary)) > 0 THEN ea.observed_summary ELSE e.summary END AS display_summary,
               ea.access_role
        FROM events e
        JOIN event_access ea ON ea.event_id = e.event_id
        WHERE e.is_active = 1 AND ea.entity_id = ? AND ea.access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT')
        ORDER BY e.seq DESC LIMIT ?
        """,
        (npc_id, max(limit * 4, 24)),
    ).fetchall()
    for r in ev_rows:
        results[r["event_id"]] = (3.0, dict(r), f"direct:{r['access_role']}")

    # 2. Causal-associative graph expansion (STRICTLY filtered by event_access for npc_id!)
    seed_ids = list(results.keys())[:10]
    for sid in seed_ids:
        linked = conn.execute(
            """
            SELECT e.event_id, e.seq, e.day, e.time_jst, e.location_id, e.event_type,
                   CASE WHEN length(trim(ea.observed_summary)) > 0 THEN ea.observed_summary ELSE e.summary END AS display_summary,
                   el.relation_type, el.weight, ea.access_role
            FROM event_links el
            JOIN events e ON (e.event_id = el.from_event_id OR e.event_id = el.to_event_id)
            JOIN event_access ea ON ea.event_id = e.event_id AND ea.entity_id = ? AND ea.access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT')
            WHERE (el.from_event_id = ? OR el.to_event_id = ?) AND e.event_id != ? AND e.is_active = 1
            """,
            (npc_id, sid, sid, sid),
        ).fetchall()
        for r in linked:
            score = 2.8 * r["weight"]
            if r["event_id"] not in results or results[r["event_id"]][0] < score:
                results[r["event_id"]] = (score, dict(r), f"causal:{r['relation_type']}")

    # 3. Personal Observation FTS5 search (STRICTLY scoped to THIS npc_id's observations_fts!)
    # Includes Ukrainian/Slavic inflectional stem + consonant-alternation expansion (e.g. 'усмішка' -> 'усміш*' OR 'усміх*')
    if query.strip():
        safe_q = build_fts_query(query)
        if safe_q:
            fts_rows = conn.execute(
                """
                SELECT e.event_id, e.seq, e.day, e.time_jst, e.location_id, e.event_type,
                       CASE WHEN length(trim(ea.observed_summary)) > 0 THEN ea.observed_summary ELSE e.summary END AS display_summary,
                       ea.access_role
                FROM observations_fts f
                JOIN events e ON e.event_id = f.event_id
                JOIN event_access ea ON ea.event_id = e.event_id AND ea.entity_id = f.entity_id
                WHERE f.entity_id = ? AND observations_fts MATCH ? AND e.is_active = 1
                  AND ea.access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT')
                LIMIT ?
                """,
                (npc_id, safe_q, max(limit * 2, 16)),
            ).fetchall()
            for r in fts_rows:
                if r["event_id"] not in results:
                    results[r["event_id"]] = (4.0, dict(r), f"fts:{r['access_role']}")
                else:
                    old_s, d, why = results[r["event_id"]]
                    results[r["event_id"]] = (old_s + 2.5, d, why + "+fts")

    ranked = sorted(results.values(), key=lambda x: (x[0], x[1]["seq"]), reverse=True)[:limit]
    return ranked


def cmd_recall(conn, args):
    npc = args.npc
    print(f"=== STRICT EPISTEMIC RECALL FOR {npc} (query='{args.query}') ===")
    view = NpcView(conn, npc)
    ranked = recall_for_npc(conn, npc, args.query or "", args.limit)
    if not ranked:
        print("  (Немає доступних цьому NPC спогадів за запитом.)")
    for score, ev, reason in ranked:
        print(f"  [{ev['event_id']} | Д{ev['day']} {ev['time_jst']} | score={score:.1f} | {reason}] {view.render(ev['display_summary'])}")

    if args.query:
        th = [t for t, why in thoughts_for_npc(conn, npc, args.query, recent=0, matched=args.limit) if why == "query"]
        if th:
            print("\n--- ВЛАСНІ ДУМКИ NPC ЗА ЗАПИТОМ ---")
            for t in th:
                print(f"  ~ [{t['ref']}] {view.render(t['text'])}")

    print("\n--- ПОВ'ЯЗАНІ ЗНАННЯ ТА ПЕРЕКОНАННЯ ---")
    for k in conn.execute(
        "SELECT fact_id, status, confidence, source, summary FROM knowledge WHERE entity_id = ? ORDER BY id DESC LIMIT 20",
        (npc,),
    ):
        # fact_id is a GM label (it may name the hidden answer), so it is never shown in NPC-facing output
        confidence = k['confidence']
        if isinstance(confidence, (int, float)):
            confidence = f"{confidence:.2f}"
        print(f"  [{k['status']} | conf={confidence} | src={k['source']}] {view.render(k['summary'])}")


def cmd_brief(conn, args):
    loc = args.loc or get_meta(conn, "pc_location")
    npcs = [x.strip() for x in (args.npcs or "").split(",") if x.strip()]
    day = get_meta(conn, "world_day")
    time_jst = get_meta(conn, "world_time_jst")
    print(f"=== PRE-TURN BRIEF (День {day}, {time_jst} JST | Камера PC: {loc}) ===")

    if not npcs:
        for r in conn.execute("SELECT rule_id, description FROM pc_blindspots ORDER BY rule_id"):
            print(f"  [{r['rule_id']}] {r['description']}")

    if not npcs:
        print("\n--- ІНВЕНТАР ГМ · видимість перевіряти за сценою ---")
        for it in conn.execute("SELECT * FROM items WHERE location_id = ? OR owner_entity = 'PC-MIKATA'", (loc,)):
            print(f"  {it['item_id']}: {it['name']} (owner={it['owner_entity']}, state={it['state']})")
    else:
        print("\nРечі інших людей відомі персонажу лише з власних спостережень. Повний інвентар окремо у brief без --npcs.")

    print("\n--- НАВИЧКИ ДЛЯ ХОДУ (завантажити ту, що відповідає роботі) ---")
    for what, skills in SKILL_GUIDE:
        print(f"  {skills}: {what}")

    for nid in npcs:
        ent = conn.execute("SELECT * FROM entities WHERE entity_id = ?", (nid,)).fetchone()
        if not ent:
            print(f"\n[WARN] Entity {nid} not found!")
            continue
        view = NpcView(conn, nid)
        print(f"\n--- NPC: {ent['name']} ({nid}) | mode={ent['activity_mode']} | loc={ent['location_id']} ---")
        print(
            f"  [ЗАКРИТИЙ СВІТ]: {ent['name']} знає лише те, що записано в цьому брифі (знання, думки, спогади, знайомі). "
            "Чого тут немає, того персонаж не знає й не вгадує: відсутність запису означає незнання. "
            "Не називати людей, яких немає в списку знайомих; [квадратні дужки] у спогадах означають, що імені він не знає або подробиці йому не відомі."
        )
        print(f"  [ШАР 1 — ПАСПОРТ І ЯДРО ОСОБИСТОСТІ (незмінне, hash={ent['canonical_core_hash']})]:\n{ent['canonical_core_text']}")
        layers = npc_layers(conn, nid)
        for layer in NPC_LAYERS:
            if layers.get(layer):
                print(f"\n  [ШАР 2 — {LAYER_TITLES[layer]}]:\n{layers[layer]}")
        print(f"\n  [ПОТОЧНИЙ СТАН]: {view.render(ent['situational_state'])}")
        print(f"  [ПОТОЧНА ЦІЛЬ]: {ent['current_goal']}")

        names = {r["entity_id"]: r["name"] for r in conn.execute("SELECT entity_id, name FROM entities")}
        met = [names.get(o, o) for o, (lv, _) in sorted(view.acq.items()) if lv == "MET"]
        heard = [names.get(o, o) for o, (lv, _) in sorted(view.acq.items()) if lv == "HEARD"]
        seen = [note for o, (lv, note) in sorted(view.acq.items()) if lv == "SEEN" and note]
        print(f"  [ЗНАЄ ОСОБИСТО]: {', '.join(met) or '—'}")
        print(f"  [ЧУВ ПРО]: {', '.join(heard) or '—'}")
        if seen:
            print(f"  [БАЧИВ, АЛЕ НЕ ЗНАЄ ІМЕНІ]: {'; '.join(seen)}")
        known = view.known_secrets()
        if known:
            print("  [ТАЄМНИЦІ, ЯКІ ПЕРСОНАЖ НОСИТЬ (знає; чи скаже — вирішує характер)]:")
            for sct in known:
                print(f"    # {sct['title']}")
        hidden_n = len(view.hidden_secrets())
        if hidden_n:
            print(f"  [ПОЗА ЗНАННЯМ ПЕРСОНАЖА]: ще {hidden_n} таємниць світу. Їхнього змісту тут навмисно немає; не вгадувати його за персонажа.")

        print("  [ВІДОМО / ПІДОЗРИ]:")
        for k in conn.execute(
            "SELECT fact_id, status, source, summary FROM knowledge WHERE entity_id = ? AND status NOT IN ('UNKNOWN', 'FALSE_BELIEF')",
            (nid,),
        ):
            print(f"    + {k['status']} ({k['source']}): {view.render(k['summary'])}")
        print("  [ХИБНІ ПЕРЕКОНАННЯ — ДЛЯ ПЕРСОНАЖА ЦЕ ПРАВДА (FALSE_BELIEF)]:")
        for k in conn.execute(
            "SELECT fact_id, status, summary FROM knowledge WHERE entity_id = ? AND status = 'FALSE_BELIEF'",
            (nid,),
        ):
            print(f"    ! {view.render(k['summary'])}")
        print("  [ВІДКРИТІ ПИТАННЯ ПЕРСОНАЖА (чого персонаж сам не знає; відповідей тут немає)]:")
        for k in conn.execute(
            "SELECT fact_id, status, summary FROM knowledge WHERE entity_id = ? AND status = 'UNKNOWN'",
            (nid,),
        ):
            print(f"    ? {view.render(k['summary'])}")

        print("  [ВЛАСНІ ДУМКИ NPC (усі)]:")
        for t, why in thoughts_for_npc(conn, nid, args.query or "", recent=None, matched=0):
            print(f"    ~ [{t['ref']}{' | за темою' if why == 'query' else ''}] {view.render(t['text'])}")

        print("  [РЕЛЕВАНТНІ СПОГАДИ (PERSONAL OBSERVATIONS ONLY)]:")
        for score, ev, reason in recall_for_npc(conn, nid, args.query or "", limit=6):
            print(f"    * [{ev['event_id']} | {reason}] {view.render(ev['display_summary'])}")


def is_default_db(args) -> bool:
    return os.path.abspath(getattr(args, "db", DB_PATH)) == os.path.abspath(DB_PATH)


def cmd_advance(conn, args):
    if args.minutes <= 0:
        print(f"ERROR: INVALID_ADVANCE: --minutes must be > 0, got {args.minutes}", file=sys.stderr)
        sys.exit(1)
    day = int(get_meta(conn, "world_day"))
    time_jst = get_meta(conn, "world_time_jst")
    cur_abs = to_abs_min(day, time_jst)
    if flow.advance(SELF,conn,args.minutes,args.apply):
        if args.apply and is_default_db(args): rebuild_derived_markdown(conn)
        return
    target_abs = cur_abs + args.minutes
    new_day = target_abs // 1440 + 1
    rem = target_abs % 1440
    new_time = f"{rem // 60:02d}:{rem % 60:02d}"

    mode_lbl = "APPLY (CLOCK ADVANCED)" if getattr(args, "apply", False) else "PREVIEW (DRY-RUN)"
    if getattr(args, "apply", False):
        with conn:
            set_meta(conn, "world_day", str(new_day))
            set_meta(conn, "world_time_jst", new_time)
        if is_default_db(args):
            rebuild_derived_markdown(conn)

    print(f"=== ADAPTIVE SCHEDULER [{mode_lbl}]: +{args.minutes} хв (Д{day} {time_jst} -> Д{new_day} {new_time}) ===")
    ents = conn.execute("SELECT * FROM entities WHERE entity_id != 'PC-MIKATA' ORDER BY check_interval_min ASC").fetchall()
    gm_agenda(conn, target_abs)
    due_list, skip_list = [], []
    for e in ents:
        elapsed = target_abs - e["last_updated_abs_min"]
        if elapsed >= e["check_interval_min"]:
            due_list.append((e, elapsed))
        else:
            skip_list.append((e, elapsed))

    print("\n[ПОТРЕБУЮТЬ ОНОВЛЕННЯ (DUE)]:")
    for e, el in due_list:
        print(f"  * {e['entity_id']} ({e['name']}) | mode={e['activity_mode']} | минуло {el}хв >= поріг {e['check_interval_min']}хв | ціль: {e['current_goal']}")
    print("\n[БЕЗ ШТУЧНОЇ АКТИВНОСТІ (NOT DUE)]:")
    for e, el in skip_list:
        print(f"  - {e['entity_id']} ({e['name']}) | mode={e['activity_mode']} | минуло {el}хв < поріг {e['check_interval_min']}хв")


def save_checkpoint_snapshot(conn, cp_id: str, day: int, time_jst: str):
    max_seq = conn.execute("SELECT COALESCE(MAX(seq), 0) AS m FROM events WHERE is_active = 1").fetchone()["m"]
    pc_loc = get_meta(conn, "pc_location", "L-019")
    snap = {
        "meta": {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM meta")},
        "entities": [dict(r) for r in conn.execute("SELECT * FROM entities")],
        "knowledge": [dict(r) for r in conn.execute("SELECT * FROM knowledge")],
        "threads": [dict(r) for r in conn.execute("SELECT * FROM threads")],
        "items": [dict(r) for r in conn.execute("SELECT * FROM items")],
        "npc_layers": [dict(r) for r in conn.execute("SELECT * FROM npc_layers")],
        "secrets": [dict(r) for r in conn.execute("SELECT * FROM secrets")],
        "acquaintances": [dict(r) for r in conn.execute("SELECT * FROM acquaintances")],
        "max_seq": max_seq,
    }
    conn.execute(
        """
        INSERT INTO checkpoints(checkpoint_id, max_seq, day, time_jst, abs_min, pc_location, snapshot_json, created_at)
        VALUES(?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(checkpoint_id) DO UPDATE SET
            max_seq=excluded.max_seq, day=excluded.day, time_jst=excluded.time_jst,
            abs_min=excluded.abs_min, pc_location=excluded.pc_location,
            snapshot_json=excluded.snapshot_json, created_at=excluded.created_at
        """,
        (cp_id, max_seq, day, time_jst, to_abs_min(day, time_jst), pc_loc, json.dumps(snap, ensure_ascii=False), datetime.now(timezone.utc).isoformat()),
    )


LEVEL_RANK = {"SEEN": 1, "HEARD": 2, "MET": 3}


def apply_closed_world_updates(conn, payload: dict, event_id: str):
    """Secrets only gain knowers (nobody un-learns); acquaintance never downgrades (MET > HEARD > SEEN)."""
    for su in payload.get("secret_updates", []):
        sid = su["secret_id"].strip()
        row = conn.execute("SELECT * FROM secrets WHERE secret_id = ?", (sid,)).fetchone()
        add = set(su.get("add_knowers", [])) | set(su.get("knowers", []))
        if row:
            knowers = set(json.loads(row["knowers"] or "[]")) | add
            exempt = set(json.loads(row["exempt"] or "[]")) | set(su.get("exempt", []))
            conn.execute(
                "UPDATE secrets SET title=?, pattern=?, knowers=?, exempt=?, note=?, updated_event=? WHERE secret_id=?",
                (su.get("title", row["title"]), su.get("pattern", row["pattern"]), json.dumps(sorted(knowers), ensure_ascii=False),
                 json.dumps(sorted(exempt), ensure_ascii=False), su.get("note", row["note"]), event_id, sid),
            )
        else:
            conn.execute(
                "INSERT INTO secrets(secret_id, title, pattern, knowers, exempt, note, updated_event) VALUES(?, ?, ?, ?, ?, ?, ?)",
                (sid, su["title"], su["pattern"], json.dumps(sorted(add), ensure_ascii=False),
                 json.dumps(sorted(set(su.get("exempt", []))), ensure_ascii=False), su.get("note", ""), event_id),
            )
    for au in payload.get("acquaintance_updates", []):
        cur = conn.execute(
            "SELECT level, note FROM acquaintances WHERE entity_id = ? AND other_id = ?", (au["entity_id"], au["other_id"])
        ).fetchone()
        level = au["level"]
        note = au.get("note", "")
        if cur:
            if LEVEL_RANK[cur["level"]] > LEVEL_RANK[level]:
                level = cur["level"]
            note = note or cur["note"]
        conn.execute(
            """INSERT INTO acquaintances(entity_id, other_id, level, note, source) VALUES(?, ?, ?, ?, ?)
               ON CONFLICT(entity_id, other_id) DO UPDATE SET level=excluded.level, note=excluded.note, source=excluded.source""",
            (au["entity_id"], au["other_id"], level, note, event_id),
        )


def check_closed_world(conn, payload: dict, access_list: list, summary: str):
    """Every NPC-facing text of this commit must fit what that NPC holds (after this event's own updates)."""
    views = {}

    def view(npc):
        if npc not in views:
            views[npc] = NpcView(conn, npc)
        return views[npc]

    hint = (" Якщо персонаж дізнається це саме в цій події, додай у payload secret_updates (add_knowers) "
            "або acquaintance_updates; інакше перепиши текст з його власного знання (pinguin-viewpoint).")
    for th in payload.get("thoughts", []):
        found = view(th["entity_id"]).findings(th["text"], thought=True)
        if found:
            raise ValueError(f"CLOSED_WORLD: thought for {th['entity_id']}: " + "; ".join(f"{c} {d}" for c, d in found) + "." + hint)
    for acc in access_list:
        npc = acc["entity_id"]
        if not npc.startswith("NPC-") or acc.get("access_role", "PARTICIPANT") not in ("PARTICIPANT", "WITNESS", "RECIPIENT"):
            continue
        own = (acc.get("observed_summary") or "").strip()
        found = view(npc).findings(own or summary)
        if found:
            src = "observed_summary" if own else "GM summary (no observed_summary given, so the NPC would remember the GM text)"
            raise ValueError(f"CLOSED_WORLD: {npc} memory via {src}: " + "; ".join(f"{c} {d}" for c, d in found) + "." + hint)
    for ku in payload.get("knowledge_updates", []):
        if not ku["entity_id"].startswith("NPC-"):
            continue
        found = view(ku["entity_id"]).findings(ku.get("summary", ""), check_names=False)
        if found:
            raise ValueError(f"CLOSED_WORLD: knowledge for {ku['entity_id']}: " + "; ".join(f"{c} {d}" for c, d in found) + "." + hint)


def commit_event(
    conn,
    event_id: str,
    day: int,
    time_jst: str,
    loc: str,
    event_type: str,
    participants: list,
    summary: str,
    consequences: str = "",
    tags: str = "",
    checkpoint: str = "",
    continuation: str = "",
    payload: dict = None,
    allow_backdated: bool = False,
    rebuild_md: bool = True,
):
    options=locals().copy()
    options.pop('conn')
    return flow.commit(SELF,conn,**options)
    
def _commit_event(
    conn,
    event_id: str,
    day: int,
    time_jst: str,
    loc: str,
    event_type: str,
    participants: list,
    summary: str,
    consequences: str = "",
    tags: str = "",
    checkpoint: str = "",
    continuation: str = "",
    payload: dict = None,
    allow_backdated: bool = False,
    rebuild_md: bool = True,
):
    """
    Core transactional Event Sourcing commit API (callable both from CLI and tests/scripts).
    Enforces:
      1. PC Camera Invariant: SCENE events MUST include PC-MIKATA as PARTICIPANT/WITNESS.
      2. Temporal Monotonicity: rejects backdated commits unless allow_backdated=True,
         and NEVER overwrites an entity's newer location/state with an older timestamp!
      3. Per-Entity Personal Observations: populates event_access.observed_summary & observations_fts.
      4. Continuation Point Consistency: every SCENE updates pc_continuation_point cleanly.
    """
    payload = payload or {}
    abs_min = to_abs_min(day, time_jst, strict=True)

    # Invariant 0a: Reject permanently cancelled/annulled tombstone IDs
    canc = conn.execute("SELECT reason, cancelled_by FROM cancelled_events WHERE event_id = ?", (event_id,)).fetchone()
    if canc:
        raise ValueError(
            f"CANCELLED_EVENT_ID: Event ID '{event_id}' belongs to an annulled branch ({canc['cancelled_by']}) and cannot be reused. Use a new ID."
        )

    # Invariant 0b: Reject duplicate event IDs with structured error instead of raw sqlite3.IntegrityError
    if conn.execute("SELECT 1 FROM events WHERE event_id = ?", (event_id,)).fetchone():
        raise ValueError(f"DUPLICATE_EVENT_ID: Event '{event_id}' already exists in events table.")

    # Invariant 0c: Validate entity_ids in entity_updates and knowledge_updates
    known_ents = {r[0] for r in conn.execute("SELECT entity_id FROM entities")}
    for eu in payload.get("entity_updates", []):
        if eu.get("entity_id") not in known_ents:
            raise ValueError(f"UNKNOWN_ENTITY_ID: entity_updates references unknown entity '{eu.get('entity_id')}'.")
    for ku in payload.get("knowledge_updates", []):
        if ku.get("entity_id") not in known_ents:
            raise ValueError(f"UNKNOWN_ENTITY_ID: knowledge_updates references unknown entity '{ku.get('entity_id')}'.")
    for lu in payload.get("layer_updates", []):
        if lu.get("entity_id") not in known_ents or lu.get("entity_id") == "PC-MIKATA":
            raise ValueError(f"UNKNOWN_ENTITY_ID: layer_updates references unknown or player entity '{lu.get('entity_id')}'.")
        if lu.get("layer") not in NPC_LAYERS:
            raise ValueError(f"INVALID_LAYER: '{lu.get('layer')}' (allowed: {', '.join(NPC_LAYERS)}).")
        if not (lu.get("text") or "").strip():
            raise ValueError("INVALID_LAYER: empty text.")
    for th in payload.get("thoughts", []):
        if th.get("entity_id") not in known_ents or th.get("entity_id") == "PC-MIKATA":
            raise ValueError(f"UNKNOWN_ENTITY_ID: thoughts references unknown or player entity '{th.get('entity_id')}'.")
        if not (th.get("text") or "").strip():
            raise ValueError("INVALID_THOUGHT: empty text.")
        if THOUGHT_OMNISCIENCE_RE.search(th["text"]):
            raise ValueError(
                f"THOUGHT_OMNISCIENCE: thought for {th['entity_id']} narrates what the NPC did not perceive; write only what they saw, heard, felt or concluded."
            )
    parts = [p.strip() for p in participants if p.strip()]
    access_list = payload.get("access_list") or [{"entity_id": p, "access_role": "PARTICIPANT", "observed_summary": ""} for p in parts]

    # Invariant 0d: closed-world payload shape (texts are checked inside the transaction, after these updates apply)
    secret_ids = {r["secret_id"] for r in conn.execute("SELECT secret_id FROM secrets")}
    for su in payload.get("secret_updates", []):
        sid = (su.get("secret_id") or "").strip()
        if not sid:
            raise ValueError("INVALID_SECRET: secret_updates entry without secret_id.")
        if sid not in secret_ids and not (su.get("title") and su.get("pattern")):
            raise ValueError(f"INVALID_SECRET: new secret '{sid}' needs title and pattern.")
        if su.get("pattern"):
            try:
                re.compile(su["pattern"])
            except re.error as exc:
                raise ValueError(f"INVALID_SECRET: pattern of '{sid}' does not compile: {exc}")
        for k in list(su.get("add_knowers", [])) + list(su.get("knowers", [])) + list(su.get("exempt", [])):
            if k not in known_ents:
                raise ValueError(f"UNKNOWN_ENTITY_ID: secret_updates '{sid}' references unknown entity '{k}'.")
    for au in payload.get("acquaintance_updates", []):
        if au.get("entity_id") not in known_ents or au.get("other_id") not in known_ents:
            raise ValueError(f"UNKNOWN_ENTITY_ID: acquaintance_updates references unknown entity '{au.get('entity_id')}' / '{au.get('other_id')}'.")
        if au.get("level") not in ACQ_LEVELS:
            raise ValueError(f"INVALID_ACQUAINTANCE: level '{au.get('level')}' (allowed: {', '.join(ACQ_LEVELS)}).")

    # Invariant 1: PC Camera Validation
    if event_type == "SCENE":
        has_pc = any(
            acc["entity_id"] == "PC-MIKATA" and acc.get("access_role", "PARTICIPANT") in ("PARTICIPANT", "WITNESS")
            for acc in access_list
        )
        if not has_pc:
            raise ValueError(
                f"PC_CAMERA_VIOLATION: SCENE event '{event_id}' must include PC-MIKATA as PARTICIPANT or WITNESS (use --type OFFSCREEN for non-PC scenes)."
            )
    elif event_type == "OFFSCREEN":
        has_pc_part = any(
            acc["entity_id"] == "PC-MIKATA" and acc.get("access_role", "PARTICIPANT") in ("PARTICIPANT", "WITNESS")
            for acc in access_list
        )
        if has_pc_part:
            raise ValueError(
                f"PC_CAMERA_VIOLATION: OFFSCREEN event '{event_id}' cannot have PC-MIKATA as PARTICIPANT/WITNESS (use --type SCENE or access_role='MENTIONED')."
            )

    # Invariant 2: Per-Entity & PC-Camera Temporal Monotonicity
    # - Every PARTICIPANT/WITNESS must move forward (>= entity.last_updated_abs_min).
    # - SCENE must move forward relative to PC's last SCENE (>= pc_last_scene_abs_min),
    #   so an unrelated future OFFSCREEN event does NOT block Mikata's current scene,
    #   and Step 6 (advance --apply -> OFFSCREEN for DUE NPCs within the window) works seamlessly!
    cur_w_abs = to_abs_min(int(get_meta(conn, "world_day", "1")), get_meta(conn, "world_time_jst", "00:00"))
    pc_last_row = conn.execute("SELECT COALESCE(MAX(abs_min), 0) AS m FROM events WHERE is_active = 1 AND event_type = 'SCENE'").fetchone()
    pc_last_abs = pc_last_row["m"] if pc_last_row else 0
    if not allow_backdated:
        if event_type == "SCENE" and abs_min < pc_last_abs:
            raise ValueError(
                f"TEMPORAL_VIOLATION: SCENE '{event_id}' (Д{day} {time_jst}, abs={abs_min}) precedes PC last scene (abs={pc_last_abs})."
            )
        for acc in access_list:
            if acc.get("access_role", "PARTICIPANT") in ("PARTICIPANT", "WITNESS"):
                ent = conn.execute("SELECT last_updated_abs_min FROM entities WHERE entity_id = ?", (acc["entity_id"],)).fetchone()
                if ent and abs_min < ent["last_updated_abs_min"]:
                    raise ValueError(
                        f"TEMPORAL_VIOLATION: Event '{event_id}' (abs={abs_min}) precedes {acc['entity_id']}.last_updated_abs_min ({ent['last_updated_abs_min']})."
                    )

    max_seq = conn.execute("SELECT COALESCE(MAX(seq), 0) AS m FROM events").fetchone()["m"]
    seq = max_seq + 1
    parts_json = json.dumps(parts, ensure_ascii=False)

    with (nullcontext() if conn.in_transaction else conn):
        apply_closed_world_updates(conn, payload, event_id)
        check_closed_world(conn, payload, access_list, summary)
        conn.execute(
            """
            INSERT INTO events(event_id, seq, day, time_jst, abs_min, location_id, event_type, participants, summary, consequences, causal_tags, is_active, checkpoint_id)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
            """,
            (event_id, seq, day, time_jst, abs_min, loc, event_type, parts_json, summary, consequences, tags, checkpoint),
        )
        conn.execute(
            "INSERT INTO events_fts(event_id, participants, summary, consequences, causal_tags) VALUES(?, ?, ?, ?, ?)",
            (event_id, parts_json, summary, consequences, tags),
        )

        for acc in access_list:
            eid = acc["entity_id"]
            role = acc.get("access_role", "PARTICIPANT")
            obs = acc.get("observed_summary", "")
            conn.execute(
                "INSERT OR REPLACE INTO event_access(event_id, entity_id, access_role, observed_summary) VALUES(?, ?, ?, ?)",
                (event_id, eid, role, obs),
            )
            index_observation_fts(conn, event_id, eid, role, obs, summary)

            if role in ("PARTICIPANT", "WITNESS"):
                prev = conn.execute(
                    """
                    SELECT e.event_id FROM events e
                    JOIN event_access ea ON ea.event_id = e.event_id
                    WHERE e.is_active = 1 AND e.event_id != ? AND ea.entity_id = ?
                      AND ea.access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT')
                    ORDER BY e.abs_min DESC, e.seq DESC LIMIT 1
                    """,
                    (event_id, eid),
                ).fetchone()
                if prev:
                    conn.execute(
                        "INSERT OR IGNORE INTO event_links(from_event_id, to_event_id, relation_type, entity_id, weight) VALUES(?, ?, 'participant_chain', ?, 1.0)",
                        (prev["event_id"], event_id, eid),
                    )
                # NEVER overwrite newer live state on a backdated event!
                conn.execute(
                    """
                    UPDATE entities
                    SET location_id = ?, last_updated_abs_min = ?
                    WHERE entity_id = ? AND last_updated_abs_min <= ?
                    """,
                    (loc, abs_min, eid, abs_min),
                )

        # Transactional updates to entity state (strictly monotonic: never overwrites newer state!)
        for eu in payload.get("entity_updates", []):
            ent = conn.execute("SELECT last_updated_abs_min FROM entities WHERE entity_id = ?", (eu["entity_id"],)).fetchone()
            if not ent or abs_min < ent["last_updated_abs_min"]:
                continue
            fields, vals = [], []
            for col in ("location_id", "activity_mode", "check_interval_min", "current_goal", "character_evolution", "situational_state"):
                if col in eu:
                    fields.append(f"{col} = ?")
                    vals.append(eu[col])
            fields.append("last_updated_abs_min = ?")
            vals.append(abs_min)
            vals.append(eu["entity_id"])
            conn.execute(f"UPDATE entities SET {', '.join(fields)} WHERE entity_id = ?", vals)

        for eu in payload.get("entity_updates", []):
            if eu.get("character_evolution"):
                payload.setdefault("layer_updates", []).append(
                    {"entity_id": eu["entity_id"], "layer": "ARC", "text": eu["character_evolution"], "mode": "append"}
                )

        for lu in payload.get("layer_updates", []):
            cur = conn.execute(
                "SELECT text, updated_abs_min FROM npc_layers WHERE entity_id = ? AND layer = ?", (lu["entity_id"], lu["layer"])
            ).fetchone()
            if cur and abs_min < cur["updated_abs_min"]:
                continue  # monotonic: never overwrite a newer layer state with an older event
            text = lu["text"].strip()
            if lu.get("mode") == "append" and cur:
                text = cur["text"].rstrip() + "\n- " + text.lstrip("- ")
            conn.execute(
                """INSERT INTO npc_layers(entity_id, layer, text, updated_event, updated_abs_min) VALUES(?, ?, ?, ?, ?)
                   ON CONFLICT(entity_id, layer) DO UPDATE SET text=excluded.text, updated_event=excluded.updated_event,
                   updated_abs_min=excluded.updated_abs_min""",
                (lu["entity_id"], lu["layer"], text, event_id, abs_min),
            )
            if lu["layer"] == "ARC":
                conn.execute("UPDATE entities SET character_evolution = ? WHERE entity_id = ?", (text, lu["entity_id"]))

        for th in payload.get("thoughts", []):
            cur = conn.execute(
                "INSERT INTO npc_thoughts(entity_id, ref, day, abs_min, kind, text, seq) VALUES(?, ?, ?, ?, ?, ?, ?)",
                (th["entity_id"], event_id, day, abs_min, th.get("kind", "DIARY"), th["text"].strip(), seq),
            )
            index_thought_fts(conn, cur.lastrowid, th["entity_id"], th["text"].strip())
            conn.execute(
                "UPDATE entities SET situational_state = ? WHERE entity_id = ? AND last_updated_abs_min <= ?",
                (f"[{event_id}, День {day}, {time_jst}] {th['text'].strip()}", th["entity_id"], abs_min),
            )

        for ku in payload.get("knowledge_updates", []):
            conn.execute(
                """
                INSERT INTO knowledge(entity_id, fact_id, plane, status, source, confidence, learned_at_event, summary)
                VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(entity_id, fact_id) DO UPDATE SET
                    plane=excluded.plane, status=excluded.status, source=excluded.source,
                    confidence=excluded.confidence, learned_at_event=excluded.learned_at_event, summary=excluded.summary
                """,
                (
                    ku["entity_id"],
                    ku["fact_id"],
                    ku.get("plane", "NPC"),
                    ku["status"],
                    ku.get("source", event_id),
                    ku.get("confidence", 1.0),
                    event_id,
                    ku["summary"],
                ),
            )

        for iu in payload.get("item_updates", []):
            ex = conn.execute("SELECT * FROM items WHERE item_id = ?", (iu["item_id"],)).fetchone()
            if ex:
                conn.execute(
                    "UPDATE items SET name=?, owner_entity=?, location_id=?, state=?, notes=? WHERE item_id=?",
                    (
                        iu.get("name", ex["name"]),
                        iu.get("owner_entity", ex["owner_entity"]),
                        iu.get("location_id", ex["location_id"]),
                        iu.get("state", ex["state"]),
                        iu.get("notes", ex["notes"]),
                        iu["item_id"],
                    ),
                )
            else:
                conn.execute(
                    "INSERT INTO items(item_id, name, owner_entity, location_id, state, notes) VALUES(?, ?, ?, ?, ?, ?)",
                    (iu["item_id"], iu.get("name", iu["item_id"]), iu["owner_entity"], iu["location_id"], iu["state"], iu.get("notes", "")),
                )

        for tu in payload.get("thread_updates", []):
            ex = conn.execute("SELECT * FROM threads WHERE thread_id = ?", (tu["thread_id"],)).fetchone()
            if ex:
                conn.execute(
                    "UPDATE threads SET title=?, participants=?, status=?, next_trigger=?, summary=?, updated_at=? WHERE thread_id=?",
                    (
                        tu.get("title", ex["title"]),
                        tu.get("participants", ex["participants"]),
                        tu.get("status", ex["status"]),
                        tu.get("next_trigger", ex["next_trigger"]),
                        tu.get("summary", ex["summary"]),
                        event_id,
                        tu["thread_id"],
                    ),
                )
            else:
                conn.execute(
                    "INSERT INTO threads(thread_id, title, participants, status, next_trigger, summary, updated_at) VALUES(?, ?, ?, ?, ?, ?, ?)",
                    (tu["thread_id"], tu.get("title", tu["thread_id"]), tu.get("participants", ""), tu["status"], tu.get("next_trigger", ""), tu["summary"], event_id),
                )

        for lk in payload.get("links", []):
            conn.execute(
                "INSERT OR IGNORE INTO event_links(from_event_id, to_event_id, relation_type, entity_id, weight) VALUES(?, ?, ?, ?, ?)",
                (event_id, lk["to_event_id"], lk["relation_type"], lk.get("entity_id", ""), lk.get("weight", 1.5)),
            )

        # World clock advances ONLY on active SCENE commits (future OFFSCREEN events never drag the global PC clock!)
        if event_type == "SCENE" and abs_min >= cur_w_abs:
            set_meta(conn, "world_day", str(day))
            set_meta(conn, "world_time_jst", time_jst)

        # PC Camera updates STRICTLY on validated SCENE events (relative to PC's own timeline!)
        if event_type == "SCENE" and abs_min >= pc_last_abs:
            set_meta(conn, "pc_location", loc)
            set_meta(conn, "pc_scene_summary", summary)
            present_names = [a["entity_id"] for a in access_list if a.get("access_role", "PARTICIPANT") in ("PARTICIPANT", "WITNESS")]
            set_meta(conn, "pc_present_entities", ", ".join(present_names))
            set_meta(conn, "pc_last_scene_event", event_id)
            set_meta(conn, "pc_continuation_point", continuation.strip() if continuation.strip() else (consequences.strip() or summary))

        if checkpoint:
            set_meta(conn, "current_checkpoint", checkpoint)
            save_checkpoint_snapshot(conn, checkpoint, day, time_jst)

    if rebuild_md:
        rebuild_derived_markdown(conn)
    return seq


def cmd_commit(conn, args):
    payload = {}
    if args.payload:
        if os.path.isfile(args.payload):
            with open(args.payload, encoding="utf-8") as f:
                payload = json.load(f)
        else:
            payload = json.loads(args.payload)
    parts = [p.strip() for p in args.participants.split(",") if p.strip()]
    acc = payload.get("access_list") or [{"entity_id": p, "access_role": "PARTICIPANT"} for p in parts]
    authorized = [a for a in acc if a.get("access_role", "PARTICIPANT") in ("PARTICIPANT", "WITNESS", "RECIPIENT") and a["entity_id"] != "WORLD"]
    if len(authorized) >= 2 and any(not (a.get("observed_summary") or "").strip() for a in authorized):
        print(
            "WARNING: SHARED_GM_TEXT: several entities will remember this event through the GM summary. "
            "If they perceived it differently, pass access_list with observed_summary for each.",
            file=sys.stderr,
        )
    try:
        seq = commit_event(
            conn,
            event_id=args.id,
            day=args.day,
            time_jst=args.time,
            loc=args.loc,
            event_type=args.type,
            participants=parts,
            summary=args.summary,
            consequences=args.consequences or "",
            tags=args.tags or "",
            checkpoint=args.checkpoint or "",
            continuation=args.continuation or "",
            payload=payload,
            allow_backdated=bool(getattr(args, "allow_backdated", False)),
            rebuild_md=is_default_db(args),
        )
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
    flow.now(SELF,conn)
    print(f"Committed {args.id} (type={args.type}, seq={seq}, Д{args.day} {args.time} @ {args.loc}).")


def rollback_to_checkpoint(conn, checkpoint_id: str, rebuild_md: bool = True):
    cp = conn.execute("SELECT * FROM checkpoints WHERE checkpoint_id = ?", (checkpoint_id,)).fetchone()
    if not cp:
        raise ValueError(f"Checkpoint {checkpoint_id} not found (or purged by prior rollback)!")

    snap = json.loads(cp["snapshot_json"])
    target_max_seq = snap["max_seq"]
    with conn:
        after_ids = [r["event_id"] for r in conn.execute("SELECT event_id FROM events WHERE seq > ?", (target_max_seq,))]
        for eid in after_ids:
            conn.execute("DELETE FROM events_fts WHERE event_id = ?", (eid,))
            conn.execute("DELETE FROM observations_fts WHERE event_id = ?", (eid,))
        conn.execute("DELETE FROM events WHERE seq > ?", (target_max_seq,))
        for r in conn.execute("SELECT thought_id FROM npc_thoughts WHERE seq > ?", (target_max_seq,)).fetchall():
            conn.execute("DELETE FROM thoughts_fts WHERE thought_id = ?", (r["thought_id"],))
        conn.execute("DELETE FROM npc_thoughts WHERE seq > ?", (target_max_seq,))
        if "npc_layers" in snap:
            conn.execute("DELETE FROM npc_layers")
            for ly in snap["npc_layers"]:
                conn.execute(
                    "INSERT INTO npc_layers(entity_id, layer, text, updated_event, updated_abs_min) VALUES(:entity_id, :layer, :text, :updated_event, :updated_abs_min)",
                    ly,
                )
        if "secrets" in snap:
            conn.execute("DELETE FROM secrets")
            for sc in snap["secrets"]:
                conn.execute(
                    "INSERT INTO secrets(secret_id, title, pattern, knowers, exempt, note, updated_event) VALUES(:secret_id, :title, :pattern, :knowers, :exempt, :note, :updated_event)",
                    sc,
                )
        if "acquaintances" in snap:
            conn.execute("DELETE FROM acquaintances")
            for aq in snap["acquaintances"]:
                conn.execute(
                    "INSERT INTO acquaintances(entity_id, other_id, level, note, source) VALUES(:entity_id, :other_id, :level, :note, :source)",
                    aq,
                )
        purged_cps = conn.execute("DELETE FROM checkpoints WHERE max_seq > ?", (target_max_seq,)).rowcount

        conn.execute("DELETE FROM meta")
        for k, v in snap["meta"].items():
            conn.execute("INSERT INTO meta(key, value) VALUES(?, ?)", (k, v))

        conn.execute("DELETE FROM entities")
        for e in snap["entities"]:
            conn.execute(
                """INSERT INTO entities(entity_id, name, role, location_id, activity_mode, check_interval_min,
                   last_updated_abs_min, current_goal, canonical_core_text, canonical_core_hash,
                   character_evolution, situational_state, source_file)
                   VALUES(:entity_id, :name, :role, :location_id, :activity_mode, :check_interval_min,
                   :last_updated_abs_min, :current_goal, :canonical_core_text, :canonical_core_hash,
                   :character_evolution, :situational_state, :source_file)""",
                e,
            )

        conn.execute("DELETE FROM knowledge")
        for k in snap["knowledge"]:
            conn.execute(
                """INSERT INTO knowledge(entity_id, fact_id, plane, status, source, confidence, learned_at_event, summary)
                   VALUES(:entity_id, :fact_id, :plane, :status, :source, :confidence, :learned_at_event, :summary)""",
                k,
            )

        conn.execute("DELETE FROM threads")
        for t in snap["threads"]:
            conn.execute(
                "INSERT INTO threads(thread_id, title, participants, status, next_trigger, summary, updated_at) VALUES(:thread_id, :title, :participants, :status, :next_trigger, :summary, :updated_at)",
                t,
            )

        conn.execute("DELETE FROM items")
        for it in snap["items"]:
            conn.execute(
                "INSERT INTO items(item_id, name, owner_entity, location_id, state, notes) VALUES(:item_id, :name, :owner_entity, :location_id, :state, :notes)",
                it,
            )

    if rebuild_md:
        rebuild_derived_markdown(conn)
    return len(after_ids), purged_cps


def cmd_rollback(conn, args):
    try:
        removed, purged = rollback_to_checkpoint(conn, args.checkpoint, rebuild_md=is_default_db(args))
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
    print(f"Rolled back cleanly to {args.checkpoint} (removed {removed} events, purged {purged} future checkpoints).")


def run_audit(conn):
    issues = []

    # 1. Canonical core hash verification & deep psychological core check (>= 800 chars for NPCs)
    for e in conn.execute("SELECT entity_id, canonical_core_text, canonical_core_hash FROM entities"):
        expected = core_hash(e["canonical_core_text"])
        if expected != e["canonical_core_hash"]:
            issues.append(f"CORE_TAMPER: {e['entity_id']} hash mismatch!")
        if e["entity_id"] != "PC-MIKATA" and len(e["canonical_core_text"]) < 1200:
            issues.append(f"THIN_CORE: {e['entity_id']} canonical core only {len(e['canonical_core_text'])} chars (< 1200)")
        tb = CORE_TIME_BOUND_RE.search(e["canonical_core_text"])
        if tb:
            issues.append(f"CORE_DIARY_POLLUTION: {e['entity_id']} timeless core contains time-bound token '{tb.group(0)}' (event ref, date, clock time or knowledge status)")

    # 1b. Dynamic character layers: every NPC must have all four, non-empty
    npc_ids = [r["entity_id"] for r in conn.execute("SELECT entity_id FROM entities WHERE entity_id NOT IN ('PC-MIKATA', 'WORLD')")]
    for nid in npc_ids:
        have = {r["layer"] for r in conn.execute("SELECT layer FROM npc_layers WHERE entity_id = ? AND length(trim(text)) > 0", (nid,))}
        for layer in NPC_LAYERS:
            if layer not in have:
                issues.append(f"LAYER_MISSING: {nid}.{layer}")

    # 1c. NPC thoughts: FTS sync, no narrator omniscience
    t_cnt = conn.execute("SELECT COUNT(*) c FROM npc_thoughts").fetchone()["c"]
    tf_cnt = conn.execute("SELECT COUNT(*) c FROM thoughts_fts").fetchone()["c"]
    if t_cnt != tf_cnt:
        issues.append(f"THOUGHTS_FTS_DESYNC: npc_thoughts={t_cnt}, thoughts_fts={tf_cnt}")
    for t in conn.execute("SELECT thought_id, entity_id, ref, text FROM npc_thoughts"):
        if THOUGHT_OMNISCIENCE_RE.search(t["text"]):
            issues.append(f"THOUGHT_OMNISCIENCE: {t['entity_id']} thought {t['ref']} narrates what the NPC did not perceive")

    # 2. FTS sync (both events_fts and observations_fts)
    ev_cnt = conn.execute("SELECT COUNT(*) c FROM events WHERE is_active = 1").fetchone()["c"]
    fts_cnt = conn.execute("SELECT COUNT(*) c FROM events_fts").fetchone()["c"]
    if ev_cnt != fts_cnt:
        issues.append(f"FTS_DESYNC: active events={ev_cnt}, events_fts={fts_cnt}")

    auth_acc_cnt = conn.execute(
        """SELECT COUNT(*) c FROM event_access ea
           JOIN events e ON e.event_id = ea.event_id
           WHERE e.is_active = 1 AND ea.access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT')"""
    ).fetchone()["c"]
    obs_fts_cnt = conn.execute("SELECT COUNT(*) c FROM observations_fts").fetchone()["c"]
    if auth_acc_cnt != obs_fts_cnt:
        issues.append(f"OBS_FTS_DESYNC: authorized event_access={auth_acc_cnt}, observations_fts={obs_fts_cnt}")

    # 3. Dangling causal links
    dangling = conn.execute(
        """
        SELECT el.id, el.from_event_id, el.to_event_id FROM event_links el
        LEFT JOIN events e1 ON e1.event_id = el.from_event_id AND e1.is_active = 1
        LEFT JOIN events e2 ON e2.event_id = el.to_event_id AND e2.is_active = 1
        WHERE e1.event_id IS NULL OR e2.event_id IS NULL
        """
    ).fetchall()
    for d in dangling:
        issues.append(f"DANGLING_LINK: id={d['id']} ({d['from_event_id']} -> {d['to_event_id']})")

    # 4. Orphaned future checkpoints
    cur_max_seq = conn.execute("SELECT COALESCE(MAX(seq), 0) m FROM events WHERE is_active = 1").fetchone()["m"]
    for bcp in conn.execute("SELECT checkpoint_id, max_seq FROM checkpoints WHERE max_seq > ?", (cur_max_seq,)):
        issues.append(f"ORPHAN_CHECKPOINT: {bcp['checkpoint_id']} max_seq={bcp['max_seq']} > current {cur_max_seq}")

    # 5. Every active event must have at least one event_access row and non-empty meaningful summary
    for row in conn.execute(
        "SELECT e.event_id FROM events e LEFT JOIN event_access ea ON ea.event_id = e.event_id WHERE e.is_active = 1 AND ea.event_id IS NULL"
    ):
        issues.append(f"MISSING_EVENT_ACCESS: {row['event_id']}")

    for row in conn.execute("SELECT event_id, summary FROM events WHERE is_active = 1"):
        s = (row["summary"] or "").strip()
        if len(s) < 15 or s.endswith("::"):
            issues.append(f"EMPTY_OR_STUB_EVENT: {row['event_id']} -> '{s}'")

    # 6. PC Camera invariant: every active SCENE event MUST include PC-MIKATA as PARTICIPANT/WITNESS
    for row in conn.execute(
        """
        SELECT e.event_id FROM events e
        WHERE e.is_active = 1 AND e.event_type = 'SCENE'
          AND NOT EXISTS (
              SELECT 1 FROM event_access ea
              WHERE ea.event_id = e.event_id AND ea.entity_id = 'PC-MIKATA'
                AND ea.access_role IN ('PARTICIPANT', 'WITNESS')
          )
        """
    ):
        issues.append(f"SCENE_WITHOUT_PC: {row['event_id']}")

    # 6b. OFFSCREEN invariant: PC-MIKATA must NEVER be PARTICIPANT/WITNESS in OFFSCREEN events
    for row in conn.execute(
        """SELECT e.event_id FROM events e
           JOIN event_access ea ON ea.event_id = e.event_id
           WHERE e.is_active = 1 AND e.event_type = 'OFFSCREEN'
             AND ea.entity_id = 'PC-MIKATA' AND ea.access_role IN ('PARTICIPANT', 'WITNESS')"""
    ):
        issues.append(f"PC_IN_OFFSCREEN: {row['event_id']}")

    # 6c. Cancelled tombstone invariant: no active event may reuse a cancelled_events ID
    for row in conn.execute(
        "SELECT e.event_id FROM events e JOIN cancelled_events c ON c.event_id = e.event_id WHERE e.is_active = 1"
    ):
        issues.append(f"CANCELLED_ID_ACTIVE: {row['event_id']} is in cancelled_events tombstones!")

    # 7. Knowledge referential & epistemic integrity
    valid_events = {r["event_id"] for r in conn.execute("SELECT event_id FROM events WHERE is_active = 1")}
    valid_cps = {r["checkpoint_id"] for r in conn.execute("SELECT checkpoint_id FROM checkpoints")}
    for k in conn.execute("SELECT entity_id, fact_id, plane, status, learned_at_event FROM knowledge"):
        ref = (k["learned_at_event"] or "").strip()
        if ref and re.match(r"^(E-\d+|O-\d+|C-\d+)", ref):
            if ref not in valid_events and ref not in valid_cps:
                issues.append(f"DANGLING_KNOWLEDGE_REF: {k['entity_id']}.{k['fact_id']} -> '{ref}'")
            elif k["status"] == "KNOWN_DIRECT" and k["plane"] == "NPC":
                if ref not in valid_events:
                    issues.append(f"KNOWN_DIRECT_NO_EVENT_REF: {k['entity_id']}.{k['fact_id']} references checkpoint '{ref}' instead of a verifiable event!")
                else:
                    acc = conn.execute(
                        "SELECT 1 FROM event_access WHERE event_id = ? AND entity_id = ? AND access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT')",
                        (ref, k["entity_id"]),
                    ).fetchone()
                    if not acc:
                        issues.append(f"KNOWN_DIRECT_NO_ACCESS: {k['entity_id']}.{k['fact_id']} claims direct knowledge from '{ref}' without event_access!")

    # 7b. Systemic epistemic leak detector across ALL authorized event_access observations
    unknown_facts_by_ent = {}
    for k in conn.execute("SELECT entity_id, fact_id, status FROM knowledge WHERE status IN ('UNKNOWN', 'FALSE_BELIEF')"):
        unknown_facts_by_ent.setdefault(k["entity_id"], set()).add(k["fact_id"])

    gm_leak_pat = re.compile(
        r"не знаючи,\s*що|цього не почул|про нічне проникнення|про нічний візит|ще не знає про|ніхто не знає про",
        re.I,
    )
    for row in conn.execute(
        """SELECT ea.event_id, ea.entity_id,
                  CASE WHEN length(trim(ea.observed_summary)) > 0 THEN ea.observed_summary ELSE e.summary END AS txt
           FROM event_access ea
           JOIN events e ON e.event_id = ea.event_id
           WHERE e.is_active = 1 AND ea.access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT')
             AND ea.entity_id NOT IN ('WORLD', 'PC-MIKATA')"""
    ):
        eid, ent, txt = row["event_id"], row["entity_id"], row["txt"] or ""
        if gm_leak_pat.search(txt):
            issues.append(f"EPISTEMIC_GM_OMNISCIENCE_LEAK: {ent} in {eid} sees GM-only clause!")
        unk = unknown_facts_by_ent.get(ent, set())
        if "F_YUJI_DEAD" in unk and re.search(r"(?:Юдзі|Ітадорі)", txt, re.I) and re.search(r"(?:(?<![а-яіїєґА-ЯІЇЄҐ])жив(?:ий|им|ого|ому|е|і)\b|схован[кц]|Цукамото|квартирі Іджічі|таємн\w* навчан)", txt, re.I):
            issues.append(f"EPISTEMIC_SECRET_LEAK(F_YUJI_DEAD): {ent} in {eid} sees Yuji-alive secret!")
        if ("F_MIKATA_IS_YOSHINO_INTRUDER" in unk or "F_MIKATA_NIGHT_VISIT" in unk) and re.search(r"Мікат", txt, re.I) and re.search(r"(?:Йошіно|Сатозакур|нічн\w* (?:візит|проникн|слід)|квартир\w* Йошіно|вчительськ)", txt, re.I):
            issues.append(f"EPISTEMIC_SECRET_LEAK(MIKATA_NIGHT): {ent} in {eid} sees Mikata night-visit secret!")
        if "F_MIKATA_IS_SORCERER" in unk and re.search(r"Мікат", txt, re.I) and re.search(r"(?:першокурсник|Токійськ\w* школ|нічн\w* (?:візит|проникн))", txt, re.I):
            issues.append(f"EPISTEMIC_SECRET_LEAK(F_MIKATA_IS_SORCERER): {ent} in {eid} sees Mikata sorcerer identity!")

    # 7c. The same secret rules apply to the NPC's own stored thoughts
    # A witnessed introduction establishes the given name, not a school or a profession.
    intro = {r["entity_id"]:r["seq"] for r in conn.execute("""
        SELECT a.entity_id, e.seq FROM acquaintances a JOIN events e ON e.event_id=a.source
        JOIN event_access ea ON ea.event_id=e.event_id AND ea.entity_id=a.entity_id
        WHERE a.other_id='PC-MIKATA' AND a.level='MET' AND e.event_id='E-227'
        AND e.is_active=1 AND ea.access_role IN ('PARTICIPANT','WITNESS')""")}
    for t in conn.execute("SELECT entity_id, ref, text, seq FROM npc_thoughts"):
        unk = unknown_facts_by_ent.get(t["entity_id"], set())
        txt = t["text"]
        # proximity rules: the secret is the LINK between the name and the fact, not two words anywhere in a long line
        if "F_YUJI_DEAD" in unk and re.search(r"(?:Юдзі|Ітадорі)[^.;!?]{0,60}(?:\bживий|\bживого|\bживим\b|схован[кц]|Цукамото|квартирі Іджічі)|(?:схован[кц]|Цукамото|квартирі Іджічі)[^.;!?]{0,60}(?:Юдзі|Ітадорі)", txt, re.I):
            issues.append(f"EPISTEMIC_SECRET_LEAK(F_YUJI_DEAD): {t['entity_id']} thought {t['ref']} knows Yuji is alive!")
        if ("F_MIKATA_IS_YOSHINO_INTRUDER" in unk or "F_MIKATA_NIGHT_VISIT" in unk) and re.search(r"(?:Мікат|Кацукін)[^.;!?]{0,80}(?:нічн\w* (?:візит|проникн|слід)|квартир\w* Йошіно|вчительськ)|(?:нічн\w* (?:візит|проникн|слід)|квартир\w* Йошіно|вчительськ)[^.;!?]{0,80}(?:Мікат|Кацукін)", txt, re.I):
            issues.append(f"EPISTEMIC_SECRET_LEAK(MIKATA_NIGHT): {t['entity_id']} thought {t['ref']} links Mikata to the night visit!")
        if "F_MIKATA_IS_SORCERER" in unk and (re.search(r"Кацукін|першокурсник",txt,re.I) or
            (re.search(r"Мікат",txt,re.I) and ((t["seq"] or 0)<intro.get(t["entity_id"],float("inf")) or
             re.search(r"чаклун|маг[іа]|технікум|проклят|Токійськ",txt,re.I)))):
            issues.append(f"EPISTEMIC_SECRET_LEAK(F_MIKATA_IS_SORCERER): {t['entity_id']} thought {t['ref']} names the stranger!")

    # 8. Temporal monotonicity check: entity last_updated_abs_min must not be older than its latest PARTICIPANT event
    for e in conn.execute("SELECT entity_id, last_updated_abs_min FROM entities"):
        latest = conn.execute(
            """
            SELECT MAX(ev.abs_min) AS m FROM events ev
            JOIN event_access ea ON ea.event_id = ev.event_id
            WHERE ev.is_active = 1 AND ea.entity_id = ? AND ea.access_role IN ('PARTICIPANT', 'WITNESS')
            """,
            (e["entity_id"],),
        ).fetchone()["m"]
        if latest is not None and e["last_updated_abs_min"] < latest:
            issues.append(f"TEMPORAL_DRIFT: {e['entity_id']} last_updated_abs_min={e['last_updated_abs_min']} < latest event {latest}")

    # 10. Closed world: secrets registry, acquaintances and every NPC-facing text
    ent_known = {r["entity_id"] for r in conn.execute("SELECT entity_id FROM entities")}
    for sc in conn.execute("SELECT secret_id, pattern, knowers, exempt FROM secrets"):
        try:
            re.compile(sc["pattern"])
        except re.error:
            issues.append(f"BAD_SECRET_PATTERN: {sc['secret_id']}")
        for k in json.loads(sc["knowers"] or "[]") + json.loads(sc["exempt"] or "[]"):
            if k not in ent_known:
                issues.append(f"ORPHAN_SECRET_KNOWER: {sc['secret_id']} -> {k}")
    for aq in conn.execute("SELECT entity_id, other_id, level FROM acquaintances"):
        if aq["entity_id"] not in ent_known or aq["other_id"] not in ent_known or aq["level"] not in ACQ_LEVELS:
            issues.append(f"BAD_ACQUAINTANCE: {aq['entity_id']} -> {aq['other_id']} ({aq['level']})")
    views = {}

    def _v(npc):
        if npc not in views:
            views[npc] = NpcView(conn, npc)
        return views[npc]

    for t in conn.execute("SELECT entity_id, ref, text FROM npc_thoughts WHERE entity_id LIKE 'NPC-%'"):
        for code, det in _v(t["entity_id"]).findings(t["text"]):
            issues.append(f"{code}: {t['entity_id']} thought {t['ref']} -> {det}")
    for k in conn.execute("SELECT entity_id, fact_id, summary FROM knowledge WHERE entity_id LIKE 'NPC-%'"):
        for code, det in _v(k["entity_id"]).findings(k["summary"], check_names=False):
            issues.append(f"{code}: {k['entity_id']} knowledge {k['fact_id']} -> {det}")
    for ly in conn.execute("SELECT entity_id, layer, text FROM npc_layers WHERE entity_id LIKE 'NPC-%'"):
        for code, det in _v(ly["entity_id"]).findings(ly["text"], check_names=False):
            issues.append(f"{code}: {ly['entity_id']} layer {ly['layer']} -> {det}")
    for row in conn.execute(
        """SELECT ea.event_id, ea.entity_id, ea.observed_summary, e.summary
           FROM event_access ea JOIN events e ON e.event_id = ea.event_id
           WHERE e.is_active = 1 AND ea.access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT') AND ea.entity_id LIKE 'NPC-%'"""
    ):
        own = (row["observed_summary"] or "").strip()
        if own:
            for code, det in _v(row["entity_id"]).findings(own):
                issues.append(f"{code}: {row['entity_id']} observed {row['event_id']} -> {det}")
        else:
            # GM fallback: unknown names are masked at render time; a secret in the GM text must be fixed in data
            for code, det in _v(row["entity_id"]).findings(row["summary"], check_names=False):
                issues.append(f"{code}: {row['entity_id']} remembers GM text of {row['event_id']} -> {det}")

    # 9. Item owner check
    ent_ids = {r["entity_id"] for r in conn.execute("SELECT entity_id FROM entities")} | {"WORLD", "UNKNOWN", "STOLEN", "SCHOOL_VAULT", "ELDERS_OR_ACTIVE"}
    for it in conn.execute("SELECT item_id, owner_entity FROM items"):
        if it["owner_entity"] not in ent_ids:
            issues.append(f"ORPHAN_ITEM: {it['item_id']} owner={it['owner_entity']}")

    issues.extend(flow.validate(SELF,conn))
    return issues, ev_cnt


def closed_world_masking_stats(conn):
    """How many NPC memories fall back to GM text that names people the NPC never learned (masked at render time)."""
    names = load_name_patterns(conn)
    masked = 0
    acq_cache = {}
    for row in conn.execute(
        """SELECT ea.entity_id, e.summary FROM event_access ea JOIN events e ON e.event_id = ea.event_id
           WHERE e.is_active = 1 AND ea.access_role IN ('PARTICIPANT', 'WITNESS', 'RECIPIENT') AND ea.entity_id LIKE 'NPC-%'
             AND length(trim(ea.observed_summary)) = 0"""
    ):
        npc = row["entity_id"]
        if npc not in acq_cache:
            acq_cache[npc] = acquaintances_of(conn, npc)
        acq = acq_cache[npc]
        if any(o != npc and acq.get(o, ("", ""))[0] not in NAMED_LEVELS and rx.search(row["summary"] or "") for o, rx in names.items()):
            masked += 1
    return masked


def cmd_audit(conn, _args):
    issues, ev_cnt = run_audit(conn)
    ent_cnt = conn.execute("SELECT COUNT(*) FROM entities").fetchone()[0]
    lnk_cnt = conn.execute("SELECT COUNT(*) FROM event_links").fetchone()[0]
    kn_cnt = conn.execute("SELECT COUNT(*) FROM knowledge").fetchone()[0]
    th_cnt = conn.execute("SELECT COUNT(*) FROM threads").fetchone()[0]
    it_cnt = conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
    print(f"=== AUDIT REPORT v4.4 (events={ev_cnt}, entities={ent_cnt}, links={lnk_cnt}, knowledge={kn_cnt}, threads={th_cnt}, items={it_cnt}, issues={len(issues)}) ===")
    for i in issues:
        print("  [ISSUE]", i)
    if not issues:
        print("  ALL CHECKS PASSED: 0 structural, epistemic, temporal, or canonical issues.")
    sec_n = conn.execute("SELECT COUNT(*) FROM secrets").fetchone()[0]
    acq_n = conn.execute("SELECT COUNT(*) FROM acquaintances").fetchone()[0]
    print(f"  [INFO] closed world: secrets={sec_n}, acquaintances={acq_n}, "
          f"GM-text memories with names masked at render time={closed_world_masking_stats(conn)}")
    return len(issues)


def cmd_lint(conn, args):
    """Check drafted NPC text (a line, an action, a thought) against what this NPC holds, before it goes into the scene."""
    if args.file:
        with open(args.file, encoding="utf-8") as f:
            text = f.read()
    else:
        text = args.text or ""
    if not conn.execute("SELECT 1 FROM entities WHERE entity_id = ?", (args.npc,)).fetchone():
        print(f"ERROR: UNKNOWN_ENTITY_ID: {args.npc}", file=sys.stderr)
        sys.exit(2)
    learns = [x.strip() for x in (args.learns or "").split(",") if x.strip()]
    met = {x.strip(): "MET" for x in (args.met or "").split(",") if x.strip()}
    view = NpcView(conn, args.npc, extra_knows=learns, extra_acq=met)
    found = view.findings(text, thought=args.thought)
    if not found:
        print(f"LINT OK: {args.npc} може так сказати/подумати: нічого поза його знанням не знайдено.")
        return 0
    print(f"LINT FAIL: {args.npc} — {len(found)} знахідок:")
    for code, det in found:
        print(f"  [{code}] {det}")
    print("  Що робити: SECRET_LEAK — персонаж цього не знає, прибери або дай йому реальне джерело в сцені;")
    print("  UNMET_NAME — він не знає цього імені, опиши людину так, як він її бачив;")
    print("  THOUGHT_OMNISCIENCE — у думці лише те, що він сприйняв сам. Навички: pinguin-viewpoint, pinguin-subtext.")
    return 1


def cmd_secrets(conn, args):
    """GM-only view of the secrets registry (never paste this into an NPC's context)."""
    names = {r["entity_id"]: r["name"] for r in conn.execute("SELECT entity_id, name FROM entities")}
    print("=== РЕЄСТР ТАЄМНИЦЬ (лише для ГМ) ===")
    for sc in load_secrets(conn):
        if args.npc and args.npc not in sc["knowers"]:
            continue
        kn = ", ".join(names.get(k, k) for k in sorted(sc["knowers"])) or "нікому з персонажів"
        ex = f" | поза перевіркою: {', '.join(names.get(k, k) for k in sorted(sc['exempt']))}" if sc["exempt"] else ""
        print(f"  {sc['secret_id']}: {sc['title']}\n      знають: {kn}{ex}")


def cmd_skills(_conn, _args):
    print("=== НАВИЧКИ ДЛЯ ГМ (завантажувати за видом роботи) ===")
    for what, skills in SKILL_GUIDE:
        print(f"  {skills}\n      {what}")


EXPORT_FILES=['STORY.md','AGENTS.md', 'CANON_SOURCES.md', 'CHARACTERS.md', 'CHRONOLOGY.md', 'FLOW.md', 'GM_PROTOCOL.md', 'GM_THREADS.md', 'ITEMS_REGISTRY.md', 'LOCATIONS_LOGISTICS.md', 'NPC_THOUGHTS.md', 'OFFSCREEN.md', 'PLAYER.md', 'PRIVATE_423.md', 'SCENE_393_396.md', 'SCENE_468.md', 'SIMULATION.md', 'START.md', 'STATE.md', 'WORLD.md', 'WORLD_CLOCK.md', 'characters/clerk.md', 'characters/gojo.md', 'characters/hakari.md', 'characters/hayashi.md', 'characters/ijichi.md', 'characters/inumaki.md', 'characters/junpei.md', 'characters/kirara.md', 'characters/mahito.md', 'characters/mai.md', 'characters/maki.md', 'characters/megumi.md', 'characters/nagi.md', 'characters/nanami.md', 'characters/nobara.md', 'characters/panda.md', 'characters/sakagami.md', 'characters/shoko.md', 'characters/todo.md', 'characters/yaga.md', 'characters/yuji.md', 'database/campaign.sqlite', 'engine.py', 'flow.py', 'legacy.enc', 'locks.py', 'novel_book/JJK_NOVEL_GM_BOOK.md', 'requirements.txt', 'test_engine.py']

def cmd_tick(conn,args):
    flow.advance(SELF,conn,0,True)
    if is_default_db(args):
        rebuild_derived_markdown(conn)

def cmd_export(conn, args):
    cp = get_meta(conn, "current_checkpoint", "C-214")
    out_path = os.path.abspath(args.out or os.path.join(BASE_DIR, "snapshots", f"rp_campaign_engine_v4_4_{cp}.zip"))
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    default_db = is_default_db(args)
    if default_db:
        rebuild_derived_markdown(conn)
    count = 0
    with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for root, dirs, files in os.walk(BASE_DIR):
            dirs[:] = [d for d in sorted(dirs) if d not in ("__pycache__", "C214_raw_backup")]
            for fn in sorted(files):
                full = os.path.abspath(os.path.join(root, fn))
                if full == out_path or fn.endswith(".zip") or fn.endswith(".pyc"):
                    continue
                arcname = os.path.relpath(full, BASE_DIR)
                # No arbitrary side files, credentials, owner pages or backup databases.
                if os.path.islink(full) or os.path.realpath(full)!=os.path.abspath(full):
                    continue
                safe=arcname.replace(os.sep,'/')
                if safe not in EXPORT_FILES: continue
                if not default_db and arcname == os.path.join("database", "campaign.sqlite"):
                    zf.write(os.path.abspath(args.db), arcname)
                else:
                    zf.write(full, arcname)
                count += 1
    print(f"Exported {count} files (engine v4.4, clean canon, SQLite DB, derived MD) to {out_path}")


def main():
    parser = argparse.ArgumentParser(description="Persistent RPG Engine v4.4")
    parser.add_argument("--db", default=DB_PATH, help="Optional custom SQLite DB path")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("resume")
    sub.add_parser("now")
    sub.add_parser("tick")
    sub.add_parser("keys",help="Журнал використання сюжетних ключів без їх значень")
    sub.add_parser("guest").add_argument("role",nargs="?")
    sub.add_parser("schedule")
    sub.add_parser("source").add_argument("--event",required=True)

    p_brief = sub.add_parser("brief")
    p_brief.add_argument("--loc", default="")
    p_brief.add_argument("--npcs", default="")
    p_brief.add_argument("--query", default="")

    p_rec = sub.add_parser("recall")
    p_rec.add_argument("--npc", required=True)
    p_rec.add_argument("--query", default="")
    p_rec.add_argument("--limit", type=int, default=8)

    p_adv = sub.add_parser("advance")
    p_adv.add_argument("--minutes", type=int, required=True)
    p_adv.add_argument("--apply", action="store_true", help="Actually advance world clock in SQLite and regenerate WORLD_CLOCK.md")

    p_com = sub.add_parser("commit")
    p_com.add_argument("--id", required=True)
    p_com.add_argument("--day", type=int, required=True)
    p_com.add_argument("--time", required=True)
    p_com.add_argument("--loc", required=True)
    p_com.add_argument("--type", default="SCENE", choices=["SCENE", "OFFSCREEN", "SYSTEM"])
    p_com.add_argument("--participants", required=True)
    p_com.add_argument("--summary", required=True)
    p_com.add_argument("--consequences", default="")
    p_com.add_argument("--tags", default="")
    p_com.add_argument("--checkpoint", default="")
    p_com.add_argument("--continuation", default="")
    p_com.add_argument("--payload", default="")
    p_com.add_argument("--allow-backdated", action="store_true", help="Allow inserting a historical archive event without overwriting newer entity state")

    p_rb = sub.add_parser("rollback")
    p_rb.add_argument("checkpoint")

    sub.add_parser("audit")

    p_exp = sub.add_parser("export")
    p_exp.add_argument("--out", default="")

    p_lint = sub.add_parser("lint", help="Check drafted NPC text against that NPC's closed world")
    p_lint.add_argument("--npc", required=True)
    p_lint.add_argument("--text", default="")
    p_lint.add_argument("--file", default="")
    p_lint.add_argument("--thought", action="store_true", help="Also check narrator omniscience (for thoughts)")
    p_lint.add_argument("--learns", default="", help="Secret IDs the NPC learns in this very scene (comma-separated)")
    p_lint.add_argument("--met", default="", help="Entity IDs the NPC gets to know by name in this very scene (comma-separated)")

    p_sec = sub.add_parser("secrets", help="GM-only: list the secrets registry")
    p_sec.add_argument("--npc", default="")

    sub.add_parser("skills", help="Which writing skill to load for which kind of GM work")

    args = parser.parse_args()
    conn = get_conn(args.db)
    init_db(conn)
    dispatch = {
        "resume": cmd_resume,
        "source": lambda conn,args: flow.source(SELF,conn,args),
        "tick": cmd_tick,
        "keys": lambda conn,args: flow.key_history(SELF,conn),
        "guest": lambda conn,args: flow.guest(SELF,conn,args),
        "schedule": lambda conn,args: flow.schedule(SELF,conn),
        "now": lambda conn,args: flow.now(SELF,conn),
        "brief": cmd_brief,
        "recall": cmd_recall,
        "advance": cmd_advance,
        "commit": cmd_commit,
        "rollback": cmd_rollback,
        "audit": cmd_audit,
        "export": cmd_export,
        "lint": cmd_lint,
        "secrets": cmd_secrets,
        "skills": cmd_skills,
    }
    try:
        res = dispatch[args.cmd](conn, args)
    except ValueError as exc:
        parser.error(str(exc))
    if args.cmd in ("audit", "lint") and res:
        sys.exit(1)


if __name__ == "__main__":
    main()
