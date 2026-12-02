"""Pure logic extracted from LedBotCode.py / Functions.py / cogs/giveaway.py.

Every function here is a plain, deterministic computation with no Discord API
calls, no database connection, and no network access -- everything it needs
comes in as a parameter. That's what makes this module cheap and safe for
every test file (and LedBotCode.py/Functions.py/cogs/giveaway.py themselves)
to import: unlike those modules, importing logic.py has zero side effects.

A few of these were extracted specifically because doing so surfaced real
bugs in the original inline code -- see the docstring/comments on
compute_gp_rank_role, filter_red_gp, compute_remaining_to_rankup and
command_error_message. Those are noted in TODO.md as fixed.
"""

from datetime import date, datetime, timedelta
import ipaddress
import math
import re

import discord
import pandas as pd
from discord.ext import commands


# ---------------------------------------------------------------------------
# Shared constants
# ---------------------------------------------------------------------------

# The two IdleOn guilds. The Discord role name matches the guild name exactly,
# which is what members_discord relies on when it looks the role up.
GUILD_GIDS = {
    "Aetherians": "jSiitSSM7nO0HFuoVlsa",
    "Pretherians": "yuFnrJvPfK8ZdfFXHojg",
}
GUILD_NAMES = tuple(GUILD_GIDS)

# Two deliberate asymmetries between the guilds, named rather than left as bare
# literals so it is clear they are domain facts and not oversights: only
# Aetherians has the GP rank ladder and the Monthly Top role, and promotions
# run from Pretherians into Aetherians.
RANK_ROLE_GUILD = "Aetherians"
PROMOTION_GUILD = "Pretherians"

# The GP-gained bar a Pretherian must clear to be listed for promotion. Equal
# to the Aetherian red-GP threshold today, but a separate rule -- do not derive
# one from the other, or changing the activity report would silently move the
# promotion bar too.
PROMOTION_GP_REQUIREMENT = 400
PROMOTION_ROLE = "Promotions"

# Each guild owns one table per kind, named "{guild}_{kind}".
TABLE_KINDS = ('members', 'discord', 'game', 'GP', 'GP_gained')


def table_name(guild_name: str, kind: str) -> str:
    """Build a per-guild table name, validating both halves.

    A table name cannot be passed as a SQL parameter, so every caller
    interpolates the guild name straight into the query string. Routing that
    through here is what keeps an arbitrary command argument -- IOguild comes
    from whatever a moderator typed -- out of the SQL, and it replaces the
    f-string and string-concatenation spellings that were scattered across
    LedBotCode.py, Functions.py and cogs/giveaway.py.
    """
    if guild_name not in GUILD_GIDS:
        raise ValueError(f"Unrecognized guild: {guild_name!r}")
    if kind not in TABLE_KINDS:
        raise ValueError(f"Unrecognized table kind: {kind!r}")
    return f"{guild_name}_{kind}"


# The Aetherian rank ladder, ascending. This lived in both LedBotCode.py and
# Functions.py, and the two copies fed different things: the flat threshold
# list drives the "GP needed to rank up" figure in !mygains, while the
# (threshold, role) pairs drive the roles actually assigned. A threshold
# changed in only one file would have had the bot quoting one scale and
# assigning on another, with nothing raising an error. Both are derived from
# this single table now, so they cannot disagree.
RANK_THRESHOLDS: list[tuple[int, str]] = [
    (1000, 'Aetherian Knight'),
    (2500, 'Aetherian Hero'),
    (5000, 'Aetherian Demigod'),
    (10000, 'Aetherian Deity'),
    (25000, 'Aetherian Titan'),
    (50000, 'Aetherian Primordial'),
    (100000, 'True Aetherian'),
]
RANK_ROLE_NAMES = [name for _, name in RANK_THRESHOLDS]
GP_THRESHOLDS = [threshold for threshold, _ in RANK_THRESHOLDS]


# ---------------------------------------------------------------------------
# Extracted from Functions.py
# ---------------------------------------------------------------------------

def compute_gp_rank_role(gp: int, thresholds: list[tuple[int, str]]) -> str | None:
    """Return the name of the highest-tier role gp qualifies for, or None.

    thresholds must be an ascending list of (threshold, role_name) pairs.
    gp exactly equal to a threshold counts as reaching that tier (inclusive
    lower bound) -- the original inline if/elif chain in GP_roles used a
    strict '>' on every branch, so a member with GP exactly equal to a
    threshold (e.g. exactly 1000) matched no branch and silently got no role
    at all. This fixes that.
    """
    target = None
    for threshold, role_name in thresholds:
        if gp >= threshold:
            target = role_name
        else:
            break
    return target


ROLE_SYNC_FAILURES_SHOWN = 5


def format_role_sync_status(skipped: str | None, failures: list[str]) -> str | None:
    """GP_roles' result: None when everything synced, else why it didn't --
    a skipped step, the members Discord refused a role change for, or both."""
    parts = [skipped] if skipped else []
    if failures:
        shown = "; ".join(failures[:ROLE_SYNC_FAILURES_SHOWN])
        more = len(failures) - ROLE_SYNC_FAILURES_SHOWN
        parts.append(
            f"{len(failures)} role change(s) failed -- {shown}"
            + (f"; and {more} more" if more > 0 else "")
        )
    return "; ".join(parts) or None


DISCORD_MESSAGE_LIMIT = 2000


def split_message(text: str, limit: int = DISCORD_MESSAGE_LIMIT) -> list[str]:
    """text as messages that each fit Discord's limit, split between lines.

    A code block cut by a split is closed and reopened, so every part still
    renders as a block.
    """
    if len(text) <= limit:
        return [text]
    fence = "```"
    room = limit - 2 * (len(fence) + 1)
    lines = []
    for line in text.split("\n"):
        while len(line) > room:
            lines.append(line[:room])
            line = line[room:]
        lines.append(line)

    parts: list[str] = []
    current: list[str] = []
    used = 0
    in_fence = False
    for line in lines:
        if current and used + len(line) + 1 > room:
            parts.append("\n".join(current + ([fence] if in_fence else [])))
            if in_fence and line == fence:
                # That fence was the block's own closing one; reopening here
                # would send an empty block.
                current, used, in_fence = [], 0, False
                continue
            current = [fence] if in_fence else []
            used = len(fence) + 1 if in_fence else 0
        current.append(line)
        used += len(line) + 1
        if line.startswith(fence):
            in_fence = not in_fence
    parts.append("\n".join(current))
    return parts


def filter_top_average(df: pd.DataFrame, threshold: int = 649) -> pd.DataFrame:
    """Rows whose 'Average' column exceeds threshold (the 'Monthly Top' / clammy cutoff)."""
    return df[df['Average'] > threshold]


def build_gp_dataframe(
    rows: list[tuple],
    column_names: list[str],
    column_names_int: list[str],
    gp_prefix: str = 'GP',
) -> pd.DataFrame:
    """Build the per-guild GP dataframe: numeric coercion, year-agnostic column
    renaming, and the rolling Average column. Faithful port of the pure part
    of the original GP_dataframe (the SQL query stays with the caller).
    """
    df = pd.DataFrame(rows, columns=column_names)

    for column in column_names_int:
        df[column] = pd.to_numeric(df[column], errors='coerce')
    df[column_names_int] = df[column_names_int].astype('Int64')

    # Strip each column's own "GP{year}_" prefix (not a hardcoded year) since the
    # 4 columns here can legitimately span two different years near a year boundary
    # (e.g. "3 weeks ago" from early January falls in December of the prior year).
    new_column_names = {
        column: re.sub(rf'^{re.escape(gp_prefix)}\d{{4}}_', '', column)
        for column in column_names_int
    }
    df = df.rename(columns=new_column_names)

    df['Average'] = df.iloc[:, 2:].mean(axis=1)
    df['Average'] = pd.to_numeric(df['Average'], errors='coerce')
    df['Average'] = df['Average'].round(1)
    return df


RED_GP_THRESHOLDS = {'Aetherians': 400, 'Pretherians': 140}


def filter_red_gp(df: pd.DataFrame, io_guild: str, blacklist: list[str]) -> pd.DataFrame:
    """Rows below the per-guild GP-gained threshold, excluding the blacklist.

    Raises ValueError for an io_guild outside RED_GP_THRESHOLDS -- the
    original inline version left its 'redGP' threshold variable undefined in
    this case, which surfaced as a confusing NameError several lines later
    instead of a clear error at the actual point of failure.
    """
    try:
        threshold = RED_GP_THRESHOLDS[io_guild]
    except KeyError:
        raise ValueError(f"Unrecognized io_guild: {io_guild!r}") from None

    filtered = df[df.iloc[:, 5] < threshold]
    filtered = filtered.dropna(subset=filtered.columns[4])
    filtered = filtered[~filtered['G_ID'].isin(blacklist)]
    filtered = filtered.drop('G_ID', axis=1)
    filtered = filtered.sort_values(filtered.columns[4])
    return filtered


# ---------------------------------------------------------------------------
# Weekly snapshots -- the GP{year}_{month}_{day} columns GP_databases adds to
# {guild}_GP (measured totals) and {guild}_GP_gained (weekly gains) each
# Saturday, and how a missed Saturday is filled in.
# ---------------------------------------------------------------------------

SNAPSHOT_COLUMN_RE = re.compile(r'^GP(\d{4})_(\d{2})_(\d{2})$')


def snapshot_column(day: date) -> str:
    return f"GP{day.strftime('%Y_%m_%d')}"


def snapshot_date(column: str) -> date | None:
    match = SNAPSHOT_COLUMN_RE.match(column)
    if not match:
        return None
    try:
        return date(*map(int, match.groups()))
    except ValueError:
        return None


def sorted_snapshot_columns(names) -> list[str]:
    """The snapshot columns among `names`, oldest first."""
    return sorted((name for name in names if snapshot_date(name)), key=snapshot_date)


def missed_snapshot_columns(previous: str | None, current: str) -> list[str]:
    """The Saturdays strictly between two snapshots, oldest first.

    Walked back from `current`, which is always a Saturday, so every name is
    one get_date() would produce even if `previous` is an odd early column.
    """
    if previous is None:
        return []
    start, day = snapshot_date(previous), snapshot_date(current) - timedelta(days=7)
    missed = []
    while day > start:
        missed.append(snapshot_column(day))
        day -= timedelta(days=7)
    return missed[::-1]


def spread_gain(total: int, weeks: int) -> list[int]:
    """`total` split evenly over `weeks`, summing to it exactly.

    The remainder goes to the latest weeks, so the catch-up week -- the one
    that was actually measured -- carries any odd point.
    """
    base, extra = divmod(total, weeks)
    return [base + (1 if index >= weeks - extra else 0) for index in range(weeks)]


def estimated_gain_columns(gained_columns, measured_columns) -> set[str]:
    """The weeks whose gain is a spread share rather than a measurement.

    A gain is exact only when its Saturday and the one before it were both
    measured. That covers the missed weeks, which have no measured total at
    all, and also the catch-up week: its total is real, but its gain is one
    share of a multi-week difference.
    """
    measured = set(measured_columns)
    estimated = set()
    for column in gained_columns:
        day = snapshot_date(column)
        if day is None:
            continue
        if column not in measured or snapshot_column(day - timedelta(days=7)) not in measured:
            estimated.add(column)
    return estimated


# ---------------------------------------------------------------------------
# GP audit -- the mirror of red_gp: who is gaining implausibly much, rather
# than too little.
# ---------------------------------------------------------------------------

# Where the weekly tasks top out. It is the most common non-zero gain in the
# database by a factor of two over its neighbours (2311 weeks against 470 at
# 690), because every member who simply finishes the week lands exactly on it.
GP_TASK_CAP = 680

# The bar a single week must clear to count against a member. Deliberately
# above GP_TASK_CAP rather than on it: ordinary week-to-week variation carries
# people past the cap, so counting from the cap itself reports every diligent
# player in both guilds. Sustained gains above this need gold stopwatches, and
# those run out with the trophies that buy them -- which is the thing actually
# worth a second look.
GP_GAIN_BAR = 750

# A single week large enough to report on its own, checked strictly. 1200 is a
# common exact value (71 weeks across 28 members, against 3-13 at each
# neighbouring value), so landing on it is not the unusual part -- going past
# it is. Repeatedly landing on it is caught by the sustained count instead,
# since every such week also clears GP_GAIN_BAR.
GP_SPIKE_WEEK = 1200

# No player produces a week this size; it is the export mangling a row. The
# real record is 2410.
GP_IMPLAUSIBLE_WEEK = 5000

GP_AUDIT_WEEKS = 8
GP_AUDIT_HITS = 3
GP_AUDIT_MIN_HISTORY = 8

# Shared by both blocks, like CONFLICT_REPORT_BUDGET: an export glitch can flag
# a whole guild, and an overflow should end in a count, not a silent cut.
GP_AUDIT_REPORT_BUDGET = 3500


def parse_gp_value(value) -> int | None:
    """One stored weekly gain as an int, or None if it is missing or junk.

    The GP columns are added as TEXT (GP_databases has no schema to declare
    otherwise), so every read comes back as a string.
    """
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


class EstimatedGain(int):
    """A weekly gain that is a share of a missed snapshot's spread.

    Counts like any other number, so the sustained rule needs no special
    case; prints with a ~ so a moderator judging a flag can see which weeks
    were not measured.
    """

    def __str__(self) -> str:
        return f"~{int(self)}"

    __repr__ = __str__


def observed_weeks(series: list[int | None], estimated=frozenset()) -> list[int]:
    """Usable weekly gains from a member's full history, oldest first.

    Drops the first recorded week: Functions.GP_databases computes a gain
    against a missing previous snapshot as `GPnow - 0`, so a member's first
    week is their entire lifetime GP rather than a week's worth. Also drops
    anything above GP_IMPLAUSIBLE_WEEK, which covers the same artifact landing
    mid-history -- Pretherians has a duplicated row carrying one player's early
    history spliced onto another's join week, putting a 20300 in the middle of
    an otherwise ordinary series.

    `estimated` holds the positions in `series` whose gain was spread over a
    missed snapshot; those come back as EstimatedGain.
    """
    recorded = [(index, value) for index, value in enumerate(series) if value is not None]
    return [
        EstimatedGain(value) if index in estimated else value
        for index, value in recorded[1:]
        if value <= GP_IMPLAUSIBLE_WEEK
    ]


def latest_week(series: list[int | None], estimated=frozenset()) -> int | None:
    """Gain in the newest snapshot, or None if there is no usable figure.

    Read off the newest column rather than off the member's last recorded
    week, so a member missing from the latest export is not reported on a
    figure that is several weeks old.

    An estimated newest week is never a figure: spreading turns a real 2,000
    spike into 1,000 + 1,000 and a quiet pair into anything, so the spike rule
    would be judging an average.
    """
    if not series or len(series) - 1 in estimated:
        return None
    value = series[-1]
    if value is None or value > GP_IMPLAUSIBLE_WEEK:
        return None
    if all(earlier is None for earlier in series[:-1]):
        return None
    return value


def audit_member(series: list[int | None], weeks: int = GP_AUDIT_WEEKS, estimated=frozenset()) -> dict:
    """Both audit signals for one member's history."""
    history = observed_weeks(series, estimated)
    window = history[-weeks:]
    return {
        "history": len(history),
        "hits": sum(1 for value in window if value > GP_GAIN_BAR),
        "window": window,
        "latest": latest_week(series, estimated),
    }


def filter_gp_audit(
    members: dict[str, list[int | None]],
    weeks: int = GP_AUDIT_WEEKS,
    hits: int = GP_AUDIT_HITS,
    min_history: int = GP_AUDIT_MIN_HISTORY,
    estimated=frozenset(),
) -> tuple[list[tuple[int, str, list[int]]], list[tuple[int, str]]]:
    """Split members into (sustained, spiked), each sorted worst-first.

    The two signals catch different profiles and neither subsumes the other.
    Sustained wants a member above GP_GAIN_BAR in `hits` of the last `weeks`,
    counted across the window rather than consecutively -- gains collapse
    during in-game events, so a streak requirement lets anyone through on the
    back of one quiet week. Spiked wants a single newest week past
    GP_SPIKE_WEEK, because a lone enormous week between two ordinary ones never
    accumulates enough hits: the member whose record 2410 week prompted this
    sat at 2 of 6 under the sustained rule alone.

    min_history gates only the sustained side. It exists to keep a member with
    two weeks of history off a window-based count; a member three weeks into
    the guild posting an enormous week is exactly what the spike check is for.

    `estimated` is the set of series positions whose gain was spread over a
    missed snapshot (the columns are shared, so one set serves every member).
    """
    audited = {name: audit_member(series, weeks, estimated) for name, series in members.items()}

    sustained = sorted(
        (
            (result["hits"], name, result["window"])
            for name, result in audited.items()
            if result["history"] >= min_history and result["hits"] >= hits
        ),
        key=lambda row: (-row[0], row[1]),
    )
    spiked = sorted(
        (
            (result["latest"], name)
            for name, result in audited.items()
            if result["latest"] is not None and result["latest"] > GP_SPIKE_WEEK
        ),
        key=lambda row: (-row[0], row[1]),
    )
    return sustained, spiked


def format_gp_audit(
    sustained: list[tuple[int, str, list[int]]],
    spiked: list[tuple[int, str]],
    weeks: int = GP_AUDIT_WEEKS,
    hits: int = GP_AUDIT_HITS,
    budget: int = GP_AUDIT_REPORT_BUDGET,
) -> str | None:
    """One guild's audit as an embed body, or None when nobody is flagged.

    Always names the figures that produced a flag. This report exists to start
    an investigation, not to conclude one, and a moderator cannot judge a name
    without the weeks behind it.

    A flagged member takes two lines, their weeks indented underneath, rather
    than one padded row. Names here can carry a '(was ...)' rename suffix, and
    the single-row version either truncated those mid-name or pushed the line
    wide enough to wrap in a phone's code block.
    """
    if not sustained and not spiked:
        return None

    lines = []
    remaining = budget
    if sustained:
        entries = [
            [f"{name}  --  {count} of {weeks}", "    " + ", ".join(str(value) for value in window)]
            for count, name, window in sustained
        ]
        start = len(lines)
        remaining = _append_section(
            lines, entries, remaining, "member(s)",
            f"Above {GP_GAIN_BAR} in {hits}+ of the last {weeks} weeks:",
        )
        # Only when a ~ made it into the listed weeks (indented rows; names
        # never are), and charged to the budget the spike block draws on.
        shown_weeks = [row for line in lines[start:] for row in line.split("\n") if row.startswith("    ")]
        if any("~" in row for row in shown_weeks):
            legend = "~ marks a week estimated from a missed snapshot."
            lines.append(legend)
            remaining -= len(legend) + 1
    else:
        lines.append(f"Nobody above {GP_GAIN_BAR} in {hits}+ of the last {weeks} weeks.")

    if spiked:
        width = max(len(name) for _, name in spiked)
        entries = [[f"{name:<{width}}  {value:,}"] for value, name in spiked]
        _append_section(lines, entries, remaining, "member(s)", f"Above {GP_SPIKE_WEEK} this week:")

    return "\n".join(lines)


def format_table_block(
    df: pd.DataFrame,
    first_col_width: int = 14,
    other_col_width: int = 7,
    separator: str = ' | ',
) -> str:
    """Render a dataframe as a left-padded, separator-joined monospace text
    block: one header line (from df.columns) followed by one line per row,
    each line ending in '\\n'. Used by !mygains.
    """
    columns = list(df.columns)
    header = str(columns[0]).ljust(first_col_width)
    for column in columns[1:]:
        header += separator + str(column).ljust(other_col_width)
    header += '\n'

    data = ""
    for _, row in df.iterrows():
        data += str(row.iloc[0]).ljust(first_col_width)
        for value in row.iloc[1:]:
            data += separator + str(value).ljust(other_col_width)
        data += '\n'

    return header + data


# ---------------------------------------------------------------------------
# Report embeds -- the weekly report and the manual commands that share its
# sections. An embed's description holds 4096 characters against a plain
# message's 2000, which is what lets the red list stop being a .txt attachment.
# ---------------------------------------------------------------------------

# Discord rejects the whole send if any of these is exceeded. The total covers
# every embed on one message; len(discord.Embed) counts exactly those fields.
EMBED_DESCRIPTION_LIMIT = 4096
EMBED_TOTAL_LIMIT = 6000
EMBEDS_PER_MESSAGE = 10

GUILD_COLORS = {"Aetherians": 0x3498DB, "Pretherians": 0x2ECC71}
NEUTRAL_COLOR = 0x95A5A6
WARNING_COLOR = 0xF1C40F
ERROR_COLOR = 0xE74C3C

TRUNCATED_NOTE = "...truncated"

RED_GP_VALUE_WIDTH = 4


def guild_color(io_guild: str) -> int:
    return GUILD_COLORS.get(io_guild, NEUTRAL_COLOR)


def _fit_description(body: str, limit: int = EMBED_DESCRIPTION_LIMIT) -> str:
    """body, cut at a line boundary if it is over the limit.

    A safety net, not a layout tool: the reports that can grow are sized or
    chunked before they get here. This only stops an unexpected body -- a long
    exception message, a freak audit -- from making Discord reject the send,
    which would lose every other section of the report with it.
    """
    if len(body) <= limit:
        return body
    reserve = len("\n```") + len("\n" + TRUNCATED_NOTE)
    kept: list[str] = []
    used = 0
    in_fence = False
    for line in body.split("\n"):
        room = limit - reserve - used
        if len(line) + 1 > room:
            if not kept:
                kept.append(line[:max(room - 1, 0)])
            break
        kept.append(line)
        used += len(line) + 1
        if line.startswith("```"):
            in_fence = not in_fence
    if in_fence:
        kept.append("```")
    kept.append(TRUNCATED_NOTE)
    return "\n".join(kept)


def report_embed(title: str, body: str, color: int) -> discord.Embed:
    return discord.Embed(title=title, description=_fit_description(body), colour=color)


def warning_embed(title: str, text: str) -> discord.Embed:
    return report_embed(title, text, WARNING_COLOR)


def failure_embed(title: str, error: BaseException, note: str | None = None) -> discord.Embed:
    text = f"{type(error).__name__}: {error}"
    return report_embed(title, f"{text}\n{note}" if note else text, ERROR_COLOR)


def section_embeds(io_guild: str, section: str, body: str | None) -> list[discord.Embed]:
    """One guild's report section as embeds; [] when the formatter had nothing
    to say. Silence is the caller's decision -- the weekly report posts nothing
    for it, the manual commands say so."""
    if body is None:
        return []
    return [report_embed(f"{io_guild} -- {section}", body, guild_color(io_guild))]


def gp_date_label(column: str) -> str:
    """'GP2026_10_03' or '10_03' as '10/3' -- the snapshot columns and the
    dataframe's renamed ones both end in month_day."""
    month, day = column.split('_')[-2:]
    return f"{int(month)}/{int(day)}"


def current_names(df: pd.DataFrame, names_by_gid: dict) -> pd.DataFrame:
    """A copy of df with each Name replaced by the character's current one.

    The GP tables keep whatever name a member had when GP_databases first
    inserted their row, so a third of a guild can show under a former name.
    Falls back to the stored name for an id that isn't in the roster. Returns
    a copy: the caller's dataframe is shared with GP_roles.
    """
    known = {g_id: name for g_id, name in names_by_gid.items() if name}
    return df.assign(Name=df['G_ID'].map(known).fillna(df['Name']))


def _gp_cell(value) -> str:
    if pd.isna(value):
        return "-"
    return str(math.floor(float(value) + 0.5))


def pipe_table(
    header: list[str],
    rows: list[list[str]],
    align: str,
    min_widths: list[int] | None = None,
) -> tuple[str, list[str]]:
    """(header lines, row lines) of a compact `|` table, for table_embeds.

    align has one 'l' or 'r' per column. Numbers sit flush against the
    dividers and only text columns are padded, which keeps the red list near
    40 characters -- about what a phone shows in an embed's code block before
    it wraps. Widths come from the data, so a date like 10/10 can't push its
    header out of line, and every chunk of a long table shares them.

    Put a column of unbounded text (a Discord name) last: it isn't padded, so
    one long name only lengthens its own line.
    """
    # Discord display names can contain '|', which would add a column.
    table = [[str(cell).replace("|", "¦") for cell in row] for row in [header, *rows]]
    min_widths = min_widths or [0] * len(header)
    widths = [max(min_widths[i], *(len(row[i]) for row in table)) for i in range(len(header))]
    last = len(header) - 1

    def cell(text: str, i: int) -> str:
        if align[i] == "r":
            return text.rjust(widths[i])
        if i == last:
            return " " + text
        return ("" if i == 0 else " ") + text.ljust(widths[i]) + " "

    lines = ["|".join(cell(text, i) for i, text in enumerate(row)) for row in table]
    # An unpadded last column's rule stops at its heading, so one long name
    # can't make the rule wrap on a phone too.
    rule = "+".join(
        "-" * len(cell(header[i] if align[i] == "l" and i == last else "x" * widths[i], i))
        for i in range(len(header))
    )
    return lines[0] + "\n" + rule, lines[1:]


def format_red_gp(io_guild: str, df: pd.DataFrame) -> list[discord.Embed]:
    """filter_red_gp's output as a table: one line per member, about 40
    characters, so it reads inside an embed on a phone. [] when nobody is red.

    Chunked into several embeds rather than truncated: the red list is the one
    report with no natural size. An in-game event week can put most of a guild
    on it, and every name on it is one a moderator may act on.
    """
    if df.empty:
        return []
    week_columns = list(df.columns[1:5])
    header, rows = pipe_table(
        ["Name", *(gp_date_label(column) for column in week_columns), "avg"],
        [
            [str(row['Name']), *(_gp_cell(row[column]) for column in week_columns), _gp_cell(row['Average'])]
            for _, row in df.iterrows()
        ],
        "l" + "r" * (len(week_columns) + 1),
        [0] + [RED_GP_VALUE_WIDTH] * (len(week_columns) + 1),
    )
    return table_embeds(
        f"{io_guild} -- red GP ({len(rows)})", header, rows, guild_color(io_guild)
    )


def select_promotions(
    linked_gains: list[tuple],
    role_holders: dict[str, str],
    requirement: int = PROMOTION_GP_REQUIREMENT,
) -> list[tuple[str, int, str]]:
    """(character, GP, Discord label) for everyone up for promotion, most GP first.

    linked_gains is (D_ID, character, stored gain) per link row of a character
    still in the guild; role_holders maps the accounts holding the Promotions
    role to their labels. A character assigned twice to one account is listed
    once.
    """
    picked = {}
    for d_id, character, stored in linked_gains:
        d_id = normalize_discord_id(d_id)
        gain = parse_gp_value(stored)
        if d_id in role_holders and gain is not None and gain >= requirement:
            picked[(d_id, character)] = (character, gain, role_holders[d_id])
    return sorted(picked.values(), key=lambda entry: (-entry[1], entry[0].casefold()))


def format_promotions(
    promotions: list[tuple[str, int, str]],
    io_guild: str = PROMOTION_GUILD,
    requirement: int = PROMOTION_GP_REQUIREMENT,
) -> list[discord.Embed]:
    """select_promotions' output as a table; [] when nobody qualifies."""
    if not promotions:
        return []
    header, rows = pipe_table(
        ["Character", "GP", "Discord"],
        [[character, str(gain), label] for character, gain, label in promotions],
        "lrl",
        [0, RED_GP_VALUE_WIDTH, 0],
    )
    return table_embeds(
        f"{io_guild} -- promotions, {requirement}+ GP ({len(rows)})", header, rows, guild_color(io_guild)
    )


def table_embeds(
    title: str,
    header: str,
    rows: list[str],
    color: int,
    limit: int = EMBED_DESCRIPTION_LIMIT,
) -> list[discord.Embed]:
    """rows in a code block, split across as many embeds as the limit needs,
    each repeating the header so a continuation still reads as a table."""
    overhead = len("```\n") + len(header) + len("\n```")
    chunks: list[list[str]] = []
    current: list[str] = []
    used = overhead
    for row in rows:
        if current and used + len(row) + 1 > limit:
            chunks.append(current)
            current, used = [], overhead
        current.append(row)
        used += len(row) + 1
    chunks.append(current)
    return [
        report_embed(
            title if index == 0 else f"{title} (cont.)",
            "```\n" + "\n".join([header, *chunk]) + "\n```",
            color,
        )
        for index, chunk in enumerate(chunks)
    ]


def pack_messages(
    embeds: list[discord.Embed],
    per_message: int = EMBEDS_PER_MESSAGE,
    total: int = EMBED_TOTAL_LIMIT,
) -> list[list[discord.Embed]]:
    """Embeds grouped into as few messages as Discord's limits allow, in order."""
    messages: list[list[discord.Embed]] = []
    current: list[discord.Embed] = []
    used = 0
    for embed in embeds:
        size = len(embed)
        if current and (len(current) >= per_message or used + size > total):
            messages.append(current)
            current, used = [], 0
        current.append(embed)
        used += size
    if current:
        messages.append(current)
    return messages


def format_weekly_incomplete(error: str) -> str:
    return (
        f"Weekly GP job finished with errors: {error}. The snapshot was taken and "
        f"the report is posted -- don't re-run !GP_weekly for this, it would "
        f"overwrite this week's snapshot with later totals. !weekly_report "
        f"re-posts the report once the cause is fixed."
    )


def format_interrupted_weekly_run(
    run_key: str, started_at: str, snapshot_taken: bool, retrying: bool,
) -> str:
    message = (
        f"The weekly run for the week ending {gp_date_label(run_key)} started at "
        f"{started_at} and never finished -- the bot restarted mid-run, so its "
        f"report was lost."
    )
    if snapshot_taken:
        return message + (
            " The snapshot was saved, but the role sync and backup may not have "
            "run. !weekly_report re-posts the report."
        )
    if retrying:
        return message + " Nothing was saved; I'll keep retrying until midnight."
    return message + (
        " Nothing was saved. Next Saturday's run will spread the missing gain "
        "evenly over both weeks."
    )


def format_weekly_failure(error: BaseException | str, retrying: bool, now: datetime) -> str:
    if not retrying:
        return f"Weekly GP job failed: {error}. It will not retry automatically -- see the bot's log."
    opened = now.replace(hour=WEEKLY_GP_HOUR, minute=0, second=0, microsecond=0)
    (fast_until, fast), (_, slow) = WEEKLY_RETRY_SCHEDULE
    if weekly_retry_interval((now - opened).total_seconds()) == fast:
        cadence = (
            f"every {fast // 60} minutes, then every {slow // 60} from "
            f"{WEEKLY_GP_HOUR + fast_until // 3600} AM,"
        )
    else:
        cadence = f"every {slow // 60} minutes"
    return (
        f"Weekly GP job failed: {error}. Nothing was saved for this week, so "
        f"I'll retry {cadence} until midnight."
    )


def format_manual_weekly_failure(error: BaseException | str, snapshot_taken: bool) -> str:
    saved = (
        "This week's snapshot is saved." if snapshot_taken
        else "Nothing was saved for this week."
    )
    return f"Weekly run failed: {error}. {saved}"


def format_gp_weekly_refused(snapshot_taken: bool) -> str:
    """Why !GP_weekly won't run mid-week without `force`."""
    if snapshot_taken:
        consequence = (
            "it would overwrite Saturday's snapshot with today's totals, and next "
            "week's gain would then be measured from today"
        )
    else:
        consequence = (
            "it would save today's totals as Saturday's snapshot, with nothing to "
            "say they are days late. Next Saturday's run fills a missing week in "
            "by spreading the gain evenly, and labels it"
        )
    return (
        f"!GP_weekly only runs on Saturdays: today {consequence}. "
        f"Type `!GP_weekly force` to run it anyway."
    )


def format_snapshot_reminder(
    run_key: str, attempted: bool, last_error: str | None, login_rejected: bool,
) -> str:
    message = f"No GP snapshot was taken for the week ending {gp_date_label(run_key)}."
    if login_rejected:
        message += (
            " The guild login was rejected, so I stopped trying -- fix the password "
            "in .env and restart the bot."
        )
    elif not attempted:
        message += " The bot wasn't running on Saturday."
    elif last_error:
        message += f" Every attempt on Saturday failed; the last error: {last_error}."
    else:
        message += " Every attempt on Saturday failed."
    return message + (
        " Fix the cause before next Saturday 2 AM: that run spreads the missing "
        "gain evenly over both weeks. !members_game checks the login without "
        "touching the snapshot."
    )


# The share of members gaining exactly 0 above which the week looks like a
# roster that never refreshed rather than a quiet week. History runs 3-20%; a
# stale roster gives everyone 0.
SNAPSHOT_ZERO_SHARE_WARN = 0.5


def snapshot_problems(status: dict, retake_possible: bool) -> list[str]:
    """What looks wrong with one guild's freshly taken snapshot."""
    if not status['present']:
        return ["This week's snapshot column is missing."]
    problems = []
    roster, recorded, zeros = status['roster'], status['recorded'], status['zeros']
    if recorded < roster:
        problems.append(f"{roster - recorded} of {roster} in-game members have no GP recorded.")
    if recorded and zeros / recorded > SNAPSHOT_ZERO_SHARE_WARN:
        line = f"{zeros} of {recorded} members gained 0 -- the in-game roster may not have refreshed."
        if retake_possible:
            line += " If so, run !GP_weekly to retake this week's snapshot."
        problems.append(line)
    return problems


def snapshot_lateness(run_key: str, started_at: datetime | None) -> timedelta | None:
    """How long after Saturday 2 AM the snapshot was taken, if over an hour.

    The hour absorbs the loop's tick; past it, a snapshot can hold GP earned
    after the in-game week turned over, which matters when reading that week's
    red list and audit.
    """
    if started_at is None:
        return None
    late = started_at - weekly_window_opens(run_key)
    return late if late > timedelta(hours=1) else None


def _format_lateness(late: timedelta) -> str:
    hours = int(late.total_seconds() // 3600)
    return f"{hours}h" if hours < 48 else f"{hours // 24} days"


def format_snapshot_note(statuses: list[dict], late: timedelta | None = None) -> str:
    """The one-line proof the week's data was taken, e.g. 'Snapshot:
    Aetherians 209/209, Pretherians 204/204'."""
    parts = []
    for status in statuses:
        part = f"{status['guild']} {status['recorded']}/{status['roster']}"
        if status['negatives']:
            part += f" ({status['negatives']} negative)"
        parts.append(part)
    note = "Snapshot: " + ", ".join(parts)
    if late is not None:
        note += f" -- taken {_format_lateness(late)} late"
    return note


def _join_labels(columns: list[str]) -> str:
    labels = [gp_date_label(column) for column in columns]
    return labels[0] if len(labels) == 1 else f"{', '.join(labels[:-1])} and {labels[-1]}"


def format_estimated_weeks(statuses: list[dict]) -> str | None:
    """Which weeks were spread over a missed snapshot, or None.

    Grouped, since both guilds normally miss the same Saturdays; a guild is
    named only when they differ.
    """
    spans: dict[tuple, list[str]] = {}
    for status in statuses:
        if status['missed']:
            key = (status['previous'], tuple(status['missed']), status['column'])
            spans.setdefault(key, []).append(status['guild'])
    if not spans:
        return None
    lines = []
    for (previous, missed, column), guilds in spans.items():
        prefix = "" if len(spans) == 1 else f"{', '.join(guilds)}: "
        lines.append(
            f"{prefix}No snapshot was taken for {_join_labels(list(missed))}. The gain "
            f"since {gp_date_label(previous)} was spread evenly over "
            f"{_join_labels([*missed, column])}, so those weeks are estimates -- "
            f"totals are exact. The GP audit's spike check skips them."
        )
    return "\n".join(lines)


def weekly_report_heading(column_name: str, preview: bool = False) -> str:
    label = "Report preview" if preview else "Weekly report"
    return f"**{label} -- week ending {gp_date_label(column_name)}**"


def finish_weekly_report(
    heading: str,
    embeds: list[discord.Embed],
    backup_name: str | None,
    snapshot_note: str | None = None,
) -> tuple[str, list[discord.Embed]]:
    """The content line and embeds for one weekly post.

    Never empty: a week with nothing to report still posts its heading, so a
    quiet week can be told apart from a job that never ran. The snapshot note
    and the backup's name -- the proof the data was taken and saved -- ride in
    the last embed's footer, or on the heading when there are no embeds. A
    footer renders no markdown; the heading needs the backticks, since backup
    names contain underscores.
    """
    if not embeds:
        content = f"{heading} -- nothing to report."
        if snapshot_note:
            content += f" {snapshot_note}."
        if backup_name:
            content += f" Backup: `{backup_name}`"
        return content, []
    footer = " · ".join(
        part for part in (snapshot_note, f"Backup: {backup_name}" if backup_name else None) if part
    )
    if footer:
        embeds[-1].set_footer(text=footer)
    return heading, embeds


def extract_cell_value(values: list, default: str = "No strategy available yet") -> str:
    """Pull the first cell out of a Google Sheets values response, or default."""
    if values and values[0]:
        return values[0][0]
    return default


def build_game_members_rows(data: dict) -> list[dict]:
    """Turn a Firebase guild-members payload into row dicts ready for a dataframe."""
    rows = []
    for member_id, member_data in data.items():
        # A malformed entry becomes a row with gaps rather than a KeyError, so
        # validate_roster_rows refuses the roster and says why.
        fields = member_data if isinstance(member_data, dict) else {}
        rows.append({
            'G_NAME': fields.get('a'),
            'G_ID': member_id,
            'GP': fields.get('e'),
        })
    return rows


# ---------------------------------------------------------------------------
# Member links -- the {guild}_members table mapping a Discord account to an
# in-game character, and the ways it goes wrong.
# ---------------------------------------------------------------------------

DISCORD_MENTION_RE = re.compile(r'^<@!?(\d+)>$')
LIKE_ESCAPE = '\\'

# Partial matches need enough to be worth searching on: a one-letter term
# matches 1408 of the ~1960 link rows, which is neither useful nor sendable.
# Exact matches on an id are always allowed, however short.
SEARCH_MIN_PARTIAL = 3

# Above this many distinct characters, report the names and stop rather than
# expanding each one -- the expanded form runs to several lines per character
# and Discord rejects a message over 2000 bytes.
WHOIS_MAX_CHARACTERS = 8
WHOIS_GAIN_WEEKS = 4

# Ordered worst-first, which is also the order they are reported in.
CONFLICT_SPLIT = 'split'          # one character, several Discord accounts
CONFLICT_DUPLICATE = 'duplicate'  # one character, same account more than once
CONFLICT_ORDER = (CONFLICT_SPLIT, CONFLICT_DUPLICATE)


def normalize_discord_id(value) -> str | None:
    """A Discord id as a canonical digit string, or None if it is not one.

    Accepts what a moderator can type (a raw id, `<@123>`, `<@!123>`) and what
    the database holds.

    Note what this is *not* for: `_members.D_ID` is declared INTEGER, so SQLite
    applies column affinity and `WHERE D_ID = ?` already matches whether the
    parameter is 123 or '123'. Plain equality lookups never needed this. What
    does need it is *grouping* -- affinity is not applied between two values of
    different storage class, so an integer 123 and a text '123' would fall into
    different groups and one account would be reported as two.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    text = str(value).strip()
    mention = DISCORD_MENTION_RE.match(text)
    if mention:
        return mention.group(1)
    return text if text.isdigit() else None


def normalize_game_id(value) -> str | None:
    """A game id, or None when there isn't one.

    Game ids come in two shapes -- 28-character Firebase uids and 23-character
    `steam_...` ones -- so this validates presence, not format. The None cases
    are the five blank rows in the live database (one all-'' row in Aetherians,
    one all-'' and three all-NULL in Pretherians). They have to be dropped
    before any grouping or IN list: left in, they match each other and every
    answer grows a phantom member built out of junk.
    """
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def like_term(term: str) -> str:
    """A LIKE pattern matching `term` anywhere, with wildcards escaped.

    Callers must pair this with ESCAPE '\\'. Not hygiene: 26 Aetherian and 31
    Pretherian live game names contain `_` or `%` (Sire_Vhal, Thomas_The_3rd),
    and unescaped `_` is a single-character wildcard.
    """
    escaped = (
        term.replace(LIKE_ESCAPE, LIKE_ESCAPE + LIKE_ESCAPE)
            .replace('%', LIKE_ESCAPE + '%')
            .replace('_', LIKE_ESCAPE + '_')
    )
    return f'%{escaped}%'


def is_searchable_term(term: str) -> bool:
    """Whether a term is long enough to run as a partial match."""
    return len(term.strip()) >= SEARCH_MIN_PARTIAL


def usable_links(link_rows: list[dict]) -> list[dict]:
    """Link rows with both ids present, ids normalized to canonical strings."""
    usable = []
    for row in link_rows:
        g_id = normalize_game_id(row.get('g_id'))
        d_id = normalize_discord_id(row.get('d_id'))
        if g_id is None or d_id is None:
            continue
        usable.append({**row, 'g_id': g_id, 'd_id': d_id})
    return usable


def find_link_conflicts(
    link_rows: list[dict],
    live_characters: dict,
) -> tuple[list[dict], list[dict]]:
    """Link rows that need a moderator's attention, worst first.

    `live_characters` maps a game id to whatever the caller wants to carry
    along for it (a name, or a (name, gp) pair); only its keys are used here.
    Passing it in rather than reading a table keeps the harmful/harmless
    decision testable with literals, and lets whois reuse this on a subset.

    Deliberately takes no set of live Discord accounts. None of the conflicts
    below needs one, which is what makes this immune to {guild}_discord being
    stale -- that table is rebuilt only weekly and by !members_discord and
    !sync_counters, so it can be days out of date.

    Rows for a character that has left the guild are not conflicts. They are
    the only record of who was once linked to what, and Functions.GP_roles
    joins *from* {guild}_game, so a departed character is never matched.
    """
    return conflicts_from_usable(usable_links(link_rows), live_characters)


def conflicts_from_usable(
    usable: list[dict],
    live_characters: dict,
) -> tuple[list[dict], list[dict]]:
    """find_link_conflicts for rows usable_links has already cleaned.

    Split out so a caller that has normalized the rows itself does not pay for
    it twice -- and, more to the point, so it cannot end up disagreeing with
    this function about which rows count.
    """
    by_character: dict[str, list[dict]] = {}
    for row in usable:
        if row['g_id'] not in live_characters:
            continue
        by_character.setdefault(row['g_id'], []).append(row)

    character_conflicts = []
    for g_id, rows in by_character.items():
        accounts: dict[str, int] = {}
        for row in rows:
            accounts[row['d_id']] = accounts.get(row['d_id'], 0) + 1
        if len(rows) < 2:
            continue
        character_conflicts.append({
            'kind': CONFLICT_SPLIT if len(accounts) > 1 else CONFLICT_DUPLICATE,
            'g_id': g_id,
            'name': character_name(live_characters.get(g_id)),
            'accounts': sorted(accounts.items()),
            'rows': rows,
        })

    by_account: dict[str, set] = {}
    for rows in by_character.values():
        for row in rows:
            by_account.setdefault(row['d_id'], set()).add(row['g_id'])

    account_conflicts = [
        {
            'd_id': d_id,
            'characters': sorted(
                character_name(live_characters.get(g_id)) or g_id for g_id in g_ids
            ),
        }
        for d_id, g_ids in by_account.items()
        if len(g_ids) > 1
    ]

    character_conflicts.sort(key=lambda c: (CONFLICT_ORDER.index(c['kind']), c['name'] or ''))
    account_conflicts.sort(key=lambda c: c['d_id'])
    return character_conflicts, account_conflicts


def character_name(entry) -> str | None:
    """The display name out of a live-character map entry, whatever its shape."""
    if entry is None:
        return None
    if isinstance(entry, (tuple, list)):
        return entry[0] if entry else None
    if isinstance(entry, dict):
        return entry.get('name')
    return entry


# The report is an embed description, which Discord rejects over 4096
# characters. Budgeting the body rather than capping the number of entries is
# what makes that safe regardless of how long the names in them turn out to be.
# One budget for the whole report, not one per block: two blocks each sized
# against the limit add up to twice the limit, and the headings, fences and
# "...and N more" lines are on top of that again -- with all eight blocks of
# the links section collapsing to counts at once, about 900 characters of them.
CONFLICT_REPORT_BUDGET = 3000


def _fit_entries(entries: list[list[str]], budget: int) -> tuple[list[str], int]:
    """As many whole entries as fit, plus how many were left out.

    A positive budget always admits the first entry even if it alone is over,
    so a report is never reduced to an empty block. A budget already spent
    admits nothing: with three sections sharing one allowance, forcing an entry
    into each would push the message past Discord's limit.
    """
    lines: list[str] = []
    used = 0
    for index, entry in enumerate(entries):
        size = sum(len(line) + 1 for line in entry)
        if used + size > budget and (lines or budget <= 0):
            return lines, len(entries) - index
        lines.extend(entry)
        used += size
    return lines, 0


def account_label(display: str | None, discord_name: str | None) -> str:
    """How a Discord account is named in the links lists: the display name,
    plus the username when it differs -- !assign matches either, and a
    username never needs quoting. Usernames are stored as 'name#0' (or a
    legacy 'name#1234'); the discriminator isn't part of what !assign matches."""
    username = re.sub(r"#\d{1,4}$", "", discord_name or "")
    if not display:
        return username or "?"
    if username and username.casefold() != display.casefold():
        return f"{display} ({username})"
    return display


# Not the game id: the lists are names only, and !whois finds a character by id.
UNNAMED_CHARACTER = "(a character with no name)"


def _names_sorted(names) -> list[str]:
    return sorted(names, key=str.casefold)


def link_gaps(
    link_rows: list[dict],
    live_characters: dict,
    role_holders: dict,
    server: dict | None = None,
    live_names: dict | None = None,
) -> dict[str, list[str]]:
    """Who is missing a link, a role, or a character, as named lists.

    `role_holders` maps the guild role's holders (from {guild}_discord) to how
    they are named. `server` is {d_id: holds the role} for linked accounts that
    are in the Discord server right now, asked of Discord; anyone absent from
    it has left. Without it, "linked but without the role" can't say which of
    the two it is, so it is one combined list read from `role_holders`.
    `live_names` names those accounts as Discord shows them now; the names on
    the link rows are frozen at !assign time.

    A character counts as having the role when any of its linked accounts
    does -- with a split, one holder is enough. "Has the role, no character in
    game" means none of the holder's linked characters is in the guild: the old
    sync_counters query matched any departed link row, so a member with one old
    and one current character was listed wrongly.
    """
    usable = usable_links(link_rows)
    linked_g_ids = {row['g_id'] for row in usable}
    linked_d_ids = {row['d_id'] for row in usable}
    accounts_in_game = {row['d_id'] for row in usable if row['g_id'] in live_characters}

    rows_by_character: dict[str, list[dict]] = {}
    for row in usable:
        if row['g_id'] in live_characters:
            rows_by_character.setdefault(row['g_id'], []).append(row)

    def holds_role(d_id):
        return server.get(d_id, False) if server is not None else d_id in role_holders

    in_server, left, without_role = [], [], []
    for g_id, rows in rows_by_character.items():
        if any(holds_role(row['d_id']) for row in rows):
            continue
        name = character_name(live_characters[g_id]) or UNNAMED_CHARACTER
        if server is None:
            without_role.append(name)
            continue
        present = [row for row in rows if row['d_id'] in server]
        if present:
            d_id = present[0]['d_id']
            account = (live_names or {}).get(d_id) or account_label(
                present[0].get('display'), present[0].get('discord')
            )
            in_server.append(f"{name}  ({account})")
        else:
            left.append(name)

    return {
        'role_no_link': _names_sorted(
            label for d_id, label in role_holders.items() if d_id not in linked_d_ids
        ),
        'game_no_link': _names_sorted(
            character_name(entry) or UNNAMED_CHARACTER
            for g_id, entry in live_characters.items() if g_id not in linked_g_ids
        ),
        'no_role_in_server': _names_sorted(in_server),
        'no_role_left': _names_sorted(left),
        'no_role': _names_sorted(without_role),
        'role_no_character': _names_sorted(
            label for d_id, label in role_holders.items()
            if d_id in linked_d_ids and d_id not in accounts_in_game
        ),
    }


LINK_GAP_SECTIONS = (
    ('role_no_link', "Has the role, no link:"),
    ('game_no_link', "In game, no link:"),
    ('no_role_in_server', "Linked, in the server without the role:"),
    ('no_role_left', "Linked, but left the Discord server:"),
    ('no_role', "Linked, but without the role:"),
    ('role_no_character', "Has the role, no character in game:"),
)


def _code_safe(text: str) -> str:
    """A Discord display name can contain a code fence, which would end the block."""
    return text.replace("```", "'''")


def format_links(
    character_conflicts: list[dict],
    account_conflicts: list[dict],
    gaps: dict | None = None,
    budget: int = CONFLICT_REPORT_BUDGET,
) -> str | None:
    """One guild's links section, or None when there is nothing to report.

    Returning None rather than a "nothing found" string is what lets the weekly
    job leave the section out while the manual command still confirms it ran:
    whether there is anything to say is a fact about the data and belongs here,
    but what silence *means* depends on who asked, so the caller decides that.

    Harmful conflicts come first and every block shares one budget, so when the
    budget truncates the report it is always the least urgent lists that
    collapse to a count.
    """
    gaps = gaps or {}
    if not character_conflicts and not account_conflicts and not any(gaps.values()):
        return None

    lines = []
    # Drawn down by each block, so the second one gets what the first left
    # rather than a second full allowance.
    remaining = budget

    if character_conflicts:
        entries = []
        for conflict in character_conflicts:
            name = conflict['name'] or conflict['g_id']
            if conflict['kind'] == CONFLICT_SPLIT:
                entry = [f"{name}  --  linked to {len(conflict['accounts'])} different accounts"]
                entry += [
                    f"    {d_id}   ({count} row{'s' if count > 1 else ''})"
                    for d_id, count in conflict['accounts']
                ]
                entry.append("    ^ each one is given the rank role; fix with !relink")
            else:
                d_id, count = conflict['accounts'][0]
                entry = [
                    f"{name}  --  {count} identical rows for {d_id}",
                    "    ^ harmless, a repeated !assign; tidy with !relink",
                ]
            entries.append(entry)

        body, omitted = _fit_entries(entries, remaining)
        lines.append("```\n" + "\n".join(body) + "\n```")
        remaining -= sum(len(line) + 1 for line in body)
        if omitted:
            lines.append(f"...and {omitted} more character(s).")

    if account_conflicts:
        entries = [
            [f"{conflict['d_id']}  --  {', '.join(conflict['characters'])}"]
            for conflict in account_conflicts
        ]
        remaining = _append_section(
            lines, entries, remaining, "account(s)",
            "One account on several live characters (may be a legitimate alt, "
            "but !mygains and !kick will pick one arbitrarily):",
        )

    for key, heading in LINK_GAP_SECTIONS:
        names = gaps.get(key)
        if names:
            remaining = _append_section(
                lines, [[_code_safe(name)] for name in names], remaining, "name(s)", heading
            )

    return "\n".join(lines)


def _append_section(lines: list, entries: list, remaining: int, noun: str, heading: str) -> int:
    """Add one budgeted block to a report; returns the budget left after it.

    When the budget is already spent the block collapses to a single count
    rather than an empty code fence.
    """
    body, omitted = _fit_entries(entries, max(remaining, 0))
    if body:
        lines.append(heading)
        lines.append("```\n" + "\n".join(body) + "\n```")
        if omitted:
            lines.append(f"...and {omitted} more {noun}.")
    else:
        lines.append(f"{heading.rstrip(':')}: {len(entries)} {noun}, not listed -- the report is full.")
    return remaining - sum(len(line) + 1 for line in body)


def plan_relink(
    existing_rows: list[dict],
    target_d_id: str,
) -> tuple[list[int], int | None, bool]:
    """Which rows to delete, which to keep, and whether to insert.

    Keeps the lowest-rowid row already on the target account rather than
    deleting everything and inserting fresh. Two reasons: the surviving row is
    the original link, so its position in the append-only table still says
    roughly when it was made; and the common case -- a character assigned twice
    to the same account -- becomes a single delete that rewrites nothing.

    Returns rowids, never positions. The `index` column looks like a key and is
    not one: assign never sets it, so it is NULL on 745 of 939 Aetherian rows,
    and both rows of the one real duplicate in the live database have
    `index = NULL`. Deleting on it would hit unrelated rows or none at all.

    The triple is resolved before anything is written so that the delete set
    cannot accidentally include a row inserted moments earlier.
    """
    target = normalize_discord_id(target_d_id)
    if target is None:
        # Without this, an unusable target matches any row whose D_ID is also
        # unusable -- the blank rows -- so the junk row would be kept as though
        # it were correct and every real link deleted with nothing replacing it.
        raise ValueError(f"Not a usable Discord id to relink to: {target_d_id!r}")

    ordered = sorted(existing_rows, key=lambda row: row['rowid'])

    keep_rowid = None
    for row in ordered:
        if normalize_discord_id(row.get('d_id')) == target:
            keep_rowid = row['rowid']
            break

    delete_rowids = [row['rowid'] for row in ordered if row['rowid'] != keep_rowid]
    return delete_rowids, keep_rowid, keep_rowid is None


def assign_block_message(
    io_guild: str,
    game_name: str,
    existing_links: list[tuple],
    target_d_id=None,
) -> str | None:
    """Why !assign should refuse, or None to let it proceed.

    Distinguishes the two cases because they call for different things from a
    moderator: re-running !assign for somebody already linked is a no-op worth
    saying plainly, while a different account on the same character is the
    conflict !relink exists to resolve.
    """
    if not existing_links:
        return None

    target = normalize_discord_id(target_d_id)
    described = [
        f"{display or 'unknown'} ({normalize_discord_id(d_id)})"
        for d_id, display in existing_links
    ]
    linked_ids = {normalize_discord_id(d_id) for d_id, _ in existing_links}

    if target is not None and linked_ids == {target}:
        return (
            f"{game_name} is already linked to that account in {io_guild}. "
            f"Nothing to do."
        )
    return (
        f"{game_name} is already linked in {io_guild} to {', '.join(described)}. "
        f"Use !relink to point it at a different account."
    )


def whois_characters(
    link_rows: list[dict],
    live_characters: dict,
    live_accounts: dict,
    role_holders: dict,
    gains: dict,
) -> list[dict]:
    """One record per character, with every account linked to it.

    Grouped by character rather than by person. Following the links
    transitively would be the truer "one person" unit, but a single shared
    account chains dozens of unrelated characters into one blob that no longer
    fits in a Discord message; each link carries `also_linked` instead, which
    gives a moderator the same cross-check in a shape they can read.

    `role_holders` maps a Discord id to True/False resolved live from the
    Discord member cache, or omits it when unknown. It is not read from
    {guild}_discord, which nothing rebuilds automatically.
    """
    usable = usable_links(link_rows)

    characters_by_account: dict[str, set] = {}
    for row in usable:
        if row['g_id'] in live_characters:
            characters_by_account.setdefault(row['d_id'], set()).add(row['g_id'])

    by_character: dict[str, list[dict]] = {}
    for row in usable:
        by_character.setdefault(row['g_id'], []).append(row)

    conflicts, _ = conflicts_from_usable(usable, live_characters)
    kinds = {conflict['g_id']: conflict['kind'] for conflict in conflicts}

    records = []
    for g_id, rows in by_character.items():
        live = live_characters.get(g_id)
        name = character_name(live)
        gp = live[1] if isinstance(live, (tuple, list)) and len(live) > 1 else None

        # A character who has left has no current name, so fall back to the last
        # one recorded against them. "Who was this?" is the whole question being
        # asked about a departed character, and a bare game id does not answer it.
        last_known = None
        if name is None:
            for row in sorted(rows, key=lambda r: r['rowid'], reverse=True):
                if row.get('g_name'):
                    last_known = row['g_name']
                    break

        links = []
        for row in sorted(rows, key=lambda r: r['rowid']):
            d_id = row['d_id']
            others = sorted(
                character_name(live_characters.get(other)) or other
                for other in characters_by_account.get(d_id, set())
                if other != g_id
            )
            links.append({
                'd_id': d_id,
                'display': live_accounts.get(d_id) or row.get('display'),
                'name_at_link': row.get('g_name'),
                'stale_name': bool(name and row.get('g_name') and row['g_name'] != name),
                'in_discord': role_holders.get(d_id),
                'also_linked': others,
            })

        records.append({
            'g_id': g_id,
            'name': name,
            'last_known_name': last_known,
            'gp': gp,
            'in_game': g_id in live_characters,
            'gains': gains.get(g_id, []),
            'links': links,
            'kind': kinds.get(g_id),
        })

    records.sort(key=lambda r: (not r['in_game'], (r['name'] or r['g_id']).lower()))
    return records


def whois_unlinked(
    matched_characters: dict,
    matched_accounts: dict,
    linked_g_ids: set,
    linked_d_ids: set,
) -> tuple[list, list]:
    """Matches that have no link row at all, which is itself the answer.

    A character in the guild that was never assigned, or a role holder with no
    in-game name attached, is the most common thing a moderator is actually
    asking about. Reporting nothing for them would make the command look broken
    on exactly the cases it exists to explain.
    """
    characters = sorted(
        (character_name(entry) or g_id, g_id)
        for g_id, entry in matched_characters.items()
        if g_id not in linked_g_ids
    )
    accounts = sorted(
        (display or d_id, d_id)
        for d_id, display in matched_accounts.items()
        if d_id not in linked_d_ids
    )
    return characters, accounts


def format_whois(
    io_guild: str,
    characters: list[dict],
    unlinked_characters: list,
    unlinked_accounts: list,
    gain_weeks: int = WHOIS_GAIN_WEEKS,
) -> str | None:
    """One guild's whois answer, or None when nothing in it matched."""
    if not characters and not unlinked_characters and not unlinked_accounts:
        return None

    lines = [f"**{io_guild}**"]
    block = []

    for record in characters:
        if record['in_game']:
            name = record['name'] or record['g_id']
        else:
            last = record.get('last_known_name')
            name = f"{last} (last known name)" if last else record['g_id']
        status = "in game" if record['in_game'] else "NOT in the guild in game"
        if record['gp'] is not None:
            status += f", {record['gp']:,} GP"
        block.append(f"{name}  ({status})")
        block.append(f"    game id  {record['g_id']}")

        if record['gains']:
            shown = record['gains'][-gain_weeks:]
            # Counted from what is actually printed, not from gain_weeks: weeks
            # with no recorded figure are dropped, and labelling one value as
            # "last 4 wks" reads as four weeks of that number.
            recent = ", ".join(str(value) for value in shown)
            block.append(f"    last {len(shown)} wk{'s' if len(shown) != 1 else ''}  {recent}")

        for link in record['links']:
            if link['in_discord'] is True:
                where = "has the role"
            elif link['in_discord'] is False:
                where = "NOT in the server / no role"
            else:
                where = "role unknown"
            block.append(f"    discord  {link['display']} ({link['d_id']}) -- {where}")
            if link['stale_name']:
                block.append(f"        linked as '{link['name_at_link']}' -- renamed since")
            if link['also_linked']:
                block.append(f"        also linked to: {', '.join(link['also_linked'])}")

        if record['kind'] == CONFLICT_SPLIT:
            block.append("    !! several accounts on this character -- see !conflicts")
        elif record['kind'] == CONFLICT_DUPLICATE:
            block.append("    !! duplicate rows for the same account -- see !conflicts")
        block.append("")

    for name, g_id in unlinked_characters:
        block.append(f"{name}  (in game, no !assign link)")
        block.append(f"    game id  {g_id}")
        block.append("")

    for display, d_id in unlinked_accounts:
        block.append(f"{display}  ({d_id})  (has the role, no in-game name linked)")
        block.append("")

    lines.append("```\n" + "\n".join(block).rstrip() + "\n```")
    return "\n".join(lines)


def format_whois_too_many(term: str, names: list, limit: int = WHOIS_MAX_CHARACTERS) -> str:
    """Names only, when a term matched too many characters to expand."""
    shown = ", ".join(sorted(names)[:40])
    return (
        f"'{term}' matches {len(names)} characters, more than the {limit} this can "
        f"show in full. Narrow the search.\n```\n{shown}\n```"
    )


def resolve_relink_target(
    term: str,
    live_characters: dict,
    historical_names: dict,
) -> tuple[tuple | None, str | None]:
    """Find the one live character a relink term means, or explain why not.

    `live_characters` is keyed (guild, g_id) so a term can be resolved without
    the moderator naming a guild. `historical_names` maps a lowercased former
    name to the (guild, g_id) pairs that once used it.

    Tried in order: exact game id, current in-game name, then a former name.
    The former-name step is last and is the one that can be ambiguous -- 91
    names appear in both guilds' history -- so anything matching more than one
    live character returns a refusal listing them. It never picks one.
    """
    needle = term.strip()
    if not needle:
        return None, "Give a character name or game id to relink."

    exact = [key for key in live_characters if key[1] == needle]
    if len(exact) == 1:
        return exact[0], None

    lowered = needle.lower()
    by_name = [
        key for key, entry in live_characters.items()
        if (character_name(entry) or '').lower() == lowered
    ]
    if len(by_name) == 1:
        return by_name[0], None
    if len(by_name) > 1:
        return None, _ambiguous_relink(needle, by_name, live_characters)

    historical = [key for key in historical_names.get(lowered, []) if key in live_characters]
    unique = sorted(set(historical))
    if len(unique) == 1:
        return unique[0], None
    if len(unique) > 1:
        return None, _ambiguous_relink(needle, unique, live_characters)

    return None, (
        f"No character called '{needle}' is currently in either guild in game. "
        f"Check the spelling, or run !members_game first if they only just joined."
    )


def _ambiguous_relink(term: str, keys: list, live_characters: dict) -> str:
    described = "\n".join(
        f"    {guild}  {character_name(live_characters.get((guild, g_id))) or ''}  {g_id}"
        for guild, g_id in keys
    )
    # Only the game id is offered: !relink takes no guild argument, and telling
    # a moderator to name one sends them into a mis-parse where the guild name
    # binds to the character slot.
    return (
        f"'{term}' matches more than one live character. Re-run with the game id "
        f"of the one you mean:\n```\n{described}\n```"
    )


def format_relink_result(
    io_guild: str,
    character_name_now: str,
    g_id: str,
    removed_rows: list[dict],
    kept_row: dict | None,
    inserted: dict | None,
    backup_name: str | None = None,
    warning: str | None = None,
) -> str:
    """What relink did, printing every removed row in full.

    After the commit this message is the only readable copy of those rows, so
    it prints all five columns rather than a count. The backup named alongside
    is the recoverable copy.
    """
    lines = [f"**{io_guild} -- relinked {character_name_now}** (`{g_id}`)"]

    if removed_rows:
        block = "\n".join(
            f"rowid {row['rowid']}   {row.get('discord') or '?'}   {row.get('d_id')}   "
            f"{row.get('display') or '?'}   {row.get('g_name') or '?'}"
            for row in removed_rows
        )
        lines.append(f"Removed {len(removed_rows)} row(s):")
        lines.append(f"```\n{block}\n```")
    else:
        lines.append("Removed nothing.")

    if inserted:
        lines.append(
            f"Linked to **{inserted.get('display')}** (`{inserted.get('d_id')}`)."
        )
    elif kept_row is not None:
        lines.append(f"Kept the existing row (rowid {kept_row['rowid']}) -- it was already correct.")

    if warning:
        lines.append(warning)
    if backup_name:
        lines.append(f"Backup taken first: `{backup_name}`")
    return "\n".join(lines)


def relink_warning(io_guild: str, display: str, other_characters: list) -> str | None:
    """Flag an account that will now be on more than one live character."""
    if not other_characters:
        return None
    return (
        f"Note: {display} is also linked to {', '.join(sorted(other_characters))} "
        f"in {io_guild}. That may be a legitimate alt, but !mygains and !kick "
        f"will pick one of them arbitrarily."
    )


# ---------------------------------------------------------------------------
# Invites -- following an !invite until the invitee turns up in the roster.
#
# Nothing the game exposes says which account accepted an invite: the invite
# response is only {"result": "true"}, other players' account data is
# unreadable, and the guild node records no invites or joins. The one signal is
# a new account id appearing in the roster, so everything below is about
# deciding, from that alone, which invite an arrival belongs to -- and refusing
# to decide when it can't be sure.
# ---------------------------------------------------------------------------

INVITE_PENDING = 'pending'
INVITE_LINKED = 'linked'
INVITE_DONE = 'done'
INVITE_EXPIRED = 'expired'
INVITE_SUPERSEDED = 'superseded'
INVITE_CANCELLED = 'cancelled'
INVITE_CONFLICT = 'conflict'
INVITE_REPORTED = 'reported'
INVITE_NEEDS_ATTENTION = 'needs_attention'

# Still open: a re-invite merges into these, and they can link.
INVITE_OPEN_STATUSES = (INVITE_PENDING, INVITE_EXPIRED)
# Everything the matcher considers. Superseded and cancelled invites still
# exist in game -- the bot can't withdraw one -- so their invitee can still
# accept. They're here so that person is recognised and reported, never linked.
INVITE_MATCHABLE_STATUSES = (INVITE_PENDING, INVITE_EXPIRED, INVITE_SUPERSEDED, INVITE_CANCELLED)

# Active polling stops here and the mod channel is told.
INVITE_TRACK_SECONDS = 24 * 3600
# How long an unaccepted or superseded invite keeps counting as outstanding.
# Without it, someone accepting an old or stray invite after the watch ended
# would be matched by elimination to whoever's invite is pending at the time.
INVITE_MEMORY_SECONDS = 7 * 24 * 3600

# (age below which this row applies, poll every N seconds), keyed on the age
# of the newest pending invite in the guild -- invitees usually accept within
# minutes, so it starts fast and backs off, and a fresh invite speeds the
# whole guild back up. One roster read covers every invite in that guild.
INVITE_POLL_SCHEDULE = (
    (2 * 60, 10),
    (10 * 60, 30),
    (60 * 60, 120),
    (INVITE_TRACK_SECONDS, 600),
)

# Firebase id tokens last an hour; refresh this long before they expire.
TOKEN_REFRESH_MARGIN = 300

MATCH_BY_NAME = 'name'
MATCH_BY_HISTORY = 'history'
MATCH_BY_ELIMINATION = 'elimination'

ACTION_LINK = 'link'
ACTION_CONFLICT = 'conflict'
ACTION_REPORT_SUPERSEDED = 'report_superseded'
ACTION_REPORT_CANCELLED = 'report_cancelled'
ACTION_REPORT_NO_MEMBER = 'report_no_member'

# Sign-in failures that retrying will never fix. Retrying them every few
# minutes from the poll would only accumulate failed logins on the account
# !kick and the weekly export also depend on.
PERMANENT_SIGNIN_ERRORS = (
    'INVALID_PASSWORD',
    'INVALID_LOGIN_CREDENTIALS',
    'EMAIL_NOT_FOUND',
    'USER_DISABLED',
    'INVALID_EMAIL',
)


def name_key(name) -> str:
    """The form names are compared in. Character names are unique game-wide,
    so an exact match on this is certain."""
    return str(name or '').strip().casefold()


def invite_age(now: float, sent_at: float) -> float:
    """Seconds since sent_at, never negative. The Pi has no clock battery, so a
    boot before NTP syncs can briefly put "now" behind a stored time."""
    return max(0.0, now - sent_at)


def invite_poll_interval(age: float) -> int | None:
    for limit, interval in INVITE_POLL_SCHEDULE:
        if age < limit:
            return interval
    return None


def should_poll_guild(now: float, newest_sent_at: float, last_polled_at: float | None) -> bool:
    """Whether a guild's roster is due a read on this tick."""
    interval = invite_poll_interval(invite_age(now, newest_sent_at))
    if interval is None:
        return False
    if last_polled_at is None or now < last_polled_at:
        return True
    return now - last_polled_at >= interval


def token_is_fresh(now: float, expires_at: float | None, margin: int = TOKEN_REFRESH_MARGIN) -> bool:
    return expires_at is not None and now < expires_at - margin


def classify_signin_error(message: str | None) -> str:
    """'permanent' for a credentials problem, 'transient' for anything else.

    Firebase error messages look like "INVALID_PASSWORD" or
    "TOO_MANY_ATTEMPTS_TRY_LATER : Access to this account has been ...".
    """
    code = str(message or '').split(':')[0].strip()
    return 'permanent' if code in PERMANENT_SIGNIN_ERRORS else 'transient'


def parse_action_result(payload) -> str | None:
    """The 'result' field of a cloud-function reply, or None if it has none.

    invite and kick used to index data["result"] directly, so an error payload
    -- an expired token, say -- surfaced as a KeyError instead of a failure.
    """
    if isinstance(payload, dict) and payload.get('result') is not None:
        return str(payload['result'])
    return None


def action_succeeded(result_value: str | None) -> bool:
    return result_value is not None and result_value.lower() == 'true'


KICK_DONE = 'done'
KICK_REFUSED = 'refused'
KICK_UNKNOWN = 'unknown'


def kick_outcome(status_code: int, payload) -> str:
    """What the game's reply to a kick says happened.

    Refused only when the game said so: a "result" that isn't true, or a
    client error (a rejected token, a bad request), which is answered before
    anything is done. A server error or a reply with no readable result may
    follow a kick that went through.
    """
    result = parse_action_result(payload)
    if action_succeeded(result):
        return KICK_DONE
    if result is not None or 400 <= status_code < 500:
        return KICK_REFUSED
    return KICK_UNKNOWN


def parse_optional_id(value) -> int | None:
    """A Discord id from the environment, or None when unset or malformed.

    Optional on purpose: the existing int(os.environ.get(...)) pattern raises at
    import when a variable is missing, so deploying new code before editing the
    Pi's .env would stop the bot starting at all.
    """
    text = str(value).strip() if value is not None else ''
    return int(text) if text.isdigit() else None


_SECRET_PARAM_RE = re.compile(r'((?:auth|key|access_token|idToken|refreshToken)=)[^&\s\'"]+')
_BEARER_RE = re.compile(r'(Bearer\s+)\S+')


def redact_secrets(text) -> str:
    """Remove tokens and keys from text bound for a log or a Discord channel.

    The roster read passes its token as ?auth=, and requests includes the full
    URL in its exception messages -- so an unredacted connection error would
    post the guild leader's login token, which can invite and kick.
    """
    text = _SECRET_PARAM_RE.sub(r'\1<redacted>', str(text))
    return _BEARER_RE.sub(r'\1<redacted>', text)


def plan_invite_record(existing: list[dict], name: str, d_id, baseline) -> dict:
    """How a new !invite lands among a guild's open invites.

    There is at most one open invite per Discord account, so a second !invite
    for the same member never leaves two waiting:

    - same name (a rejected invite being re-sent, or a wrong @member being
      corrected) merges into the existing row, and the new member wins;
    - a different name for the same member (a typo corrected, or another of
      their characters) supersedes the old row. A superseded invite can never
      link anyone, because its name may belong to a stranger -- a typo can hit
      a real player, who then has a genuine invite from the guild.

    Baselines are intersected and the earliest first_sent_at kept, so a
    re-invite can't hide an invitee who already arrived under the old one.
    `existing` must hold only this guild's open invites.
    """
    key = name_key(name)
    target = normalize_discord_id(d_id)

    same_name = sorted(
        (inv for inv in existing if inv['name_key'] == key),
        key=lambda inv: (inv['sent_at'], inv['id']),
    )
    merge_into = same_name[-1] if same_name else None
    supersede = [inv for inv in same_name[:-1]]
    if target is not None:
        supersede += [
            inv for inv in existing
            if inv['name_key'] != key and normalize_discord_id(inv.get('d_id')) == target
        ]

    related = ([merge_into] if merge_into else []) + supersede
    merged = set(baseline)
    for inv in related:
        merged &= set(inv['baseline'])

    return {
        'merge_into': merge_into,
        'supersede': supersede,
        'baseline': merged,
        'first_sent_at': min((inv['first_sent_at'] for inv in related), default=None),
    }


def _invite_arrivals(invite: dict, roster: dict, claims: dict) -> set:
    """Characters in the roster that could be this invite's invitee.

    Anyone in the baseline was already in the guild when it was sent. A
    character another invite matched at or after this one was sent is taken --
    that claim is what stops a returning member, matched to one invite without
    any new row being written, from then being handed to a second invite.
    """
    baseline = set(invite['baseline'])
    first = invite['first_sent_at']
    return {
        g_id for g_id in roster
        if g_id not in baseline and not (g_id in claims and claims[g_id] >= first)
    }


def match_invites(
    invites: list[dict],
    roster: dict,
    link_rows: list[dict],
    claims: dict,
    roster_fetched_at: float,
) -> dict:
    """Decide which arrivals belong to which invites, for one guild.

    `invites` are this guild's invites in INVITE_MATCHABLE_STATUSES within
    INVITE_MEMORY_SECONDS; `roster` maps game id to displayed name; `claims`
    maps a game id to when an invite matched it. Re-run in full on every poll.

    In order:
      1. name -- an arrival displaying the invited name. Certain for an open
         invite; for a superseded or cancelled one, reported instead.
      2. Discord history -- exactly one arrival already has a link row for the
         invite's account (a returning member, or a mod who !assign-ed by
         hand), and no other open invite has a claim on it.
      3. elimination -- one invite outstanding in the whole guild, one
         arrival, and that arrival has no usable link rows, so linking it can
         only ever insert. Expired and superseded invites count as outstanding;
         cancelled ones don't, because !uninvite is a moderator saying the
         person isn't coming, and it is how a stale invite is cleared.
      4. anything else is returned unmatched, for a moderator.

    Invites recorded after the roster was read are skipped: their baseline is
    newer than the data, so it would make earlier members look like arrivals.
    """
    history: dict[str, set] = {}
    for row in usable_links(link_rows):
        history.setdefault(row['g_id'], set()).add(row['d_id'])

    # An invite that already matched someone is finished, even if it was later
    # cancelled -- its character is claimed, and it is not still waiting.
    active = [
        inv for inv in invites
        if inv['status'] in INVITE_MATCHABLE_STATUSES
        and not inv.get('matched_g_id')
        and inv['baseline_at'] <= roster_fetched_at
    ]
    # Open invites first, so a name that is also on an older superseded or
    # cancelled invite goes to the live one.
    active.sort(key=lambda inv: (
        inv['status'] not in INVITE_OPEN_STATUSES, inv['sent_at'], inv['id'],
    ))
    arrivals = {inv['id']: _invite_arrivals(inv, roster, claims) for inv in active}

    actions: list[dict] = []
    matched: set = set()
    used: set = set()

    def settle(inv, g_id, kind, method):
        actions.append({
            'invite': inv, 'g_id': g_id, 'name': roster[g_id], 'kind': kind, 'method': method,
            'other_accounts': sorted(history.get(g_id, set()) - {normalize_discord_id(inv.get('d_id'))}),
        })
        matched.add(inv['id'])
        used.add(g_id)

    for inv in active:
        hits = [g for g in arrivals[inv['id']] - used if name_key(roster[g]) == inv['name_key']]
        if len(hits) != 1:
            continue
        g_id = hits[0]
        target = normalize_discord_id(inv.get('d_id'))
        rivals = [
            other for other in active
            if other['id'] != inv['id'] and other['status'] in INVITE_OPEN_STATUSES
            and normalize_discord_id(other.get('d_id')) not in (None, target)
            and normalize_discord_id(other.get('d_id')) in history.get(g_id, set())
        ]
        if inv['status'] == INVITE_SUPERSEDED:
            kind = ACTION_REPORT_SUPERSEDED
        elif inv['status'] == INVITE_CANCELLED:
            kind = ACTION_REPORT_CANCELLED
        elif rivals:
            kind = ACTION_CONFLICT
        elif target is None:
            kind = ACTION_REPORT_NO_MEMBER
        else:
            kind = ACTION_LINK
        settle(inv, g_id, kind, MATCH_BY_NAME)

    def history_arrivals(inv):
        # Claims deliberately don't apply here. An arrival already linked to
        # this invite's own account is its invitee, even if another invite
        # reported it first -- that is how a moderator's !assign after a
        # reported match (the same person under another character name) lets
        # the invite finish instead of expiring as "not accepted".
        target = normalize_discord_id(inv.get('d_id'))
        baseline = set(inv['baseline'])
        return {g for g in roster if g not in baseline and target in history.get(g, set())}

    for inv in active:
        if inv['id'] in matched or inv['status'] not in INVITE_OPEN_STATUSES:
            continue
        target = normalize_discord_id(inv.get('d_id'))
        if target is None:
            continue
        candidates = sorted(history_arrivals(inv) - used)
        if len(candidates) != 1:
            continue
        g_id = candidates[0]
        contested = any(
            other['id'] != inv['id'] and other['id'] not in matched
            and other['status'] in INVITE_OPEN_STATUSES
            and normalize_discord_id(other.get('d_id')) not in (None, target)
            and g_id in history_arrivals(other)
            for other in active
        )
        if not contested:
            settle(inv, g_id, ACTION_LINK, MATCH_BY_HISTORY)

    outstanding = [
        inv for inv in active if inv['id'] not in matched and inv['status'] != INVITE_CANCELLED
    ]
    if len(outstanding) == 1:
        inv = outstanding[0]
        candidates = arrivals[inv['id']] - used
        if (
            inv['status'] == INVITE_PENDING
            and normalize_discord_id(inv.get('d_id')) is not None
            and len(candidates) == 1
        ):
            g_id = next(iter(candidates))
            if not history.get(g_id):
                settle(inv, g_id, ACTION_LINK, MATCH_BY_ELIMINATION)

    unmatched: dict[str, dict] = {}
    for inv in active:
        if inv['id'] in matched:
            continue
        for g_id in sorted(arrivals[inv['id']] - used):
            entry = unmatched.setdefault(g_id, {
                'g_id': g_id,
                'name': roster[g_id],
                'invites': [],
                'linked_to': sorted(history.get(g_id, set())),
            })
            entry['invites'].append(inv)

    return {'actions': actions, 'unmatched': list(unmatched.values())}


def plan_invite_link(existing_rows: list[dict], target_d_id) -> tuple[str, list]:
    """How to link a character to an invite's account without deleting anything.

    Returns ('conflict', [other accounts]) when a usable row points at a
    different account -- a rejoin under a new Discord account, or a mod who
    linked it elsewhere; a moderator settles that with !relink. ('keep', [])
    when a row already points at the target; ('insert', []) otherwise.

    Unlike plan_relink this never plans a delete. plan_relink also removes
    duplicate rows for the *same* account, so treating "would delete" as
    "conflict" would flag every returning member who once had !assign run twice
    -- four characters in the live data today.
    """
    target = normalize_discord_id(target_d_id)
    if target is None:
        raise ValueError(f"Not a usable Discord id to link to: {target_d_id!r}")
    accounts = {
        normalize_discord_id(row.get('d_id')) for row in existing_rows
    } - {None}
    others = sorted(accounts - {target})
    if others:
        return 'conflict', others
    if target in accounts:
        return 'keep', []
    return 'insert', []


def roster_changed(rows: list[dict], current_pairs) -> bool:
    """Whether membership or any displayed name differs from what is stored.

    GP deliberately isn't compared: it ticks up constantly, so comparing it
    would rewrite {guild}_game on nearly every poll to store the same people.
    """
    return {(row['G_ID'], row['G_NAME']) for row in rows} != {tuple(pair) for pair in current_pairs}


def validate_roster_rows(rows: list[dict], current_count: int) -> str | None:
    """Why a freshly read roster must not be written to {guild}_game, or None.

    A NULL game id must never reach {guild}_GP: it is what the tables are
    keyed on, and the old `NOT IN` insert matched nothing once one was there. And a
    roster that has suddenly lost half its members is far likelier to be a
    partial read than a mass exodus.
    """
    if not rows:
        return "the roster came back empty"
    for row in rows:
        g_id, g_name, gp = row.get('G_ID'), row.get('G_NAME'), row.get('GP')
        if not isinstance(g_id, str) or not g_id.strip():
            return "a member has no game id"
        if not isinstance(g_name, str) or not g_name.strip():
            return "a member has no name"
        if isinstance(gp, bool) or not isinstance(gp, int):
            return "a member's GP is not a whole number"
    if current_count and len(rows) * 2 < current_count:
        return f"the roster shrank from {current_count} to {len(rows)} members"
    return None


def discord_roster_rows(members) -> list[dict]:
    """{guild}_discord rows for the guild role's members, in the shape
    !members_discord has always written."""
    return [
        {
            'Discord': f"{member.name}#{member.discriminator}",
            'D_ID': int(member.id),
            'Display': member.display_name,
        }
        for member in members
    ]


def validate_discord_rows(rows: list[dict], current_count: int) -> str | None:
    """Why a freshly read role list must not replace {guild}_discord, or None.

    An empty or halved list is far likelier to be a cold member cache than an
    exodus, and writing it would list everyone as linked but without the role
    and tell every member !mygains has nothing for them.
    """
    if not rows:
        return "nobody holds the role"
    if any(normalize_discord_id(row.get('D_ID')) is None for row in rows):
        return "a member has no Discord id"
    if current_count and len(rows) * 2 < current_count:
        return f"the role list shrank from {current_count} to {len(rows)} members"
    return None


# :name: is the server's custom emoji of that name (fill_emojis); one the
# server doesn't have stays as plain text.
WELCOME_TEXT = (
    "{member} Welcome to the guild! :ye:\n"
    "Our guild's home world is Skull 1, so please switch to it and set it as a favorite!\n"
    "GP is counted each Saturday, which means your in-game counter does not represent "
    "your actual GP earned. Please read {welcome_channel} for more information.\n"
    "If you are a Pretherian and you want to be eligible to be promoted to Aetherians "
    "later on, pick up the role here: {roles_channel} :maestro:\n"
    "\n"
    "If you want to ask any questions or join discussions, don't hesitate to do so. "
    "Let's grow strong together! :Aetherians:"
)

# One entry per guild so they can diverge later without a code change; the
# same text for both today.
WELCOME_MESSAGES = {guild: WELCOME_TEXT for guild in GUILD_NAMES}


EMOJI_NAME_RE = re.compile(r':([A-Za-z0-9_]{2,32}):')


def fill_emojis(text: str, emojis: dict[str, str]) -> str:
    """text with each :name: replaced by emojis[name] (a custom emoji's
    <:name:id> form); names not in emojis are left as they are."""
    return EMOJI_NAME_RE.sub(lambda match: emojis.get(match.group(1), match.group(0)), text)


def format_welcome(
    io_guild: str, d_id, welcome_channel_id: int, roles_channel_id: int, emojis: dict[str, str] | None = None,
) -> str:
    """The welcome for a new member of io_guild.

    Filled with str.replace rather than str.format, so a literal brace anyone
    adds to the text later can't turn every welcome into a KeyError.
    """
    return (
        fill_emojis(WELCOME_MESSAGES[io_guild], emojis or {})
        .replace('{member}', f'<@{d_id}>')
        .replace('{welcome_channel}', f'<#{welcome_channel_id}>')
        .replace('{roles_channel}', f'<#{roles_channel_id}>')
    )


def gained_guild_role(before_roles: list[str], after_roles: list[str]) -> bool:
    """Whether a member update gave them a guild role they didn't have."""
    return any(name in GUILD_NAMES for name in set(after_roles) - set(before_roles))


def suggest_assign_command(io_guild: str, d_id, name: str) -> str:
    """A ready-to-paste !assign, with the numeric id rather than a mention so
    pasting it pings nobody."""
    return f"!assign {io_guild} {normalize_discord_id(d_id) or '<discord id>'} {name}"


def _invitee(invite: dict) -> str:
    d_id = normalize_discord_id(invite.get('d_id'))
    return f"<@{d_id}>" if d_id else "no Discord member given"


def format_invite_ack(
    io_guild: str,
    name: str,
    member_label: str | None,
    record: dict,
    send_confirmed: bool,
    member_has_role: bool,
    warnings: list[str] = (),
) -> str:
    """The reply to !invite, stating exactly what happened to earlier invites."""
    lines = []
    if send_confirmed:
        lines.append(f"Invite sent to **{name}** for {io_guild}.")
    else:
        lines.append(
            f"The invite to **{name}** may or may not have gone through -- the game "
            f"didn't answer in time. I'm watching for them anyway; if they don't get "
            f"it, run the same !invite again."
        )
    if member_label:
        lines.append(f"When they join I'll link them to {member_label}.")
        if member_has_role:
            lines.append(f"They already have the {io_guild} role, so no welcome will be posted.")
    else:
        lines.append(
            "No Discord member was given, so when they join I'll report it with a "
            "ready !assign instead of linking them."
        )
    if record.get('outcome') == 'merged':
        lines.append("This replaces the earlier invite with the same name and restarts the 24 h watch.")
        if record.get('previous_d_id') != normalize_discord_id(record.get('d_id')):
            before = record.get('previous_d_id')
            lines.append(
                f"It now belongs to {member_label or 'no Discord member'}"
                + (f" (was <@{before}>)." if before else ".")
            )
    for old in record.get('superseded', ()):
        lines.append(
            f"Your earlier invite to **{old}** for the same member is replaced. If "
            f"'{old}' still accepts it, I'll report them rather than link them."
        )
    lines.extend(warnings)
    return "\n".join(lines)


def format_invite_linked(
    io_guild: str,
    invite: dict,
    character: str,
    g_id: str,
    method: str,
    role_added: bool,
    former_removed: bool,
    welcome_note: str | None,
) -> str:
    """Mod-channel note that an invite was completed."""
    lines = [f"**{io_guild}** -- {_invitee(invite)} joined as **{character}** (`{g_id}`)."]
    if method == MATCH_BY_ELIMINATION:
        lines.append(
            f"Matched by elimination: the invite was for '{invite['invited_name']}' and "
            f"nobody else was expected. If that's the wrong person, !relink fixes it."
        )
    elif method == MATCH_BY_HISTORY:
        lines.append("Matched through an existing link to that Discord account.")
    elif name_key(character) != invite['name_key']:
        lines.append(f"(Invited as '{invite['invited_name']}'.)")
    if role_added:
        lines.append(f"Gave them the {io_guild} role" + (" and removed 'Former Aetherian'." if former_removed else "."))
    else:
        lines.append(
            f"The {io_guild} role was already present -- welcome may not have been sent."
            + (" Removed 'Former Aetherian'." if former_removed else "")
        )
    if welcome_note:
        lines.append(welcome_note)
    return "\n".join(lines)


def format_invite_conflict(io_guild: str, invite: dict, character: str, g_id: str, others: list) -> str:
    """A match that can't be linked without removing someone else's link."""
    accounts = ", ".join(f"<@{d_id}>" for d_id in others)
    return (
        f"**{io_guild}** -- **{character}** (`{g_id}`) joined for the invite to "
        f"{_invitee(invite)}, but is already linked to {accounts}. Nothing was changed. "
        f"If this is a rejoin under a new Discord account, run "
        f"`!relink {g_id} {normalize_discord_id(invite.get('d_id')) or '<discord id>'}`, "
        f"then give them the {io_guild} role and welcome them by hand -- I won't finish "
        f"this one myself."
    )


def format_invite_superseded(io_guild: str, invite: dict, character: str, g_id: str) -> str:
    return (
        f"**{io_guild}** -- **{character}** (`{g_id}`) joined: the name from the invite "
        f"you replaced for {_invitee(invite)}. Not linked. If that is the same person, "
        f"`{suggest_assign_command(io_guild, invite.get('d_id'), character)}`; otherwise "
        f"they aren't who you meant to invite."
    )


def format_invite_cancelled_arrival(io_guild: str, invite: dict, character: str, g_id: str) -> str:
    return (
        f"**{io_guild}** -- **{character}** (`{g_id}`) joined for the invite to "
        f"'{invite['invited_name']}' that was cancelled with !uninvite. Not linked. If "
        f"they should be, `{suggest_assign_command(io_guild, invite.get('d_id'), character)}`."
    )


def format_invite_unlinkable(io_guild: str, invite: dict, character: str, g_id: str) -> str:
    """A certain match on an invite that has no Discord member to link to."""
    return (
        f"**{io_guild}** -- **{character}** (`{g_id}`) joined for the invite to "
        f"'{invite['invited_name']}'. No Discord member was given, so they aren't linked: "
        f"`{suggest_assign_command(io_guild, None, character)}`"
    )


def format_unmatched_arrival(io_guild: str, arrival: dict) -> str:
    """An arrival the bot couldn't attribute to one invite."""
    lines = [
        f"**{io_guild}** -- **{arrival['name']}** (`{arrival['g_id']}`) joined and I "
        f"couldn't tell which invite it belongs to."
    ]
    if arrival['linked_to']:
        lines.append("Already linked to " + ", ".join(f"<@{d}>" for d in arrival['linked_to']) + ".")
    if arrival['invites']:
        lines.append("Outstanding invites:")
        lines += [
            f"  - '{inv['invited_name']}' for {_invitee(inv)} ({inv['status']}): "
            f"`{suggest_assign_command(io_guild, inv.get('d_id'), arrival['name'])}`"
            for inv in arrival['invites']
        ]
    return "\n".join(lines)


def format_invite_expired(io_guild: str, invite: dict) -> str:
    return (
        f"**{io_guild}** -- the invite to '{invite['invited_name']}' for {_invitee(invite)} "
        f"wasn't accepted within 24 h, so I've stopped watching for it. If they're not "
        f"coming, `!uninvite {io_guild} {invite['invited_name']}` -- until then it keeps "
        f"automatic matching cautious for a week. A late join shows up in the weekly "
        f"unlinked list."
    )


def format_invite_needs_attention(io_guild: str, invite: dict, character: str | None, reason: str) -> str:
    who = f"**{character}** for {_invitee(invite)}" if character else _invitee(invite)
    return (
        f"**{io_guild}** -- linked {who}, but couldn't finish: {reason}. The link row is in "
        f"place; the role and welcome need doing by hand."
    )


def format_invite_cancelled_midway(io_guild: str, invite: dict, character: str | None) -> str:
    """!uninvite landed after the role was given but before the welcome."""
    return (
        f"**{io_guild}** -- the invite for {_invitee(invite)} was cancelled while I was "
        f"linking **{character}**. No welcome was posted, but the {io_guild} role had "
        f"already been given -- remove it by hand if this was the wrong person."
    )


def format_invite_member_gone(io_guild: str, invite: dict, character: str) -> str:
    return (
        f"**{io_guild}** -- linked **{character}** to {_invitee(invite)}, but they aren't "
        f"in the Discord server, so no role or welcome."
    )


INVITES_LIST_LIMIT = 15


def format_invites_list(invites: list[dict], now: float, limit: int = INVITES_LIST_LIMIT) -> str:
    """!invites -- what's being watched for, newest first, capped to fit a message."""
    if not invites:
        return "No open invites."
    ordered = sorted(invites, key=lambda i: -i['sent_at'])
    lines = []
    if len(ordered) > limit:
        lines.append(f"(newest {limit} of {len(ordered)})")
    for inv in ordered[:limit]:
        age = invite_age(now, inv['sent_at'])
        when = f"{int(age // 3600)} h" if age >= 3600 else f"{int(age // 60)} min"
        extra = "" if inv.get('send_confirmed', 1) else ", send unconfirmed"
        lines.append(
            f"{inv['guild']}  '{inv['invited_name']}' for {_invitee(inv)}  -- "
            f"{inv['status']}, {when} ago{extra}"
        )
    return "\n".join(lines)


def format_uninvite(io_guild: str, invite: dict) -> str:
    if invite['status'] in (INVITE_LINKED, INVITE_NEEDS_ATTENTION):
        return (
            f"Cancelled the invite to '{invite['invited_name']}' -- no role or welcome will "
            f"be sent. It was already linked to **{invite.get('matched_name')}** "
            f"(`{invite.get('matched_g_id')}`); that link row is still there. If it's wrong, "
            f"`!relink` fixes it."
        )
    return (
        f"Stopped watching for '{invite['invited_name']}' in {io_guild}. The invite itself "
        f"still stands in game -- if they accept it anyway, I'll report it rather than link them."
    )


# ---------------------------------------------------------------------------
# Extracted from LedBotCode.py
# ---------------------------------------------------------------------------

def compute_remaining_to_rankup(gp: int, roles: list[int]) -> int | str:
    """GP still needed to reach the next rank, or "You have the final rank".

    Replaces a fragile original implementation (a descending, out-of-natural-
    order threshold list plus negative-index wraparound) that had two
    boundary bugs: GP below the lowest threshold silently returned 0 instead
    of the real gap to the first rank, and GP exactly equal to the top
    threshold returned 0 (implying "0 more needed") instead of the "final
    rank" message -- only GP *strictly above* the top threshold triggered it.
    """
    sorted_roles = sorted(roles)
    if gp >= sorted_roles[-1]:
        return "You have the final rank"
    for threshold in sorted_roles:
        if gp < threshold:
            return threshold - gp
    return "You have the final rank"  # unreachable given the check above; kept for safety


def filter_personal_gains(df: pd.DataFrame, g_id) -> pd.DataFrame:
    """Rows for a single G_ID, with the G_ID column dropped."""
    filtered = df[df['G_ID'] == g_id]
    return filtered.drop('G_ID', axis=1)


def pick_linked_character(rows: list[tuple]) -> tuple[str, str | None] | None:
    """Which of an account's link rows !kick and !mygains act on, as (g_id, name).

    `rows` are (g_id, g_name, in the guild in game) oldest first. Most link
    rows are history, so the first one can be a character that left long ago:
    the first still in the guild wins, falling back to the oldest usable row.
    """
    usable = [
        (normalize_game_id(g_id), g_name, in_game)
        for g_id, g_name, in_game in rows
        if normalize_game_id(g_id) is not None
    ]
    if not usable:
        return None
    g_id, g_name, _ = next((row for row in usable if row[2]), usable[0])
    return g_id, g_name


def unique_by_id(items: list) -> list:
    """items with repeats of the same .id dropped, order kept."""
    seen = set()
    unique = []
    for item in items:
        if item.id not in seen:
            seen.add(item.id)
            unique.append(item)
    return unique


def assign_error_message(error: Exception) -> str:
    """Message for !assign's local error handler."""
    if isinstance(error, commands.MissingRequiredArgument):
        return "Missing required argument. Please provide all the necessary parameters."
    elif isinstance(error, commands.CommandInvokeError):
        return f"An error occurred while processing the command: {error.original}"
    elif isinstance(error, commands.UserNotFound):
        return "User not found."
    else:
        return "Command error"


# Ordered rather than a dict: MissingRequiredArgument is a subclass of
# UserInputError, so the more specific entry has to be matched first. A None
# message means "expected, but deliberately silent" -- a cooldown or a
# mistyped command name shouldn't produce a reply at all. MissingAnyRole is
# listed separately because it is NOT a subclass of MissingRole, so the
# has_any_role commands (wb-now, wb-next, gemdrop) used to fall through to
# the silent default when an unauthorized user tried them.
EXPECTED_COMMAND_ERRORS: list[tuple[type, str | None]] = [
    (commands.MissingRole, "You don't have the required permissions to use this command."),
    (commands.MissingAnyRole, "You don't have the required permissions to use this command."),
    (commands.MissingRequiredArgument, "Missing an argument!"),
    (commands.BotMissingPermissions, "The bot doesn't have the required permissions to run this command."),
    (commands.UserInputError, "There was an error in the input."),
    (commands.CommandOnCooldown, None),
    (commands.CommandNotFound, None),
]

UNEXPECTED_ERROR_MESSAGE = (
    "Something went wrong running that command. Ask a dev to check the bot logs."
)


def command_error_message(error: Exception) -> str | None:
    """Message for the global on_command_error handler, or None to send nothing.

    Anything not in EXPECTED_COMMAND_ERRORS is treated as a real bug rather
    than a predictable user mistake and gets a generic message. Previously
    every unlisted exception type returned None, so any command without its
    own .error handler -- which is all of them except assign -- failed with
    no Discord reply and no log line at all.

    Pair with is_unexpected_command_error to decide whether to also log a
    traceback; this function stays pure so it can be tested on its own.
    """
    for error_type, message in EXPECTED_COMMAND_ERRORS:
        if isinstance(error, error_type):
            return message
    return UNEXPECTED_ERROR_MESSAGE


def is_unexpected_command_error(error: Exception) -> bool:
    """True when error is not one of the anticipated user-facing cases, i.e.
    when it is worth writing a full traceback to the log."""
    return not any(
        isinstance(error, error_type) for error_type, _ in EXPECTED_COMMAND_ERRORS
    )


# The hour the weekly GP job runs, in the host's local time.
WEEKLY_GP_HOUR = 2

# (seconds since Saturday 2 AM below which this row applies, retry every N
# seconds) -- quick while an outage is likely to clear, then backing off, and
# stopping at midnight. A retry later on Saturday can still be hours late, so
# the report says how late; past Saturday, next week's run spreads the gap.
WEEKLY_RETRY_SCHEDULE = (
    (2 * 3600, 600),
    (22 * 3600, 1800),
)

# After the Saturday retries give up, the mod channel hears about a missing
# snapshot this often until the next Saturday's run fills it in.
SNAPSHOT_REMINDER_SECONDS = 24 * 3600


def weekly_window_opens(run_key: str) -> datetime:
    """2 AM on the Saturday a snapshot column is named after."""
    day = snapshot_date(run_key)
    return datetime(day.year, day.month, day.day, WEEKLY_GP_HOUR)


def weekly_retry_interval(since_opened: float) -> int | None:
    for limit, interval in WEEKLY_RETRY_SCHEDULE:
        if since_opened < limit:
            return interval
    return None


def should_run_weekly_gp(now: datetime, snapshot_taken: bool, last_started_at: datetime | None) -> bool:
    """Whether the weekly GP job should start on this tick.

    The loop polls local time rather than using tasks.loop(time=...), because
    a naive time there is interpreted as UTC by discord.py while this check and
    Functions.get_date() both work in local time -- on a non-UTC host the two
    disagreed and the job ran hours from the intended 2 AM.

    Any time on Saturday from 2 AM, until the snapshot is taken: that covers a
    failed run and a bot that was down at 2 AM alike. Retrying is safe because
    GP_databases is one transaction, so "not taken" means nothing was written.

    last_started_at must come from the database, not a module global: systemd
    restarts the bot on a crash, and an in-memory time would let every restart
    run the cycle again at once. abs() so a timestamp from a clock that was
    wrong can't block retries for the rest of the day.
    """
    if not is_saturday(now) or now.hour < WEEKLY_GP_HOUR or snapshot_taken:
        return False
    if last_started_at is None:
        return True
    opened = now.replace(hour=WEEKLY_GP_HOUR, minute=0, second=0, microsecond=0)
    interval = weekly_retry_interval((now - opened).total_seconds())
    if interval is None:
        return False
    return abs((now - last_started_at).total_seconds()) >= interval


def snapshot_reminder_due(
    now: datetime, run_key: str, snapshot_taken: bool, last_reminded_at: datetime | None,
) -> bool:
    """Whether to remind the mod channel that a week's snapshot is missing.

    From the end of the Saturday retries, then once a day, until the week turns
    over and that Saturday's run fills the gap. last_reminded_at comes from the
    database for the same reason last_started_at does.
    """
    if snapshot_taken:
        return False
    retries_end = datetime.combine(snapshot_date(run_key) + timedelta(days=1), datetime.min.time())
    if now < retries_end:
        return False
    if last_reminded_at is None:
        return True
    return abs((now - last_reminded_at).total_seconds()) >= SNAPSHOT_REMINDER_SECONDS


BABA_PING_MINUTE = 57


def baba_ping_due(now: datetime, last_pinged_at: datetime | None) -> bool:
    """Whether the hourly spiketrap ping should go out on this tick. The loop
    ticks more than once a minute, so one ping per hour needs the last one."""
    if now.minute != BABA_PING_MINUTE:
        return False
    return last_pinged_at is None or abs((now - last_pinged_at).total_seconds()) >= 120


def is_saturday(dt: datetime) -> bool:
    """Pins the "5 = Saturday" convention used by the weekly GP job."""
    return dt.weekday() == 5


# ---------------------------------------------------------------------------
# Extracted from cogs/giveaway.py
# ---------------------------------------------------------------------------

class GiveawayArgumentError(ValueError):
    """The giveaway arguments cannot be resolved into a guild filter plus a GP
    requirement. Carries a message written to be shown straight to the mod."""


def resolve_giveaway_args(
    guild_name: str | None,
    gp_required: int | None,
) -> tuple[str | None, int | None]:
    """Resolve the !giveaway command's overloaded guild_name/gp_required args.

    A bare numeric third argument (e.g. `!giveaway <msg> #chan 500`) is
    reinterpreted as a GP requirement with no guild filter. With neither given,
    gp_required defaults to 0, meaning no minimum.

    Naming a guild without a GP requirement raises GiveawayArgumentError. It
    used to leave gp_required as None, which the caller's SQL then compared
    against as NULL -- never true for any row -- so naming a guild silently
    disqualified every participant. Requiring the number is a deliberate choice
    over quietly defaulting it: for a giveaway, an argument that silently
    changes who can win is worse than one that asks the mod to be explicit.
    """
    if gp_required is None and guild_name and guild_name.isdigit():
        gp_required = int(guild_name)
        guild_name = None

    # "" arrives from an empty quoted argument. Downstream it is falsy and means
    # "both guilds", so normalize it to None rather than letting it through as a
    # guild name that matches nothing.
    if not guild_name:
        if gp_required is None:
            gp_required = 0
        return None, gp_required

    # Validate the guild here rather than letting a typo reach table_name() and
    # surface as a raw ValueError string. This function is where giveaway
    # arguments are resolved, so it is where they should be checked.
    if guild_name not in GUILD_GIDS:
        raise GiveawayArgumentError(
            f"'{guild_name}' is not one of our guilds. Use one of: {', '.join(GUILD_NAMES)}."
        )

    if gp_required is None:
        raise GiveawayArgumentError(
            f"Give a GP requirement when you name a guild, for example "
            f"`!giveaway <message id> #channel {guild_name} 500`. Use 0 for no minimum."
        )

    return guild_name, gp_required


def filter_eligible_participants(participants: list, winners: list) -> list:
    """Participants who haven't already won before (by .id)."""
    return [p for p in participants if p.id not in winners]


# ---------------------------------------------------------------------------
# Health endpoint (GET /health, served by health.py)
# ---------------------------------------------------------------------------

# How long Discord may be unreachable before /health reports the bot down. A
# gateway reconnect usually takes seconds and must not flip the dashboard.
HEALTH_DISCONNECT_GRACE_SECONDS = 120
HEALTH_ERROR_WINDOW_SECONDS = 24 * 3600
HEALTH_ERROR_LINE_LIMIT = 300
DEFAULT_HEALTH_PORT = 8090
# The PC running the dashboard. Loopback is always allowed on top of these.
DEFAULT_HEALTH_ALLOWED_IPS = "192.168.68.111"


def health_problems(disconnected_seconds: float | None, loops: dict[str, bool]) -> list[str]:
    """Why the bot can't do its job right now -- empty when it can.

    Only these make /health answer 503. A failed or interrupted weekly run, or
    a Firebase error, is reported in the other fields instead: the bot is up
    and will retry, and a dashboard that is red for a day teaches people to
    ignore it. disconnected_seconds is None while connected.
    """
    problems = []
    if disconnected_seconds is not None and disconnected_seconds > HEALTH_DISCONNECT_GRACE_SECONDS:
        problems.append(f"disconnected from Discord for {int(disconnected_seconds)} s")
    problems.extend(f"{name} is not running" for name, running in loops.items() if not running)
    return problems


def weekly_run_result(ended: bool, snapshot_taken: bool, running: bool) -> str:
    """The latest weekly attempt as /health reports it: running, interrupted
    (the process died mid-cycle), taken, or failed."""
    if running:
        return "running"
    if not ended:
        return "interrupted"
    return "taken" if snapshot_taken else "failed"


def health_error_line(message, error: BaseException | None = None) -> str:
    """One redacted line for /health's last_error: the log message, plus the
    exception's type when the record carries one. Not its text, which can hold
    anything -- a member's name in a KeyError -- and stays in the journal."""
    text = f"{message}: {type(error).__name__}" if error is not None else str(message)
    text = " ".join(redact_secrets(text).split())
    if len(text) > HEALTH_ERROR_LINE_LIMIT:
        text = text[:HEALTH_ERROR_LINE_LIMIT - 3] + "..."
    return text


def parse_health_port(text: str | None) -> int:
    """HEALTH_PORT from .env; blank means the default. Raises ValueError."""
    if text is None or not text.strip():
        return DEFAULT_HEALTH_PORT
    port = int(text)
    if not 1 <= port <= 65535:
        raise ValueError(f"HEALTH_PORT {port} is not a port number")
    return port


def parse_allowed_addresses(text: str | None) -> tuple:
    """HEALTH_ALLOWED_IPS from .env: addresses or networks, separated by commas
    or spaces; blank means the default. Raises ValueError on a bad entry."""
    if text is None or not text.strip():
        text = DEFAULT_HEALTH_ALLOWED_IPS
    return tuple(ipaddress.ip_network(entry, strict=False) for entry in text.replace(',', ' ').split())


def address_allowed(remote: str | None, allowed) -> bool:
    """Whether /health may answer a request from `remote` (aiohttp's
    request.remote, the socket's peer). Loopback is always allowed -- the
    Docker health check runs inside the container -- and anything that
    doesn't parse as an address is refused."""
    try:
        address = ipaddress.ip_address(remote)
    except ValueError:
        return False
    if address.version == 6 and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    if address.is_loopback:
        return True
    return any(address.version == network.version and address in network for network in allowed)
