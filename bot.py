import asyncio
import logging
import os
import re
from datetime import datetime, timedelta, time as dt_time
from zoneinfo import ZoneInfo

import aiosqlite
import dateparser
from dotenv import load_dotenv
from telegram import Update, ChatMember
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    CommandHandler,
    ChatMemberHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
DB_PATH = os.getenv("DB_PATH", "data/birthdays.db")
TZ = ZoneInfo(os.getenv("TZ", "Europe/Moscow"))
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# База данных
# ---------------------------------------------------------------------------

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS birthdays (
    chat_id     INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    username    TEXT,
    first_name  TEXT,
    birth_day   INTEGER NOT NULL,
    birth_month INTEGER NOT NULL,
    birth_year  INTEGER,
    updated_at  TEXT DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (chat_id, user_id)
);
"""


async def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(CREATE_TABLE_SQL)
        await db.commit()


async def upsert_birthday(
    chat_id: int,
    user_id: int,
    username: str | None,
    first_name: str | None,
    day: int,
    month: int,
    year: int | None,
) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT INTO birthdays (chat_id, user_id, username, first_name,
                                   birth_day, birth_month, birth_year)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(chat_id, user_id) DO UPDATE SET
                username   = excluded.username,
                first_name = excluded.first_name,
                birth_day  = excluded.birth_day,
                birth_month = excluded.birth_month,
                birth_year = excluded.birth_year,
                updated_at = CURRENT_TIMESTAMP
            """,
            (chat_id, user_id, username, first_name, day, month, year),
        )
        await db.commit()


async def delete_birthday(chat_id: int, user_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "DELETE FROM birthdays WHERE chat_id = ? AND user_id = ?",
            (chat_id, user_id),
        )
        await db.commit()
        return cur.rowcount > 0


async def get_birthday(chat_id: int, user_id: int) -> aiosqlite.Row | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM birthdays WHERE chat_id = ? AND user_id = ?",
            (chat_id, user_id),
        )
        return await cur.fetchone()


async def list_birthdays_by_month(chat_id: int, month: int) -> list[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM birthdays WHERE chat_id = ? AND birth_month = ? "
            "ORDER BY birth_day",
            (chat_id, month),
        )
        return await cur.fetchall()


async def list_nearest(chat_id: int, limit: int = 3) -> list[aiosqlite.Row]:
    today = datetime.now(TZ).date()
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM birthdays WHERE chat_id = ?", (chat_id,)
        )
        rows = await cur.fetchall()

    def next_date(row) -> datetime.date:
        try:
            d = datetime(today.year, row["birth_month"], row["birth_day"]).date()
        except ValueError:  # 29 февраля в невисокосный год
            d = datetime(today.year, 3, 1).date()
        if d < today:
            try:
                d = datetime(today.year + 1, row["birth_month"], row["birth_day"]).date()
            except ValueError:
                d = datetime(today.year + 1, 3, 1).date()
        return d

    rows.sort(key=next_date)
    return rows[:limit]


async def all_chats() -> list[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT DISTINCT chat_id FROM birthdays")
        return [r[0] for r in await cur.fetchall()]


async def today_birthdays(chat_id: int) -> list[aiosqlite.Row]:
    now = datetime.now(TZ)
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM birthdays WHERE chat_id = ? "
            "AND birth_month = ? AND birth_day = ?",
            (chat_id, now.month, now.day),
        )
        return await cur.fetchall()


# ---------------------------------------------------------------------------
# Парсинг даты
# ---------------------------------------------------------------------------

YEAR_RE = re.compile(r"\b(19|20)\d{2}\b")


def parse_birthday(text: str) -> tuple[int, int, int | None] | None:
    text = text.strip().rstrip(".,;:!? ")
    if not text:
        return None
    if not re.search(r"\d", text):
        return None
    if re.fullmatch(r"\d+", text):
        return None

    # 1. Числовой формат: dd.mm, dd.mm.yyyy, dd/mm, dd-mm, dd mm yyyy
    m = re.fullmatch(
        r"(\d{1,2})[\s./\-]+(\d{1,2})(?:[\s./\-]+(\d{2,4}))?",
        text,
    )
    if m:
        day = int(m.group(1))
        month = int(m.group(2))
        year = None
        if m.group(3):
            year = int(m.group(3))
            if year < 100:
                year += 2000 if year < 30 else 1900
        try:
            datetime(year or 2000, month, day)  # 2000 — високосный, для валидации 29.02
        except ValueError:
            return None
        return day, month, year

    # 2. Строка только из цифр и разделителей — не отдаём dateparser,
    #    иначе он начнёт угадывать время
    if re.fullmatch(r"[\d\s.,/\-]+", text):
        return None

    # 3. Словесные даты: «1 января 2001 г.», «1 января»
    has_year = bool(YEAR_RE.search(text))
    dt = dateparser.parse(
        text,
        languages=["ru"],
        settings={
            "PREFER_DATES_FROM": "past",
            "RETURN_AS_TIMEZONE_AWARE": False,
            "TIMEZONE": "UTC",
            "DATE_ORDER": "DMY",
        },
    )
    if dt is None:
        return None
    year = dt.year if has_year else None
    return dt.day, dt.month, year


# ---------------------------------------------------------------------------
# Вспомогательные функции
# ---------------------------------------------------------------------------

def is_chat_admin(update: Update) -> bool:
    """Проверяет, является ли отправитель команды админом чата или глобальным админом бота."""
    if update.effective_user.id in ADMIN_IDS:
        return True
    try:
        member = asyncio.get_event_loop().run_until_complete(
            update.effective_chat.get_member(update.effective_user.id)
        )
    except Exception:
        return False
    return member.status in (ChatMember.ADMINISTRATOR, ChatMember.OWNER)


async def is_admin_async(update: Update) -> bool:
    if update.effective_user.id in ADMIN_IDS:
        return True
    member = await update.effective_chat.get_member(update.effective_user.id)
    return member.status in (ChatMember.ADMINISTRATOR, ChatMember.OWNER)


def resolve_target_user(update: Update) -> tuple[int, str, str | None] | None:
    """
    Определяет пользователя, о котором идёт речь в команде:
    1) ответ на сообщение → автор сообщения;
    2) упоминание в тексте → упомянутый пользователь.
    Возвращает (user_id, display_name, username).
    """
    msg = update.effective_message
    if msg.reply_to_message and msg.reply_to_message.from_user:
        u = msg.reply_to_message.from_user
        return u.id, u.full_name, u.username

    if msg.entities:
        for ent in msg.entities:
            if ent.type == "text_mention" and ent.user:
                u = ent.user
                return u.id, u.full_name, u.username
            if ent.type == "mention":
                # если просто @username, попробуем найти в БД по username
                mention_text = msg.text[ent.offset: ent.offset + ent.length]
                username = mention_text.lstrip("@")
                # ID неизвестен — вернём только username, дальше ищем в БД
                return 0, f"@{username}", username
    return None


async def find_user_in_db(chat_id: int, username: str | None = None) -> aiosqlite.Row | None:
    if not username:
        return None
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM birthdays WHERE chat_id = ? AND lower(username) = lower(?)",
            (chat_id, username),
        )
        return await cur.fetchone()


def format_birthday(row: aiosqlite.Row) -> str:
    months = [
        "", "января", "февраля", "марта", "апреля", "мая", "июня",
        "июля", "августа", "сентября", "октября", "ноября", "декабря",
    ]
    s = f"{row['birth_day']} {months[row['birth_month']]}"
    if row["birth_year"]:
        s += f" {row['birth_year']} г."
    return s


def user_mention(row_or_user) -> str:
    """Возвращает HTML-упоминание по user_id или имя."""
    if isinstance(row_or_user, aiosqlite.Row):
        uid = row_or_user["user_id"]
        name = row_or_user["first_name"] or "Участник"
    else:
        uid = row_or_user.id
        name = row_or_user.full_name or "Участник"
    if uid:
        return f'<a href="tg://user?id={uid}">{name}</a>'
    return name


# ---------------------------------------------------------------------------
# Команды
# ---------------------------------------------------------------------------

MONTH_REGEX = {
    1:  r"\bянвар[ьяеюё]?\b",
    2:  r"\bфеврал[ьяеюё]?\b",
    3:  r"\bмарт(?:а|е|у|ом)?\b",
    4:  r"\bапрел[ьяеюё]?\b",
    5:  r"\bма[йяе]\b",
    6:  r"\bиюн[ьяеюё]?\b",
    7:  r"\bиюл[ьяеюё]?\b",
    8:  r"\bавгуст(?:а|е|у|ом)?\b",
    9:  r"\bсентябр[ьяеюё]?\b",
    10: r"\bоктябр[ьяеюё]?\b",
    11: r"\bноябр[ьяеюё]?\b",
    12: r"\bдекабр[ьяеюё]?\b",
}


def parse_month_from_text(text: str) -> int | None:
    t = text.lower()
    for month, pattern in MONTH_REGEX.items():
        if re.search(pattern, t):
            return month
    return None

# Сообщение должно содержать одно из этих словосочетаний, чтобы бот реагировал
TRIGGER_PATTERNS = [
    r"\bдр\b",
    r"\bднюх[аиуей]\b",
    r"\bдень\s+рождения\b",
    r"\bдня\s+рождения\b",
    r"\bдни\s+рождения\b",
]


def is_dr_trigger(text: str) -> bool:
    t = text.lower().strip()
    return any(re.search(p, t) for p in TRIGGER_PATTERNS)


def parse_month_from_text(text: str) -> int | None:
    t = text.lower()
    for idx, pat in enumerate(MONTH_PATTERNS, start=1):
        if pat and re.search(rf"\b{pat}", t):
            return idx
    return None


def extract_date_from_text(text: str, entities) -> tuple[int, int, int | None] | None:
    """
    Убирает из сообщения упоминания и служебные слова, пытается распарсить остаток
    как дату. Возвращает (day, month, year) или None.
    """
    cleaned = text
    if entities:
        spans = [
            (e.offset, e.length)
            for e in entities
            if e.type in ("mention", "text_mention")
        ]
        for offset, length in sorted(spans, reverse=True):
            cleaned = cleaned[:offset] + " " + cleaned[offset + length:]

    keywords = [
        r"\bмой\b", r"\bмо[её]\b", r"\bмоего\b", r"\bмоя\b", r"\bмне\b",
        r"\bменя\b", r"\bего\b", r"\bеё\b", r"\bих\b",
        r"\bдр\b", r"\bднюх[аиуей]\b",
        r"\bдень\s+рождения\b", r"\bдня\s+рождения\b", r"\bдни\s+рождения\b",
        r"\bудали(ть)?\b", r"\bудаля(ть|й)\b",
        r"\bустанови(ть)?\b", r"\bпоставь\b", r"\bпоставить\b",
        r"\bсохрани(ть)?\b", r"\bдобавь\b", r"\bдобавить\b",
        r"\bзапиши\b", r"\bзаписать\b",
        r"\bближайшие\b", r"\bближайших\b",
        r"\bна\b", r"\bу\b",
    ]
    for kw in keywords:
        cleaned = re.sub(kw, " ", cleaned, flags=re.IGNORECASE)

    cleaned = re.sub(r"[!?;:]+", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if not cleaned:
        return None
    return parse_birthday(cleaned)

async def list_all(chat_id: int) -> list[aiosqlite.Row]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM birthdays WHERE chat_id = ? "
            "ORDER BY birth_month, birth_day, first_name",
            (chat_id,),
        )
        return await cur.fetchall()

async def handle_natural(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    msg = update.effective_message
    if not msg or not msg.text:
        return
    # не реагируем на сообщения других ботов
    if msg.from_user and msg.from_user.is_bot:
        return
    # не перехватываем slash-команды
    if msg.text.startswith("/"):
        return

    text = msg.text
    text_lower = text.lower()
    if not is_dr_trigger(text_lower):
        return

    chat_id = update.effective_chat.id
    is_delete = bool(re.search(r"\bудал", text_lower))
    is_nearest = bool(re.search(r"\bближайш", text_lower))
    is_mine = bool(re.search(r"\bмой\b|\bмо[её]\b|\bмоего\b", text_lower))

    # Цель — другой участник (если не «мой»)
    target_user = None  # (user_id, display_name, username)
    if not is_mine:
        if msg.reply_to_message and msg.reply_to_message.from_user:
            u = msg.reply_to_message.from_user
            target_user = (u.id, u.full_name, u.username)
        elif msg.entities:
            for e in msg.entities:
                if e.type == "text_mention" and e.user:
                    u = e.user
                    target_user = (u.id, u.full_name, u.username)
                    break
                if e.type == "mention":
                    uname = text[e.offset:e.offset + e.length].lstrip("@")
                    row = await find_user_in_db(chat_id, uname)
                    if row:
                        target_user = (row["user_id"], row["first_name"], row["username"])
                    else:
                        target_user = (0, f"@{uname}", uname)
                    break

    # 1. Ближайшие
    if is_nearest:
        rows = await list_nearest(chat_id, 3)
        if not rows:
            await msg.reply_text("В списке пока нет дней рождения.")
            return
        lines = ["🎂 <b>Ближайшие дни рождения</b>"]
        for r in rows:
            lines.append(f"• {user_mention(r)} — {format_birthday(r)}")
        await msg.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)
        return
        
    # 2. Все дни рождения
    is_all = bool(re.search(r"\bвсе\w*|\bсписок|\bполн\w*", text_lower))
    if is_all:
        rows = await list_all(chat_id)
        if not rows:
            await msg.reply_text("В списке пока нет дней рождения.")
            return
        lines = ["🎂 <b>Все дни рождения</b>"]
        for r in rows:
            lines.append(f"• {user_mention(r)} — {format_birthday(r)}")
        await send_lines(msg, lines)
        return

    # 2. Удаление
    if is_delete:
        if is_mine:
            deleted = await delete_birthday(chat_id, update.effective_user.id)
            await msg.reply_text(
                "🗑 Ваш день рождения удалён." if deleted
                else "У вас пока не было сохранённого дня рождения."
            )
            return
        if not target_user:
            await msg.reply_text("Укажите участника: ответом на его сообщение или @username.")
            return
        if not await is_admin_async(update):
            await msg.reply_text("Только администраторы чата могут удалять чужие дни рождения.")
            return
        uid, display, uname = target_user
        row = await get_birthday(chat_id, uid) if uid else None
        if not row and uname:
            row = await find_user_in_db(chat_id, uname)
        if not row:
            await msg.reply_text("Запись не найдена.")
            return
        await delete_birthday(chat_id, row["user_id"])
        await msg.reply_text(f"🗑 День рождения {display} удалён.")
        return

    # 3. Есть дата → сохраняем
    date_parsed = extract_date_from_text(text, msg.entities)
    if date_parsed:
        day, month, year = date_parsed
        # если не указан другой участник — это свой ДР
        if is_mine or target_user is None:
            u = update.effective_user
            await upsert_birthday(chat_id, u.id, u.username, u.full_name, day, month, year)
            await msg.reply_text(
                f"✅ День рождения сохранён: {day:02d}.{month:02d}" + (f".{year}" if year else "")
            )
            return
        # админ меняет ДР другому участнику
        if not await is_admin_async(update):
            await msg.reply_text("Только администраторы чата могут менять чужие дни рождения.")
            return
        uid, display, uname = target_user
        if not uid and uname:
            row = await find_user_in_db(chat_id, uname)
            if row:
                uid = row["user_id"]
                display = row["first_name"]
        if not uid:
            await msg.reply_text("Не удалось определить участника. Ответьте на его сообщение.")
            return
        await upsert_birthday(chat_id, uid, uname, display, day, month, year)
        await msg.reply_text(f"✅ День рождения для {display} сохранён.")
        return

    # 4. Даты нет — показываем
    if is_mine and target_user is None:
        row = await get_birthday(chat_id, update.effective_user.id)
        if row:
            await msg.reply_text(f"🎂 Ваш день рождения: {format_birthday(row)}")
        else:
            await msg.reply_text(
                "У вас пока нет сохранённого дня рождения.\nНапишите, например: мой др 01.01.2001"
            )
        return

    if target_user:
        uid, display, uname = target_user
        row = await get_birthday(chat_id, uid) if uid else None
        if not row and uname:
            row = await find_user_in_db(chat_id, uname)
        if not row:
            await msg.reply_text(f"День рождения {display} не найден.")
            return
        await msg.reply_text(
            f"🎂 {user_mention(row)} — {format_birthday(row)}",
            parse_mode=ParseMode.HTML,
        )
        return

    month = parse_month_from_text(text_lower)
    if month:
        rows = await list_birthdays_by_month(chat_id, month)
        if not rows:
            await msg.reply_text("В этом месяце дней рождения нет.")
            return
        lines = [f"🎂 <b>Дни рождения в месяце {month}</b>"]
        for r in rows:
            lines.append(f"• {user_mention(r)} — {format_birthday(r)}")
        await msg.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)
        return

    # 5. Осталось что-то вроде «др» без параметров — покажем ближайшие как дефолт
    rows = await list_nearest(chat_id, 3)
    if not rows:
        await msg.reply_text("В списке пока нет дней рождения.")
        return
    lines = ["🎂 <b>Ближайшие дни рождения</b>"]
    for r in rows:
        lines.append(f"• {user_mention(r)} — {format_birthday(r)}")
    await msg.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)

async def send_lines(msg, lines: list[str], limit: int = 4000) -> None:
    """Отправляет строки, разбивая на несколько сообщений при превышении лимита."""
    chunk: list[str] = []
    size = 0
    for line in lines:
        if size + len(line) + 1 > limit and chunk:
            await msg.reply_text("\n".join(chunk), parse_mode=ParseMode.HTML)
            chunk, size = [], 0
        chunk.append(line)
        size += len(line) + 1
    if chunk:
        await msg.reply_text("\n".join(chunk), parse_mode=ParseMode.HTML)

async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text = (
        "🎂 <b>Бот дней рождения</b>\n\n"
        "<b>Просто напишите в чат:</b>\n"
        "• <code>мой др 01.01.2001</code> — указать/обновить свой день рождения\n"
        "• <code>у меня др 1 января</code> — тоже подойдёт\n"
        "• <code>удали мой др</code> — удалить свой день рождения\n"
        "• <code>др январь</code> — дни рождения за месяц\n"
        "• <code>др все</code> или <code>список др</code> — все дни рождения в чате\n"
        "• <code>др @username</code> — узнать день рождения участника "
        "(или ответом на его сообщение)\n"
        "• <code>ближайшие др</code> — Ближайшие дни рождения\n\n"
        "<b>Администраторы чата могут:</b>\n"
        "• <code>др @username 01.01.2001</code> — указать день рождения участника\n"
        "• <code>удали др @username</code> — удалить день рождения участника\n"
        "(а также ответом на сообщение участника)\n\n"
        "<b>Форматы дат:</b> 01.01.2001, 01.01, 1 января 2001 г., 1 января\n\n"
        "<b>Slash-команды (альтернатива):</b>\n"
        "/set_birthday, /delete_birthday, /birthdays, /birthday, /nearest,\n"
        "/set_birthday_for, /delete_birthday_for"
    )
    await update.message.reply_text(text, parse_mode=ParseMode.HTML)


async def cmd_set_birthday(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not context.args:
        await update.message.reply_text(
            "Укажите дату после команды. Например: /set_birthday 1 января 2001 г."
        )
        return

    raw = " ".join(context.args)
    parsed = parse_birthday(raw)
    if not parsed:
        await update.message.reply_text(
            "Не удалось распознать дату. Попробуйте форматы: 01.01.2001, 01.01, "
            "1 января 2001 года, 1 января."
        )
        return

    day, month, year = parsed
    u = update.effective_user
    await upsert_birthday(
        update.effective_chat.id, u.id, u.username, u.full_name, day, month, year
    )
    await update.message.reply_text(
        f"✅ День рождения сохранён: {day:02d}.{month:02d}"
        + (f".{year}" if year else "")
    )


async def cmd_delete_birthday(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    deleted = await delete_birthday(update.effective_chat.id, update.effective_user.id)
    if deleted:
        await update.message.reply_text("🗑 Ваш день рождения удалён из списков.")
    else:
        await update.message.reply_text("У вас пока не было сохранённого дня рождения.")


async def cmd_birthdays(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not context.args:
        await update.message.reply_text("Укажите месяц: /birthdays январь или /birthdays 1")
        return

    raw = " ".join(context.args).lower()
    month_map = {
        "январь": 1, "января": 1, "january": 1,
        "февраль": 2, "февраля": 2, "february": 2,
        "март": 3, "марта": 3, "march": 3,
        "апрель": 4, "апреля": 4, "april": 4,
        "май": 5, "мая": 5, "may": 5,
        "июнь": 6, "июня": 6, "june": 6,
        "июль": 7, "июля": 7, "july": 7,
        "август": 8, "августа": 8, "august": 8,
        "сентябрь": 9, "сентября": 9, "september": 9,
        "октябрь": 10, "октября": 10, "october": 10,
        "ноябрь": 11, "ноября": 11, "november": 11,
        "декабрь": 12, "декабря": 12, "december": 12,
    }
    month = None
    if raw.isdigit() and 1 <= int(raw) <= 12:
        month = int(raw)
    else:
        month = month_map.get(raw)

    if not month:
        await update.message.reply_text("Не понял месяц. Используйте название или число от 1 до 12.")
        return

    rows = await list_birthdays_by_month(update.effective_chat.id, month)
    if not rows:
        await update.message.reply_text(f"В этом месяце дней рождения нет.")
        return

    lines = [f"🎂 <b>Дни рождения в месяце {month}</b>"]
    for r in rows:
        lines.append(f"• {user_mention(r)} — {format_birthday(r)}")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


async def cmd_birthday(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    target = resolve_target_user(update)
    if not target:
        await update.message.reply_text(
            "Ответьте на сообщение участника или укажите @username после команды."
        )
        return

    user_id, display, username = target
    row = None
    if user_id:
        row = await get_birthday(update.effective_chat.id, user_id)
    if not row and username:
        row = await find_user_in_db(update.effective_chat.id, username)

    if not row:
        await update.message.reply_text(f"День рождения {display} не найден.")
        return
    await update.message.reply_text(
        f"🎂 {user_mention(row)} — {format_birthday(row)}",
        parse_mode=ParseMode.HTML,
    )


async def cmd_nearest(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    rows = await list_nearest(update.effective_chat.id, 3)
    if not rows:
        await update.message.reply_text("В списке пока нет дней рождения.")
        return

    lines = ["🎂 <b>Ближайшие дни рождения</b>"]
    for r in rows:
        lines.append(f"• {user_mention(r)} — {format_birthday(r)}")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


async def cmd_set_birthday_for(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not await is_admin_async(update):
        await update.message.reply_text("Только администраторы чата могут это делать.")
        return

    target = resolve_target_user(update)
    if not target:
        await update.message.reply_text(
            "Ответьте на сообщение участника или укажите @username."
        )
        return

    # В аргументах может быть дата; если команда вызвана ответом, args — это дата.
    if update.message.reply_to_message:
        raw_date = " ".join(context.args) if context.args else ""
    else:
        # если упоминание в тексте, нужно вычесть упоминание из args — упростим:
        raw_date = " ".join(context.args)
        # часто пользователь пишет: /set_birthday_for @user 1 января
        # попробуем найти дату, начиная с первого аргумента, который парсится
        parts = raw_date.split()
        for i in range(len(parts)):
            maybe = " ".join(parts[i:])
            if parse_birthday(maybe):
                raw_date = maybe
                break

    parsed = parse_birthday(raw_date)
    if not parsed:
        await update.message.reply_text("Не удалось распознать дату.")
        return

    day, month, year = parsed
    user_id, display, username = target
    if not user_id and username:
        # если только @username, попробуем найти в БД
        row = await find_user_in_db(update.effective_chat.id, username)
        if row:
            user_id = row["user_id"]
            display = row["first_name"]

    if not user_id:
        await update.message.reply_text(
            "Не удалось определить user_id. Ответьте на сообщение участника."
        )
        return

    await upsert_birthday(
        update.effective_chat.id, user_id, username, display, day, month, year
    )
    await update.message.reply_text(
        f"✅ День рождения для {display} сохранён: {day:02d}.{month:02d}"
        + (f".{year}" if year else "")
    )


async def cmd_delete_birthday_for(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not await is_admin_async(update):
        await update.message.reply_text("Только администраторы чата могут это делать.")
        return

    target = resolve_target_user(update)
    if not target:
        await update.message.reply_text(
            "Ответьте на сообщение участника или укажите @username."
        )
        return

    user_id, display, username = target
    row = None
    if user_id:
        row = await get_birthday(update.effective_chat.id, user_id)
    if not row and username:
        row = await find_user_in_db(update.effective_chat.id, username)

    if not row:
        await update.message.reply_text("Запись не найдена.")
        return

    await delete_birthday(update.effective_chat.id, row["user_id"])
    await update.message.reply_text(f"🗑 День рождения {display} удалён.")


# ---------------------------------------------------------------------------
# Обработка выхода участников
# ---------------------------------------------------------------------------

def extract_status_change(chat_member_update) -> tuple[bool, bool] | None:
    """Возвращает (был_ли_участником, стал_ли_участником) или None, если статус не изменился."""
    status_change = chat_member_update.difference().get("status")
    if status_change is None:
        return None
    old_status, new_status = status_change
    was_member = old_status in (
        ChatMember.MEMBER, ChatMember.OWNER, ChatMember.ADMINISTRATOR
    )
    is_member = new_status in (
        ChatMember.MEMBER, ChatMember.OWNER, ChatMember.ADMINISTRATOR
    )
    return was_member, is_member


async def track_members(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    result = extract_status_change(update.chat_member)
    if result is None:
        return
    was_member, is_member = result
    if was_member and not is_member:
        # участник вышел или исключён
        user = update.chat_member.new_chat_member.user
        deleted = await delete_birthday(update.effective_chat.id, user.id)
        if deleted:
            logger.info(
                "Удалена запись дня рождения user_id=%s из чата %s",
                user.id, update.effective_chat.id,
            )


# ---------------------------------------------------------------------------
# Ежедневные поздравления
# ---------------------------------------------------------------------------

async def send_birthday_greetings(context: ContextTypes.DEFAULT_TYPE) -> None:
    chats = await all_chats()
    for chat_id in chats:
        rows = await today_birthdays(chat_id)
        for row in rows:
            mention = user_mention(row)
            text = (
                f"🎉 Сегодня день рождения у {mention}! "
                f"Поздравляем с праздником! Желаем крепкого здоровья, счастья, "
                f"успехов и исполнения всех желаний! 🎂"
            )
            try:
                await context.bot.send_message(
                    chat_id=chat_id, text=text, parse_mode=ParseMode.HTML
                )
            except Exception as e:
                logger.warning("Не удалось отправить поздравление в чат %s: %s", chat_id, e)


# ---------------------------------------------------------------------------
# Запуск
# ---------------------------------------------------------------------------

async def post_init(application: Application) -> None:
    await init_db()
    # Ежедневно в 09:00 по часовому поясу TZ
    application.job_queue.run_daily(
        send_birthday_greetings,
        time=dt_time(hour=9, minute=0, tzinfo=TZ),
        name="birthday_greetings",
    )
    logger.info("Бот запущен, ежедневные поздравления запланированы на 09:00 %s", TZ)


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN не задан")

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .build()
    )

    # Справка — теперь /days (чтобы не пересекаться со /start других ботов)
    app.add_handler(CommandHandler("days", cmd_help))

    # Slash-команды как альтернатива
    app.add_handler(CommandHandler("set_birthday", cmd_set_birthday))
    app.add_handler(CommandHandler("delete_birthday", cmd_delete_birthday))
    app.add_handler(CommandHandler("birthdays", cmd_birthdays))
    app.add_handler(CommandHandler("birthday", cmd_birthday))
    app.add_handler(CommandHandler("nearest", cmd_nearest))
    app.add_handler(CommandHandler("set_birthday_for", cmd_set_birthday_for))
    app.add_handler(CommandHandler("delete_birthday_for", cmd_delete_birthday_for))

    # Естественно-языковые команды (все текстовые сообщения, кроме /команд)
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_natural))

    # Отслеживание выхода участников
    app.add_handler(ChatMemberHandler(track_members, ChatMemberHandler.CHAT_MEMBER))

    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
