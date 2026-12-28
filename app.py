import json
import logging
import os
import re
import time
from datetime import datetime
from threading import Lock, Thread
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from flask import Flask, request, abort

from linebot.v3 import WebhookHandler
from linebot.v3.exceptions import InvalidSignatureError
from linebot.v3.messaging import (
    Configuration,
    ApiClient,
    MessagingApi,
    PushMessageRequest,
    ReplyMessageRequest,
    TextMessage,
)
from linebot.v3.webhooks import (
    MemberJoinedEvent,
    MemberLeftEvent,
    MessageEvent,
    TextMessageContent,
)

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("main_room_bot")

CHANNEL_ACCESS_TOKEN = (
    os.getenv("MAIN_LINE_CHANNEL_ACCESS_TOKEN")
    or os.getenv("LINE_CHANNEL_ACCESS_TOKEN")
)
CHANNEL_SECRET = (
    os.getenv("MAIN_LINE_CHANNEL_SECRET")
    or os.getenv("LINE_CHANNEL_SECRET")
)
UPSTASH_REDIS_REST_URL = (os.getenv("UPSTASH_REDIS_REST_URL") or "").strip()
UPSTASH_REDIS_REST_TOKEN = (os.getenv("UPSTASH_REDIS_REST_TOKEN") or "").strip()

ADMIN_USER_IDS = {
    uid.strip()
    for uid in (
        os.getenv("MAIN_ADMIN_USER_IDS")
        or os.getenv("ADMIN_USER_IDS")
        or ""
    ).split(",")
    if uid.strip()
}

# 불편신고 전담 관리자 1명 (LINE user_id)
REPORT_ADMIN_USER_ID = (os.getenv("REPORT_ADMIN_USER_ID") or "").strip()

# 매일 23시 59분 전체랭킹 자동 발송 전담 관리자 1명 (LINE user_id)
DAILY_RANKING_ADMIN_USER_ID = (os.getenv("DAILY_RANKING_ADMIN_USER_ID") or "").strip()

if not CHANNEL_ACCESS_TOKEN or not CHANNEL_SECRET:
    raise ValueError(
        "본방 봇용 MAIN_LINE_CHANNEL_ACCESS_TOKEN(또는 LINE_CHANNEL_ACCESS_TOKEN)과 "
        "MAIN_LINE_CHANNEL_SECRET(또는 LINE_CHANNEL_SECRET) 환경 변수를 설정해주세요."
    )

app = Flask(__name__)
configuration = Configuration(access_token=CHANNEL_ACCESS_TOKEN)
handler = WebhookHandler(CHANNEL_SECRET)

KST = ZoneInfo("Asia/Seoul")

MADI_STORE_PATH = "/tmp/madi_counts.json"
REDIS_MADI_KEY_PREFIX = "velvet:main:madi_counts"
REDIS_DAILY_SENT_KEY_PREFIX = "velvet:main:daily_ranking_sent"
madi_lock = Lock()
daily_scheduler_started = False
last_daily_sent_date: str | None = None

redis_client = None
if UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN:
    try:
        from upstash_redis import Redis

        redis_client = Redis(url=UPSTASH_REDIS_REST_URL, token=UPSTASH_REDIS_REST_TOKEN)
        logger.info("[STORAGE] Upstash Redis connected for madi counts")
    except Exception as e:
        logger.warning("[STORAGE] Redis init failed, falling back to /tmp JSON: %s", e)

WELCOME_MESSAGE = (
    "환영합니다, 신입분들은 필독 해주세요.\n\n"
    "★ 공지 • 규칙 숙지\n"
    "★ 자소서 작성\n"
    "★ 환찌 • 츄\n\n"
    "[ 환찌 • 츄 ]\n"
    "입장 후 가슴 / 자지 / 보지 중 하나 보내신 후 <보내기 취소> 해주세요.\n\n"
    "*전부 다 필수입니다. *\n\n"
    "*입장 후 30분안에 해주셔야 됩니다.*"
)

ADMIN_ONLY_MESSAGE = "⛔ 관리자만 사용 가능합니다."
MY_RANKING_TRIGGERS = {"/내랭킹", "내랭킹"}
ALL_RANKING_TRIGGERS = {"/전체랭킹", "전체랭킹", "랭킹", "/랭킹", "마딧수랭킹", "/마딧수랭킹"}
RESET_TRIGGERS = {"/멤버초기화", "/초기화", "/랭킹초기화"}
MY_ID_TRIGGERS = {"/내아이디", "내아이디"}
REPORT_PREFIXES = ("/불편신고", "불편신고", "/신고")


def get_now_kst() -> datetime:
    return datetime.now(KST)


def get_today_kst() -> str:
    return get_now_kst().strftime("%Y-%m-%d")


def get_redis_madi_key(date_str: str | None = None) -> str:
    target_date = date_str or get_today_kst()
    return f"{REDIS_MADI_KEY_PREFIX}:{target_date}"


def get_redis_daily_sent_key(date_str: str | None = None) -> str:
    target_date = date_str or get_today_kst()
    return f"{REDIS_DAILY_SENT_KEY_PREFIX}:{target_date}"


def load_madi_store() -> dict:
    today = get_today_kst()

    if redis_client is not None:
        try:
            raw = redis_client.get(get_redis_madi_key(today))
            if raw:
                data = json.loads(raw) if isinstance(raw, str) else raw
                if isinstance(data, dict):
                    return data
            return {}
        except Exception as e:
            logger.warning("[MADI] redis load failed: %s", e)

    if not os.path.exists(MADI_STORE_PATH):
        return {}
    try:
        with open(MADI_STORE_PATH, "r", encoding="utf-8") as f:
            payload = json.load(f)
            if isinstance(payload, dict):
                if payload.get("date") != today:
                    return {}
                rooms = payload.get("rooms")
                return rooms if isinstance(rooms, dict) else {}
            return {}
    except Exception:
        return {}


def save_madi_store(store: dict):
    today = get_today_kst()

    if redis_client is not None:
        try:
            redis_client.set(
                get_redis_madi_key(today),
                json.dumps(store, ensure_ascii=False),
                ex=259200,
            )
        except Exception as e:
            logger.warning("[MADI] redis save failed: %s", e)

    try:
        payload = {"date": today, "rooms": store}
        with open(MADI_STORE_PATH, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False)
    except Exception as e:
        logger.warning("[MADI] failed to persist madi counts: %s", e)


madi_store = load_madi_store()


def get_chat_id(source) -> str:
    return (
        getattr(source, "group_id", None)
        or getattr(source, "room_id", None)
        or getattr(source, "user_id", None)
        or "default_room"
    )


def get_member_display_name(source, user_id: str | None) -> str:
    group_id = getattr(source, "group_id", None)
    room_id = getattr(source, "room_id", None)
    try:
        with ApiClient(configuration) as api_client:
            line_bot_api = MessagingApi(api_client)
            if group_id and user_id:
                profile = line_bot_api.get_group_member_profile(group_id, user_id)
                if profile and profile.display_name:
                    return profile.display_name
            elif room_id and user_id:
                profile = line_bot_api.get_room_member_profile(room_id, user_id)
                if profile and profile.display_name:
                    return profile.display_name
            elif user_id:
                profile = line_bot_api.get_profile(user_id)
                if profile and profile.display_name:
                    return profile.display_name
    except Exception as e:
        logger.warning("[PROFILE] failed to fetch display_name user_id=%s err=%s", user_id, e)
    return "멤버"


def is_admin(user_id: str | None) -> bool:
    if not user_id or not ADMIN_USER_IDS:
        return False
    return user_id in ADMIN_USER_IDS


def parse_report_command(text: str) -> tuple[bool, str]:
    """
    불편신고 명령어 여부와 신고 본문을 분리합니다.
    예: '/불편신고 내용' -> (True, '내용')
        '/불편신고'      -> (True, '')
    """
    for prefix in REPORT_PREFIXES:
        if text == prefix:
            return True, ""
        if text.startswith(prefix + " ") or text.startswith(prefix + "\n"):
            return True, text[len(prefix):].strip()
    return False, ""


def is_low_effort_text(text: str) -> bool:
    compact = re.sub(r"\s+", "", text).strip()
    if not compact:
        return True

    if re.fullmatch(r"[ㄱ-ㅎㅏ-ㅣ]+", compact):
        return True

    meaningful_chars = re.findall(r"[가-힣a-zA-Z0-9]", compact)
    if not meaningful_chars:
        return True

    return False


def calculate_madi_from_text(text: str) -> int:
    """
    완성형 글자가 포함되어 있으면 단답이나 길이에 관계없이 말풍선 1개당 1마디로 계산.
    """
    if is_low_effort_text(text):
        return 0

    return 1


def add_madi_count(chat_id: str, user_id: str, display_name: str, delta: int) -> int:
    key = user_id or display_name
    with madi_lock:
        latest = load_madi_store()
        madi_store.clear()
        madi_store.update(latest)

        room_data = madi_store.setdefault(chat_id, {})
        entry = room_data.get(key) or {"name": display_name, "count": 0}
        entry["name"] = display_name
        entry["count"] = int(entry.get("count", 0)) + delta
        room_data[key] = entry

        save_madi_store(madi_store)
        return entry["count"]


def remove_left_members(chat_id: str, user_ids: list[str]) -> list[str]:
    removed_names = []
    clean_ids = [uid for uid in user_ids if uid]
    if not clean_ids:
        return removed_names

    with madi_lock:
        latest = load_madi_store()
        madi_store.clear()
        madi_store.update(latest)

        room_data = madi_store.get(chat_id)
        if isinstance(room_data, dict):
            changed = False
            for uid in clean_ids:
                if uid in room_data:
                    removed_entry = room_data.pop(uid)
                    removed_names.append(removed_entry.get("name", "멤버"))
                    changed = True
            if changed:
                save_madi_store(madi_store)

    return removed_names


def reset_room_madi(chat_id: str) -> int:
    removed_count = 0
    with madi_lock:
        latest = load_madi_store()
        madi_store.clear()
        madi_store.update(latest)

        room_data = madi_store.get(chat_id)
        if isinstance(room_data, dict):
            removed_count = len(room_data)
            madi_store[chat_id] = {}
            save_madi_store(madi_store)

    return removed_count


def _get_sorted_entries(chat_id: str) -> list[tuple[str, dict]]:
    with madi_lock:
        latest = load_madi_store()
        madi_store.clear()
        madi_store.update(latest)
        room_data = madi_store.get(chat_id, {})

    if not isinstance(room_data, dict):
        return []

    return sorted(
        room_data.items(),
        key=lambda kv: int(kv[1].get("count", 0)),
        reverse=True,
    )


def format_my_ranking(chat_id: str, user_id: str, display_name: str) -> str:
    today = get_today_kst()
    sorted_entries = _get_sorted_entries(chat_id)
    if not sorted_entries:
        return f"[{today}] {display_name}님, 오늘 집계된 마딧수 기록이 없습니다."

    target_key = user_id or display_name
    my_index = None
    my_count = 0

    for idx, (key, item) in enumerate(sorted_entries):
        if key == target_key:
            my_index = idx
            my_count = int(item.get("count", 0))
            break

    if my_index is None:
        return f"[{today}] {display_name}님은 오늘 마딧수 집계 목록에 없습니다."

    rank = 1
    for idx, (_, item) in enumerate(sorted_entries):
        if int(item.get("count", 0)) > my_count:
            rank = idx + 2 if idx + 1 > rank else rank
        elif int(item.get("count", 0)) == my_count:
            rank = idx + 1
            break

    total_members = len(sorted_entries)

    if my_index == 0:
        above_line = "• 바로 윗순위: 없음 (현재 1위!)"
    else:
        _, above_item = sorted_entries[my_index - 1]
        above_name = above_item.get("name", "멤버")
        above_count = int(above_item.get("count", 0))
        diff = max(0, above_count - my_count)
        above_line = f"• 바로 윗순위 ({above_name}): {diff}마디 차이"

    return (
        f"📌 오늘의 내 랭킹 ({today})\n\n"
        f"• 닉네임: {display_name}\n"
        f"• 현재 순위: {rank}위 / {total_members}명\n"
        f"• 누적 마딧수: {my_count}마디\n"
        f"{above_line}"
    )


def format_all_ranking(chat_id: str) -> str:
    today = get_today_kst()
    sorted_entries = _get_sorted_entries(chat_id)
    if not sorted_entries:
        return f"[{today}] 오늘 집계된 마딧수 기록이 없습니다."

    medals = ["🥇", "🥈", "🥉"]
    lines = [f"🏆 오늘의 전체 마딧수 랭킹 ({today} / {len(sorted_entries)}명) 🏆\n"]
    for idx, (_, item) in enumerate(sorted_entries):
        prefix = medals[idx] if idx < len(medals) else f"{idx + 1}."
        name = item.get("name", "멤버")
        count = int(item.get("count", 0))
        lines.append(f"{prefix} {name} — {count}마디")

    return "\n".join(lines)


def build_daily_ranking_report(date_str: str) -> str:
    with madi_lock:
        latest = load_madi_store()
        madi_store.clear()
        madi_store.update(latest)
        snapshot = dict(madi_store)

    non_empty_rooms = [
        (chat_id, room_data)
        for chat_id, room_data in snapshot.items()
        if isinstance(room_data, dict) and room_data
    ]
    if not non_empty_rooms:
        return f"🕛 [{date_str} 23:59 마감]\n오늘 집계된 마딧수 기록이 없습니다."

    sections = [f"🕛 [{date_str} 23:59 일일 전체 마딧수 랭킹 마감]"]
    medals = ["🥇", "🥈", "🥉"]

    for room_idx, (chat_id, room_data) in enumerate(non_empty_rooms, start=1):
        sorted_entries = sorted(
            room_data.items(),
            key=lambda kv: int(kv[1].get("count", 0)),
            reverse=True,
        )
        header = (
            f"\n🏆 전체 마딧수 랭킹 ({len(sorted_entries)}명)"
            if len(non_empty_rooms) == 1
            else f"\n🏆 채팅방 {room_idx} ({chat_id[-6:]}) / {len(sorted_entries)}명"
        )
        lines = [header]
        for idx, (_, item) in enumerate(sorted_entries):
            prefix = medals[idx] if idx < len(medals) else f"{idx + 1}."
            name = item.get("name", "멤버")
            count = int(item.get("count", 0))
            lines.append(f"{prefix} {name} — {count}마디")
        sections.append("\n".join(lines))

    return "\n".join(sections)


def _is_daily_report_sent(date_str: str) -> bool:
    if last_daily_sent_date == date_str:
        return True
    if redis_client is not None:
        try:
            if redis_client.get(get_redis_daily_sent_key(date_str)):
                return True
        except Exception as e:
            logger.warning("[SCHEDULER] redis sent check failed: %s", e)
    return False


def _mark_daily_report_sent(date_str: str):
    global last_daily_sent_date
    last_daily_sent_date = date_str
    if redis_client is not None:
        try:
            redis_client.set(get_redis_daily_sent_key(date_str), "1", ex=172800)
        except Exception as e:
            logger.warning("[SCHEDULER] redis sent mark failed: %s", e)


def send_daily_ranking_to_admins(date_str: str):
    if not DAILY_RANKING_ADMIN_USER_ID:
        logger.warning("[SCHEDULER] DAILY_RANKING_ADMIN_USER_ID is empty, skipping 23:59 ranking push")
        return

    report_text = build_daily_ranking_report(date_str)

    try:
        with ApiClient(configuration) as api_client:
            line_bot_api = MessagingApi(api_client)
            line_bot_api.push_message_with_http_info(
                PushMessageRequest(
                    to=DAILY_RANKING_ADMIN_USER_ID,
                    messages=[TextMessage(text=report_text)],
                )
            )
        logger.info("[SCHEDULER] daily 23:59 ranking sent date=%s to=%s", date_str, DAILY_RANKING_ADMIN_USER_ID)
    except Exception as e:
        logger.error("[SCHEDULER] failed to push daily ranking to %s: %s", DAILY_RANKING_ADMIN_USER_ID, e)


def daily_ranking_scheduler_loop():
    logger.info("[SCHEDULER] daily 23:59 KST ranking scheduler started")
    while True:
        try:
            now = get_now_kst()
            today = now.strftime("%Y-%m-%d")
            if now.hour == 23 and now.minute == 59:
                if not _is_daily_report_sent(today):
                    _mark_daily_report_sent(today)
                    send_daily_ranking_to_admins(today)
        except Exception as e:
            logger.error("[SCHEDULER] loop error: %s", e)
        time.sleep(20)


def start_daily_ranking_scheduler():
    global daily_scheduler_started
    if daily_scheduler_started:
        return
    daily_scheduler_started = True
    thread = Thread(target=daily_ranking_scheduler_loop, daemon=True)
    thread.start()


def reply_text(reply_token: str, text: str):
    with ApiClient(configuration) as api_client:
        line_bot_api = MessagingApi(api_client)
        line_bot_api.reply_message_with_http_info(
            ReplyMessageRequest(
                reply_token=reply_token,
                messages=[TextMessage(text=text)],
            )
        )


def send_anonymous_report(content: str):
    """
    신고자 정보 없이 접수 시각과 본문만 REPORT_ADMIN_USER_ID 1명에게 전송합니다.
    """
    timestamp = get_now_kst().strftime("%Y-%m-%d %H:%M:%S")
    admin_message = (
        "🚨 [익명 불편신고 접수]\n\n"
        f"• 접수 시각: {timestamp}\n"
        f"• 신고 내용:\n{content}"
    )
    with ApiClient(configuration) as api_client:
        line_bot_api = MessagingApi(api_client)
        line_bot_api.push_message_with_http_info(
            PushMessageRequest(
                to=REPORT_ADMIN_USER_ID,
                messages=[TextMessage(text=admin_message)],
            )
        )


def reply_welcome(reply_token: str):
    reply_text(reply_token, WELCOME_MESSAGE)


start_daily_ranking_scheduler()


@app.route("/", methods=["GET"])
def health_check():
    return "Main Room Bot is running.", 200


@app.route("/callback", methods=["POST"])
def callback():
    signature = request.headers.get("X-Line-Signature", "")
    body = request.get_data(as_text=True)

    try:
        handler.handle(body, signature)
    except InvalidSignatureError:
        abort(400)

    return "OK"


@handler.add(MemberJoinedEvent)
def handle_member_joined(event):
    reply_welcome(event.reply_token)


@handler.add(MemberLeftEvent)
def handle_member_left(event):
    source = event.source
    chat_id = get_chat_id(source)
    left_members = getattr(event.left, "members", []) or []
    left_ids = [getattr(m, "user_id", None) for m in left_members if getattr(m, "user_id", None)]

    removed_names = remove_left_members(chat_id, left_ids)
    logger.info("[LEAVE] chat_id=%s left_ids=%s removed_names=%s", chat_id, left_ids, removed_names)


@handler.add(MessageEvent, message=TextMessageContent)
def handle_message(event):
    text = event.message.text.strip()
    source = event.source
    source_type = getattr(source, "type", None)
    is_direct_chat = source_type == "user"
    chat_id = get_chat_id(source)
    user_id = getattr(source, "user_id", None) or ""
    admin_user = is_admin(user_id)

    # 1대1 대화 전용 완전 익명 불편신고
    is_report_cmd, report_content = parse_report_command(text)
    if is_report_cmd:
        if not is_direct_chat:
            return
        if not report_content:
            reply_text(
                event.reply_token,
                "🔒 완전 익명 불편신고 안내\n\n"
                "사용법: /불편신고 신고 내용\n"
                "예: /불편신고 특정 멤버가 채팅방 규칙을 위반했습니다.\n\n"
                "• 닉네임과 아이디는 관리자에게 전달되지 않습니다.",
            )
            return
        if not REPORT_ADMIN_USER_ID:
            logger.error("[REPORT] REPORT_ADMIN_USER_ID is not configured")
            reply_text(
                event.reply_token,
                "⚠️ 현재 신고 담당 관리자 설정이 되어 있지 않습니다. 관리자에게 문의해 주세요.",
            )
            return
        try:
            send_anonymous_report(report_content)
            logger.info("[REPORT] anonymous report delivered to report admin")
            reply_text(
                event.reply_token,
                "✅ 익명 불편신고가 담당 관리자에게 전달되었습니다.\n신고자의 닉네임 및 계정 정보는 남지 않습니다.",
            )
        except Exception as e:
            logger.error("[REPORT] failed to deliver anonymous report: %s", e)
            reply_text(
                event.reply_token,
                "⚠️ 신고 접수 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요.",
            )
        return

    if text in MY_ID_TRIGGERS:
        if not is_direct_chat:
            return
        if user_id:
            reply_text(event.reply_token, f"🆔 내 LINE user_id:\n{user_id}")
        else:
            reply_text(event.reply_token, "user_id를 확인할 수 없습니다. 잠시 후 다시 시도해 주세요.")
        return

    if text in MY_RANKING_TRIGGERS:
        display_name = get_member_display_name(source, user_id)
        reply_text(event.reply_token, format_my_ranking(chat_id, user_id, display_name))
        return

    if text in ALL_RANKING_TRIGGERS:
        if not is_direct_chat and not admin_user:
            reply_text(event.reply_token, ADMIN_ONLY_MESSAGE)
            return
        reply_text(event.reply_token, format_all_ranking(chat_id))
        return

    if text in RESET_TRIGGERS:
        if not admin_user:
            reply_text(event.reply_token, ADMIN_ONLY_MESSAGE)
            return
        removed_count = reset_room_madi(chat_id)
        reply_text(
            event.reply_token,
            f"🗑️ 오늘의 멤버 목록 및 마딧수 기록이 초기화되었습니다. ({removed_count}명 삭제)",
        )
        return

    if not is_direct_chat and text.startswith("/") and not admin_user:
        return

    delta = calculate_madi_from_text(text)
    if delta > 0:
        display_name = get_member_display_name(source, user_id)
        add_madi_count(chat_id, user_id, display_name, delta)


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    app.run(host="0.0.0.0", port=port, debug=False)
