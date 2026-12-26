import json
import logging
import os
import re
from datetime import datetime
from threading import Lock
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from flask import Flask, request, abort

from linebot.v3 import WebhookHandler
from linebot.v3.exceptions import InvalidSignatureError
from linebot.v3.messaging import (
    Configuration,
    ApiClient,
    MessagingApi,
    ReplyMessageRequest,
    TextMessage,
    ImageMessage,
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

CHANNEL_ACCESS_TOKEN = os.getenv("LINE_CHANNEL_ACCESS_TOKEN")
CHANNEL_SECRET = os.getenv("LINE_CHANNEL_SECRET")
UPSTASH_REDIS_REST_URL = (os.getenv("UPSTASH_REDIS_REST_URL") or "").strip()
UPSTASH_REDIS_REST_TOKEN = (os.getenv("UPSTASH_REDIS_REST_TOKEN") or "").strip()

ADMIN_USER_IDS = {
    uid.strip()
    for uid in (os.getenv("ADMIN_USER_IDS") or "").split(",")
    if uid.strip()
}

if not CHANNEL_ACCESS_TOKEN or not CHANNEL_SECRET:
    raise ValueError("LINE_CHANNEL_ACCESS_TOKEN과 LINE_CHANNEL_SECRET 환경 변수를 설정해주세요.")

app = Flask(__name__)
configuration = Configuration(access_token=CHANNEL_ACCESS_TOKEN)
handler = WebhookHandler(CHANNEL_SECRET)

KST = ZoneInfo("Asia/Seoul")

MADI_STORE_PATH = "/tmp/madi_counts.json"
REDIS_MADI_KEY_PREFIX = "velvet:main:madi_counts"
madi_lock = Lock()

redis_client = None
if UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN:
    try:
        from upstash_redis import Redis
        redis_client = Redis(url=UPSTASH_REDIS_REST_URL, token=UPSTASH_REDIS_REST_TOKEN)
        logger.info("[STORAGE] Upstash Redis connected for madi counts")
    except Exception as e:
        logger.warning("[STORAGE] Redis init failed, falling back to /tmp JSON: %s", e)

WELCOME_IMAGE_URL = "https://i.postimg.cc/ZRrZHnXK/645409447115751789.jpg"

WELCOME_MESSAGE = (
    "🌸 환영합니다! ロマンチック 👺입니다. 🙇‍♂️\n\n"
    "입장하셨다면 아래 안내에 따라 진행해 주세요!\n\n"
    "1️⃣ 상단 우측 메뉴(⋮) 클릭\n"
    "2️⃣ 노트에 들어가 공지사항 필독\n"
    "3️⃣ 자기소개 작성\n"
    "4️⃣ 작성 완료 후 관리자 태그\n\n"
    "🌸 모든 절차를 완료하신 후 즐겁게 활동해 주시면 됩니다!\n\n"
    "좋은 인연과 즐거운 추억 만들어 가요.\n"
    "즐거운 방 활동 되세요! 🙇‍♂️🔥"
)

MY_RANKING_TRIGGERS = {"/내랭킹", "내랭킹"}
ALL_RANKING_TRIGGERS = {"/전체랭킹", "전체랭킹", "랭킹", "/랭킹", "마딧수랭킹", "/마딧수랭킹"}
RESET_TRIGGERS = {"/멤버초기화", "/초기화", "/랭킹초기화"}
MY_ID_TRIGGERS = {"/내아이디", "내아이디"}

# 성의 없는 표현(자음/모음/단순 반복/추임새 위주) 판별 패턴
LOW_EFFORT_EXACT = {
    "ㅇㅇ", "ㅇㅋ", "ㄴㄴ", "ㄱㄱ", "ㅂㅂ", "ㅎㅇ", "ㅈㅅ", "ㅅㄱ", "ㅊㅋ", "ㅇㅈ",
    "ㅋ", "ㅎ", "ㅠ", "ㅜ", "응", "어", "음", "흠", "네", "예", "오", "아", "헐", "크크", "하하",
}


def get_today_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%d")


def get_redis_madi_key(date_str: str | None = None) -> str:
    target_date = date_str or get_today_kst()
    return f"{REDIS_MADI_KEY_PREFIX}:{target_date}"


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
                # 날짜가 다르면 자정이 지난 것으로 보고 자동 초기화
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
            # 3일(259200초) 뒤 자동 만료시켜 Redis 용량 절약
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


def is_low_effort_text(text: str) -> bool:
    """
    'ㅋㅋㅋ', 'ㅎㅎㅎ', 'ㅠㅠ', 자음/모음 나열, 동일 문자 반복 등 성의 없는 글자 여부 판별
    """
    compact = re.sub(r"\s+", "", text).strip()
    if not compact:
        return True

    if compact.lower() in LOW_EFFORT_EXACT:
        return True

    # 한글 자음/모음만으로 구성된 경우 (예: ㅋㅋㅋ, ㅠㅠ, ㅇㅇㅇ)
    if re.fullmatch(r"[ㄱ-ㅎㅏ-ㅣ]+", compact):
        return True

    # 동일 글자 2글자 이상 반복만 있는 경우 (예: ㅋㅋㅋ, ㅎㅎㅎ, ~~~, ... , aaa)
    if re.fullmatch(r"(.)\1{1,}", compact):
        return True

    # 자음/모음 및 기호/구두점/이모티콘류만 있고 완성형 글자/영숫자가 없는 경우
    meaningful_chars = re.findall(r"[가-힣a-zA-Z0-9]", compact)
    if not meaningful_chars:
        return True

    return False


def calculate_madi_from_text(text: str) -> int:
    """
    성의 없는 글자를 제외하고, 3글자 이상인 경우 3글자당 1마디로 계산.
    예: '안녕하세요 김리아 입니다' -> 공백 제거 11글자 -> 3마디
    """
    if is_low_effort_text(text):
        return 0

    compact = re.sub(r"\s+", "", text).strip()
    if len(compact) < 3:
        return 0

    return len(compact) // 3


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
    """
    현재 채팅방의 오늘 마딧수 및 멤버 목록을 초기화하고, 삭제된 인원 수를 반환
    """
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


def reply_text(reply_token: str, text: str):
    with ApiClient(configuration) as api_client:
        line_bot_api = MessagingApi(api_client)
        line_bot_api.reply_message_with_http_info(
            ReplyMessageRequest(
                reply_token=reply_token,
                messages=[TextMessage(text=text)],
            )
        )


def reply_welcome(reply_token: str):
    messages = [
        ImageMessage(
            original_content_url=WELCOME_IMAGE_URL,
            preview_image_url=WELCOME_IMAGE_URL,
        ),
        TextMessage(text=WELCOME_MESSAGE),
    ]
    with ApiClient(configuration) as api_client:
        line_bot_api = MessagingApi(api_client)
        line_bot_api.reply_message_with_http_info(
            ReplyMessageRequest(
                reply_token=reply_token,
                messages=messages,
            )
        )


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

    if text in MY_ID_TRIGGERS:
        if not is_direct_chat:
            return
        if user_id:
            reply_text(event.reply_token, f"🆔 내 LINE user_id:\n{user_id}")
        else:
            reply_text(event.reply_token, "user_id를 확인할 수 없습니다. 잠시 후 다시 시도해 주세요.")
        return

    if text in ALL_RANKING_TRIGGERS:
        # 1대1 대화에서는 누구나, 본방(그룹/다인실)에서는 관리자만 사용 가능
        if not is_direct_chat and not admin_user:
            return
        reply_text(event.reply_token, format_all_ranking(chat_id))
        return

    if text in MY_RANKING_TRIGGERS:
        if not is_direct_chat and not admin_user:
            return
        display_name = get_member_display_name(source, user_id)
        reply_text(event.reply_token, format_my_ranking(chat_id, user_id, display_name))
        return

    if text in RESET_TRIGGERS:
        if not admin_user:
            if is_direct_chat:
                reply_text(event.reply_token, "⛔ 이 명령어는 관리자만 사용할 수 있습니다.")
            return
        removed_count = reset_room_madi(chat_id)
        reply_text(
            event.reply_token,
            f"🗑️ 오늘의 멤버 목록 및 마딧수 기록이 초기화되었습니다. ({removed_count}명 삭제)",
        )
        return

    # 본방(그룹/다인실)에서는 '/'로 시작하는 명령어 형태는 관리자가 아니면 응답/집계하지 않음
    if not is_direct_chat and text.startswith("/") and not admin_user:
        return

    delta = calculate_madi_from_text(text)
    if delta > 0:
        display_name = get_member_display_name(source, user_id)
        add_madi_count(chat_id, user_id, display_name, delta)


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    app.run(host="0.0.0.0", port=port, debug=False)
