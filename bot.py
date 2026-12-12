import asyncio, json, logging, os, re, time
import urllib.request, urllib.error, urllib.parse
from collections import deque, defaultdict
from datetime import datetime, timedelta, timezone
from telegram import InlineKeyboardButton as B, InlineKeyboardMarkup as M, Update
from telegram.ext import (Application, CommandHandler, CallbackQueryHandler,
                          MessageHandler, ContextTypes, filters)
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import (SessionPasswordNeededError, PhoneCodeInvalidError,
                             UserAlreadyParticipantError, FloodWaitError, PeerFloodError,
                             AuthKeyUnregisteredError, UserDeactivatedError,
                             UserDeactivatedBanError, SessionRevokedError)
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telethon.tl.types import Channel

# القيم السرية تُقرأ من متغيرات البيئة (أو ملف .env محليًا) ولا تُكتب في الكود
if os.path.exists(".env"):
    for _l in open(".env", encoding="utf-8"):
        if "=" in _l and not _l.strip().startswith("#"):
            _k, _v = _l.strip().split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip().strip('"'))

BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
API_ID = int(os.environ.get("API_ID", "0") or 0)
API_HASH = os.environ.get("API_HASH", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "0") or 0)
# مجلد حفظ db.json: المتغير DATA_DIR، وإلا مسار الـ Volume في Railway تلقائيًا.
DATA_DIR = os.environ.get("DATA_DIR") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH") or "."
if not (BOT_TOKEN and API_ID and API_HASH and OWNER_ID):
    raise SystemExit("ضع BOT_TOKEN و API_ID و API_HASH و OWNER_ID في متغيرات البيئة أو ملف .env")

# ربط بوت Strat: يسحب هذا البوت دوريًا الجلسات المستقلة الجاهزة من Strat
# عبر GET /partner/external-sessions. الرابط والرمز يُضبطان من داخل هذا
# البوت نفسه (قائمة الإعدادات)، وليس من متغيرات البيئة.
STRAT_PULL_INTERVAL = 30

os.makedirs(DATA_DIR, exist_ok=True)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

GATE_WAIT = 6            # ثواني ينتظرها الحساب ليرى هل رد البوت بطلب قناة
RESEND_COOLDOWN = 60     # أقل فاصل (ثانية) بين إعادتين للحساب الواحد
MAX_JOIN_BURST = 5       # أقصى عدد قنوات ينضم لها الحساب من دفعة بوت واحدة
MAX_JOINS_PER_DAY = 30   # حد الانضمام اليومي لكل حساب (حماية من الحظر)

DB_FILE = os.path.join(DATA_DIR, "db.json")
db = {"accounts": {}, "groups": [], "messages": [], "idx": 0, "running": True,
      "interval": 60,   # ثواني بين إرسال حساب وحساب بعده
      "need": 10, "window": 10, "force": 60,
      "autojoin": True, "reply": True,
      "ids": {}, "names": {}, "inbox": {}, "seq": 0,
      "cap": 200, "quiet_on": False, "quiet_from": 0, "quiet_to": 7,
      "notify": True, "disabled": [], "stats": {},
      "strat_url": "", "strat_key": ""}
if os.path.exists(DB_FILE):
    db.update(json.load(open(DB_FILE, encoding="utf-8")))
if db.get("text") and not db["messages"]:
    db["messages"] = [db["text"]]
db.pop("text", None)

def save():
    # كتابة آمنة: لا يتلف db.json إذا توقف البوت أثناء الحفظ.
    tmp = DB_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(db, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, DB_FILE)

SETTINGS = {
    "interval": ("⏱ المؤقت", "كم ثانية بين إرسال حساب وحساب بعده؟ (60 = كل 60 ثانية يرسل حساب)"),
    "need": ("🔢 عدد الرسائل", "كم رسالة لازم تكون في الكروب حتى يُرسل الحساب؟ (حتى 200)"),
    "window": ("🕒 مدة الفحص", "خلال كم دقيقة تُحسب هذه الرسائل؟"),
    "force": ("⏳ مهلة التخطي", "إذا مضت كم دقيقة بدون إرسال في الكروب يُرسل الحساب رغم الشرط؟"),
    "cap": ("📅 الحد اليومي", "كم رسالة كحد أقصى لكل حساب في اليوم؟"),
}

APP = None
clients = {}                      # phone -> TelegramClient (متصل دائمًا)
pending = {}
last_sent = {}
next_run = {}
last_resend = {}
joined = defaultdict(set)
joins_log = defaultdict(list)
log = deque(maxlen=60)
tasks = set()
sem = asyncio.Semaphore(5)

pause_until = {}   # phone -> وقت انتهاء إيقاف مؤقت (FloodWait)

def note(s):
    log.append(time.strftime("%H:%M ") + s)
    logging.info(s)

async def tell(s):
    try:
        if APP:
            await APP.bot.send_message(OWNER_ID, s)
    except Exception:
        pass

def today():
    return time.strftime("%Y-%m-%d")

def st(p):
    s = db["stats"].setdefault(p, {"sent": 0, "skip": 0, "join": 0, "day": today(), "today": 0})
    if s["day"] != today():
        s["day"], s["today"] = today(), 0
    return s

def in_quiet():
    if not db["quiet_on"]:
        return False
    h, a, b = int(time.strftime("%H")), db["quiet_from"], db["quiet_to"]
    return (a <= h < b) if a < b else (h >= a or h < b)

def name_of(e):
    if e is None:
        return "—"
    n = " ".join(x for x in [getattr(e, "first_name", None), getattr(e, "last_name", None)] if x)
    return n or getattr(e, "title", None) or getattr(e, "username", None) or str(getattr(e, "id", "—"))

def counts(p):
    items = db["inbox"].get(p, [])
    un = sum(1 for i in items if not i["done"])
    return un, len(items) - un

def menu():
    on = lambda k: "✅" if db[k] else "⛔"
    unread = sum(counts(p)[0] for p in db["accounts"])
    return M([
        [B("➕ إضافة رقم", callback_data="add_num"), B("➕ إضافة كروب", callback_data="add_grp")],
        [B("📥 استيراد جلسة جاهزة", callback_data="import_session")],
        [B("🗑 حذف رقم", callback_data="del_num"), B("🗑 حذف كروب", callback_data="del_grp")],
        [B(SETTINGS["interval"][0], callback_data="set:interval"), B(SETTINGS["need"][0], callback_data="set:need")],
        [B(SETTINGS["window"][0], callback_data="set:window"), B(SETTINGS["force"][0], callback_data="set:force")],
        [B(SETTINGS["cap"][0], callback_data="set:cap"),
         B(f"🌙 ساعات الهدوء {'✅' if db['quiet_on'] else '⛔'}", callback_data="quiet")],
        [B(f"📥 الرسائل ({unread})", callback_data="inb:0"), B("📝 نصوص النشر", callback_data="msgs")],
        [B(f"{on('autojoin')} انضمام تلقائي", callback_data="tg:autojoin"),
         B(f"{on('reply')} رد على آخر مرسل", callback_data="tg:reply")],
        [B(f"{on('notify')} إشعارات", callback_data="tg:notify"), B("🩺 فحص الحسابات", callback_data="health")],
        [B("📈 إحصائيات", callback_data="stats"), B("📊 السجل", callback_data="log")],
        [B("⏸ إيقاف" if db["running"] else "▶️ تشغيل", callback_data="toggle"), B("📋 عرض", callback_data="show")],
        [B(f"{'🔗' if db['strat_url'] else '⛔'} رابط بوت Strat", callback_data="txt:strat_url"),
         B(f"{'🔑' if db['strat_key'] else '⛔'} رمز ربط بوت Strat", callback_data="txt:strat_key")],
        [B("🔄 سحب من Strat الآن", callback_data="pull")],
        [B("📁 الملفات", callback_data="files")],
    ])

def owner(f):
    async def w(update, ctx):
        if update.effective_user.id != OWNER_ID:
            return
        return await f(update, ctx)
    return w

@owner
async def start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    ctx.user_data.clear()
    await update.message.reply_text("لوحة التحكم:", reply_markup=menu())

def show_text():
    phones, groups = list(db["accounts"]), db["groups"]
    mp = "\n".join(f"{i+1}) {db['names'].get(p, '')} {p} ← كروب {i % len(groups) + 1}"
                   for i, p in enumerate(phones)) if groups else "—"
    gl = "\n".join(f"{i+1}) {g}" for i, g in enumerate(groups)) or "—"
    return (f"الحالة: {'يعمل ▶️' if db['running'] else 'متوقف ⏸'}\n"
            f"الحسابات: {len(phones)} | الكروبات: {len(groups)} | نصوص النشر: {len(db['messages'])}\n\n"
            f"⏱ كل {db['interval']} ثانية يرسل حساب (الجولة ≈ {max(len(phones),1)*db['interval']//60} دقيقة)\n"
            f"🔢 الشرط: {db['need']} رسالة خلال {db['window']} دقيقة\n"
            f"⏳ تجاوز الشرط بعد: {db['force']} دقيقة\n"
            f"🔗 انضمام تلقائي: {'نعم' if db['autojoin'] else 'لا'} | ↩️ رد على آخر مرسل: {'نعم' if db['reply'] else 'لا'}\n"
            f"📅 الحد اليومي: {db['cap']} لكل حساب\n"
            f"🌙 الهدوء: {('من %d إلى %d (توقيت السيرفر)' % (db['quiet_from'], db['quiet_to'])) if db['quiet_on'] else 'متوقف'}\n"
            f"⚠️ حسابات معطلة: {len(db['disabled'])}\n\n"
            f"الكروبات:\n{gl}\n\nالتوزيع:\n{mp}")

# ---------------- واجهة الرسائل الواردة ----------------
PAGE, MPAGE = 8, 6
KINDS = {"dm": "رسالة خاصة", "reply": "رد على رسالتك", "mention": "تاك / منشن"}

def inbox_menu(page):
    phones = list(db["accounts"])
    if not phones:
        return "لا توجد حسابات.", M([[B("🔙 رجوع", callback_data="home")]])
    pages = -(-len(phones) // PAGE)
    page = max(0, min(page, pages - 1))
    kb = []
    for p in phones[page * PAGE:(page + 1) * PAGE]:
        un, rep = counts(p)
        cb = f"acc:{p}:0"
        kb.append([B(db["names"].get(p, "—")[:14], callback_data=cb), B(p, callback_data=cb),
                   B(f"📬{un} ✅{rep}", callback_data=cb)])
    nav = []
    if page > 0:
        nav.append(B("◀️", callback_data=f"inb:{page-1}"))
    nav.append(B(f"{page+1}/{pages}", callback_data="noop"))
    if page < pages - 1:
        nav.append(B("▶️", callback_data=f"inb:{page+1}"))
    kb += [nav, [B("🔙 رجوع", callback_data="home")]]
    return "📥 الرسائل الواردة\nاسم الحساب | الرقم | 📬 لم يُرد عليها · ✅ تم الرد", M(kb)

def acct_view(p, page):
    items = list(reversed(db["inbox"].get(p, [])))
    un, rep = counts(p)
    head = f"👤 {db['names'].get(p, '—')}\n📞 {p}\n📬 لم يُرد عليها: {un} | ✅ تم الرد: {rep}"
    if not items:
        return head + "\n\nلا توجد رسائل.", M([[B("🔙 رجوع", callback_data="inb:0")]])
    pages = -(-len(items) // MPAGE)
    page = max(0, min(page, pages - 1))
    kb = []
    for i in items[page * MPAGE:(page + 1) * MPAGE]:
        label = f"{'✅' if i['done'] else '🔴'} {i['name'][:12]} · {i['text'][:22]}"
        kb.append([B(label, callback_data=f"msg:{p}:{i['id']}")])
    nav = []
    if page > 0:
        nav.append(B("◀️", callback_data=f"acc:{p}:{page-1}"))
    nav.append(B(f"{page+1}/{pages}", callback_data="noop"))
    if page < pages - 1:
        nav.append(B("▶️", callback_data=f"acc:{p}:{page+1}"))
    kb += [nav, [B("✔️ تعليم الكل كمقروء", callback_data=f"ra:{p}")], [B("🔙 رجوع", callback_data="inb:0")]]
    return head + "\n\nاضغط على رسالة للرد عليها:", M(kb)

def find_item(p, iid):
    return next((i for i in db["inbox"].get(p, []) if i["id"] == iid), None)

# ---------------- أزرار البوت ----------------
@owner
async def buttons(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    d = q.data
    if d == "noop":
        return
    if d == "home":
        ctx.user_data.clear()
        return await q.edit_message_text("لوحة التحكم:", reply_markup=menu())
    if d.startswith("inb:"):
        ctx.user_data.clear()
        t, kb = inbox_menu(int(d[4:]))
        return await q.edit_message_text(t, reply_markup=kb)
    if d.startswith("acc:"):
        ctx.user_data.clear()
        _, p, pg = d.split(":")
        t, kb = acct_view(p, int(pg))
        return await q.edit_message_text(t, reply_markup=kb)
    if d.startswith("msg:"):
        _, p, iid = d.split(":")
        item = find_item(p, int(iid))
        if not item:
            return await q.answer("الرسالة غير موجودة", show_alert=True)
        ctx.user_data["state"] = "reply"
        ctx.user_data["reply_to"] = (p, item["id"])
        txt = (f"👤 الحساب: {db['names'].get(p, '—')} ({p})\n"
               f"📌 النوع: {KINDS.get(item['kind'], item['kind'])} — {item['chat_title']}\n"
               f"🙍 المرسل: {item['name']}\n🆔 الآيدي: {item['sid']}\n"
               f"🔗 اليوزر: {('@' + item['user']) if item['user'] else '—'}\n"
               f"🕒 {item['ts']}\n{'✅ تم الرد عليها' if item['done'] else '🔴 لم يُرد عليها'}\n\n"
               f"💬 {item['text']}\n\n↩️ أرسل نص الرد الآن:")
        return await q.edit_message_text(txt, reply_markup=M([
            [B("✔️ مقروء", callback_data=f"rd:{p}:{item['id']}"), B("🗑 حذف", callback_data=f"dl:{p}:{item['id']}")],
            [B("🔙 رجوع", callback_data=f"acc:{p}:0")]]))
    if d.startswith("tg:"):
        k = d[3:]
        db[k] = not db[k]; save()
        return await q.edit_message_reply_markup(reply_markup=menu())

    if d.startswith(("rd:", "dl:", "ra:")):
        ctx.user_data.clear()
        parts = d.split(":")
        p = parts[1]
        if parts[0] == "ra":
            for i in db["inbox"].get(p, []):
                i["done"] = True
        else:
            item = find_item(p, int(parts[2]))
            if item and parts[0] == "rd":
                item["done"] = True
            elif item:
                db["inbox"][p].remove(item)
        save()
        t, kb = acct_view(p, 0)
        return await q.edit_message_text(t, reply_markup=kb)
    if d == "quiet":
        ctx.user_data["state"] = "quiet"
        return await q.message.reply_text(
            "أرسل ساعات الهدوء (بتوقيت السيرفر) مثل: 0-7 يعني من 12 ليلًا إلى 7 صباحًا.\nأرسل 0 لإيقافه.")
    if d == "health":
        await q.message.reply_text("جاري فحص الحسابات... قد يستغرق دقيقة")
        ok, bad = [], []
        for p in list(db["accounts"]):
            try:
                c = await get_client(p)
                if not c:
                    raise RuntimeError
                await c.get_me()
                ok.append(p)
                if p in db["disabled"]:
                    db["disabled"].remove(p)
            except Exception:
                bad.append(p)
                if p not in db["disabled"]:
                    db["disabled"].append(p)
        save()
        return await q.message.reply_text(
            f"✅ سليمة: {len(ok)}\n⚠️ معطلة: {len(bad)}\n" + "\n".join(bad), reply_markup=menu())
    if d == "stats":
        lines = []
        for p in db["accounts"]:
            s_ = st(p)
            lines.append(f"{db['names'].get(p, '—')[:12]} {p}: اليوم {s_['today']}/{db['cap']} | "
                         f"إجمالي {s_['sent']} | تخطي {s_['skip']} | انضمام {s_['join']}"
                         + (" ⚠️" if p in db["disabled"] else ""))
        return await q.message.reply_text(("\n".join(lines) or "لا توجد حسابات.")[:4000])

    if d == "pull":
        await q.message.reply_text("⏳ جارٍ السحب من Strat...")
        n, err = await strat_pull_once()
        if err:
            return await q.message.reply_text(err, reply_markup=menu())
        text = f"✅ حسابات جديدة: {n}\nإجمالي الحسابات هنا: {len(db['accounts'])}"
        if strat_counts:
            text += (f"\n\nفي Strat:\n⏳ بالانتظار: {strat_counts.get('pending', 0)}"
                     f"\n✅ جاهزة: {strat_counts.get('ready_undelivered', 0)}"
                     f"\n📤 مسلّمة: {strat_counts.get('delivered', 0)}"
                     f"\n❌ فشلت: {strat_counts.get('failed', 0)}")
        if DATA_DIR == ".":
            text += "\n\n⚠️ لا يوجد Volume: ستضيع الحسابات عند إعادة النشر."
        return await q.message.reply_text(text, reply_markup=menu())

    if d == "files":
        return await q.message.reply_text("📁 الملفات:", reply_markup=M([
            [B("📥 إضافة ملف", callback_data="files_import"), B("📤 استخراج ملف", callback_data="files_export")]]))
    if d == "files_export":
        payload = {k: db[k] for k in TRANSFER_KEYS if k in db}
        path = os.path.join(DATA_DIR, "nshr_backup.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1)
        with open(path, "rb") as f:
            await q.message.reply_document(
                document=f, filename="nshr_backup.json",
                caption="📦 ملف إعدادات هذا البوت (الكروبات، نصوص النشر، الإعدادات، رمز ورابط ربط Strat).\n"
                        "لا يحتوي أي جلسات حسابات — البوت اللي يستورده يسحب حساباته الخاصة من بوت Strat "
                        "بجلسات جديدة كليًا (جهاز جديد لكل رقم).")
        return
    if d == "files_import":
        ctx.user_data["state"] = "files_import"
        return await q.message.reply_text(
            "📥 أرسل الآن ملف «nshr_backup.json» المُصدَّر من زر «استخراج ملف».\n\n"
            "⚠️ تنبيه: هذا سيستبدل إعدادات هذا البوت الحالية (الكروبات، رمز الربط، النصوص...) "
            "بما هو بالملف، ويمسح كل الحسابات الحالية هنا تمامًا، ثم يستورد حسابات جديدة "
            "تلقائيًا من بوت Strat بجلسات جديدة كليًا (جهاز جديد منفصل لكل رقم).")

    if d == "add_num":
        ctx.user_data["state"] = "phone"
        await q.message.reply_text("أرسل الرقم بصيغة دولية مثل: +966500000000")
    elif d == "import_session":
        ctx.user_data["state"] = "import_session"
        await q.message.reply_text(
            "📥 أرسل ملف الجلسة (.txt) أو الصق نص الجلسة (Telethon String Session) مباشرة.\n"
            "هذه جلسة منفصلة كلياً عن أي بوت آخر يستخدم نفس الرقم.")
    elif d == "add_grp":
        ctx.user_data["state"] = "group"
        await q.message.reply_text("أرسل @username أو الآيدي (مثل -1001234567890)\nولازم الحسابات تكون أعضاء فيه.")
    elif d.startswith("set:"):
        k = d[4:]
        ctx.user_data["state"] = "num:" + k
        await q.message.reply_text(f"{SETTINGS[k][1]}\nالقيمة الحالية: {db[k]}\nأرسل القيمة الجديدة:")
    elif d == "txt:strat_url":
        ctx.user_data["state"] = "txt:strat_url"
        cur = db["strat_url"] or "غير مضبوط"
        await q.message.reply_text(
            f"🔗 رابط بوت Strat الحالي: {cur}\n\n"
            "أرسل رابط خدمة Strat العام (مثل: https://xxxxx.up.railway.app)\n"
            "أرسل «حذف» لإلغائه.")
    elif d == "txt:strat_key":
        ctx.user_data["state"] = "txt:strat_key"
        cur = f"مضبوط (آخره …{db['strat_key'][-4:]})" if db["strat_key"] else "غير مضبوط"
        await q.message.reply_text(
            f"🔑 رمز ربط بوت Strat الحالي: {cur}\n\n"
            "أرسل نفس الرمز بالضبط الذي وضعته داخل بوت Strat في «رمز ربط بوت خارجي».\n"
            "أرسل «حذف» لإلغائه.")
    elif d == "msgs":
        kb = [[B("➕ إضافة نص", callback_data="add_msg"), B("🗑 حذف نص", callback_data="del_msg")],
              [B("📋 عرض النصوص", callback_data="list_msg")]]
        await q.message.reply_text(f"عدد نصوص النشر: {len(db['messages'])}", reply_markup=M(kb))
    elif d == "add_msg":
        ctx.user_data["state"] = "text"
        await q.message.reply_text("أرسل نص الرسالة الجديدة:")
    elif d == "list_msg":
        if not db["messages"]:
            return await q.message.reply_text("لا توجد نصوص.")
        await q.message.reply_text("\n\n".join(f"{i+1}) {m}" for i, m in enumerate(db["messages"])))
    elif d == "del_msg":
        if not db["messages"]:
            return await q.message.reply_text("لا توجد نصوص.")
        kb = [[B(f"{i+1}) {m[:30]}", callback_data=f"rm:{i}")] for i, m in enumerate(db["messages"])]
        await q.message.reply_text("اختر النص للحذف:", reply_markup=M(kb))
    elif d.startswith("rm:"):
        i = int(d[3:])
        if i < len(db["messages"]):
            db["messages"].pop(i); save()
        await q.message.reply_text("تم الحذف ✅", reply_markup=menu())
    elif d == "del_num":
        if not db["accounts"]:
            return await q.message.reply_text("لا توجد أرقام.")
        kb = [[B(p, callback_data=f"rn:{p}")] for p in db["accounts"]]
        await q.message.reply_text("اختر الرقم للحذف:", reply_markup=M(kb))
    elif d == "del_grp":
        if not db["groups"]:
            return await q.message.reply_text("لا توجد كروبات.")
        kb = [[B(g, callback_data=f"rg:{i}")] for i, g in enumerate(db["groups"])]
        await q.message.reply_text("اختر الكروب للحذف:", reply_markup=M(kb))
    elif d.startswith("rn:"):
        p = d[3:]
        for k in ("accounts", "ids", "names", "inbox"):
            db[k].pop(p, None)
        c = clients.pop(p, None)
        if c:
            await c.disconnect()
        next_run.clear(); save()
        await q.message.reply_text("تم حذف الرقم ✅", reply_markup=menu())
    elif d.startswith("rg:"):
        i = int(d[3:])
        if i < len(db["groups"]):
            last_sent.pop(db["groups"].pop(i), None); save()
        await q.message.reply_text("تم حذف الكروب ✅", reply_markup=menu())
    elif d == "toggle":
        db["running"] = not db["running"]
        next_run.clear(); last_sent.clear(); save()
        await q.message.reply_text("يعمل ▶️" if db["running"] else "متوقف ⏸", reply_markup=menu())
    elif d == "log":
        await q.message.reply_text("\n".join(log) or "السجل فارغ.")
    elif d == "show":
        await q.message.reply_text(show_text(), reply_markup=menu())

# ---------------- الرسائل النصية ----------------
@owner
async def texts(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    st = ctx.user_data.get("state")
    t = update.message.text.strip()
    uid = update.effective_user.id
    if st == "phone":
        client = TelegramClient(StringSession(), API_ID, API_HASH)
        await client.connect()
        try:
            sent = await client.send_code_request(t)
        except Exception as e:
            await client.disconnect()
            return await update.message.reply_text(f"خطأ: {e}")
        pending[uid] = (client, t, sent.phone_code_hash)
        ctx.user_data["state"] = "code"
        await update.message.reply_text(
            "وصلك كود التحقق على الرقم. أرسله هنا مع فواصل مثل 1-2-3-4-5 "
            "(تيليجرام يلغي الكود إذا أرسلته كما هو).")
    elif st == "code":
        client, phone, h = pending[uid]
        try:
            await client.sign_in(phone, re.sub(r"\D", "", t), phone_code_hash=h)
        except SessionPasswordNeededError:
            ctx.user_data["state"] = "2fa"
            return await update.message.reply_text("الحساب عليه تحقق بخطوتين، أرسل كلمة المرور:")
        except PhoneCodeInvalidError:
            return await update.message.reply_text("الكود خطأ، أعد المحاولة:")
        except Exception as e:
            ctx.user_data.clear()
            return await update.message.reply_text(f"فشل: {e}")
        await finish_login(update, ctx, client, phone)
    elif st == "2fa":
        client, phone, _ = pending[uid]
        try:
            await client.sign_in(password=t)
        except Exception as e:
            return await update.message.reply_text(f"كلمة المرور خطأ: {e}")
        await finish_login(update, ctx, client, phone)
    elif st == "quiet":
        m_ = re.fullmatch(r"(\d{1,2})\s*-\s*(\d{1,2})", t)
        if t == "0":
            db["quiet_on"] = False
        elif m_ and int(m_.group(1)) < 24 and int(m_.group(2)) < 24:
            db["quiet_on"], db["quiet_from"], db["quiet_to"] = True, int(m_.group(1)), int(m_.group(2))
        else:
            return await update.message.reply_text("الصيغة: 0-7 أو أرسل 0 للإيقاف.")
        save(); ctx.user_data.clear()
        await update.message.reply_text("تم ✅", reply_markup=menu())
    elif st == "import_session":
        await _import_session_raw(update, ctx, t)
    elif st == "group":
        db["groups"].append(t); save()
        ctx.user_data.clear()
        for p, c in list(clients.items()):
            asyncio.create_task(join_all_groups(p, c, groups=[t]))
        await update.message.reply_text("تمت إضافة الكروب ✅ (وجارٍ ضم كل الحسابات له)", reply_markup=menu())
    elif st == "txt:strat_url":
        db["strat_url"] = "" if t in ("حذف", "delete", "-") else clean_url(t)
        save(); ctx.user_data.clear()
        await update.message.reply_text(
            "✅ تم ✅" if db["strat_url"] else "✅ أُلغي الرابط.", reply_markup=menu())
    elif st == "txt:strat_key":
        db["strat_key"] = "" if t in ("حذف", "delete", "-") else t.strip()
        save(); ctx.user_data.clear()
        await update.message.reply_text(
            "✅ تم ✅" if db["strat_key"] else "✅ أُلغي الرمز.", reply_markup=menu())
    elif st and st.startswith("num:"):
        k = st[4:]
        if not t.isdigit() or int(t) < 1 or (k == "need" and int(t) > 200):
            return await update.message.reply_text("أرسل رقمًا صحيحًا.")
        db[k] = int(t); next_run.clear(); save()
        ctx.user_data.clear()
        await update.message.reply_text(f"تم ✅ {SETTINGS[k][0]} = {t}", reply_markup=menu())
    elif st == "text":
        db["messages"].append(t); save()
        ctx.user_data.clear()
        await update.message.reply_text("تمت إضافة النص ✅", reply_markup=menu())
    elif st == "reply":
        p, iid = ctx.user_data["reply_to"]
        item, c = find_item(p, iid), clients.get(p)
        if not item or not c:
            ctx.user_data.clear()
            return await update.message.reply_text("تعذر الرد (الحساب غير متصل).")
        try:
            ent = await resolve(c, item["chat"])
            await c.send_message(ent, t, reply_to=None if item["kind"] == "dm" else item["mid"])
        except Exception as e:
            return await update.message.reply_text(f"فشل الرد: {type(e).__name__}")
        item["done"] = True; save()
        ctx.user_data.clear()
        await update.message.reply_text("تم الرد ✅", reply_markup=M([[B("🔙 رجوع للحساب", callback_data=f"acc:{p}:0")]]))

async def _import_session_raw(update, ctx, raw):
    raw = (raw or "").strip()
    if not raw:
        return await update.message.reply_text("❌ النص فارغ، أرسل نص الجلسة أو ارفعها كملف.")
    client = TelegramClient(StringSession(raw), API_ID, API_HASH)
    try:
        await client.connect()
        if not await client.is_user_authorized():
            await client.disconnect()
            ctx.user_data.clear()
            return await update.message.reply_text(
                "❌ الجلسة غير صالحة أو منتهية. تأكد منها وأعد المحاولة.", reply_markup=menu())
        me = await client.get_me()
    except Exception as e:
        try:
            await client.disconnect()
        except Exception:
            pass
        ctx.user_data.clear()
        return await update.message.reply_text(f"❌ فشل الاستيراد: {e}", reply_markup=menu())

    phone = ("+" + me.phone) if me and me.phone else f"imported_{me.id}"
    if phone in db["accounts"]:
        await client.disconnect()
        ctx.user_data.clear()
        return await update.message.reply_text("⚠️ هذا الرقم مسجَّل بالفعل في البوت.", reply_markup=menu())

    await finish_login(update, ctx, client, phone)


@owner
async def import_session_file(update, ctx):
    state = ctx.user_data.get("state")
    if state == "files_import":
        return await _import_backup_file(update, ctx)
    if state != "import_session":
        return
    doc = update.message.document
    try:
        f = await ctx.bot.get_file(doc.file_id)
        buf = await f.download_as_bytearray()
        raw = bytes(buf).decode("utf-8", errors="ignore")
    except Exception as e:
        return await update.message.reply_text(f"❌ تعذّر قراءة الملف: {e}")
    await _import_session_raw(update, ctx, raw)

async def _import_backup_file(update, ctx):
    doc = update.message.document
    try:
        f = await ctx.bot.get_file(doc.file_id)
        buf = await f.download_as_bytearray()
        data = json.loads(bytes(buf).decode("utf-8", errors="ignore"))
    except Exception as e:
        ctx.user_data.clear()
        return await update.message.reply_text(f"❌ تعذّر قراءة الملف: {e}", reply_markup=menu())
    if not isinstance(data, dict) or not data:
        ctx.user_data.clear()
        return await update.message.reply_text("❌ هذا ليس ملف إعدادات بوت نشر صالح.", reply_markup=menu())

    ctx.user_data.clear()
    await update.message.reply_text(
        "⏳ جارٍ تطبيق الإعدادات ومسح الحسابات القديمة، ثم استيراد حسابات جديدة من Strat...")

    # افصل وامسح كل الحسابات الحالية بالكامل — هذا البوت يبدأ من حسابات جديدة فقط
    for c in list(clients.values()):
        try:
            await c.disconnect()
        except Exception:
            pass
    clients.clear(); joined.clear(); joins_log.clear()
    db["accounts"] = {}; db["ids"] = {}; db["names"] = {}
    db["inbox"] = {}; db["stats"] = {}; db["disabled"] = []

    # طبّق فقط مفاتيح الإعدادات القابلة للنقل (لا جلسات هنا إطلاقًا)
    for k in TRANSFER_KEYS:
        if k in data:
            db[k] = data[k]
    save()
    next_run.clear()

    n, err = await strat_pull_once()
    if err:
        return await update.message.reply_text(
            f"✅ طُبِّقت الإعدادات (كروبات: {len(db['groups'])}).\n"
            f"❌ لكن تعذّر استيراد حسابات من Strat الآن: {err}\n"
            "سيحاول البوت تلقائيًا كل 30 ثانية.", reply_markup=menu())
    await update.message.reply_text(
        f"✅ تم بنجاح.\nحسابات جديدة مستورَدة الآن من Strat: {n}\n"
        f"كروبات: {len(db['groups'])} | نصوص النشر: {len(db['messages'])}\n"
        "سيستمر البوت بسحب أي حسابات إضافية جاهزة كل 30 ثانية.",
        reply_markup=menu())


async def finish_login(update, ctx, client, phone):
    me = await client.get_me()
    db["accounts"][phone] = client.session.save()
    db["ids"][phone] = me.id
    db["names"][phone] = name_of(me)
    save()
    attach(phone, client)
    clients[phone] = client            # يبقى متصلًا لاستقبال الرسائل
    pending.pop(update.effective_user.id, None)
    ctx.user_data.clear()
    next_run.clear()
    asyncio.create_task(join_all_groups(phone, client))
    await update.message.reply_text("تمت إضافة الرقم ✅ (وجارٍ انضمامه لكل الكروبات)", reply_markup=menu())

# ---------------- الحسابات (اتصال دائم + استقبال) ----------------
def attach(phone, c):
    async def h(e):
        await on_msg(phone, e)
    c.add_event_handler(h, events.NewMessage(incoming=True))

client_locks = defaultdict(asyncio.Lock)

async def get_client(phone):
    async with client_locks[phone]:
        return await _get_client(phone)

async def _get_client(phone):
    c = clients.get(phone)
    if c and c.is_connected():
        return c
    sess = db["accounts"].get(phone)
    if not sess:
        return None
    c = TelegramClient(StringSession(sess), API_ID, API_HASH)
    await c.connect()
    if not await c.is_user_authorized():
        await c.disconnect()
        return None
    me = await c.get_me()
    db["ids"][phone] = me.id
    db["names"][phone] = name_of(me)
    save()
    attach(phone, c)
    clients[phone] = c
    return c

async def on_msg(phone, e):
    try:
        if e.out:
            return
        sid = e.sender_id
        if sid is None or sid in set(db["ids"].values()) or sid == 777000:
            return
        sender = await e.get_sender()
        if getattr(sender, "bot", False):
            return
        kind = None
        if e.is_reply:
            r = await e.get_reply_message()
            if r is not None and r.out:
                kind = "reply"
        if not kind and e.is_private:
            kind = "dm"
        if not kind and e.message.mentioned:
            kind = "mention"
        if not kind:
            return
        chat = await e.get_chat()
        db["seq"] += 1
        items = db["inbox"].setdefault(phone, [])
        items.append({"id": db["seq"], "chat": e.chat_id, "mid": e.id, "sid": sid,
                      "name": name_of(sender), "user": getattr(sender, "username", None),
                      "text": (e.raw_text or "[وسائط]")[:500], "kind": kind,
                      "chat_title": getattr(chat, "title", None) or "خاص",
                      "ts": time.strftime("%Y-%m-%d %H:%M"), "done": False})
        del items[:-200]
        save()
        if APP and db["notify"]:
            await APP.bot.send_message(
                OWNER_ID, f"📩 {db['names'].get(phone, phone)} ← {name_of(sender)}: {(e.raw_text or '')[:60]}")
    except Exception as ex:
        note(f"خطأ استقبال {phone}: {type(ex).__name__}")

# ---------------- النشر والانضمام ----------------
LINK = re.compile(r"(?:https?://)?(?:t|telegram)\.me/(\+[\w-]+|joinchat/[\w-]+|[A-Za-z]\w{3,})", re.I)
MENTION = re.compile(r"(?<![\w/])@([A-Za-z]\w{4,})")
SKIP = {"addlist", "share", "proxy", "socks", "boost", "c", "s", "joinchat",
        "addstickers", "addemoji", "setlanguage", "login", "iv"}

def is_bot(m):
    return bool(getattr(m.sender, "bot", False))

def refs_of(msgs, own=""):
    seen, out = set(), []
    for m in msgs:
        texts = [m.raw_text or ""]
        for row in (m.buttons or []):
            for b in row:
                if getattr(b, "url", None):
                    texts.append(b.url)
        for en in (m.entities or []):
            if getattr(en, "url", None):
                texts.append(en.url)
        cands = []
        for x in LINK.findall("\n".join(texts)):
            if x.startswith("+"):
                cands.append(("inv", x[1:]))
            elif x.lower().startswith("joinchat/"):
                cands.append(("inv", x.split("/", 1)[1]))
            else:
                cands.append(("user", x))
        cands += [("user", x) for x in MENTION.findall(m.raw_text or "")]
        for ref in cands:
            if ref[0] == "user":
                n = ref[1].lower()
                if n in SKIP or n.endswith("bot") or n == own:
                    continue
            if ref not in seen:
                seen.add(ref); out.append(ref)
    return out

async def resolve(c, g):
    g = str(g)
    if re.fullmatch(r"-?\d+", g):
        try:
            return await c.get_entity(int(g))
        except ValueError:
            await c.get_dialogs()
            return await c.get_entity(int(g))
    return await c.get_entity(g)

async def join_one(c, ref):
    kind, v = ref
    if kind == "inv":
        await c(ImportChatInviteRequest(v))
        return True
    ent = await c.get_entity(v)
    if not isinstance(ent, Channel):
        return False
    await c(JoinChannelRequest(ent))
    return True

async def join_all(c, phone, refs):
    done = []
    for ref in refs[:MAX_JOIN_BURST]:
        if ref in joined[phone]:
            continue
        joins_log[phone] = [t for t in joins_log[phone] if t > time.time() - 86400]
        if len(joins_log[phone]) >= MAX_JOINS_PER_DAY:
            note(f"{phone}: وصل حد الانضمام اليومي")
            break
        try:
            ok = await join_one(c, ref)
        except UserAlreadyParticipantError:
            joined[phone].add(ref); continue
        except Exception as e:
            note(f"فشل انضمام {phone} ({ref[1][:12]}): {type(e).__name__}")
            continue
        if ok:
            joined[phone].add(ref); joins_log[phone].append(time.time()); done.append(ref)
        await asyncio.sleep(2)
    return done

# مفاتيح الإعدادات القابلة للنقل بين البوتات (بدون أي جلسات/حسابات)
TRANSFER_KEYS = ["groups", "messages", "idx", "running", "interval", "need", "window",
                  "force", "autojoin", "reply", "cap", "quiet_on", "quiet_from",
                  "quiet_to", "notify", "strat_url", "strat_key"]

def group_ref(g):
    g = str(g).strip()
    m = LINK.search(g)
    if m:
        x = m.group(1)
        if x.startswith("+"):
            return ("inv", x[1:])
        if x.lower().startswith("joinchat/"):
            return ("inv", x.split("/", 1)[1])
        return ("user", x)
    return ("user", g.lstrip("@"))

async def join_group_ref(c, g):
    kind, v = group_ref(g)
    if kind == "inv":
        await c(ImportChatInviteRequest(v))
        return
    ent = await resolve(c, v)
    if not isinstance(ent, Channel):
        return
    await c(JoinChannelRequest(ent))

async def join_all_groups(phone, c, groups=None):
    """أي حساب يملك البوت جلسته ينضم مباشرة لكل كروبات النشر المضبوطة."""
    ok = 0
    for g in list(groups if groups is not None else db["groups"]):
        try:
            await join_group_ref(c, g)
            ok += 1
        except UserAlreadyParticipantError:
            ok += 1
        except Exception as e:
            note(f"فشل انضمام {phone} ← {g}: {type(e).__name__}")
            continue
        await asyncio.sleep(2)
    if ok:
        st(phone)["join"] += ok
    return ok

async def attempt(phone, g):
    async with sem:
        try:
            if phone in db["disabled"]:
                return
            if pause_until.get(phone, 0) > time.time():
                return note(f"{phone}: متوقف مؤقتًا (FloodWait)")
            if st(phone)["today"] >= db["cap"]:
                return note(f"{phone}: وصل الحد اليومي")
            c = await get_client(phone)
            if not c:
                return note(f"الحساب غير متصل {phone}")
            ent = await resolve(c, g)
            ours = set(db["ids"].values())
            msgs = await c.get_messages(ent, limit=200)          # الأحدث أولًا
            forced = time.time() - last_sent.get(g, time.time()) >= db["force"] * 60
            if not forced:
                cutoff = datetime.now(timezone.utc) - timedelta(minutes=db["window"])
                cnt = sum(1 for m in msgs if m.date >= cutoff and m.sender_id not in ours)
                if cnt < db["need"]:
                    st(phone)["skip"] += 1
                    return note(f"تخطي {phone} ← {g} ({cnt}/{db['need']})")
            if not db["messages"]:
                return
            own = "" if re.fullmatch(r"-?\d+", str(g)) else str(g).lstrip("@").lower()

            # لو آخر ما في الكروب رسائل بوت فيها قنوات: ينضم لها أولًا
            if db["autojoin"]:
                lead = []
                for m in msgs[:10]:
                    if not is_bot(m):
                        break
                    lead.append(m)
                refs = refs_of(lead, own)
                if refs:
                    n = await join_all(c, phone, refs)
                    if n:
                        st(phone)["join"] += len(n)
                        note(f"{phone} انضم لـ {len(n)} قناة (قبل الإرسال)")

            target = None
            if db["reply"]:
                target = next((m for m in msgs if m.sender_id not in ours and not is_bot(m)), None)
            reply_to = target.id if target else None
            msg = db["messages"][db["idx"] % len(db["messages"])]
            db["idx"] += 1; save()
            sent = await c.send_message(ent, msg, reply_to=reply_to)
            last_sent[g] = time.time()
            st(phone)["sent"] += 1; st(phone)["today"] += 1
            note(f"أُرسلت {phone} ← {g}" + (" (تجاوز الشرط)" if forced else ""))

            # رد البوت بطلب قناة؟ ينضم ويعيد الإرسال مرة واحدة فقط
            if db["autojoin"]:
                await asyncio.sleep(GATE_WAIT)
                new = await c.get_messages(ent, min_id=sent.id, limit=15)
                refs = refs_of([m for m in new if is_bot(m)], own)
                if refs and time.time() - last_resend.get(phone, 0) >= RESEND_COOLDOWN:
                    n = await join_all(c, phone, refs)
                    last_resend[phone] = time.time()
                    await c.send_message(ent, msg, reply_to=reply_to)
                    last_sent[g] = time.time()
                    st(phone)["join"] += len(n); st(phone)["sent"] += 1; st(phone)["today"] += 1
                    note(f"{phone} انضم لـ {len(n)} قناة وأعاد الإرسال ← {g}")
        except FloodWaitError as e:
            pause_until[phone] = time.time() + e.seconds + 5
            note(f"{phone}: FloodWait {e.seconds} ثانية، إيقاف مؤقت")
        except PeerFloodError:
            pause_until[phone] = time.time() + 3600
            note(f"{phone}: تقييد سبام، إيقاف ساعة")
            await tell(f"⚠️ تيليجرام قيّد الحساب {phone} (PeerFlood). أُوقف ساعة. خفّف المعدل.")
        except (AuthKeyUnregisteredError, UserDeactivatedError, UserDeactivatedBanError, SessionRevokedError):
            if phone not in db["disabled"]:
                db["disabled"].append(phone); save()
            note(f"{phone}: الجلسة منتهية أو الحساب محظور")
            await tell(f"⚠️ الحساب {phone} توقف (حظر أو جلسة منتهية).")
        except Exception as e:
            note(f"خطأ {phone} ← {g}: {type(e).__name__}")

async def worker():
    while True:
        await asyncio.sleep(1)
        if not db["running"] or not db["groups"] or not db["accounts"] or in_quiet():
            continue
        now = time.time()
        if "t" not in next_run:
            next_run["t"], next_run["i"] = now, 0
        if now < next_run["t"]:
            continue
        phones = list(db["accounts"])
        i = next_run["i"] % len(phones)
        p, g = phones[i], db["groups"][i % len(db["groups"])]
        next_run["i"] = i + 1
        next_run["t"] = now + db["interval"]
        last_sent.setdefault(g, now)
        t = asyncio.create_task(attempt(p, g))
        tasks.add(t); t.add_done_callback(tasks.discard)

async def boot():
    for p in list(db["accounts"]):
        try:
            c = await get_client(p)
            if c:
                asyncio.create_task(join_all_groups(p, c))
        except Exception as e:
            note(f"تعذر تشغيل {p}: {type(e).__name__}")
        await asyncio.sleep(1)

# ---------------- ربط بوت Strat (سحب حسابات جاهزة) ----------------
def clean_url(u):
    """يقبل الرابط بدون https أو مع مسار زائد ويعيد أصل الرابط فقط."""
    u = (u or "").strip()
    if not u:
        return ""
    if "://" not in u:
        u = "https://" + u
    p = urllib.parse.urlsplit(u)
    return f"{p.scheme}://{p.netloc}"

strat_lock = asyncio.Lock()
strat_ack, strat_bad = set(), set()   # تُرسل مع الطلب التالي
strat_counts = {}

def _fetch_strat_sessions():
    url = clean_url(db["strat_url"])
    key = db["strat_key"].strip()
    sent_ack, sent_bad = set(strat_ack), set(strat_bad)
    qs = urllib.parse.urlencode({"v": 2, "ack": ",".join(sent_ack), "bad": ",".join(sent_bad)})
    req = urllib.request.Request(
        f"{url}/partner/external-sessions?{qs}",
        headers={"X-Partner-Key": key},
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.load(resp)
    if not isinstance(data, dict):
        raise ValueError("bad response")
    strat_ack.difference_update(sent_ack)
    strat_bad.difference_update(sent_bad)
    strat_counts.clear()
    strat_counts.update(data.get("counts") or {})
    return data.get("sessions", [])

async def _import_external_session(phone_hint, sess):
    """يستورد جلسة واردة من Strat كحساب جديد في هذا البوت (دون تدخل المالك)."""
    if not sess:
        return False
    if phone_hint in db["accounts"] or "+" + phone_hint.lstrip("+") in db["accounts"]:
        return True
    client = TelegramClient(StringSession(sess), API_ID, API_HASH)
    try:
        await client.connect()
        if not await client.is_user_authorized():
            await client.disconnect()
            note(f"{phone_hint}: جلسة واردة من Strat غير صالحة (تجاهُل)")
            return False
        me = await client.get_me()
    except Exception as e:
        try:
            await client.disconnect()
        except Exception:
            pass
        note(f"{phone_hint}: فشل استيراد جلسة من Strat ← {type(e).__name__}")
        if isinstance(e, (AuthKeyUnregisteredError, UserDeactivatedError,
                          UserDeactivatedBanError, SessionRevokedError, ValueError)):
            return False
        return None

    phone = ("+" + me.phone) if me and me.phone else phone_hint
    if phone in db["accounts"]:
        await client.disconnect()
        return True

    db["accounts"][phone] = client.session.save()
    db["ids"][phone] = me.id
    db["names"][phone] = name_of(me)
    save()
    attach(phone, client)
    clients[phone] = client
    next_run.clear()
    asyncio.create_task(join_all_groups(phone, client))
    note(f"✅ استُورد رقم {phone} تلقائيًا من بوت Strat")
    await tell(f"📥 انضم رقم جديد تلقائيًا من Strat: {phone}")
    return True

async def strat_pull_once():
    async with strat_lock:
        return await _strat_pull_once()

async def _strat_pull_once():
    """جولة واحدة لسحب الحسابات الجاهزة من Strat. يُرجع (عدد المستورد، رسالة خطأ أو None)."""
    if not (db["strat_url"].strip() and db["strat_key"].strip()):
        return 0, "⚠️ لم تُضبط بعد رابط ورمز ربط Strat."
    try:
        sessions = await asyncio.to_thread(_fetch_strat_sessions)
    except urllib.error.HTTPError as e:
        why = {403: "رمز الربط غير مطابق في البوتين",
               404: "الرابط ليس لبوت Strat أو نسخة Strat قديمة",
               500: "خطأ داخل بوت Strat، افحص سجله"}.get(e.code, "تأكد من الرابط ومن تشغيل Strat")
        return 0, f"⚠️ رفض بوت Strat الطلب (HTTP {e.code}) — {why}"
    except Exception as e:
        return 0, f"⚠️ تعذر الاتصال ببوت Strat ← {type(e).__name__}"
    n = 0
    for item in sessions:
        phone = str((item or {}).get("phone_number") or "").strip()
        sess = (item or {}).get("session_string")
        if phone and sess:
            before = set(db["accounts"])
            result = await _import_external_session(phone, sess)
            if result is True:
                strat_ack.add(phone)
            elif result is False:
                strat_bad.add(phone)
            if set(db["accounts"]) - before:
                n += 1
    # أرسل التأكيد فورًا حتى لا يعيد Strat نفس الدفعة.
    if strat_ack or strat_bad:
        try:
            await asyncio.to_thread(_fetch_strat_sessions)
        except Exception as e:
            note(f"تعذر تأكيد الاستلام لـ Strat ← {type(e).__name__}")
    return n, None

async def strat_pull_worker():
    while True:
        await asyncio.sleep(STRAT_PULL_INTERVAL)
        _, err = await strat_pull_once()
        if err:
            note(err)

async def post_init(app):
    global APP
    APP = app
    asyncio.create_task(boot())
    asyncio.create_task(worker())
    asyncio.create_task(strat_pull_worker())

async def post_shutdown(app):
    for c in list(clients.values()):
        try:
            await c.disconnect()
        except Exception:
            pass

def main():
    app = Application.builder().token(BOT_TOKEN).post_init(post_init).post_shutdown(post_shutdown).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CallbackQueryHandler(buttons))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, texts))
    app.add_handler(MessageHandler(filters.Document.ALL, import_session_file))
    app.run_polling()

if __name__ == "__main__":
    main()
