# بوت إدارة الحسابات

## التشغيل محليًا
1. `pip install -r requirements.txt`
2. انسخ `.env.example` إلى `.env` واملأ القيم.
3. `python bot.py` ثم أرسل `/start` للبوت.

## الرفع على GitHub
- لا ترفع `.env` ولا `db.json` أبدًا (فيهما التوكن وجلسات الحسابات). ملف `.gitignore` يمنع ذلك.
- ارفع: `bot.py` و`requirements.txt` و`.gitignore` و`.env.example` و`Procfile` و`README.md`.

## الاستضافة
- أضف المتغيرات (`BOT_TOKEN`, `API_ID`, `API_HASH`, `OWNER_ID`, `DATA_DIR`, `TZ`) في إعدادات الموقع، لا في الكود.
- نوع الخدمة: Worker (أمر التشغيل `python bot.py`)، لا Web.
- اربط قرصًا دائمًا (Volume) وضع `DATA_DIR` على مساره، وإلا ضاعت جلسات الحسابات عند كل إعادة نشر.
- شغّل نسخة واحدة فقط من البوت.
