import base64
import hashlib
import html
import logging
import os
import secrets
from datetime import datetime, timezone

from aiogram import types
from aiohttp import web


def _check_basic_auth(request: web.Request) -> web.Response | None:
    """
    Проверяет HTTP Basic Auth, если задана переменная окружения DASHBOARD_PASSWORD.
    Если пароль не задан — пропускает без авторизации.
    """
    expected_pass = os.environ.get("DASHBOARD_PASSWORD")
    if not expected_pass:
        return None

    expected_user = os.environ.get("DASHBOARD_USER", "admin")
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Basic "):
        try:
            decoded = base64.b64decode(auth_header[6:]).decode("utf-8")
            username, _, password = decoded.partition(":")
            if secrets.compare_digest(username, expected_user) and secrets.compare_digest(password, expected_pass):
                return None
        except Exception:
            pass

    return web.Response(
        status=401,
        text="Unauthorized",
        headers={"WWW-Authenticate": 'Basic realm="Anti-Spam Dashboard"'},
    )


class WebDashboard:
    def __init__(self, telegram_bot):
        self.tb = telegram_bot

    def register_routes(self, app: web.Application):
        app.router.add_get('/', self.handle_index)
        app.router.add_get('/limits', self.handle_limits)
        app.router.add_get('/api/hash', self.handle_api_hash)
        app.router.add_post('/api/restore', self.handle_api_restore)
        app.router.add_post('/api/reset_limit', self.handle_api_reset_limit)
        app.router.add_get('/health', self.health_check)

    async def handle_index(self, request: web.Request):
        """Обработчик для корневого URL ('/') — таблица с пользователями на карантине."""
        auth_err = _check_basic_auth(request)
        if auth_err is not None:
            return auth_err

        all_users = []
        now = datetime.now(timezone.utc)

        async with self.tb.user_manager.new_users_lock:
            for user_id, data in self.tb.user_manager.new_users.items():
                status = data.get('status', 'unknown')
                join_time = data.get('join_time')
                texts = data.get('text') or []

                if isinstance(join_time, datetime):
                    join_str = join_time.strftime('%d.%m %H:%M')
                    td = now - join_time.astimezone(timezone.utc)
                    time_str = f"{td.days}д {td.seconds // 3600}ч"
                else:
                    join_str = "N/A"
                    time_str = "N/A"

                reason = data.get('restrict_reason') or ''
                media_count = sum(1 for t in texts if t == "medioFuck")
                if not reason and status == 'restricted':
                    if media_count >= 3:
                        reason = "3 медиа подряд"
                    else:
                        reason = "Ограничен вручную / до обновления"

                msgs = [html.escape(str(t)[:80]) for t in texts[-3:] if t != "medioFuck"]
                if media_count > 0 and not msgs:
                    msgs = [f"<i>[отправлено медиа: {media_count}]</i>"]

                all_users.append({
                    'id': user_id,
                    'name': html.escape((data.get('username') or 'N/A')[:20]),
                    'handle': html.escape((data.get('user_handle') or '')[:15]),
                    'status': status,
                    'join': join_str,
                    'time': time_str,
                    'clean': data.get('clean_messages') or 0,
                    'reason': html.escape(reason) if reason else '',
                    'msgs': msgs,
                    'msg_count': len(texts),
                })

        data_hash = hashlib.md5(
            str([(u['id'], u['status'], u['msg_count']) for u in all_users]).encode()
        ).hexdigest()[:8]

        q_count = sum(1 for u in all_users if u['status'] == 'member')
        b_count = sum(1 for u in all_users if u['status'] == 'restricted')

        rows = []
        for u in all_users:
            status_badge = '🔒' if u['status'] == 'member' else '🚫' if u['status'] == 'restricted' else '❓'
            status_class = 'quarantine' if u['status'] == 'member' else 'blocked' if u['status'] == 'restricted' else ''
            msgs_html = '<br>'.join(u['msgs']) if u['msgs'] else '<i>нет</i>'

            rows.append(
                f'''<tr class="{status_class}" onclick="toggleDetails(this)">
<td>{status_badge}</td><td><code>{u['id']}</code></td><td>{u['name']}</td><td>{u['handle']}</td>
<td>{u['join']}</td><td>{u['time']}</td><td>{u['clean']}/2</td><td>{u['reason']}</td><td>{u['msg_count']}</td>
<td><button class="btn-ok" onclick="event.stopPropagation();restoreUser({u['id']})">✅ Снять</button></td>
</tr><tr class="details"><td colspan="10"><div class="msgs">{msgs_html}</div></td></tr>'''
            )

        table_html = ''.join(rows) if rows else '<tr><td colspan="10" class="empty">Нет пользователей</td></tr>'

        html_content = f'''<!DOCTYPE html><html lang="ru"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>🛡️ Dashboard</title>
<style>
*{{margin:0;padding:0;box-sizing:border-box}}
body{{font-family:system-ui,sans-serif;background:#0f0f1a;color:#ccc;padding:15px}}
h1{{text-align:center;color:#667eea;margin-bottom:20px;font-size:1.5rem}}
.stats{{display:flex;justify-content:center;gap:30px;margin-bottom:20px}}
.stat{{text-align:center}}.stat b{{font-size:1.8rem;display:block}}
.stat.q b{{color:#ffc107}}.stat.b b{{color:#ff5252}}
table{{width:100%;border-collapse:collapse;font-size:0.85rem}}
th,td{{padding:8px 6px;text-align:left;border-bottom:1px solid #222}}
th{{background:#1a1a2e;color:#888;font-weight:500;position:sticky;top:0}}
tr.quarantine{{background:rgba(255,193,7,0.05)}}
tr.blocked{{background:rgba(255,82,82,0.05)}}
tr:hover:not(.details){{background:rgba(255,255,255,0.05);cursor:pointer}}
tr.details{{display:none}}tr.details.show{{display:table-row}}
tr.details td{{background:#1a1a2e;padding:12px}}
.msgs{{color:#888;font-size:0.8rem;line-height:1.6}}
code{{background:#252540;padding:2px 6px;border-radius:3px;color:#667eea;font-size:0.8rem}}
.empty{{text-align:center;color:#555;padding:40px}}
.footer{{text-align:center;color:#333;margin-top:20px;font-size:0.75rem}}
.hash{{color:#444}}
.btn-ok{{background:#1f3a2e;color:#5fd99b;border:1px solid #2f6b4f;padding:4px 8px;border-radius:4px;cursor:pointer;font-size:0.75rem}}
.btn-ok:hover{{background:#295240}}
</style>
<script>
let lastHash="{data_hash}";
function toggleDetails(row){{let d=row.nextElementSibling;d.classList.toggle('show')}}
async function restoreUser(uid){{
  if(!confirm('Разблокировать и снять с карантина пользователя ' + uid + '?')) return;
  try{{
    let r=await fetch('/api/restore',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{user_id:uid}})}});
    let j=await r.json();
    if(j.ok){{location.reload()}}else{{alert('Ошибка: ' + (j.error||'unknown'))}}
  }}catch(e){{alert('Ошибка сети: ' + e)}}
}}
async function checkUpdates(){{
try{{let r=await fetch('/api/hash');let h=await r.text();
if(h!==lastHash){{location.reload()}}}}catch(e){{}}
setTimeout(checkUpdates,30000)}}
setTimeout(checkUpdates,30000);
</script>
</head><body>
<div style="text-align: right; margin-bottom: 10px;">
<a href="/limits" style="color: #667eea; text-decoration: none; border: 1px solid #667eea; padding: 5px 10px; border-radius: 5px;">⏳ Дашборд Лимитов</a>
</div>
<h1>🛡️ Anti-Spam Dashboard</h1>
<div class="stats">
<div class="stat q"><b>{q_count}</b>На карантине</div>
<div class="stat b"><b>{b_count}</b>Заблокировано</div>
</div>
<table>
<tr><th>⚡</th><th>ID</th><th>Имя</th><th>Хэндл</th><th>Вступил</th><th>Время</th><th>✓</th><th>Причина</th><th>Сообщ</th><th>Действие</th></tr>
{table_html}
</table>
<div class="footer">Обновление: {datetime.now().strftime('%H:%M:%S')} <span class="hash">#{data_hash}</span></div>
</body></html>'''

        return web.Response(text=html_content, content_type='text/html', charset='utf-8')

    async def handle_limits(self, request: web.Request):
        """Обработчик для URL ('/limits') — таблица ограничений по времени."""
        auth_err = _check_basic_auth(request)
        if auth_err is not None:
            return auth_err

        limits = await self.tb.db_manager.get_all_topic_limits()
        now = datetime.now(timezone.utc)

        rows = []
        for limit in limits:
            user_id = limit['user_id']
            username = limit.get('username') or 'Неизвестно'
            handle = limit.get('user_handle') or ''
            topic_type = limit['topic_type']
            last_msg_time = limit['last_msg_time']
            if last_msg_time.tzinfo is None:
                last_msg_time = last_msg_time.replace(tzinfo=timezone.utc)

            limit_hours = 24 if topic_type == 'ads' else 72
            time_passed = now - last_msg_time
            hours_passed = time_passed.total_seconds() / 3600

            is_blocked = hours_passed < limit_hours
            status_badge = '🔴' if is_blocked else '🟢'
            status_class = 'blocked' if is_blocked else 'quarantine'

            if is_blocked:
                left_hours = int(limit_hours - hours_passed)
                left_mins = int((limit_hours - hours_passed - left_hours) * 60)
                status_text = f"Осталось {left_hours}ч {left_mins}м"
            else:
                status_text = "Лимит прошел"

            time_str = last_msg_time.strftime('%d.%m %H:%M')
            safe_topic = html.escape(str(topic_type))

            rows.append(
                f'''<tr class="{status_class}">
<td>{status_badge}</td><td><code>{user_id}</code></td><td>{html.escape(username)}</td><td>{html.escape(handle)}</td><td>{safe_topic}</td><td>{time_str}</td><td>{status_text}</td>
<td><button class="btn-del" onclick="resetLimit({user_id}, '{safe_topic}')">🗑 Сбросить</button></td>
</tr>'''
            )

        table_html = ''.join(rows) if rows else '<tr><td colspan="8" class="empty">Нет активных лимитов</td></tr>'

        html_content = f'''<!DOCTYPE html><html lang="ru"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>⏳ Лимиты Дашборд</title>
<style>
*{{margin:0;padding:0;box-sizing:border-box}}
body{{font-family:system-ui,sans-serif;background:#0f0f1a;color:#ccc;padding:15px}}
h1{{text-align:center;color:#667eea;margin-bottom:20px;font-size:1.5rem}}
table{{width:100%;border-collapse:collapse;font-size:0.85rem}}
th,td{{padding:8px 6px;text-align:left;border-bottom:1px solid #222}}
th{{background:#1a1a2e;color:#888;font-weight:500;position:sticky;top:0}}
tr.quarantine{{background:rgba(40,167,69,0.05)}}
tr.blocked{{background:rgba(255,82,82,0.05)}}
tr:hover{{background:rgba(255,255,255,0.05)}}
code{{background:#252540;padding:2px 6px;border-radius:3px;color:#667eea;font-size:0.8rem}}
.empty{{text-align:center;color:#555;padding:40px}}
.footer{{text-align:center;color:#333;margin-top:20px;font-size:0.75rem}}
.btn-del{{background:#3b1d24;color:#ff7b89;border:1px solid #6b2c39;padding:4px 8px;border-radius:4px;cursor:pointer;font-size:0.75rem}}
.btn-del:hover{{background:#522530}}
</style>
<script>
async function resetLimit(uid, topic){{
  if(!confirm('Сбросить лимит для ' + uid + ' в топике ' + topic + '?')) return;
  try{{
    let r=await fetch('/api/reset_limit',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{user_id:uid,topic_type:topic}})}});
    let j=await r.json();
    if(j.ok){{location.reload()}}else{{alert('Ошибка: ' + (j.error||'unknown'))}}
  }}catch(e){{alert('Ошибка сети: ' + e)}}
}}
setTimeout(() => location.reload(), 30000);
</script>
</head><body>
<div style="text-align: left; margin-bottom: 10px;">
<a href="/" style="color: #667eea; text-decoration: none; border: 1px solid #667eea; padding: 5px 10px; border-radius: 5px;">🔙 Назад в Карантин</a>
</div>
<h1>⏳ Лимиты (Флуд-Контроль)</h1>
<table>
<tr><th>⚡</th><th>ID Пользователя</th><th>Имя</th><th>Хэндл</th><th>Тип топика</th><th>Последнее сообщение</th><th>Статус</th><th>Действие</th></tr>
{table_html}
</table>
<div class="footer">Обновление: {datetime.now().strftime('%H:%M:%S')}</div>
</body></html>'''

        return web.Response(text=html_content, content_type='text/html', charset='utf-8')

    async def handle_api_hash(self, request: web.Request):
        """API для проверки изменений данных."""
        auth_err = _check_basic_auth(request)
        if auth_err is not None:
            return auth_err

        async with self.tb.user_manager.new_users_lock:
            data = [
                (uid, d.get('status'), len(d.get('text') or []))
                for uid, d in self.tb.user_manager.new_users.items()
            ]
        h = hashlib.md5(str(data).encode()).hexdigest()[:8]
        return web.Response(text=h, content_type='text/plain')

    async def handle_api_restore(self, request: web.Request):
        """API: разблокировать и снять пользователя с карантина прямо из дашборда."""
        auth_err = _check_basic_auth(request)
        if auth_err is not None:
            return auth_err

        try:
            payload = await request.json()
            user_id = int(payload['user_id'])
        except Exception:
            return web.json_response({"ok": False, "error": "invalid user_id"}, status=400)

        try:
            full_permissions = types.ChatPermissions(
                can_send_messages=True,
                can_send_audios=True,
                can_send_documents=True,
                can_send_photos=True,
                can_send_videos=True,
                can_send_video_notes=True,
                can_send_voice_notes=True,
                can_send_polls=True,
                can_send_other_messages=True,
                can_add_web_page_previews=True,
                can_invite_users=True,
            )
            await self.tb.bot.restrict_chat_member(self.tb.target_chat_id, user_id, permissions=full_permissions)
            await self.tb.user_manager.remove_user(user_id)
            logging.info(f"Dashboard: пользователь {user_id} разблокирован и снят с карантина.")
            return web.json_response({"ok": True})
        except Exception as e:
            logging.error(f"Dashboard: ошибка разблокировки {user_id}: {e}", exc_info=True)
            return web.json_response({"ok": False, "error": str(e)}, status=500)

    async def handle_api_reset_limit(self, request: web.Request):
        """API: сбросить флуд-лимит пользователя в топике прямо из дашборда."""
        auth_err = _check_basic_auth(request)
        if auth_err is not None:
            return auth_err

        try:
            payload = await request.json()
            user_id = int(payload['user_id'])
            topic_type = str(payload['topic_type']).strip()
            if not topic_type:
                raise ValueError("empty topic_type")
        except Exception:
            return web.json_response({"ok": False, "error": "invalid parameters"}, status=400)

        try:
            await self.tb.db_manager.reset_topic_limit(user_id, topic_type)
            logging.info(f"Dashboard: сброшен лимит пользователя {user_id} в топике {topic_type}.")
            return web.json_response({"ok": True})
        except Exception as e:
            logging.error(f"Dashboard: ошибка сброса лимита {user_id}/{topic_type}: {e}", exc_info=True)
            return web.json_response({"ok": False, "error": str(e)}, status=500)

    async def health_check(self, request: web.Request):
        return web.Response(text="OK", status=200)

