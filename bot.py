import asyncio
import html
import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict

from aiogram import Bot, Dispatcher, F, Router, types
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiohttp import web

from db import DatabaseManager
from spam import CYR_TO_LAT, SpamDetector, TextProcessor, UserManager
from web_dashboard import WebDashboard


class TelegramBot:
    # Дефолтное сообщение при выходе из карантина
    DEFAULT_QUARANTINE_EXIT_MSG = "Вы вышли с карантина, вам даны полные права"

    # Предупреждение Дяди Стёпы при нарушении карантина
    QUARANTINE_WARNING_MSG = (
        "👮‍♂️ *Дядя Стёпа предупреждает:*\n"
        "Вы находитесь на карантине, поэтому медиафайлы, ссылки и другие ограниченные сообщения запрещены.\n\n"
        "⏳ Карантин длится *7 дней*.\n"
        "✨ Досрочно выйти можно, если вы напишете *2 разных осмысленных текстовых сообщения* в чат."
    )

    # ID чата, куда пересылаются сообщения из всех прочих чатов (не TARGET)
    FORWARD_CHAT_ID = -5180070081

    # Окно досылки фото и других материалов в топике ads после валидного поста (сек)
    ADS_GRACE_SECONDS = 180
    # Буфер сборки альбома (media_group_id) перед проверкой правил топика (сек)
    ALBUM_BUFFER_SECONDS = 1.2
    # Время кеширования списка администраторов целевого чата (сек)
    ADMIN_CACHE_TTL = 600

    def __init__(self):
        self.bot = Bot(token=os.environ.get("TELEGRAM_BOT_TOKEN"))
        self.dp = Dispatcher()
        self.router = Router()
        self.dp.include_router(self.router)

        self.master_id = int(os.environ.get("MASTER_ID"))
        master_thread = os.environ.get("MASTER_THREAD_ID")
        self.master_thread_id = int(master_thread) if master_thread else None
        self.target_chat_id = int(os.environ.get("TARGET_CHAT_ID"))
        self.webhook_url = os.environ.get("WEBHOOK_URL")
        self.webhook_path = f"/{os.environ.get('TELEGRAM_BOT_TOKEN')}"

        # Кастомное сообщение при выходе из карантина (загружается из БД)
        self.quarantine_exit_msg = self.DEFAULT_QUARANTINE_EXIT_MSG
        self.no_filter_set = set()
        self._save_lock = asyncio.Lock()
        self._topic_map_cache: Dict[int, Any] = {}
        self._media_group_buffers: Dict[str, list] = {}
        self._media_group_lock = asyncio.Lock()
        self._admin_ids_cache: set = set()
        self._admin_cache_updated_at: float = 0.0
        self._admin_cache_lock = asyncio.Lock()

        self.spam_detector = SpamDetector()
        dsn = os.environ.get("DSN")
        self.db_manager = DatabaseManager(dsn)
        self.user_manager = UserManager(save_callback=self.save_user_state)
        self.dashboard = WebDashboard(self)
        self._register_handlers()

    async def is_chat_admin(self, user_id: int) -> bool:
        """Проверяет, является ли пользователь администратором целевого чата (с кешем на 10 минут)."""
        if not user_id:
            return False
        if user_id == self.master_id:
            return True
        now_ts = asyncio.get_running_loop().time()
        if now_ts - self._admin_cache_updated_at > self.ADMIN_CACHE_TTL:
            async with self._admin_cache_lock:
                now_ts = asyncio.get_running_loop().time()
                if now_ts - self._admin_cache_updated_at > self.ADMIN_CACHE_TTL:
                    try:
                        admins = await self.bot.get_chat_administrators(self.target_chat_id)
                        self._admin_ids_cache = {a.user.id for a in admins if getattr(a, 'user', None)}
                        self._admin_cache_updated_at = now_ts
                    except Exception as e:
                        logging.warning(f"Не удалось обновить кеш админов чата {self.target_chat_id}: {e}")
        return user_id in self._admin_ids_cache

    async def get_topic_type_cached(self, thread_id: int):
        """Возвращает тип топика из кеша или БД."""
        if not thread_id:
            return None
        if thread_id in self._topic_map_cache:
            return self._topic_map_cache[thread_id]
        topic_type = await self.db_manager.get_topic_map(thread_id)
        self._topic_map_cache[thread_id] = topic_type
        return topic_type

    async def notify_master(self, text: str, parse_mode: str = None, bot_instance=None, reply_markup=None):
        """Отправляет сообщение администратору, учитывая возможный топик (подгруппу)."""
        bot_to_use = bot_instance or self.bot
        kwargs = {"chat_id": self.master_id, "text": text}
        if parse_mode:
            kwargs["parse_mode"] = parse_mode
        if reply_markup:
            kwargs["reply_markup"] = reply_markup
        if getattr(self, "master_thread_id", None):
            kwargs["message_thread_id"] = self.master_thread_id

        try:
            await bot_to_use.send_message(**kwargs)
        except TelegramBadRequest as e:
            if parse_mode:
                logging.warning(f"Ошибка форматирования ({parse_mode}) при отправке мастеру: {e}. Повтор без parse_mode.")
                kwargs.pop("parse_mode", None)
                try:
                    await bot_to_use.send_message(**kwargs)
                except Exception as e2:
                    logging.error(f"Ошибка повторной отправки сообщения мастеру: {e2}")
            else:
                logging.error(f"Ошибка отправки сообщения мастеру: {e}")
        except Exception as e:
            logging.error(f"Ошибка отправки сообщения мастеру: {e}")

    async def delete_message_delayed(self, chat_id: int, message_id: int, delay_seconds: int):
        """Удаляет сообщение через заданное количество секунд."""
        await asyncio.sleep(delay_seconds)
        try:
            await self.bot.delete_message(chat_id=chat_id, message_id=message_id)
        except Exception as e:
            logging.error(f"Ошибка при удалении временного сообщения: {e}")

    async def _safe_delete_message(self, message: types.Message):
        """Безопасно удаляет сообщение, не прерывая обработку при ошибке."""
        try:
            await message.delete()
        except TelegramBadRequest as e:
            if "message to delete not found" not in str(e).lower():
                logging.error(f"Ошибка удаления сообщения {message.message_id}: {e}")
        except Exception as e:
            logging.error(f"Непредвиденная ошибка удаления сообщения {message.message_id}: {e}")

    async def _send_temp_topic_warning(self, message: types.Message, html_text: str, delay_seconds: int = 30):
        """Отправляет временное HTML-предупреждение в топик и удаляет его через delay_seconds."""
        warn_msg = None
        try:
            warn_msg = await message.reply(html_text, parse_mode="HTML")
        except Exception as e:
            logging.warning(f"Не удалось ответить на сообщение {message.message_id}: {e}. Пробуем отправить в топик напрямую.")
            try:
                kwargs = {
                    "chat_id": message.chat.id,
                    "text": html_text,
                    "parse_mode": "HTML",
                }
                if message.message_thread_id:
                    kwargs["message_thread_id"] = message.message_thread_id
                warn_msg = await self.bot.send_message(**kwargs)
            except Exception as e2:
                logging.error(f"Ошибка отправки предупреждения в топик: {e2}")
        if warn_msg:
            asyncio.create_task(self.delete_message_delayed(warn_msg.chat.id, warn_msg.message_id, delay_seconds))

    async def send_quarantine_warning(self, chat_id: int, reply_to_message_id: int = None, message_thread_id: int = None):
        """Отправляет предупреждение Дяди Стёпы в чат/топик и удаляет его через 30 секунд."""
        try:
            kwargs = {
                "chat_id": chat_id,
                "text": self.QUARANTINE_WARNING_MSG,
                "parse_mode": "Markdown"
            }
            if reply_to_message_id:
                kwargs["reply_to_message_id"] = reply_to_message_id
            if message_thread_id:
                kwargs["message_thread_id"] = message_thread_id
            warn_msg = await self.bot.send_message(**kwargs)
            asyncio.create_task(self.delete_message_delayed(chat_id, warn_msg.message_id, 30))
        except Exception as e:
            logging.error(f"Ошибка отправки предупреждения карантина: {e}")

    def is_user_no_filter(self, user_id: int = None, username: str = None, sender_chat=None) -> bool:
        """Проверяет, находится ли пользователь или канал в белом списке /no_filter."""
        if user_id and str(user_id) in self.no_filter_set:
            return True
        if username and username.lower().lstrip('@') in self.no_filter_set:
            return True
        if sender_chat:
            if sender_chat.id and str(sender_chat.id) in self.no_filter_set:
                return True
            if sender_chat.username and sender_chat.username.lower().lstrip('@') in self.no_filter_set:
                return True
        return False

    def _register_handlers(self):
        self.router.message(Command(commands=['help']))(self.show_help)
        self.router.message(Command(commands=['suka']))(self.add_nickname)
        self.router.message(Command(commands=['sukan']))(self.remove_nickname)
        self.router.message(Command(commands=['list']))(self.show_nicknames)
        self.router.message(Command(commands=['strange']))(self.show_strange)
        self.router.message(Command(commands=['restrict']))(self.restrict)
        self.router.message(Command(commands=['addc']))(self.add_to_clean)
        self.router.message(Command(commands=['change']))(self.change_exit_message)
        self.router.message(Command(commands=['set_topic']))(self.set_topic)
        self.router.message(Command(commands=['reset_limit']))(self.reset_limit)
        self.router.message(Command(commands=['nolim']))(self.nolim_user)
        self.router.message(Command(commands=['no_filter']))(self.no_filter_cmd)
        self.router.message(Command(commands=['no_filter_del']))(self.no_filter_del_cmd)
        self.router.message(Command(commands=['no_filter_list']))(self.no_filter_list_cmd)
        self.router.message(Command(commands=['send']))(self.send_arbitrary_message)
        self.router.message(Command(commands=['chatinfo']))(self.chat_info)
        self.router.chat_member()(self.handle_chat_member)
        self.router.message(F.text)(self.handle_message)
        self.router.message(F.photo | F.video | F.audio | F.document |
                            F.sticker | F.location | F.contact |
                            F.animation | F.voice | F.video_note |
                            F.poll | F.dice | F.game | F.venue |
                            F.story | F.paid_media)(self.handle_media)
        self.router.edited_message(F.text | F.caption)(self.handle_edited_message)
        self.router.callback_query(F.data.startswith('restore:'))(self.handle_restore_callback)

        self.dp.startup.register(self.on_startup)
        self.dp.shutdown.register(self.on_shutdown)

    async def show_help(self, message: types.Message):
        """Показывает список доступных команд"""
        if message.from_user.id != self.master_id:
            return

        help_text = rf"""
🤖 *Команды бота Anti-Spam:*

📋 *Управление карантином:*
• `/strange` — показать новых пользователей на карантине
• `/addc <user_id>` — убрать пользователя из карантина и дать полные права
• `/restrict <id1,id2,...>` — ограничить права пользователям
• `/change <текст>` — изменить сообщение при выходе из карантина

🚫 *Чёрные списки:*
• `/suka <никнейм>` — добавить никнейм в чёрный список
• `/sukan <никнейм>` — удалить никнейм из чёрного списка
• `/list` — показать список запрещённых никнеймов

🔓 *Белый список без ограничений:*
• `/no_filter <ID/@username>` — разрешить писать без фильтров, тегов и спам-проверок
• `/no_filter_del <ID/@username>` — удалить из списка без ограничений
• `/no_filter_list` — показать список исключений без ограничений

⚙️ *Настройка системы:*
• `/set_topic <тип>` — привязать текущий топик к антиспам-правилам
• `/nolim <ID>` — снять флуд-контроль в ads и parcels
• `/send <ID_чата> <текст>` — отправить сообщение в указанный чат
• `/chatinfo <ID_чата>` — показать права бота в указанном чате

ℹ️ `/help` — показать это сообщение

⚙️ *Автоматические проверки:*
• Спам-проверка только в TARGET\_CHAT (ID: `{self.target_chat_id}`)
• Сообщения из других чатов → пересылка в лог-чат без действий
• Карантин 7 дней для новых пользователей
• Бан при плохом никнейме/имени
• Удаление медиа от новых пользователей
• Блокировка при 3 одинаковых сообщениях
• Проверка на спам (ML модель)
• Автопромоут после 2 чистых сообщений

💬 *Текущее сообщение при выходе из карантина:*
`{self.quarantine_exit_msg}`
"""
        await message.reply(help_text, parse_mode="Markdown")

    async def add_to_clean(self, message: types.Message):
        """Принудительно убирает пользователя из карантина и даёт полные права"""
        if message.from_user.id != self.master_id:
            return

        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2 or not command_parts[1]:
            await message.reply("❌ Укажите ID пользователя: `/addc 123456789`", parse_mode="Markdown")
            return

        try:
            user_id = int(command_parts[1].strip())
        except ValueError:
            await message.reply("❌ ID должен быть числом")
            return

        # Проверяем, есть ли пользователь в карантине
        user_data = None
        async with self.user_manager.new_users_lock:
            user_data = self.user_manager.new_users.get(user_id)

        if not user_data:
            await message.reply(f"⚠️ Пользователь `{user_id}` не найден в списке карантина.", parse_mode="Markdown")
            return

        try:
            # Восстанавливаем полные права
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
                can_invite_users=True
            )
            await self.bot.restrict_chat_member(self.target_chat_id, user_id, permissions=full_permissions)
            
            # Удаляем из отслеживания
            await self.user_manager.remove_user(user_id)
            
            logging.info(f"Админ {message.from_user.id} вручную удалил пользователя {user_id} из карантина.")
            
            await message.reply(
                f"✅ Пользователь удалён из карантина:\n"
                f"ID: `{user_id}`\n"
                f"Имя: {user_data.get('username', 'N/A')}\n"
                f"Полные права восстановлены.",
                parse_mode="Markdown"
            )
        except Exception as e:
            logging.error(f"Ошибка при удалении пользователя {user_id} из карантина: {e}", exc_info=True)
            await message.reply(f"❌ Ошибка: {e}")

    async def handle_restore_callback(self, callback: types.CallbackQuery):
        """Обрабатывает нажатие на кнопку 'Разблокировать и снять с карантина' от администратора."""
        if callback.from_user.id != self.master_id:
            await callback.answer("У вас нет прав!", show_alert=True)
            return

        try:
            _, user_id_str = callback.data.split(':')
            user_id = int(user_id_str)
        except Exception as e:
            logging.error(f"Ошибка парсинга callback data '{callback.data}': {e}")
            await callback.answer("Ошибка в данных кнопки", show_alert=True)
            return

        try:
            # Восстанавливаем полные права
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
                can_invite_users=True
            )
            await self.bot.restrict_chat_member(self.target_chat_id, user_id, permissions=full_permissions)
            
            # Удаляем из отслеживания
            await self.user_manager.remove_user(user_id)
            
            # Изменяем сообщение у администратора, убирая кнопку
            original_text = callback.message.text or callback.message.caption or "Сообщение"
            new_text = original_text + "\n\n✅ *РЕШЕНО: Пользователь разблокирован, права возвращены, снят с карантина.*"
            try:
                await callback.message.edit_text(new_text, parse_mode="Markdown")
            except Exception as e:
                # Если парс мод не сработал из-за старого текста
                await callback.message.edit_text(original_text + "\n\n✅ РЕШЕНО: Пользователь разблокирован, права возвращены, снят с карантина.")
                
            await callback.answer("Пользователь разблокирован и снят с карантина!")
            logging.info(f"Админ {callback.from_user.id} разблокировал и снял с карантина пользователя {user_id} через inline кнопку.")
            
        except Exception as e:
            logging.error(f"Ошибка при инлайн восстановлении пользователя {user_id}: {e}", exc_info=True)
            await callback.answer(f"❌ Ошибка восстановления: {e}", show_alert=True)

    async def change_exit_message(self, message: types.Message):
        """Изменяет сообщение при выходе из карантина"""
        if message.from_user.id != self.master_id:
            return

        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2 or not command_parts[1].strip():
            await message.reply(
                f"📝 *Текущее сообщение при выходе из карантина:*\n"
                f"`{self.quarantine_exit_msg}`\n\n"
                f"Чтобы изменить, отправьте: `/change Ваш новый текст`",
                parse_mode="Markdown"
            )
            return

        new_message = command_parts[1].strip()
        self.quarantine_exit_msg = new_message
        
        try:
            await self.db_manager.set_setting('quarantine_exit_msg', new_message)
            await message.reply(
                f"✅ Сообщение при выходе из карантина изменено на:\n"
                f"`{new_message}`",
                parse_mode="Markdown"
            )
            logging.info(f"Мастер изменил сообщение выхода из карантина на: {new_message}")
        except Exception as e:
            logging.error(f"Ошибка сохранения настройки quarantine_exit_msg: {e}", exc_info=True)
            await message.reply(f"⚠️ Сообщение изменено, но не сохранено в БД: {e}")

    async def set_topic(self, message: types.Message):
        """Привязывает текущий топик к определенному типу для антиспам правил"""
        if message.from_user.id != self.master_id:
            return
            
        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2 or not command_parts[1].strip():
            await message.reply(
                "Использование: `/set_topic <тип>`\n"
                "Типы: `news`, `visa`, `sos`, `parcels`, `ads`, `feedback`, `life`, "
                "`spanish`, `tourism`, `family`, `dating`, `chat`",
                parse_mode="Markdown"
            )
            return
            
        topic_type = command_parts[1].strip()
        thread_id = message.message_thread_id
        if not thread_id:
            await message.reply("Эту команду нужно вызывать внутри топика (подгруппы).")
            return
            
        try:
            await self.db_manager.set_topic_map(thread_id, topic_type)
            self._topic_map_cache[thread_id] = topic_type
            await message.reply(f"✅ Топик ID {thread_id} успешно привязан к типу `{topic_type}`!", parse_mode="Markdown")
            logging.info(f"Мастер привязал топик {thread_id} к типу {topic_type}")
        except Exception as e:
            logging.error(f"Ошибка привязки топика: {e}", exc_info=True)
            await message.reply(f"⚠️ Ошибка привязки: {e}")

    async def reset_limit(self, message: types.Message):
        """Сбрасывает таймер флуд-контроля для указанного пользователя и топика."""
        if message.from_user.id != self.master_id:
            return
            
        command_parts = message.text.split()
        if len(command_parts) != 3:
            await message.reply(
                "Использование: `/reset_limit <ID_пользователя> <тип_топика>`\n"
                "Пример: `/reset_limit 123456789 ads`",
                parse_mode="Markdown"
            )
            return
            
        try:
            user_id = int(command_parts[1].strip())
            topic_type = command_parts[2].strip()
        except ValueError:
            await message.reply("❌ ID пользователя должен быть числом.")
            return

        try:
            await self.db_manager.reset_topic_limit(user_id, topic_type)
            await message.reply(f"✅ Лимит публикации для пользователя `{user_id}` в топике `{topic_type}` сброшен!", parse_mode="Markdown")
            logging.info(f"Мастер сбросил лимит пользователя {user_id} для топика {topic_type}")
        except Exception as e:
            logging.error(f"Ошибка при сбросе лимита: {e}", exc_info=True)
            await message.reply(f"⚠️ Ошибка сброса лимита: {e}")

    async def nolim_user(self, message: types.Message):
        """Снимает флуд контроль в ads и parcels для пользователя."""
        if message.from_user.id != self.master_id:
            return
            
        command_parts = message.text.split()
        if len(command_parts) != 2:
            await message.reply(
                "Использование: `/nolim <ID_пользователя>`\n"
                "Пример: `/nolim 123456789`",
                parse_mode="Markdown"
            )
            return
            
        try:
            user_id = int(command_parts[1].strip())
        except ValueError:
            await message.reply("❌ ID пользователя должен быть числом.")
            return

        try:
            await self.db_manager.reset_topic_limit(user_id, 'ads')
            await self.db_manager.reset_topic_limit(user_id, 'parcels')
            await message.reply(f"✅ Флуд-контроль для пользователя `{user_id}` в темах `ads` и `parcels` успешно снят!", parse_mode="Markdown")
            logging.info(f"Мастер снял флуд контроль пользователя {user_id} для ads и parcels")
        except Exception as e:
            logging.error(f"Ошибка при сбросе лимитов: {e}", exc_info=True)
            await message.reply(f"⚠️ Ошибка сброса лимита: {e}")

    async def no_filter_cmd(self, message: types.Message):
        """Добавляет пользователя или канал в белый список без каких-либо ограничений и проверок"""
        if message.from_user.id != self.master_id:
            return

        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2 or not command_parts[1].strip():
            await message.reply(
                "Использование: `/no_filter <ID_пользователя | @username | username_канала>`\n"
                "Пример: `/no_filter 123456789` или `/no_filter @my_channel`",
                parse_mode="Markdown"
            )
            return

        identifier = command_parts[1].strip().lstrip('@').lower()
        try:
            await self.db_manager.add_no_filter(identifier, message.from_user.id)
            self.no_filter_set.add(identifier)
            await message.reply(f"✅ `{identifier}` добавлен в список `/no_filter` (полный доступ без ограничений, тегов и спам-фильтра).", parse_mode="Markdown")
            logging.info(f"Мастер {message.from_user.id} добавил '{identifier}' в no_filter")
        except Exception as e:
            logging.error(f"Ошибка при добавлении в no_filter: {e}", exc_info=True)
            await message.reply(f"❌ Ошибка: {e}")

    async def no_filter_del_cmd(self, message: types.Message):
        """Удаляет пользователя или канал из белого списка без ограничений"""
        if message.from_user.id != self.master_id:
            return

        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2 or not command_parts[1].strip():
            await message.reply(
                "Использование: `/no_filter_del <ID_пользователя | @username>`",
                parse_mode="Markdown"
            )
            return

        identifier = command_parts[1].strip().lstrip('@').lower()
        try:
            removed = await self.db_manager.remove_no_filter(identifier)
            self.no_filter_set.discard(identifier)
            if removed:
                await message.reply(f"✅ `{identifier}` удален из списка `/no_filter`.", parse_mode="Markdown")
                logging.info(f"Мастер {message.from_user.id} удалил '{identifier}' из no_filter")
            else:
                await message.reply(f"⚠️ `{identifier}` не найден в списке `/no_filter`.", parse_mode="Markdown")
        except Exception as e:
            logging.error(f"Ошибка при удалении из no_filter: {e}", exc_info=True)
            await message.reply(f"❌ Ошибка: {e}")

    async def no_filter_list_cmd(self, message: types.Message):
        """Показывает список пользователей и каналов без ограничений"""
        if message.from_user.id != self.master_id:
            return

        try:
            records = await self.db_manager.get_all_no_filter()
            if not records:
                await message.reply("Список `/no_filter` пуст.", parse_mode="Markdown")
                return

            lines = ["📋 *Пользователи и каналы без ограничений (`/no_filter`):*"]
            for r in records:
                date_str = r['created_at'].strftime('%Y-%m-%d %H:%M') if r.get('created_at') else 'N/A'
                lines.append(f"• `{r['identifier']}` (добавлен: {date_str})")
            await message.reply("\n".join(lines), parse_mode="Markdown")
        except Exception as e:
            logging.error(f"Ошибка при получении списка no_filter: {e}", exc_info=True)
            await message.reply(f"❌ Ошибка: {e}")

    async def chat_info(self, message: types.Message):
        """Показывает права бота в указанном чате"""
        if message.from_user.id != self.master_id:
            return

        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2 or not command_parts[1].strip():
            await message.reply(
                "Использование: `/chatinfo <ID_чата>`\n"
                "Пример: `/chatinfo -1001234567890`",
                parse_mode="Markdown"
            )
            return

        try:
            chat_id = int(command_parts[1].strip())
        except ValueError:
            await message.reply("❌ ID чата должен быть числом.")
            return

        try:
            # Получаем информацию о чате
            chat = await self.bot.get_chat(chat_id)
            # Получаем информацию о боте в этом чате
            bot_user = await self.bot.get_me()
            member = await self.bot.get_chat_member(chat_id, bot_user.id)

            status = member.status
            chat_type = chat.type
            chat_title = chat.title or chat.full_name or str(chat_id)

            lines = [
                f"🤖 *Права бота в чате:*",
                f"📛 Чат: `{chat_title}`",
                f"🆔 ID: `{chat_id}`",
                f"📂 Тип: `{chat_type}`",
                f"📌 Статус бота: `{status}`",
                "",
            ]

            if hasattr(member, 'can_delete_messages') or status == 'creator':
                # Бот является администратором или создателем — показываем права
                is_admin = status in ['administrator', 'creator']
                rights = {
                    "Отправка сообщений": True, # Админы в группах всегда могут писать
                    "Удалять сообщения": getattr(member, 'can_delete_messages', is_admin),
                    "Банить участников": getattr(member, 'can_restrict_members', is_admin),
                    "Закреплять сообщения": getattr(member, 'can_pin_messages', is_admin),
                    "Менять информацию": getattr(member, 'can_change_info', is_admin),
                    "Приглашать пользователей": getattr(member, 'can_invite_users', is_admin),
                    "Продвигать участников": getattr(member, 'can_promote_members', False),
                    "Управлять видеочатом": getattr(member, 'can_manage_video_chats', is_admin),
                    "Читать сообщения": getattr(member, 'can_read_messages', True),
                }
                
                # Специфические права для каналов
                if chat_type == 'channel':
                    rights["Публикация (каналы)"] = getattr(member, 'can_post_messages', False)
                    rights["Редактирование (каналы)"] = getattr(member, 'can_edit_messages', False)

                lines.append("🔑 *Права администратора:*")
                for perm_name, perm_val in rights.items():
                    icon = "✅" if perm_val else "❌"
                    lines.append(f"{icon} {perm_name}")
                
                if status == 'creator':
                    lines.append("\n👑 *Вы являетесь создателем этого чата*")
            else:
                lines.append(f"ℹ️ Бот не является администратором в этом чате.")
                lines.append(f"Статус: `{status}`")

            await message.reply("\n".join(lines), parse_mode="Markdown")
            logging.info(f"Мастер запросил chatinfo для чата {chat_id}")

        except TelegramBadRequest as e:
            await message.reply(f"❌ Ошибка Telegram: `{e}`", parse_mode="Markdown")
        except Exception as e:
            logging.error(f"Ошибка при получении chatinfo для {chat_id}: {e}", exc_info=True)
            await message.reply(f"❌ Ошибка: {e}")

    async def send_arbitrary_message(self, message: types.Message):
        """Отправляет произвольное сообщение в указанный чат"""
        if message.from_user.id != self.master_id:
            return

        command_parts = message.text.split(maxsplit=2)
        if len(command_parts) < 3:
            await message.reply(
                "Использование: `/send <ID_чата> <текст_сообщения>`\n"
                "Пример: `/send -1001234567890 Привет, это тестовое сообщение`",
                parse_mode="Markdown"
            )
            return

        try:
            chat_id = int(command_parts[1].strip())
        except ValueError:
            await message.reply("❌ ID чата должен быть числом.")
            return

        text_to_send = command_parts[2]

        try:
            await self.bot.send_message(chat_id=chat_id, text=text_to_send)
            await message.reply(f"✅ Сообщение успешно отправлено в чат `{chat_id}`.", parse_mode="Markdown")
            logging.info(f"Админ отправил сообщение в чат {chat_id}: {text_to_send[:50]}...")
        except Exception as e:
            logging.error(f"Ошибка при отправке сообщения в чат {chat_id}: {e}", exc_info=True)
            await message.reply(f"❌ Ошибка при отправке сообщения: {e}")

    async def _process_media_group(self, media_group_id: str, topic_type: str):
        """Собирает все сообщения альбома (media_group_id) и проверяет их целиком."""
        await asyncio.sleep(self.ALBUM_BUFFER_SECONDS)
        async with self._media_group_lock:
            messages = self._media_group_buffers.pop(media_group_id, [])

        if not messages:
            return

        first_msg = messages[0]
        if not first_msg.from_user:
            return

        user_id = first_msg.from_user.id
        first_name = html.escape(first_msg.from_user.first_name or "пользователь")
        username = first_msg.from_user.username

        try:
            combined_text = "\n".join(
                (m.caption or m.text or "").lower() for m in messages
            )

            # Проверка USDT/USDC в подписях альбома для пользователей на карантине
            async with self.user_manager.new_users_lock:
                quarantine_user = self.user_manager.new_users.get(user_id)
            if quarantine_user and TextProcessor.contains_usdt_or_usdc(combined_text):
                for m in messages:
                    await self._safe_delete_message(m)
                await self.send_quarantine_warning(first_msg.chat.id, message_thread_id=first_msg.message_thread_id)
                try:
                    await self.bot.restrict_chat_member(
                        first_msg.chat.id, user_id, permissions=types.ChatPermissions(can_send_messages=False)
                    )
                    await self.user_manager.update_user_status(user_id, "restricted", "USDT/USDC (подпись медиа)")
                except Exception as e:
                    logging.error(f"Ошибка ограничения {user_id} за USDT/USDC в альбоме: {e}")
                kb = InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{user_id}")
                ]])
                await self.notify_master(
                    f"🚫 Пользователь {html.escape(quarantine_user.get('username') or 'N/A')} (<code>{user_id}</code>) "
                    f"ограничен в топике <b>{html.escape(topic_type)}</b>.\nПричина: <b>USDT/USDC в подписи альбома</b>\n"
                    f"<pre>{html.escape(combined_text[:1000])}</pre>",
                    parse_mode="HTML",
                    reply_markup=kb,
                )
                return

            # В топике ads проверяем окно досылки (180 сек) — если активно, пропускаем весь альбом
            if topic_type == 'ads':
                if await self.db_manager.is_in_topic_grace(user_id, 'ads', self.ADS_GRACE_SECONDS):
                    return

            if topic_type == 'parcels':
                tags = ['#ищу', '#передам', '#еду', '#куда', '#из', '#возьму']
                topic_title = "Посылки"
                limit_hours = 72
            elif topic_type == 'ads':
                tags = ['#услуги', '#работа', '#квартира']
                topic_title = "Объявления"
                limit_hours = 24
            else:
                return

            if not any(tag in combined_text for tag in tags):
                tags_html = ", ".join(f"<code>{t}</code>" for t in tags)
                extra_hint = (
                    "\n💡 После отправки сообщения с тегом у вас будет 3 минуты, чтобы дослать остальные фото и материалы."
                    if topic_type == 'ads' else ""
                )
                await self._send_temp_topic_warning(
                    first_msg,
                    f"⚠️ Привет, {first_name}! В топике «{topic_title}» обязательно использование хотя бы одного из тегов: {tags_html}.\n\n"
                    f"Ваше сообщение было удалено. Пожалуйста, добавьте тег и отправьте снова.{extra_hint}"
                )
                for m in messages:
                    await self._safe_delete_message(m)
                return

            allowed = await self.db_manager.check_topic_limit(
                user_id, topic_type, limit_hours, first_msg.from_user.first_name, username
            )
            if not allowed:
                await self._send_temp_topic_warning(
                    first_msg,
                    f"⏳ Привет, {first_name}! В топике «{topic_title}» можно писать не чаще 1 раза в {limit_hours} часа.\n\n"
                    f"Ваше сообщение было удалено. Пожалуйста, подождите перед следующей публикацией."
                )
                for m in messages:
                    await self._safe_delete_message(m)
                return
        except Exception as e:
            logging.error(f"Ошибка при обработке альбома {media_group_id} в топике {topic_type}: {e}", exc_info=True)

    async def check_topic_rules(self, message: types.Message) -> bool:
        """Проверяет правила подгрупп для сообщения. Возвращает True, если сообщение было удалено или взято в буфер альбома."""
        if message.chat.id != self.target_chat_id:
            return False

        user_id = message.from_user.id if message.from_user else None
        username = message.from_user.username if message.from_user else None
        if (
            user_id == self.master_id
            or self.is_user_no_filter(user_id, username, message.sender_chat)
            or await self.is_chat_admin(user_id)
        ):
            return False

        thread_id = message.message_thread_id
        if not thread_id:
            return False

        topic_type = await self.get_topic_type_cached(thread_id)
        if not topic_type:
            return False

        msg_tags = ""
        if message.text:
            msg_tags = message.text.lower()
        elif message.caption:
            msg_tags = message.caption.lower()

        first_name = html.escape(message.from_user.first_name or "пользователь") if message.from_user else "пользователь"

        try:
            # news: только для чтения (кроме master_id и /no_filter)
            if topic_type == 'news':
                await self._send_temp_topic_warning(
                    message,
                    f"📢 Привет, {first_name}! Раздел «Новости и Налоги» работает в режиме «только чтение».\n"
                    f"Обсуждение новостей переносим в «Болталку»."
                )
                await self._safe_delete_message(message)
                return True

            # visa, sos, feedback: no video, video_note, voice
            if topic_type in ['visa', 'sos', 'feedback']:
                if message.video or message.video_note or message.voice:
                    await self._safe_delete_message(message)
                    return True

            # parcels: no video_note, voice
            if topic_type == 'parcels':
                if message.video_note or message.voice:
                    await self._safe_delete_message(message)
                    return True

                if not message.from_user:
                    return False

                # Альбом (media_group_id) — буферизуем и проверяем целиком
                if message.media_group_id:
                    async with self._media_group_lock:
                        is_first = message.media_group_id not in self._media_group_buffers
                        self._media_group_buffers.setdefault(message.media_group_id, []).append(message)
                    if is_first:
                        asyncio.create_task(self._process_media_group(message.media_group_id, topic_type))
                    return True

                # Tag validation
                tags = ['#ищу', '#передам', '#еду', '#куда', '#из', '#возьму']
                if not any(tag in msg_tags for tag in tags):
                    tags_html = ", ".join(f"<code>{t}</code>" for t in tags)
                    await self._send_temp_topic_warning(
                        message,
                        f"⚠️ Привет, {first_name}! В топике «Посылки» обязательно использование хотя бы одного из тегов: {tags_html}.\n\n"
                        f"Ваше сообщение было удалено. Пожалуйста, добавьте тег и отправьте снова."
                    )
                    await self._safe_delete_message(message)
                    return True

                # Flood control 72h
                if not await self.db_manager.check_topic_limit(user_id, topic_type, 72, message.from_user.first_name, message.from_user.username):
                    await self._send_temp_topic_warning(
                        message,
                        f"⏳ Привет, {first_name}! В топике «Посылки» можно писать не чаще 1 раза в 72 часа.\n\n"
                        f"Ваше сообщение было удалено. Пожалуйста, подождите перед следующей публикацией."
                    )
                    await self._safe_delete_message(message)
                    return True

            if topic_type == 'ads':
                if not message.from_user:
                    return False

                # Альбом (media_group_id) — буферизуем и проверяем целиком
                if message.media_group_id:
                    async with self._media_group_lock:
                        is_first = message.media_group_id not in self._media_group_buffers
                        self._media_group_buffers.setdefault(message.media_group_id, []).append(message)
                    if is_first:
                        asyncio.create_task(self._process_media_group(message.media_group_id, topic_type))
                    return True

                # Окно досылки материалов (180 сек после первого валидного поста с тегом)
                if await self.db_manager.is_in_topic_grace(user_id, 'ads', self.ADS_GRACE_SECONDS):
                    return False

                tags = ['#услуги', '#работа', '#квартира']
                if not any(tag in msg_tags for tag in tags):
                    tags_html = ", ".join(f"<code>{t}</code>" for t in tags)
                    await self._send_temp_topic_warning(
                        message,
                        f"⚠️ Привет, {first_name}! В топике «Объявления» обязательно использование хотя бы одного из тегов: {tags_html}.\n\n"
                        f"Ваше сообщение было удалено. Пожалуйста, добавьте тег и отправьте снова.\n"
                        f"💡 После отправки сообщения с тегом у вас будет 3 минуты, чтобы дослать остальные фото и материалы."
                    )
                    await self._safe_delete_message(message)
                    return True

                # Flood control 24h
                if not await self.db_manager.check_topic_limit(user_id, topic_type, 24, message.from_user.first_name, message.from_user.username):
                    await self._send_temp_topic_warning(
                        message,
                        f"⏳ Привет, {first_name}! В топике «Объявления» можно писать не чаще 1 раза в 24 часа.\n\n"
                        f"Ваше сообщение было удалено. Пожалуйста, подождите перед следующей публикацией."
                    )
                    await self._safe_delete_message(message)
                    return True

        except Exception as e:
            logging.error(f"Ошибка при проверке правил топика {topic_type}: {e}", exc_info=True)

        return False

    async def add_nickname(self, message: types.Message):
        if message.from_user.id != self.master_id:
            return

        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2 or not command_parts[1]:
            await message.reply("Пожалуйста, укажите никнейм после команды /suka")
            return

        nickname = command_parts[1]
        if await self.user_manager.add_bad_nickname(nickname):
            try:
                await self.db_manager.save_bad_words(self.user_manager.bad_nicknames)
            except Exception as e:
                logging.error(f"Ошибка сохранения bad_words после /suka: {e}")
            await message.reply(f"Никнейм '{nickname}' добавлен в список плохих.")
            logging.info(f"Мастер {message.from_user.id} добавил никнейм: {nickname}")
        else:
            await message.reply(f"Никнейм '{nickname}' уже есть в списке.")

    async def remove_nickname(self, message: types.Message):
        if message.from_user.id != self.master_id:
            return

        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2 or not command_parts[1]:
            await message.reply("Пожалуйста, укажите никнейм после команды /sukan")
            return

        nickname = command_parts[1]
        if await self.user_manager.remove_bad_nickname(nickname):
            try:
                await self.db_manager.save_bad_words(self.user_manager.bad_nicknames)
            except Exception as e:
                logging.error(f"Ошибка сохранения bad_words после /sukan: {e}")
            await message.reply(f"Никнейм '{nickname}' удален из списка плохих.")
            logging.info(f"Мастер {message.from_user.id} удалил никнейм: {nickname}")
        else:
            await message.reply(f"Никнейм '{nickname}' не найден в списке.")

    async def show_nicknames(self, message: types.Message):
        if message.from_user.id != self.master_id:
            return

        bad_nicknames = await self.user_manager.get_bad_nicknames()
        if not bad_nicknames:
            await message.reply("Список плохих никнеймов пуст.")
        else:
            response = "Список плохих никнеймов:\n- " + "\n- ".join(bad_nicknames)
            await message.reply(response)

    def format_users_message(self,users_data):

        message_lines = ["📝 Пользователи с текстом сообщений:\n"]

        for user_id, data in users_data.items():
            if data['text'] and data["status"]=="member":  # если есть текст
                    # Форматируем время в читаемый вид
                join_time = data['join_time'].strftime('%Y-%m-%d %H:%M:%S') if isinstance(data['join_time'],
                                                                                              datetime) else data[
                        'join_time']

                    # Экранируем специальные символы для Markdown
                username = (data.get('username') or 'N/A').replace('*', '\\*').replace('_', '\\_')
                user_handle = (data.get('user_handle') or '').replace('*', '\\*').replace('_', '\\_')

                message_lines.append(
                    f"🔹 *ID*: `{user_id}`\n"
                    f"   *Имя*: {username}\n"
                    f"   *Ник*: {user_handle}\n"
                    f"   *Вступил*: `{join_time}`\n"
                    f"   *Сообщения* ({len(data['text'])}):\n"
                    )

                for i, text in enumerate(data['text'], 1):
                    escaped_text = str(text).replace('`', '\\`').replace('*', '\\*')
                    message_lines.append(
                        f"      {i}. `{escaped_text[:100]}{'...' if len(escaped_text) > 100 else ''}`\n")

                message_lines.append("\n")

        if len(message_lines) == 1:  # если только заголовок
            return "🤷 Нет пользователей с текстом сообщений."

        return "".join(message_lines)
    async def restrict(self, message: types.Message):
        # Проверяем права отправителя (только админ)
        if message.from_user.id != self.master_id:  # MASTER_ID - ваш ID
            await message.reply("⛔ У вас нет прав на эту команду")
            return

        # Получаем список ID из сообщения
        try:
            parts = message.text.split(maxsplit=1)
            user_ids = [int(uid.strip()) for uid in parts[1].split(',') if uid.strip()]
            if not user_ids:
                raise ValueError("Пустой список ID")
        except (IndexError, ValueError):
            await message.reply("❌ Неверный формат. Пример: /restrict 12345,67890,112233")
            return

        results = []
        success_count = 0
        fail_count = 0

        # Ограничиваем каждого пользователя
        for user_id in user_ids:
            try:
                await message.bot.restrict_chat_member(
                    chat_id=self.target_chat_id,  # ID вашего чата
                    user_id=user_id,
                    permissions=types.ChatPermissions(
                        can_send_messages=False,
                        can_send_audios=False,
                        can_send_documents=False,
                        can_send_photos=False,
                        can_send_videos=False,
                        can_send_video_notes=False,
                        can_send_voice_notes=False,
                        can_send_polls=False,
                        can_send_other_messages=False,
                        can_add_web_page_previews=False,
                        can_change_info=False,
                        can_invite_users=False,
                        can_pin_messages=False
                    )
                )
                await self.user_manager.update_user_status(user_id, "restricted", "Ограничен админом")
                success_count += 1
                results.append(f"✅ {user_id} - успешно ограничен")
            except TelegramBadRequest as e:
                fail_count += 1
                if "user not found" in str(e):
                    results.append(f"❌ {user_id} - пользователь не найден")
                elif "not enough rights" in str(e):
                    results.append(f"❌ {user_id} - нет прав для ограничения")
                else:
                    results.append(f"❌ {user_id} - ошибка: {e}")
            except Exception as e:
                fail_count += 1
                results.append(f"❌ {user_id} - непредвиденная ошибка: {e}")

        # Формируем итоговый отчет
        report = [
            f"🔹 Результат ограничения пользователей:",
            f"Успешно: {success_count}",
            f"Не удалось: {fail_count}",
            "",
            *results
        ]

        # Отправляем отчет частями если слишком длинный
        current_message = []
        for line in report:
            if len('\n'.join(current_message + [line])) > 4000:
                await message.reply('\n'.join(current_message))
                current_message = [line]
            else:
                current_message.append(line)

        if current_message:
            await message.reply('\n'.join(current_message))

    async def show_strange(self, message: types.Message):
        if message.from_user.id != self.master_id:
            return

        users_data = await self.user_manager.get_all_users_data()
        users_with_text = self.format_users_message(users_data)

        # Разбиваем длинный отчёт на части до 4000 символов (лимит Telegram 4096)
        chunk = []
        chunk_len = 0
        for line in users_with_text.splitlines(keepends=True):
            if chunk_len + len(line) > 4000 and chunk:
                await self.notify_master(text="".join(chunk), parse_mode="Markdown")
                chunk = [line]
                chunk_len = len(line)
            else:
                chunk.append(line)
                chunk_len += len(line)
        if chunk:
            await self.notify_master(text="".join(chunk), parse_mode="Markdown")





        # self.router.message(Command(commands=['strange']))(self.show_strange)

    async def handle_chat_member(self, update: types.ChatMemberUpdated):
        new_status = update.new_chat_member.status
        old_status = update.old_chat_member.status
        user = update.new_chat_member.user
        user_id = user.id
        username = user.full_name
        user_handle = f"@{user.username}" if user.username else "Нет username"
        chat_id = update.chat.id
        event_time_dt = update.date

        if chat_id == self.target_chat_id:
            if new_status == "member" and old_status in ["left", "kicked", "creator"]:
                await self.user_manager.add_user(user_id, {
                    'username': username,
                    'user_handle': user_handle,
                    'join_time': event_time_dt,
                    'notified': False,
                    'status': new_status,
                    'text': [],
                    'text_id': [],
                    'clean_messages': 0  # Счётчик чистых сообщений для раннего выхода из карантина
                })
                logging.info(f"Новый участник {username} ({user_id}) добавлен в список отслеживания.")

                name_to_check = user.username or ""
                full_name_to_check = username
                bad_nicknames = await self.user_manager.get_bad_nicknames()
                if any(bad.lower() in name_to_check.lower() for bad in bad_nicknames) or \
                        any(bad.lower() in full_name_to_check.lower() for bad in bad_nicknames):
                    logging.warning(
                        f"Обнаружен плохой никнейм/имя у нового участника: {username} ({user_handle}, {user_id}). Попытка бана.")
                    try:
                        await self.bot.ban_chat_member(self.target_chat_id, user_id)
                        await self.notify_master(
                            f"⚠️ Автоматически забанен пользователь с плохим ником/именем:\nИмя: {username}\nХэндл: {user_handle}\nID: {user_id}"
                        )
                        logging.info(f"Пользователь {username} ({user_id}) забанен из-за ника/имени.")
                        await self.user_manager.remove_user(user_id)
                    except Exception as e:
                        logging.error(f"Ошибка бана пользователя {user_id} с плохим ником/именем: {e}", exc_info=True)
                        await self.notify_master(
                            f"❌ Не удалось забанить пользователя {username} ({user_id}) с плохим ником/именем. Ошибка: {e}"
                        )
            elif new_status == "restricted":
                actor = getattr(update, "from_user", None)
                is_self_bot = actor is not None and actor.id == self.bot.id
                if is_self_bot:
                    # Причину выставит сам обработчик бота; не затираем её
                    await self.user_manager.update_user_status(user_id, new_status)
                else:
                    actor_str = (
                        f"@{actor.username}" if actor and actor.username
                        else (actor.full_name if actor and actor.full_name else "Telegram/система")
                    )
                    can_send = getattr(update.new_chat_member, "can_send_messages", None)
                    if can_send is False:
                        reason = f"Ограничен вручную ({actor_str})"
                    else:
                        reason = f"Частичное ограничение ({actor_str})"
                    await self.user_manager.update_user_status(user_id, new_status, reason)
            elif new_status == "member" and old_status == "restricted":
                # Админ вручную снял ограничения в Telegram
                await self.user_manager.update_user_status(user_id, "member", clear_reason=True)

    def _format_master_quarantine_report(self, time_passed, chat_display, sender_id, user_data, topic_name, message_id, text, reason_str) -> str:
        """Формирует HTML-отчёт для администратора без риска сломать Markdown-парсинг."""
        return (
            f"Сообщение от нового пользователя ({html.escape(str(time_passed).split('.')[0])} после входа):\n"
            f"ID chat: <code>{html.escape(str(chat_display))}</code>\n"
            f"ID: <code>{sender_id}</code>\n"
            f"Имя: {html.escape(str(user_data.get('username') or 'N/A'))}\n"
            f"Хэндл: {html.escape(str(user_data.get('user_handle') or 'N/A'))}\n"
            f"Топик: {html.escape(str(topic_name))}\n"
            f"Текст (ID: {message_id}):\n<pre>{html.escape(text[:3000])}</pre>\n"
            f"Причина: <b>{html.escape(str(reason_str))}</b>"
        )

    async def handle_edited_message(self, message: types.Message):
        """Проверяет отредактированные сообщения пользователей на карантине (защита от обхода спам-фильтра)."""
        if message.chat.id != self.target_chat_id or not message.from_user:
            return
        sender_id = message.from_user.id
        if (
            sender_id == self.master_id
            or self.is_user_no_filter(sender_id, message.from_user.username, message.sender_chat)
            or await self.is_chat_admin(sender_id)
        ):
            return

        async with self.user_manager.new_users_lock:
            user_data = self.user_manager.new_users.get(sender_id)
        if not user_data:
            return

        thread_id = message.message_thread_id
        topic_type = await self.get_topic_type_cached(thread_id) if thread_id else None
        if topic_type in ['ads', 'parcels']:
            return

        text = message.text or message.caption or ""
        entities = message.entities or message.caption_entities
        has_link_preview = getattr(message, 'link_preview_options', None) and getattr(message.link_preview_options, 'url', None)

        reason_str = None
        if has_link_preview:
            reason_str = "Редактирование: скрытая ссылка (Link Preview)"
        elif entities:
            reason_str = "Редактирование: Entities (ссылки/форматирование)"
        elif TextProcessor.count_non_latin_cyrillic(text) > 5:
            reason_str = "Редактирование: спецсимволы (не лат/кир)"
        elif TextProcessor.contains_usdt_or_usdc(text):
            reason_str = "Редактирование: USDT/USDC"
        elif self.spam_detector.make_spam_prediction(text) == 1:
            reason_str = "Редактирование: ML-спам детектор"

        if not reason_str:
            return

        chat_id = message.chat.id
        chat_title = message.chat.title or message.chat.full_name or ""
        chat_username = f" (@{message.chat.username})" if message.chat.username else ""
        chat_info_str = f"{chat_title}{chat_username}".strip()
        chat_display = f"{chat_id} ({chat_info_str})" if chat_info_str else str(chat_id)
        time_joined = user_data.get("join_time", datetime.now(timezone.utc))
        if time_joined.tzinfo is None:
            time_joined = time_joined.replace(tzinfo=timezone.utc)
        time_passed = datetime.now(timezone.utc) - time_joined

        await self.user_manager.update_user_text(sender_id, text, message.message_id)
        await self._safe_delete_message(message)
        await self.send_quarantine_warning(chat_id, message_thread_id=thread_id)
        permissions = types.ChatPermissions(can_send_messages=False)
        try:
            await self.bot.restrict_chat_member(chat_id, sender_id, permissions=permissions)
            await self.user_manager.update_user_status(sender_id, "restricted", reason_str)
        except Exception as e:
            logging.error(f"Ошибка ограничения {sender_id} после редактирования: {e}")

        report = self._format_master_quarantine_report(
            time_passed, chat_display, sender_id, user_data, topic_type or "Обычный чат", message.message_id, text, reason_str
        )
        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{sender_id}")
        ]])
        await self.notify_master(report, parse_mode="HTML", reply_markup=kb)

    async def handle_message(self, message: types.Message):
        chat_id = message.chat.id
        chat_title = message.chat.title or message.chat.full_name or ""
        chat_username = f" (@{message.chat.username})" if message.chat.username else ""
        chat_info_str = f"{chat_title}{chat_username}".strip()
        chat_display = f"{chat_id} ({chat_info_str})" if chat_info_str else str(chat_id)
        text = message.text or ""  # Гарантируем строку

        # Защита от анонимных постов канала (from_user может быть None)
        if not message.from_user:
            if chat_id != self.target_chat_id and chat_id != self.FORWARD_CHAT_ID and chat_id != self.master_id:
                try:
                    await self.bot.send_message(
                        chat_id=self.FORWARD_CHAT_ID,
                        text=f"📨 Анонимный пост из чата:\nID чата: {chat_display}"
                    )
                    await self.bot.forward_message(
                        chat_id=self.FORWARD_CHAT_ID,
                        from_chat_id=chat_id,
                        message_id=message.message_id
                    )
                except Exception as e:
                    logging.error(f"Ошибка пересылки анонимного поста в лог-чат: {e}")
            return

        sender_id = message.from_user.id
        username = message.from_user.username

        # Если пользователь/канал в белом списке /no_filter — пропускаем без ограничений
        if self.is_user_no_filter(sender_id, username, message.sender_chat):
            return

        # ── Если сообщение НЕ из целевого чата — пересылаем в лог-чат и выходим ──
        if chat_id != self.target_chat_id:
            # Не пересылаем сообщения из самого лог-чата и из личных сообщений с мастером
            if chat_id != self.FORWARD_CHAT_ID and chat_id != self.master_id:
                try:
                    # Если сообщение является ответом — добавляем контекст reply
                    reply_context = ""
                    if message.reply_to_message:
                        r = message.reply_to_message
                        r_sender = ""
                        if r.from_user:
                            r_sender = f"{r.from_user.full_name} (@{r.from_user.username or r.from_user.id})"
                        elif r.sender_chat:
                            r_sender = r.sender_chat.title or str(r.sender_chat.id)
                        r_text = r.text or r.caption or f"[{r.content_type}]"
                        reply_context = f"\n📎 Отвечал на ({r_sender}): {r_text[:200]}"
                    log_text = (
                        f"📨 Сообщение из другого чата:\n"
                        f"ID чата: {chat_display}\n"
                        f"От: {message.from_user.full_name} "
                        f"(@{message.from_user.username or '—'}, ID: {sender_id})"
                        f"{reply_context}"
                    )
                    await self.bot.send_message(
                        chat_id=self.FORWARD_CHAT_ID,
                        text=log_text
                    )
                    # Пересылаем само сообщение целиком (с форматированием, ссылками и т.д.)
                    await self.bot.forward_message(
                        chat_id=self.FORWARD_CHAT_ID,
                        from_chat_id=chat_id,
                        message_id=message.message_id
                    )
                except Exception as e:
                    logging.error(f"Ошибка пересылки сообщения в лог-чат: {e}")
            return  # Больше ничего не делаем

        if await self.check_topic_rules(message):
            return

        # Получаем данные пользователя (если он отслеживается)
        user_data = None
        async with self.user_manager.new_users_lock:  # Блокируем доступ на время чтения
            if sender_id in self.user_manager.new_users:
                # Получаем копию, чтобы работать с ней вне блока lock
                user_data = self.user_manager.new_users.get(sender_id)  # Используем .get для безопасности

        thread_id = message.message_thread_id
        topic_name = "Обычный чат"
        if thread_id:
            topic_type = await self.get_topic_type_cached(thread_id)
            if topic_type:
                topic_name = topic_type

        # Если пользователя нет в словаре новых — это обычный участник чата, пропускаем
        if not user_data:
            logging.debug(f"Сообщение от обычного (не карантинного) пользователя {sender_id}, пропускаем")
            return  # Прекращаем обработку, никаких уведомлений мастеру

        # Сколько времени прошло после присоеденения юзера
        time_joined = user_data.get("join_time", datetime.now(timezone.utc))
        if time_joined.tzinfo is None:  # Убедимся что есть таймзона
            time_joined = time_joined.replace(tzinfo=timezone.utc)
        time_passed = datetime.now(timezone.utc) - time_joined

        skip_quarantine = topic_name in ['ads', 'parcels']

        entities = message.entities or message.caption_entities  # Берём entities текста или подписи
        has_link_preview = getattr(message, 'link_preview_options', None) and getattr(message.link_preview_options, 'url', None)
        has_forward = getattr(message, 'forward_origin', None) is not None

        filtered_entities = []
        if entities:
            for ent in entities:
                # Разрешаем хэштеги в топиках Объявления (ads) и Посылки (parcels)
                if ent.type == 'hashtag' and topic_name in ['ads', 'parcels']:
                    continue
                filtered_entities.append(ent)

        if not skip_quarantine and (filtered_entities or has_link_preview or has_forward):
            if has_link_preview:
                reason_str = "Скрытая ссылка (Link Preview)"
            elif has_forward:
                reason_str = "Пересланное сообщение (Forward)"
            else:
                ent_types = sorted({ent.type for ent in filtered_entities if getattr(ent, "type", None)})
                ent_label = ", ".join(ent_types) if ent_types else "ссылки/форматирование"
                reason_str = f"Entities ({ent_label})"

            await self.user_manager.update_user_text(sender_id, text, message.message_id)
            await self._safe_delete_message(message)
            # Отправляем предупреждение Дяди Стёпы в чат/топик с автоудалением через 30 секунд
            await self.send_quarantine_warning(chat_id, message_thread_id=thread_id)
            permissions = types.ChatPermissions(can_send_messages=False)
            await self.bot.restrict_chat_member(chat_id, sender_id, permissions=permissions)
            logging.info(f"Пользователь {sender_id} ограничен (только чтение). Причина: {reason_str}")
            # Обновляем статус в менеджере ПОСЛЕ успешного ограничения
            await self.user_manager.update_user_status(sender_id, "restricted", reason_str)

            formatted_report = self._format_master_quarantine_report(
                time_passed, chat_display, sender_id, user_data, topic_name, message.message_id, text, reason_str
            )
            kb = InlineKeyboardMarkup(inline_keyboard=[[
               InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{sender_id}")
            ]])
            await self.notify_master(formatted_report, parse_mode="HTML", reply_markup=kb)

            return

        # Анализ сообщения
        non_latin_cyrillic_count = TextProcessor.count_non_latin_cyrillic(text)

        # --- Обработка нового пользователя ---

        if not skip_quarantine and non_latin_cyrillic_count > 5:  # Используйте константу из config
            await self.user_manager.update_user_text(sender_id, text, message.message_id)
            await self._safe_delete_message(message)
            # Отправляем предупреждение Дяди Стёпы в чат/топик с автоудалением через 30 секунд
            await self.send_quarantine_warning(chat_id, message_thread_id=thread_id)
            permissions = types.ChatPermissions(can_send_messages=False)
            await self.bot.restrict_chat_member(chat_id, sender_id, permissions=permissions)
            logging.info(f"Пользователь {sender_id} ограничен (только чтение). Причина: non-latin/cyrillic symbols")
            # Обновляем статус в менеджере ПОСЛЕ успешного ограничения
            await self.user_manager.update_user_status(sender_id, "restricted", "Спецсимволы (не лат/кир)")

            formatted_report = self._format_master_quarantine_report(
                time_passed, chat_display, sender_id, user_data, topic_name, message.message_id, text, "Non-latin/cyrillic symbols detected"
            )
            kb = InlineKeyboardMarkup(inline_keyboard=[[
               InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{sender_id}")
            ]])
            await self.notify_master(formatted_report, parse_mode="HTML", reply_markup=kb)

            return

        usdt_usdc = TextProcessor.contains_usdt_or_usdc(text)
        if usdt_usdc:
            await self.user_manager.update_user_text(sender_id, text, message.message_id)
            await self._safe_delete_message(message)
            # Отправляем предупреждение Дяди Стёпы в чат/топик с автоудалением через 30 секунд
            await self.send_quarantine_warning(chat_id, message_thread_id=thread_id)
            permissions = types.ChatPermissions(can_send_messages=False)
            await self.bot.restrict_chat_member(chat_id, sender_id, permissions=permissions)
            logging.info(f"Пользователь {sender_id} ограничен (только чтение). Причина: usdt usdc")
            # Обновляем статус в менеджере ПОСЛЕ успешного ограничения
            await self.user_manager.update_user_status(sender_id, "restricted", "USDT/USDC")

            formatted_report = self._format_master_quarantine_report(
                time_passed, chat_display, sender_id, user_data, topic_name, message.message_id, text, "USDT/USDC"
            )
            kb = InlineKeyboardMarkup(inline_keyboard=[[
               InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{sender_id}")
            ]])
            await self.notify_master(formatted_report, parse_mode="HTML", reply_markup=kb)

            return

        
        # !!! Исправленная проверка на повторение !!!
        text_repeated = False
        min_repetition_count = 3  # Порог срабатывания
        # Получаем историю текстов и ID сообщений

        messages_history = user_data.get('text', [])
        message_ids_history = user_data.get('text_id', [])

        # Проверяем, если накопилось достаточно сообщений для проверки + текущее
        if len(messages_history) >= min_repetition_count - 1:
            # Берем последние N-1 сообщений из истории и добавляем текущее
            recent_messages_to_check = messages_history[-(min_repetition_count - 1):] + [text]
            # Если все сообщения в этом срезе одинаковы
            if len(set(recent_messages_to_check)) == 1:
                text_repeated = True
                logging.warning(f"Обнаружено {min_repetition_count} одинаковых сообщения подряд от {sender_id}.")

        if not skip_quarantine and text_repeated:
            # Удаляем текущее сообщение
            await self._safe_delete_message(message)
            # Отправляем предупреждение Дяди Стёпы в чат/топик с автоудалением через 30 секунд
            await self.send_quarantine_warning(chat_id, message_thread_id=thread_id)
            deleted_count = 0
            logging.warning(f"Удаление предыдущих сообщений ({message_ids_history}) от {sender_id} из-за повторов.")
            for msg_id in message_ids_history:
                try:
                    await self.bot.delete_message(chat_id, msg_id)
                    deleted_count += 1
                except TelegramBadRequest as e:
                    if "message to delete not found" in str(e):
                        logging.info(f"Предыдущее сообщение {msg_id} от {sender_id} уже удалено.")
                    else:
                        logging.error(f"Ошибка удаления предыдущего сообщения {msg_id} от {sender_id}: {e}")
            # Ограничиваем пользователя
            permissions = types.ChatPermissions(can_send_messages=False)
            await self.bot.restrict_chat_member(chat_id, sender_id, permissions=permissions)
            logging.info(f"Пользователь {sender_id} ограничен (только чтение). Причина: repeated messages")
            await self.user_manager.update_user_status(sender_id, "restricted", "Повтор сообщений (3 подряд)")

            formatted_report = self._format_master_quarantine_report(
                time_passed, chat_display, sender_id, user_data, topic_name, message.message_id, text, "3 messages the same"
            )
            kb = InlineKeyboardMarkup(inline_keyboard=[[
               InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{sender_id}")
            ]])
            await self.notify_master(formatted_report, parse_mode="HTML", reply_markup=kb)

            return
        spam_prediction = self.spam_detector.make_spam_prediction(text)
        if not skip_quarantine and spam_prediction == 1:
            await self.user_manager.update_user_text(sender_id, text, message.message_id)
            await self._safe_delete_message(message)
            # Отправляем предупреждение Дяди Стёпы в чат/топик с автоудалением через 30 секунд
            await self.send_quarantine_warning(chat_id, message_thread_id=thread_id)
            permissions = types.ChatPermissions(can_send_messages=False)
            await self.bot.restrict_chat_member(chat_id, sender_id, permissions=permissions)
            logging.info(f"Пользователь {sender_id} ограничен (только чтение). Причина: SPAM")
            # Обновляем статус в менеджере ПОСЛЕ успешного ограничения
            await self.user_manager.update_user_status(sender_id, "restricted", "ML-спам детектор")

            formatted_report = self._format_master_quarantine_report(
                time_passed, chat_display, sender_id, user_data, topic_name, message.message_id, text, "SPAM"
            )
            kb = InlineKeyboardMarkup(inline_keyboard=[[
               InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{sender_id}")
            ]])
            await self.notify_master(formatted_report, parse_mode="HTML", reply_markup=kb)
            return

        # В топиках ads и parcels спам-проверки пропущены — не засчитываем такие сообщения для выхода из карантина
        if skip_quarantine:
            return

        # Сохраняем текст в историю для проверки повторов в будущем
        await self.user_manager.update_user_text(sender_id, text, message.message_id)

        # Увеличиваем счётчик чистых сообщений и проверяем на автопромоут
        clean_count = await self.user_manager.increment_clean_messages(sender_id)
        
        # Если пользователь отправил 2 чистых сообщения — даём полные права
        if clean_count >= 2:
            try:
                # Восстанавливаем полные права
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
                    can_invite_users=True
                )
                await self.bot.restrict_chat_member(chat_id, sender_id, permissions=full_permissions)
                
                # Удаляем из отслеживания
                await self.user_manager.remove_user(sender_id)
                
                logging.info(f"Пользователь {sender_id} ({user_data.get('username')}) прошёл проверку (2 чистых сообщения). Полные права восстановлены.")
                
                # Сообщение о выходе из карантина в публичный чат больше не отправляется по требованию задачи
                
                await self.notify_master(
                    f"✅ Пользователь прошёл проверку:\n"
                    f"ID: {sender_id}\n"
                    f"Имя: {user_data.get('username', 'N/A')}\n"
                    f"Хэндл: {user_data.get('user_handle', 'N/A')}\n"
                    f"Полные права восстановлены после 2 чистых сообщений."
                )
            except Exception as e:
                logging.error(f"Ошибка при восстановлении прав пользователю {sender_id}: {e}", exc_info=True)


    async def handle_media(self, message: types.Message):
        chat_id = message.chat.id

        # ── Если сообщение НЕ из целевого чата — пересылаем в лог-чат и выходим ──
        if chat_id != self.target_chat_id:
            if chat_id != self.FORWARD_CHAT_ID and chat_id != self.master_id:
                try:
                    chat_title = message.chat.title or message.chat.full_name or ""
                    chat_username = f" (@{message.chat.username})" if message.chat.username else ""
                    chat_info_str = f"{chat_title}{chat_username}".strip()
                    chat_display = f"{chat_id} ({chat_info_str})" if chat_info_str else str(chat_id)
                    # Защита от анонимных постов канала
                    if message.from_user:
                        sender_info = (
                            f"От: \u2764\ufe0f {message.from_user.full_name} "
                            f"(@{message.from_user.username or '—'}, ID: {message.from_user.id})"
                        )
                    else:
                        sender_info = "От: (анонимный пост канала)"
                    # Если сообщение является ответом — добавляем контекст reply
                    reply_context = ""
                    if message.reply_to_message:
                        r = message.reply_to_message
                        r_sender = ""
                        if r.from_user:
                            r_sender = f"{r.from_user.full_name} (@{r.from_user.username or r.from_user.id})"
                        elif r.sender_chat:
                            r_sender = r.sender_chat.title or str(r.sender_chat.id)
                        r_text = r.text or r.caption or f"[{r.content_type}]"
                        reply_context = f"\n📎 Отвечал на ({r_sender}): {r_text[:200]}"
                    log_text = (
                        f"📨 Медиа из другого чата:\n"
                        f"ID чата: {chat_display}\n"
                        f"{sender_info}\n"
                        f"Тип: {message.content_type}"
                        f"{reply_context}"
                    )
                    await self.bot.send_message(
                        chat_id=self.FORWARD_CHAT_ID,
                        text=log_text
                    )
                    # Пересылаем само медиа-сообщение (аудио, видео, войс, стикер и т.д.)
                    await self.bot.forward_message(
                        chat_id=self.FORWARD_CHAT_ID,
                        from_chat_id=chat_id,
                        message_id=message.message_id
                    )
                except Exception as e:
                    logging.error(f"Ошибка пересылки медиа в лог-чат: {e}")
            return

        # Проверки топик-правил (только для целевого чата)
        if await self.check_topic_rules(message):
            return

        # Защита от from_user=None (не должно случаться в целевом чате, но на всякий случай)
        if not message.from_user:
            return

        user_id = message.from_user.id
        username = message.from_user.username

        # Если пользователь/канал в белом списке /no_filter — пропускаем
        if self.is_user_no_filter(user_id, username, message.sender_chat):
            return

        user_data = None
        is_new_user = False
        async with self.user_manager.new_users_lock:
            if user_id in self.user_manager.new_users:
                user_data = self.user_manager.new_users[user_id]
                is_new_user = True

        if not is_new_user:
            return

        # Исключение для топиков Объявления и Посылки
        # Проверка правил этих топиков (тегов и тд) уже прошла успешно в check_topic_rules,
        # но явный USDT/USDC-спам в подписи к медиа от новичков всё равно блокируем.
        thread_id = message.message_thread_id
        if thread_id:
            topic_type = await self.get_topic_type_cached(thread_id)
            if topic_type in ['ads', 'parcels']:
                caption = message.caption or ""
                if TextProcessor.contains_usdt_or_usdc(caption):
                    await self._safe_delete_message(message)
                    await self.send_quarantine_warning(message.chat.id, message_thread_id=thread_id)
                    try:
                        await self.bot.restrict_chat_member(
                            message.chat.id, user_id, permissions=types.ChatPermissions(can_send_messages=False)
                        )
                        await self.user_manager.update_user_status(user_id, "restricted", "USDT/USDC (подпись медиа)")
                    except Exception as e:
                        logging.error(f"Ошибка ограничения {user_id} за USDT/USDC в медиа: {e}")
                    kb = InlineKeyboardMarkup(inline_keyboard=[[
                        InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{user_id}")
                    ]])
                    await self.notify_master(
                        f"🚫 Пользователь {html.escape(user_data.get('username') or 'N/A')} (<code>{user_id}</code>) "
                        f"ограничен в топике <b>{html.escape(topic_type)}</b>.\nПричина: <b>USDT/USDC в подписи медиа</b>\n"
                        f"<pre>{html.escape(caption[:1000])}</pre>",
                        parse_mode="HTML",
                        reply_markup=kb,
                    )
                return

        chat_id = message.chat.id
        logging.info(
            f"Новый пользователь {user_id} ({user_data['username']}) отправил медиа ({message.content_type}). Удаление.")
        try:
            # Сначала записываем медиа в историю
            await self.user_manager.update_user_text(user_id, "medioFuck", message.message_id)
            await self._safe_delete_message(message)
            
            # Отправляем предупреждение Дяди Стёпы в чат/топик с автоудалением через 30 секунд
            await self.send_quarantine_warning(chat_id, message_thread_id=thread_id)
            
            # Получаем обновлённые данные для проверки повторов
            async with self.user_manager.new_users_lock:
                updated_data = self.user_manager.new_users.get(user_id, {})
                messages_history = updated_data.get('text', [])
                message_ids_history = updated_data.get('text_id', [])
            
            # Проверяем, есть ли 3 медиа-сообщения подряд
            min_repetition_count = 3
            if len(messages_history) >= min_repetition_count:
                recent_messages = messages_history[-min_repetition_count:]
                # Если все последние 3 сообщения — медиа ("medioFuck")
                if all(msg == "medioFuck" for msg in recent_messages):
                    logging.warning(f"Обнаружено {min_repetition_count} медиа подряд от {user_id}. Применяем рестрикт.")
                    
                    # Удаляем предыдущие сообщения (медиа)
                    for msg_id in message_ids_history:
                        try:
                            await self.bot.delete_message(chat_id, msg_id)
                        except TelegramBadRequest as e:
                            if "message to delete not found" not in str(e):
                                logging.error(f"Ошибка удаления сообщения {msg_id}: {e}")
                    
                    # Ограничиваем пользователя
                    permissions = types.ChatPermissions(can_send_messages=False)
                    await self.bot.restrict_chat_member(chat_id, user_id, permissions=permissions)
                    logging.info(f"Пользователь {user_id} ограничен (только чтение). Причина: 3 медиа подряд")
                    await self.user_manager.update_user_status(user_id, "restricted", "3 медиа подряд")
                    
                    kb = InlineKeyboardMarkup(inline_keyboard=[[
                        InlineKeyboardButton(text="✅ Разблокировать и снять с карантина", callback_data=f"restore:{user_id}")
                    ]])
                    await self.notify_master(
                        f"🚫 Пользователь {user_data['username']} ({user_id}) заблокирован.\n"
                        f"Причина: отправил 3 медиа подряд на карантине.",
                        reply_markup=kb
                    )
                    return
            
            # Если не было 3 медиа подряд — просто уведомляем об удалении
            await self.notify_master(
                f"🗑 Медиа ({message.content_type}) от нового пользователя {user_data['username']} ({user_id}) было удалено."
            )
        except Exception as e:
            logging.error(f"Ошибка удаления медиа от {user_id}: {e}", exc_info=True)
            try:
                await self.notify_master(
                    f"❌ Не удалось удалить медиа ({message.content_type}) от {user_id}. Ошибка: {e}"
                )
            except Exception as e_inner:
                logging.error(f"Не удалось отправить сообщение об ошибке мастеру: {e_inner}", exc_info=True)

    async def save_user_state(self):
        """Немедленно и последовательно сохраняет текущее состояние пользователей в БД"""
        async with self._save_lock:
            try:
                current_users_state = await self.user_manager.get_all_users_data()
                await self.db_manager.save_users_to_db(current_users_state)
            except Exception as e:
                logging.error(f"Ошибка немедленного сохранения состояния: {e}", exc_info=True)

    async def send_hourly_report(self):
        """Фоновая задача для очистки старых пользователей и сохранения БД."""
        while True:
            await asyncio.sleep(3600)  # 1 час
            logging.info("Запуск ежечасной задачи очистки и сохранения...")
            try:
                removed_count = await self.user_manager.clean_old_users()
                if removed_count > 0:
                    logging.info(f"Ежечасная очистка: удалено {removed_count} пользователей.")
                else:
                    logging.info("Ежечасная очистка: нет пользователей для удаления.")

                # !!! Получаем АКТУАЛЬНОЕ состояние пользователей ПОСЛЕ очистки !!!
                current_users_state = await self.user_manager.get_all_users_data()
                # !!! Сохраняем это состояние в БД !!!
                await self.db_manager.save_users_to_db(current_users_state)
                await self.db_manager.save_bad_words(self.user_manager.bad_nicknames)
                logging.info(f"Ежечасное сохранение {len(current_users_state)} пользователей в БД GCS выполнено.")

            except Exception as e:  # Ловим любые ошибки из clean_old_users или save_users_to_db
                logging.error(f"Ошибка в фоновой задаче send_hourly_report: {e}", exc_info=True)
                # Можно добавить уведомление админу об ошибке фоновой задачи

    async def on_startup(self, bot: Bot):
        """Действия при запуске бота."""
        log_message = "Загрузка данных пользователей при старте..."
        logging.info(log_message)
        print(log_message)
        try:
            # Загружаем пользователей из БД в UserManager
            await self.db_manager.init_db()  # создает таблицу, если её нет
            loaded_users = await self.db_manager.load_users_from_db()
            # loaded_users={}
            # !!! Используем блокировку для инициализации !!!
            async with self.user_manager.new_users_lock:
                self.user_manager.new_users = loaded_users
            log_message = f"Загружено {len(loaded_users)} пользователей из БД."
            logging.info(log_message)
            self.user_manager.bad_nicknames= await self.db_manager.load_bad_words()
            
            # Загружаем список no_filter
            no_filter_records = await self.db_manager.get_all_no_filter()
            self.no_filter_set = {r['identifier'] for r in no_filter_records}
            logging.info(f"Загружено {len(self.no_filter_set)} записей no_filter.")

            # Загружаем кастомное сообщение выхода из карантина
            custom_exit_msg = await self.db_manager.get_setting('quarantine_exit_msg')
            if custom_exit_msg:
                self.quarantine_exit_msg = custom_exit_msg
                logging.info(f"Загружено кастомное сообщение выхода из карантина: {custom_exit_msg}")
            
            print(log_message)
        except Exception as e:
            log_message = f"КРИТИЧЕСКАЯ ОШИБКА загрузки БД при старте: {e}"
            logging.error(log_message, exc_info=True)
            print(log_message)
            # Решите, нужно ли останавливать бота, если БД не загрузилась
            # await self.notify_master( log_message) # Уведомить админа
            # return # Возможно, стоит прервать запуск

        # await asyncio.sleep(1)  # Небольшая пауза
        if self.webhook_url:
            try:
                allowed = self.dp.resolve_used_update_types()
                await bot.set_webhook(
                    f"{self.webhook_url}{self.webhook_path}",
                    drop_pending_updates=True,
                    allowed_updates=allowed,
                )
                log_message = f"Вебхук установлен на: {self.webhook_url}{self.webhook_path} (updates: {allowed})"
                logging.info(log_message)
                print(log_message)
                await self.notify_master("Бот запущен/перезапущен и вебхук установлен.", bot_instance=bot)
            except Exception as e:
                log_message = f"⚠️ Ошибка установки вебхука: {e}"
                logging.error(log_message, exc_info=True)
                print(log_message)
                await self.notify_master(log_message, bot_instance=bot)
        else:
            log_message = "WEBHOOK_URL не задан. Запуск в режиме polling."
            logging.warning(log_message)
            print(log_message)
            await bot.delete_webhook(drop_pending_updates=True)  # Убедимся, что вебхук снят
            await self.notify_master("Бот запущен/перезапущен в режиме polling (БЕЗ вебхука).", bot_instance=bot)

    async def on_shutdown(self, bot: Bot):
        """Действия при остановке бота."""
        log_message = "Бот останавливается..."
        logging.warning(log_message)
        print(log_message)
        # Сначала пытаемся отправить сообщение об остановке
        try:
            await self.notify_master("Бот останавливается... Сохранение данных.", bot_instance=bot)
        except Exception as e:
            logging.error(f"Не удалось отправить сообщение об остановке мастеру: {e}", exc_info=True)

        # !!! Получаем ПОСЛЕДНЕЕ АКТУАЛЬНОЕ состояние пользователей !!!
        final_users_state = await self.user_manager.get_all_users_data()
        log_message = f"Сохранение {len(final_users_state)} пользователей в БД перед выключением..."
        logging.info(log_message)
        print(log_message)
        try:
            # !!! Сохраняем это состояние в БД !!!
            await self.db_manager.save_users_to_db(final_users_state)
            await self.db_manager.save_bad_words(self.user_manager.bad_nicknames)
            log_message = "Данные пользователей успешно сохранены."
            logging.info(log_message)
            print(log_message)
            # Уведомляем ПОСЛЕ успешного сохранения (если предыдущее не удалось)
            # await self.notify_master("Данные сохранены. Бот выключен.", bot_instance=bot)
        except Exception as e:
            log_message = f"⚠️ КРИТИЧЕСКАЯ ОШИБКА сохранения БД при выключении: {e}"
            logging.error(log_message, exc_info=True)
            print(log_message)
            # Попытаться еще раз уведомить админа
            try:
                await self.notify_master(log_message, bot_instance=bot)
            except Exception:
                pass

        # Закрываем пул БД и сессию бота
        await self.db_manager.close_pool()
        if bot.session:
            await bot.session.close()
            logging.info("Сессия бота закрыта.")
        log_message = "Бот полностью остановлен."
        logging.info(log_message)
        print(log_message)


    async def main(self):
        # self.dp.startup.register(self.on_startup)
        # self.dp.shutdown.register(self.on_shutdown)

        app_aiogram = web.Application()
        hourly_task = asyncio.create_task(self.send_hourly_report())
        logging.info("Фоновая задача очистки пользователей запущена.")

        if self.webhook_url:
            webhook_requests_handler = SimpleRequestHandler(
                dispatcher=self.dp,
                bot=self.bot,
            )
            webhook_requests_handler.register(app_aiogram, path=self.webhook_path)
            setup_application(app_aiogram, self.dp, bot=self.bot)

        port = int(os.environ.get('PORT', 8080))
        host = os.environ.get('HOST', '0.0.0.0')

        self.dashboard.register_routes(app_aiogram)

        runner = web.AppRunner(app_aiogram)
        await runner.setup()
        site = web.TCPSite(runner, host, port)
        logging.info(f"Запуск веб-сервера на {host}:{port}")
        await site.start()

        try:
            if self.webhook_url:
                await asyncio.Event().wait()
            else:
                await self.dp.start_polling(
                    self.bot,
                    allowed_updates=self.dp.resolve_used_update_types(),
                )
        except (KeyboardInterrupt, SystemExit):
            logging.warning("Получен сигнал остановки...")
        finally:
            logging.info("Начало процедуры остановки...")
            hourly_task.cancel()
            try:
                await hourly_task
            except asyncio.CancelledError:
                logging.info("Фоновая задача успешно отменена.")
            await runner.cleanup()
            logging.info("Веб-сервер остановлен.")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

    try:
        bot = TelegramBot()
        asyncio.run(bot.main())
    except Exception as e:
        logging.critical(f"Критическая ошибка при запуске/работе main loop: {e}", exc_info=True)
