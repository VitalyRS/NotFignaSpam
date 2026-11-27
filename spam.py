import asyncio
import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict

import joblib


# Сопоставление похожих кириллических символов с латиницей
CYR_TO_LAT = {
    'А': 'A', 'В': 'B', 'Е': 'E', 'К': 'K', 'М': 'M', 'Н': 'H',
    'О': 'O', 'Р': 'P', 'С': 'C', 'Т': 'T', 'У': 'Y', 'Х': 'X',
    'а': 'a', 'е': 'e', 'о': 'o', 'р': 'p', 'с': 'c', 'т': 't',
    'у': 'y', 'х': 'x', 'д': 'd', 'Д': 'D', 'в': 'b', 'н': 'h',
}


class TextProcessor:
    @staticmethod
    def fix_markdown(text: str) -> str:
        special_chars = r"_*[]()~`>#+-=|{}.!"
        parts = re.split(r'(```)', text)
        for i in range(len(parts)):
            if parts[i] != '```':
                parts[i] = re.sub(r'([{}])'.format(re.escape(special_chars)), r'\\\1', parts[i])
        text = "".join(parts)

        def escape_markdown_links(m):
            part1 = m.group(1)
            part2 = m.group(2).replace(")", "\\)")
            return f"[{part1}]\\({part2}\\)"

        return re.sub(r"\[(.*?)\]\((.*?)\)", escape_markdown_links, text)

    @staticmethod
    def normalize_text(text):
        if not isinstance(text, str):
            logging.warning(f"normalize_text получила не строку: {type(text)}. Попытка преобразования.")
            text = str(text)
        text = text.lower()
        return ''.join(ch for ch in text if ch.isalpha() or ch in ['#', ' ', '?', '\n'])

    @staticmethod
    def count_non_latin_cyrillic(text):
        if not isinstance(text, str):
            return 0
        # Match letters that are NOT in Basic Latin/Latin Ext/Cyrillic to avoid counting emojis and punctuation
        return len(re.findall(r'[^\W\d_\u0000-\u024F\u0400-\u052F]', text))

    @staticmethod
    def normalize_text_cyr(text):
        return ''.join(CYR_TO_LAT.get(char, char) for char in text)

    @staticmethod
    def contains_usdt_or_usdc(text):
        if not text:
            return False
        normalized = TextProcessor.normalize_text_cyr(str(text))
        compacted = re.sub(r'[\s.\-_]', '', normalized).upper()
        return 'USDT' in compacted or 'USDC' in compacted


class SpamDetector:
    def __init__(self):
        self.vectorizer = None
        self.model = None
        self._load_models()

    def _load_models(self):
        try:
            self.vectorizer = joblib.load("vectorSPAM.joblib")
            self.model = joblib.load("modelSPAM.joblib")
        except FileNotFoundError:
            logging.error("Ошибка: Файлы модели 'vectorSPAM.joblib' или 'modelSPAM.joblib' не найдены.")
        except Exception as e:
            logging.error(f"Ошибка загрузки моделей: {e}", exc_info=True)

    def make_spam_prediction(self, sample_text):
        if not self.vectorizer or not self.model:
            logging.warning("Модели для предсказания спама не загружены.")
            return 0

        try:
            norm_text = TextProcessor.normalize_text(sample_text)
            sample_tfidf = self.vectorizer.transform([norm_text])
            prediction = self.model.predict(sample_tfidf)
            return int(prediction[0])
        except Exception as e:
            logging.error(f"Ошибка в предсказании: {e}", exc_info=True)
            return 0


class UserManager:
    # Карантин для новых пользователей: 7 дней (в секундах)
    QUARANTINE_SECONDS = 7 * 24 * 60 * 60

    def __init__(self, save_callback=None):
        self.new_users: Dict[int, Dict[str, Any]] = {}
        self.new_users_lock = asyncio.Lock()
        self.save_callback = save_callback
        self.bad_nicknames = []

    def _trigger_save(self):
        if self.save_callback:
            asyncio.create_task(self.save_callback())

    async def add_user(self, user_id, user_data):
        async with self.new_users_lock:
            self.new_users[user_id] = user_data
        self._trigger_save()

    async def remove_user(self, user_id):
        async with self.new_users_lock:
            res = self.new_users.pop(user_id, None)
        if res is not None:
            self._trigger_save()
        return res

    async def update_user_text(self, user_id, text, text_id):
        updated = False
        async with self.new_users_lock:
            if user_id in self.new_users:
                self.new_users[user_id]['text'].append(text)
                self.new_users[user_id]['text_id'].append(text_id)
                updated = True
        if updated:
            self._trigger_save()

    async def increment_clean_messages(self, user_id) -> int:
        """Увеличивает счётчик чистых сообщений. Возвращает новое значение."""
        async with self.new_users_lock:
            if user_id in self.new_users:
                current = self.new_users[user_id].get('clean_messages') or 0
                self.new_users[user_id]['clean_messages'] = current + 1
                new_count = self.new_users[user_id]['clean_messages']
            else:
                new_count = 0

        if new_count > 0:
            self._trigger_save()

        return new_count

    async def add_bad_nickname(self, nickname):
        if nickname not in self.bad_nicknames:
            self.bad_nicknames.append(nickname)
            return True
        return False

    async def get_bad_nicknames(self):
        return self.bad_nicknames

    async def remove_bad_nickname(self, nickname):
        if nickname in self.bad_nicknames:
            self.bad_nicknames.remove(nickname)
            return True
        return False

    async def clean_old_users(self):
        now = datetime.now(timezone.utc)
        removed_count = 0
        user_ids_to_remove = []
        async with self.new_users_lock:
            for user_id, data in self.new_users.items():
                join_time = data.get("join_time")
                if isinstance(join_time, datetime):
                    join_time_utc = join_time.astimezone(timezone.utc)
                    if (now - join_time_utc).total_seconds() > self.QUARANTINE_SECONDS:
                        user_ids_to_remove.append(user_id)
                else:
                    logging.warning(f"Некорректное время join_time у user_id {user_id}, пользователь будет удален.")
                    user_ids_to_remove.append(user_id)

            for user_id in user_ids_to_remove:
                if user_id in self.new_users:
                    del self.new_users[user_id]
                    removed_count += 1
                    logging.info(f"Удален старый пользователь {user_id} из отслеживания.")

        return removed_count

    async def update_user_status(self, user_id, new_status, restrict_reason=None, clear_reason=False):
        """Обновляет статус пользователя по его ID и опционально причину ограничения."""
        updated = False
        async with self.new_users_lock:
            if user_id in self.new_users:
                self.new_users[user_id]['status'] = new_status
                if clear_reason:
                    self.new_users[user_id]['restrict_reason'] = None
                elif restrict_reason:
                    self.new_users[user_id]['restrict_reason'] = restrict_reason
                updated = True

        if updated:
            self._trigger_save()

        return updated

    async def get_all_users_data(self) -> dict:
        """Возвращает глубокую копию словаря отслеживаемых пользователей."""
        async with self.new_users_lock:
            return {
                uid: {
                    **data,
                    'text': list(data.get('text') or []),
                    'text_id': list(data.get('text_id') or []),
                }
                for uid, data in self.new_users.items()
            }

