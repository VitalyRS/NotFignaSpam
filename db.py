import asyncio
import json
from datetime import datetime, timezone
from typing import Dict

import asyncpg


class DatabaseManager:
    def __init__(self, dsn: str):
        """
        :param dsn: строка подключения к PostgreSQL
        Пример: 'postgresql://user:pass@ep-xyz.neon.tech/db?sslmode=require'
        """
        self.dsn = dsn
        self._pool = None
        self._pool_lock = asyncio.Lock()

    async def _get_pool(self):
        if self._pool is None:
            async with self._pool_lock:
                if self._pool is None:
                    self._pool = await asyncpg.create_pool(dsn=self.dsn, min_size=1, max_size=10)
        return self._pool

    async def close_pool(self):
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def init_db(self):
        """Создаёт таблицы users, bad_words, settings, topic_limits и no_filter_users, если они не существуют."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY,
                    username TEXT,
                    user_handle TEXT,
                    join_time TIMESTAMPTZ,
                    notified BOOLEAN,
                    status TEXT,
                    text JSONB,
                    text_id JSONB,
                    restrict_reason TEXT,
                    clean_messages INTEGER DEFAULT 0
                )
            ''')
            await conn.execute('''
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_name = 'users' AND column_name = 'restrict_reason'
                    ) THEN
                        ALTER TABLE users ADD COLUMN restrict_reason TEXT;
                    END IF;
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_name = 'users' AND column_name = 'clean_messages'
                    ) THEN
                        ALTER TABLE users ADD COLUMN clean_messages INTEGER DEFAULT 0;
                    END IF;
                END $$;
            ''')
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS bad_words (
                    word TEXT PRIMARY KEY
                )
            ''')
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
            ''')
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS topic_limits (
                    user_id BIGINT,
                    topic_type TEXT,
                    last_msg_time TIMESTAMPTZ,
                    PRIMARY KEY (user_id, topic_type)
                )
            ''')
            await conn.execute('''
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_name = 'topic_limits' AND column_name = 'username'
                    ) THEN
                        ALTER TABLE topic_limits ADD COLUMN username TEXT;
                        ALTER TABLE topic_limits ADD COLUMN user_handle TEXT;
                    END IF;
                END $$;
            ''')
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS no_filter_users (
                    identifier TEXT PRIMARY KEY,
                    added_by BIGINT,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                )
            ''')

    async def get_setting(self, key: str, default: str = None) -> str:
        """Получает значение настройки по ключу."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow('SELECT value FROM settings WHERE key = $1', key)
            return row['value'] if row else default

    async def set_setting(self, key: str, value: str):
        """Устанавливает значение настройки."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO settings (key, value) VALUES ($1, $2)
                ON CONFLICT (key) DO UPDATE SET value = $2
            ''', key, value)

    async def get_topic_map(self, thread_id: int) -> str:
        return await self.get_setting(f'topic_map_{thread_id}')

    async def set_topic_map(self, thread_id: int, topic_type: str):
        await self.set_setting(f'topic_map_{thread_id}', topic_type)

    async def is_in_topic_grace(self, user_id: int, topic_type: str, grace_seconds: int) -> bool:
        """
        Проверяет, находится ли пользователь в окне досылки материалов (grace_seconds)
        после последней успешной публикации в данном топике.
        """
        if not user_id or grace_seconds <= 0:
            return False
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            now = datetime.now(timezone.utc)
            row = await conn.fetchrow('''
                SELECT last_msg_time FROM topic_limits
                WHERE user_id = $1 AND topic_type = $2
            ''', user_id, topic_type)
            if not row or not row['last_msg_time']:
                return False
            last_msg_time = row['last_msg_time']
            if last_msg_time.tzinfo is None:
                last_msg_time = last_msg_time.replace(tzinfo=timezone.utc)
            elapsed = (now - last_msg_time).total_seconds()
            return 0 <= elapsed <= grace_seconds

    async def check_topic_limit(
        self,
        user_id: int,
        topic_type: str,
        limit_hours: int,
        username: str = None,
        user_handle: str = None,
    ) -> bool:
        """
        Атомарно проверяет, прошло ли limit_hours с момента последнего сообщения пользователя в данном топике.
        Если прошло (или сообщений не было) — обновляет время и имя и возвращает True.
        Иначе возвращает False.
        """
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            async with conn.transaction():
                now = datetime.now(timezone.utc)
                row = await conn.fetchrow('''
                    SELECT last_msg_time FROM topic_limits
                    WHERE user_id = $1 AND topic_type = $2
                    FOR UPDATE
                ''', user_id, topic_type)

                if row and row['last_msg_time']:
                    last_msg_time = row['last_msg_time']
                    if last_msg_time.tzinfo is None:
                        last_msg_time = last_msg_time.replace(tzinfo=timezone.utc)
                    time_passed = now - last_msg_time
                    if time_passed.total_seconds() < limit_hours * 3600:
                        return False

                await conn.execute('''
                    INSERT INTO topic_limits (user_id, topic_type, last_msg_time, username, user_handle)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (user_id, topic_type)
                    DO UPDATE SET last_msg_time = $3, username = $4, user_handle = $5
                ''', user_id, topic_type, now, username, user_handle)
                return True

    async def reset_topic_limit(self, user_id: int, topic_type: str):
        """Сбрасывает лимит по времени для конкретного пользователя в топике."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            await conn.execute('''
                DELETE FROM topic_limits
                WHERE user_id = $1 AND topic_type = $2
            ''', user_id, topic_type)

    async def clean_expired_topic_limits(self) -> int:
        """Удаляет истёкшие лимиты из topic_limits (ads и parcels > 24ч). Возвращает число удалённых строк."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            res = await conn.execute('''
                DELETE FROM topic_limits
                WHERE last_msg_time < NOW() - INTERVAL '24 hours'
            ''')
            try:
                return int(res.split()[-1])
            except (ValueError, IndexError):
                return 0

    async def get_all_topic_limits(self) -> list:
        """Возвращает все текущие лимиты для отрисовки в дашборде."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch('''
                SELECT user_id, topic_type, last_msg_time, username, user_handle
                FROM topic_limits
                ORDER BY last_msg_time DESC
            ''')
            return [dict(row) for row in rows]

    async def add_no_filter(self, identifier: str, added_by: int) -> bool:
        """Добавляет ID или username в белый список без ограничений."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO no_filter_users (identifier, added_by, created_at)
                VALUES ($1, $2, NOW())
                ON CONFLICT (identifier) DO NOTHING
            ''', identifier, added_by)
            return True

    async def remove_no_filter(self, identifier: str) -> bool:
        """Удаляет ID или username из белого списка без ограничений."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            res = await conn.execute('DELETE FROM no_filter_users WHERE identifier = $1', identifier)
            return res != "DELETE 0"

    async def get_all_no_filter(self) -> list:
        """Возвращает всех пользователей и каналы из белого списка без ограничений."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch('SELECT identifier, added_by, created_at FROM no_filter_users ORDER BY created_at ASC')
            return [dict(row) for row in rows]

    async def save_users_to_db(self, users: Dict[int, Dict]):
        """
        Сохраняет пользователей в БД.
        :param users: словарь {user_id: user_data}
        """
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            if not users:
                await conn.execute("TRUNCATE TABLE users")
                return

            records = []
            user_ids_in_dict = []
            for user_id, data in users.items():
                user_ids_in_dict.append(int(user_id))
                records.append((
                    int(user_id),
                    data.get('username') or '',
                    data.get('user_handle') or '',
                    data.get('join_time') or datetime.now(timezone.utc),
                    bool(data.get('notified', False)),
                    data.get('status') or 'unknown',
                    json.dumps(data.get('text') or []),
                    json.dumps(data.get('text_id') or []),
                    data.get('restrict_reason', None),
                    data.get('clean_messages') or 0,
                ))

            async with conn.transaction():
                await conn.execute('DELETE FROM users WHERE NOT (user_id = ANY($1::bigint[]))', user_ids_in_dict)
                await conn.executemany('''
                    INSERT INTO users (
                        user_id, username, user_handle, join_time,
                        notified, status, text, text_id, restrict_reason, clean_messages
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9, $10)
                    ON CONFLICT (user_id) DO UPDATE SET
                        username = EXCLUDED.username,
                        user_handle = EXCLUDED.user_handle,
                        join_time = EXCLUDED.join_time,
                        notified = EXCLUDED.notified,
                        status = EXCLUDED.status,
                        text = EXCLUDED.text,
                        text_id = EXCLUDED.text_id,
                        restrict_reason = EXCLUDED.restrict_reason,
                        clean_messages = EXCLUDED.clean_messages
                ''', records)

    async def load_users_from_db(self) -> Dict[int, Dict]:
        """
        Загружает всех пользователей из БД.
        :return: словарь {user_id: user_data}
        """
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM users")
            users = {}
            for row in rows:
                users[row['user_id']] = {
                    'username': row['username'] or '',
                    'user_handle': row['user_handle'] or '',
                    'join_time': row['join_time'],
                    'notified': bool(row['notified']),
                    'status': row['status'] or 'unknown',
                    'text': json.loads(row['text']) if row['text'] else [],
                    'text_id': json.loads(row['text_id']) if row['text_id'] else [],
                    'restrict_reason': row.get('restrict_reason'),
                    'clean_messages': row['clean_messages'] if row.get('clean_messages') is not None else 0,
                }
            return users

    async def save_bad_words(self, bad_words: list):
        """
        Сохраняет список плохих слов в БД.
        :param bad_words: список запрещённых слов
        """
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("TRUNCATE TABLE bad_words")
                records = [(word.lower(),) for word in set(bad_words)]
                if records:
                    await conn.executemany('INSERT INTO bad_words (word) VALUES ($1) ON CONFLICT DO NOTHING', records)

    async def load_bad_words(self) -> list:
        """
        Загружает список плохих слов из БД.
        :return: список запрещённых слов
        """
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch('SELECT word FROM bad_words')
            return [row['word'] for row in rows]

