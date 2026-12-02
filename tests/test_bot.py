import asyncio
import base64
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

os.environ.setdefault("TELEGRAM_BOT_TOKEN", "123456:ABCDEF_test_token")
os.environ.setdefault("MASTER_ID", "999")
os.environ.setdefault("TARGET_CHAT_ID", "-10012345")
os.environ.setdefault("DSN", "postgresql://user:pass@localhost/db")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import bot as bot_mod
from spam import TextProcessor
from web_dashboard import _check_basic_auth


def make_msg(
    mid,
    uid=111,
    first_name="Anna_Pro*<1>",
    text=None,
    caption=None,
    thread_id=10,
    mgid=None,
    entities=None,
):
    return SimpleNamespace(
        message_id=mid,
        chat=SimpleNamespace(id=-10012345, title="Test", full_name="Test", username=None),
        from_user=SimpleNamespace(id=uid, first_name=first_name, full_name=first_name, username="anna") if uid else None,
        sender_chat=None,
        message_thread_id=thread_id,
        text=text,
        caption=caption,
        media_group_id=mgid,
        video=None,
        video_note=None,
        voice=None,
        entities=entities,
        caption_entities=None,
        link_preview_options=None,
        forward_origin=None,
        reply_to_message=None,
        content_type="photo" if caption is not None or mgid else "text",
        delete=AsyncMock(),
        reply=AsyncMock(return_value=SimpleNamespace(chat=SimpleNamespace(id=-10012345), message_id=mid + 1000)),
    )


class TestBotLogic(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tb = bot_mod.TelegramBot()
        self.tb.ALBUM_BUFFER_SECONDS = 0.05
        self.tb.bot = MagicMock()
        self.tb.bot.send_message = AsyncMock(
            return_value=SimpleNamespace(chat=SimpleNamespace(id=-10012345), message_id=9001)
        )
        self.tb.bot.delete_message = AsyncMock()
        self.tb.bot.restrict_chat_member = AsyncMock()
        self.tb.bot.get_chat_administrators = AsyncMock(
            return_value=[SimpleNamespace(user=SimpleNamespace(id=777))]
        )

        self.limits = {}

        async def fake_get_topic_map(tid):
            return {10: "ads", 20: "parcels", 30: "news"}.get(tid)

        async def fake_is_in_grace(uid, ttype, grace_sec):
            ts = self.limits.get((uid, ttype))
            if not ts:
                return False
            return 0 <= (datetime.now(timezone.utc) - ts).total_seconds() <= grace_sec

        async def fake_check_limit(uid, ttype, hours, uname=None, handle=None):
            ts = self.limits.get((uid, ttype))
            now = datetime.now(timezone.utc)
            if ts and (now - ts).total_seconds() < hours * 3600:
                return False
            self.limits[(uid, ttype)] = now
            return True

        async def fake_reset_limit(uid, ttype):
            self.limits.pop((uid, ttype), None)

        self.tb.db_manager.get_topic_map = fake_get_topic_map
        self.tb.db_manager.is_in_topic_grace = fake_is_in_grace
        self.tb.db_manager.check_topic_limit = fake_check_limit
        self.tb.db_manager.reset_topic_limit = fake_reset_limit
        self.tb.db_manager.save_users_to_db = AsyncMock()

    async def test_ads_grace_window_180s_and_expiry(self):
        # 1. Valid tagged post
        m1 = make_msg(1, uid=101, text="#услуги ремонт квартир")
        self.assertFalse(await self.tb.check_topic_rules(m1))
        self.assertEqual(m1.delete.await_count, 0)

        # 2. Follow-up photo without tag within 180s -> allowed
        m2 = make_msg(2, uid=101, caption=None)
        self.assertFalse(await self.tb.check_topic_rules(m2))
        self.assertEqual(m2.delete.await_count, 0)

        # 3. Follow-up album without tag within 180s -> allowed
        a1 = make_msg(3, uid=101, caption=None, mgid="grp_grace")
        a2 = make_msg(4, uid=101, caption=None, mgid="grp_grace")
        await self.tb.check_topic_rules(a1)
        await self.tb.check_topic_rules(a2)
        await asyncio.sleep(0.1)
        self.assertEqual(a1.delete.await_count, 0)
        self.assertEqual(a2.delete.await_count, 0)

        # 4. After 180s -> blocked by 24h flood limit, name HTML-escaped
        self.limits[(101, "ads")] = datetime.now(timezone.utc) - timedelta(seconds=200)
        m5 = make_msg(5, uid=101, text="#услуги ещё раз")
        self.assertTrue(await self.tb.check_topic_rules(m5))
        self.assertEqual(m5.delete.await_count, 1)
        self.assertIn("Anna_Pro*&lt;1&gt;", m5.reply.call_args.args[0])

    async def test_ads_album_without_tag_deletes_all(self):
        b1 = make_msg(10, uid=202, caption=None, mgid="grp_notag")
        b2 = make_msg(11, uid=202, caption="просто фото", mgid="grp_notag")
        b3 = make_msg(12, uid=202, caption=None, mgid="grp_notag")
        for bm in (b1, b2, b3):
            await self.tb.check_topic_rules(bm)
        await asyncio.sleep(0.1)
        self.assertEqual(b1.delete.await_count, 1)
        self.assertEqual(b2.delete.await_count, 1)
        self.assertEqual(b3.delete.await_count, 1)
        self.assertEqual(b1.reply.await_count, 1)
        self.assertEqual(b2.reply.await_count, 0)

    async def test_ads_album_with_tag_on_second_photo_keeps_all(self):
        c1 = make_msg(20, uid=203, caption=None, mgid="grp_ok")
        c2 = make_msg(21, uid=203, caption="Маникюр #услуги", mgid="grp_ok")
        c3 = make_msg(22, uid=203, caption=None, mgid="grp_ok")
        for cm in (c1, c2, c3):
            await self.tb.check_topic_rules(cm)
        await asyncio.sleep(0.1)
        self.assertEqual(c1.delete.await_count, 0)
        self.assertEqual(c2.delete.await_count, 0)
        self.assertEqual(c3.delete.await_count, 0)

    async def test_news_comments_allowed_and_admin_exempt(self):
        # Regular user in news -> comments allowed
        n1 = make_msg(30, uid=303, text="интересная новость!", thread_id=30)
        self.assertFalse(await self.tb.check_topic_rules(n1))
        self.assertEqual(n1.delete.await_count, 0)

        # Chat admin (777) in ads without tag -> allowed!
        n2 = make_msg(31, uid=777, text="важное объявление без тега", thread_id=10)
        self.assertFalse(await self.tb.check_topic_rules(n2))
        self.assertEqual(n2.delete.await_count, 0)

    async def test_from_user_none_safe(self):
        anon = make_msg(40, uid=None, caption="пост канала", thread_id=10)
        self.assertFalse(await self.tb.check_topic_rules(anon))

    async def test_quarantine_ads_no_autopromote_and_usdt_blocked(self):
        await self.tb.user_manager.add_user(404, {
            'username': 'Newbie',
            'user_handle': '@newbie',
            'join_time': datetime.now(timezone.utc),
            'notified': False,
            'status': 'member',
            'text': [],
            'text_id': [],
            'clean_messages': 0,
        })
        # Clean ad in ads -> should NOT increment clean_messages
        q_msg = make_msg(50, uid=404, text="#услуги ремонт", thread_id=10)
        await self.tb.handle_message(q_msg)
        self.assertEqual(self.tb.user_manager.new_users[404]['clean_messages'], 0)

        # Media with USDT in caption in ads -> blocked even in ads!
        usdt_photo = make_msg(51, uid=404, caption="#услуги обмен U.S.D.T на нал", thread_id=10)
        await self.tb.handle_media(usdt_photo)
        self.assertEqual(usdt_photo.delete.await_count, 1)
        self.assertEqual(self.tb.bot.restrict_chat_member.await_count, 1)
        self.assertEqual(self.tb.user_manager.new_users[404]['status'], 'restricted')

    async def test_edited_message_quarantine_blocks_link(self):
        await self.tb.user_manager.add_user(405, {
            'username': 'Editor',
            'user_handle': '@ed',
            'join_time': datetime.now(timezone.utc),
            'notified': False,
            'status': 'member',
            'text': [],
            'text_id': [],
            'clean_messages': 0,
        })
        ed = make_msg(60, uid=405, text="buy https://spam.io", thread_id=None, entities=[SimpleNamespace(type="url")])
        await self.tb.handle_edited_message(ed)
        self.assertEqual(ed.delete.await_count, 1)
        self.assertEqual(self.tb.bot.restrict_chat_member.await_count, 1)
        self.assertIn("buy https://spam.io", self.tb.user_manager.new_users[405]['text'])

    async def test_chat_member_manual_restrict_sets_reason_and_unrestrict_clears(self):
        self.tb.bot.id = 123456
        await self.tb.user_manager.add_user(606, {
            'username': 'User606',
            'user_handle': '@u606',
            'join_time': datetime.now(timezone.utc),
            'notified': False,
            'status': 'member',
            'text': [],
            'text_id': [],
            'clean_messages': 0,
        })
        upd_restrict = SimpleNamespace(
            chat=SimpleNamespace(id=-10012345),
            date=datetime.now(timezone.utc),
            from_user=SimpleNamespace(id=777, username="mod_admin", full_name="Mod Admin"),
            old_chat_member=SimpleNamespace(status="member"),
            new_chat_member=SimpleNamespace(
                status="restricted",
                can_send_messages=False,
                user=SimpleNamespace(id=606, full_name="User606", username="u606"),
            ),
        )
        await self.tb.handle_chat_member(upd_restrict)
        self.assertEqual(self.tb.user_manager.new_users[606]['status'], 'restricted')
        self.assertIn("@mod_admin", self.tb.user_manager.new_users[606]['restrict_reason'])

        upd_unrestrict = SimpleNamespace(
            chat=SimpleNamespace(id=-10012345),
            date=datetime.now(timezone.utc),
            from_user=SimpleNamespace(id=777, username="mod_admin", full_name="Mod Admin"),
            old_chat_member=SimpleNamespace(status="restricted"),
            new_chat_member=SimpleNamespace(
                status="member",
                user=SimpleNamespace(id=606, full_name="User606", username="u606"),
            ),
        )
        await self.tb.handle_chat_member(upd_unrestrict)
        self.assertEqual(self.tb.user_manager.new_users[606]['status'], 'member')
        self.assertIsNone(self.tb.user_manager.new_users[606]['restrict_reason'])

    async def test_dashboard_basic_auth_and_actions(self):
        # Basic auth check
        os.environ["DASHBOARD_USER"] = "admin"
        os.environ["DASHBOARD_PASSWORD"] = "secret123"
        try:
            req_no_auth = SimpleNamespace(headers={})
            res = _check_basic_auth(req_no_auth)
            self.assertIsNotNone(res)
            self.assertEqual(res.status, 401)

            token = base64.b64encode(b"admin:secret123").decode()
            req_ok = SimpleNamespace(headers={"Authorization": f"Basic {token}"})
            self.assertIsNone(_check_basic_auth(req_ok))

            # API restore
            await self.tb.user_manager.add_user(505, {
                'username': 'Blocked', 'user_handle': '@b',
                'join_time': datetime.now(timezone.utc), 'notified': False,
                'status': 'restricted', 'text': [], 'text_id': [], 'clean_messages': 0,
            })
            req_restore = SimpleNamespace(
                headers={"Authorization": f"Basic {token}"},
                json=AsyncMock(return_value={"user_id": 505}),
            )
            resp = await self.tb.dashboard.handle_api_restore(req_restore)
            self.assertEqual(resp.status, 200)
            self.assertNotIn(505, self.tb.user_manager.new_users)

            # API reset_limit
            self.limits[(505, "ads")] = datetime.now(timezone.utc)
            req_reset = SimpleNamespace(
                headers={"Authorization": f"Basic {token}"},
                json=AsyncMock(return_value={"user_id": 505, "topic_type": "ads"}),
            )
            resp2 = await self.tb.dashboard.handle_api_reset_limit(req_reset)
            self.assertEqual(resp2.status, 200)
            self.assertNotIn((505, "ads"), self.limits)

            # /limits auto-cleans expired limits and hides expired entries
            self.tb.db_manager.clean_expired_topic_limits = AsyncMock(return_value=1)
            self.tb.db_manager.get_all_topic_limits = AsyncMock(return_value=[
                {
                    "user_id": 801,
                    "username": "ActiveUser",
                    "user_handle": "@act",
                    "topic_type": "ads",
                    "last_msg_time": datetime.now(timezone.utc) - timedelta(hours=2),
                },
                {
                    "user_id": 802,
                    "username": "ExpiredUser",
                    "user_handle": "@exp",
                    "topic_type": "ads",
                    "last_msg_time": datetime.now(timezone.utc) - timedelta(hours=30),
                },
            ])
            resp_limits = await self.tb.dashboard.handle_limits(req_ok)
            self.assertEqual(resp_limits.status, 200)
            self.assertEqual(self.tb.db_manager.clean_expired_topic_limits.await_count, 1)
            self.assertIn("ActiveUser", resp_limits.text)
            self.assertNotIn("ExpiredUser", resp_limits.text)
        finally:
            os.environ.pop("DASHBOARD_PASSWORD", None)
            os.environ.pop("DASHBOARD_USER", None)

    def test_text_processor_usdt(self):
        self.assertTrue(TextProcessor.contains_usdt_or_usdc("Обмен U.S.Д.Т"))
        self.assertTrue(TextProcessor.contains_usdt_or_usdc("us_dc cash"))
        self.assertFalse(TextProcessor.contains_usdt_or_usdc("Обычное объявление #услуги"))


if __name__ == "__main__":
    unittest.main()
