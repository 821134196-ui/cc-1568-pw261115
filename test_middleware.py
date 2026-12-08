"""middleware 的单元测试：python3 -m unittest test_middleware -v"""
import unittest

from middleware import Broker
from demo import build_world


class TestRuleVersions(unittest.TestCase):
    def test_version_ranges(self):
        b, r1, _ = build_world("catch_up")
        v1, v2 = r1.versions
        self.assertEqual((v1.valid_from, v1.valid_to), (1, 8))
        self.assertEqual((v2.valid_from, v2.valid_to), (9, None))
        self.assertIs(r1.version_at(5), v1)
        self.assertIs(r1.version_at(8), v1)
        self.assertIs(r1.version_at(9), v2)
        self.assertIs(r1.version_at(14), v2)

    def test_delivery_uses_arrival_time_version(self):
        # m06(amount=150)：到达时 v1 命中，当前版本 v2 不命中 → 必须按 v1 补投
        b, r1, _ = build_world("catch_up")
        self.assertTrue(r1.version_at(6).condition({"amount": 150}))
        self.assertFalse(r1.current_version.condition({"amount": 150}))
        self.assertIn(6, r1.pending())


class TestPauseResumeCatchUp(unittest.TestCase):
    def setUp(self):
        self.b, self.r1, self.r2 = build_world("catch_up")

    def test_pending_backlog(self):
        self.assertEqual(self.r1.pending(), [6, 7, 10, 11, 13])

    def test_lost_only_cleaned_match(self):
        self.assertEqual(self.r1.lost(), [5])

    def test_delivered_before_pause_untouched(self):
        self.assertEqual(self.r1.delivered, [2, 3])

    def test_poll_reports_loss_and_delivers_backlog(self):
        got = self.b.poll(self.r1)
        self.assertEqual(got, [6, 7, 10, 11, 13])
        self.assertEqual(self.r1.lost_reported, [5])
        self.assertEqual(self.r1.pending(), [])


class TestPauseResumeSkip(unittest.TestCase):
    def setUp(self):
        self.b, self.r1, self.r2 = build_world("skip")

    def test_window_matches_cleared(self):
        self.assertEqual([r.offset for r in self.r1.cleared], [5, 6, 7, 10, 11])
        self.assertEqual(self.r1.pending(), [13])
        self.assertEqual(self.r1.lost(), [])  # 清除优先于丢失上报

    def test_cursor_jumps_to_resume_point(self):
        self.assertEqual(self.r1.cursor, 13)

    def test_shared_message_not_affected(self):
        # m11 同时命中 R1/R2：R1 清除了它，R2 的积压里必须还在
        self.assertIsNotNone(self.r1.cleared_at(11))
        self.assertIn(11, self.r2.pending())
        self.assertIsNotNone(self.b.messages[11])  # 共享消息本身未被删除


class TestCleanup(unittest.TestCase):
    def test_cleanup_respects_active_cursor(self):
        b, r1, r2 = build_world("catch_up")
        # 实际删除了 m1..m5；R2 游标（m11）之后的都在
        for off in range(1, 6):
            self.assertNotIn(off, b.messages)
        for off in range(6, 15):
            self.assertIn(off, b.messages)

    def test_paused_subscription_does_not_pin(self):
        b, r1, _ = build_world("catch_up")
        # R1 暂停、游标停在 m5，但 m5 仍被清理 → 暂停不阻止清理
        self.assertEqual(r1.cursor, 5)
        self.assertNotIn(5, b.messages)

    def test_cleanup_clamped_to_min_active_cursor(self):
        b = Broker()
        s1 = b.subscribe("S1", "t", "x>0", lambda a: a["x"] > 0)
        s2 = b.subscribe("S2", "t", "x>0", lambda a: a["x"] > 0)
        for i in range(10):
            b.publish("t", x=i)
        removed = b.cleanup(before_offset=100)  # 活跃订阅 s1 游标=1 → 一条都不删
        self.assertEqual(removed, [])
        b.poll(s1)  # s1 游标 → 11
        b.pause(s2)  # s2 暂停，游标=1，不阻止清理
        removed = b.cleanup(before_offset=100)
        self.assertEqual(len(removed), 10)  # s1 已越过 + s2 暂停 → 全部可清

    def test_r2_backlog_identical_across_modes(self):
        _, _, r2a = build_world("catch_up")
        _, _, r2b = build_world("skip")
        self.assertEqual(r2a.pending(), r2b.pending())
        self.assertEqual(r2a.delivered, r2b.delivered)
        self.assertEqual(r2a.pending(), [11, 12, 14])
        self.assertEqual(r2a.lost(), [])


class TestStrategies(unittest.TestCase):
    def setUp(self):
        self.b, self.r1, _ = build_world("catch_up")
        self.lo, self.hi = self.r1.last_window

    def test_records_and_recompute_agree_on_present(self):
        for off in range(self.lo, self.hi):
            if off in self.b.messages:
                self.assertEqual(self.r1.matches_on_arrival(off),
                                 self.r1.record_at(off) is not None,
                                 f"m{off:02d} 两法判定不一致")

    def test_recompute_unknown_on_cleaned(self):
        self.assertIsNone(self.r1.matches_on_arrival(5))   # 回算：无法判定
        self.assertEqual(self.r1.record_at(5).version, 1)  # 记录：确知命中 v1

    def test_naive_current_version_recompute_misjudges(self):
        # 反例：仅用当前版本回算，m06 被误判为不命中
        msg = self.b.messages[6]
        self.assertFalse(self.r1.current_version.condition(msg.attrs))
        self.assertTrue(self.r1.matches_on_arrival(6))


if __name__ == "__main__":
    unittest.main()
