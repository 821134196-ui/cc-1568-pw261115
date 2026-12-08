"""本地消息中间件：订阅规则可暂停 / 恢复 / 修改条件，代理端可清理旧消息。

设计要点
--------
1. 消息仅追加，offset 递增。代理清理（retention）删除 offset 小于水位的消息，
   水位被钳制为「所有活跃订阅游标的最小值」：
     - 活跃订阅尚未越过的消息绝不被清理 → 活跃订阅的积压完整保留；
     - 暂停的订阅不阻止清理 → 其未读数据可能被回收，
       这正是需要「匹配记录」兜底的原因。
2. 每条订阅规则的条件按版本管理，版本记录其生效的 offset 区间（按消息到达时刻
   划分）。投递判定一律使用「消息到达时的版本」version_at()，与匹配记录天然一致。
3. 暂停 / 恢复：
     - pause():              冻结游标，记录暂停点；暂停期间 broker 仍按当前版本
                             评估每条新消息，命中即写入该订阅的匹配记录。
     - resume("catch_up"):   从暂停前读起 —— 游标不动，补投窗口内仍命中的消息；
                             命中但已被清理的上报为「丢失」。
     - resume("skip"):       清掉暂停期间应归这条规则的消息 —— 窗口内的匹配记录
                             转入「已清除」，游标跳到最新。只改本订阅的投递视图，
                             绝不动共享消息本身，因此不影响其他订阅。
4. 命中判定的两种策略（本中间件同时保留两份数据，可互相校验）：
     - 策略A 保存匹配时的规则记录：match_log，评估发生在消息到达时，
       与后续换条件、消息清理均无关，可审计。
     - 策略B 按保留的规则版本回算：matches_on_arrival()，用版本区间 + 消息体
       重放；消息已被清理时返回 None（无法判定）。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Optional

Condition = Callable[[dict], bool]


@dataclass(frozen=True)
class Message:
    offset: int
    topic: str
    attrs: dict

    def brief(self) -> str:
        kv = " ".join(f"{k}={v}" for k, v in self.attrs.items())
        return f"m{self.offset:02d}({kv})"


@dataclass
class RuleVersion:
    """规则的一个版本及其生效的 offset 区间（按消息到达顺序）。"""
    version: int
    label: str
    condition: Condition
    valid_from: int
    valid_to: Optional[int] = None  # None = 当前版本

    def covers(self, offset: int) -> bool:
        return offset >= self.valid_from and (self.valid_to is None or offset <= self.valid_to)

    def __str__(self) -> str:
        return f"v{self.version}[{self.label}]"


@dataclass(frozen=True)
class MatchRecord:
    """策略A：消息到达时评估并落盘的命中记录（含当时版本）。"""
    offset: int
    version: int
    label: str


class Subscription:
    """一条订阅规则：版本化条件 + 投递游标 + 匹配记录。"""

    def __init__(self, broker: "Broker", name: str, topic: str, label: str, condition: Condition):
        self.broker = broker
        self.name = name
        self.topic = topic
        self.versions: list[RuleVersion] = [RuleVersion(1, label, condition, valid_from=1)]
        self.cursor = 1                      # 下一个待评估/投递的 offset
        self.paused = False
        self.pause_point: Optional[int] = None
        self.last_window: Optional[tuple[int, int]] = None  # 最近一次暂停窗口 [起, 止)
        self.match_log: list[MatchRecord] = []   # 策略A：命中即记录
        self.cleared: list[MatchRecord] = []     # 恢复时被清空的窗口命中
        self.delivered: list[int] = []
        self.lost_reported: list[int] = []       # 已上报「命中但消息被清理」

    @property
    def current_version(self) -> RuleVersion:
        return self.versions[-1]

    def version_at(self, offset: int) -> Optional[RuleVersion]:
        for v in self.versions:
            if v.covers(offset):
                return v
        return None

    def record_at(self, offset: int) -> Optional[MatchRecord]:
        for rec in self.match_log:
            if rec.offset == offset:
                return rec
        return None

    def cleared_at(self, offset: int) -> Optional[MatchRecord]:
        for rec in self.cleared:
            if rec.offset == offset:
                return rec
        return None

    def matches_on_arrival(self, offset: int) -> Optional[bool]:
        """策略B：按保留的规则版本回算；消息已被清理时返回 None（无法判定）。"""
        msg = self.broker.messages.get(offset)
        if msg is None or msg.topic != self.topic:
            return None
        v = self.version_at(offset)
        return bool(v and v.condition(msg.attrs))

    def pending(self) -> list[int]:
        """仍待投递：游标之后、在册且按到达时版本命中。"""
        out = []
        for off in range(self.cursor, self.broker.next_offset):
            msg = self.broker.messages.get(off)
            if msg is None or msg.topic != self.topic:
                continue
            if self.matches_on_arrival(off):
                out.append(off)
        return out

    def lost(self) -> list[int]:
        """命中过（有记录、未投递、未清除）但消息已被代理清理。"""
        return [rec.offset for rec in self.match_log
                if rec.offset not in self.delivered
                and self.broker.messages.get(rec.offset) is None]


def fmt_offsets(offsets) -> str:
    return "[" + " ".join(f"m{o:02d}" for o in offsets) + "]"


class Broker:
    """仅追加的消息日志 + 订阅管理 + 保留清理。"""

    def __init__(self) -> None:
        self.messages: dict[int, Message] = {}
        self.next_offset = 1
        self.subs: list[Subscription] = []
        self.events: list[str] = []

    @property
    def max_offset(self) -> int:
        return self.next_offset - 1

    def log(self, text: str) -> None:
        self.events.append(text)

    # ---- 订阅与发布 ----

    def subscribe(self, name: str, topic: str, label: str, condition: Condition) -> Subscription:
        sub = Subscription(self, name, topic, label, condition)
        self.subs.append(sub)
        self.log(f"订阅 {name} 建立：topic={topic} 条件 v1[{label}]")
        return sub

    def publish(self, topic: str, **attrs) -> Message:
        msg = Message(self.next_offset, topic, attrs)
        self.messages[msg.offset] = msg
        self.next_offset += 1
        notes = []
        for sub in self.subs:
            if sub.topic != topic:
                continue
            v = sub.current_version
            hit = v.condition(msg.attrs)
            if hit:
                # 策略A：无论活跃还是暂停，命中即在到达时落记录
                sub.match_log.append(MatchRecord(msg.offset, v.version, v.label))
            state = "暂停中" if sub.paused else "活跃"
            notes.append(f"{sub.name}({state},v{v.version}){'命中→记录' if hit else '未命中'}")
        self.log(f"{msg.brief()} 到达 ｜ " + " ｜ ".join(notes))
        return msg

    def poll(self, sub: Subscription) -> list[int]:
        """投递游标推进：命中即投递；遇到已清理的缺口，查记录上报丢失。"""
        got = []
        while sub.cursor <= self.max_offset:
            off = sub.cursor
            msg = self.messages.get(off)
            if msg is None or msg.topic != sub.topic:
                rec = sub.record_at(off)
                if rec is not None and off not in sub.delivered and off not in sub.lost_reported:
                    sub.lost_reported.append(off)
                    self.log(f"{sub.name}: m{off:02d} 命中[{rec.label}]但消息已被清理 → 丢失")
                sub.cursor += 1
                continue
            if sub.matches_on_arrival(off):
                sub.delivered.append(off)
                got.append(off)
            sub.cursor += 1
        return got

    # ---- 规则生命周期 ----

    def pause(self, sub: Subscription) -> None:
        assert not sub.paused, f"{sub.name} 已处于暂停"
        sub.paused = True
        sub.pause_point = self.next_offset
        self.log(f"{sub.name} 暂停：暂停点=m{self.next_offset:02d}，游标冻结于 m{sub.cursor:02d}"
                 f"（暂停期间仍按当前版本评估并记录命中）")

    def update_condition(self, sub: Subscription, label: str, condition: Condition) -> None:
        cur = sub.current_version
        cur.valid_to = self.max_offset
        new = RuleVersion(cur.version + 1, label, condition, valid_from=self.next_offset)
        sub.versions.append(new)
        self.log(f"{sub.name} 换条件：v{cur.version}[{cur.label}] 生效至 m{cur.valid_to:02d}，"
                 f"v{new.version}[{label}] 自 m{new.valid_from:02d} 起生效")

    def resume(self, sub: Subscription, mode: str) -> None:
        assert sub.paused, f"{sub.name} 未在暂停"
        assert mode in ("catch_up", "skip"), f"未知恢复模式 {mode}"
        window = set(range(sub.pause_point, self.next_offset))
        sub.last_window = (sub.pause_point, self.next_offset)
        if mode == "skip":
            # 清掉暂停期间应归这条规则的消息：只改本订阅的投递视图，
            # 不删共享消息本身，因此不影响命中同一消息的其他订阅。
            moved = [rec for rec in sub.match_log if rec.offset in window]
            sub.match_log = [rec for rec in sub.match_log if rec.offset not in window]
            sub.cleared.extend(moved)
            sub.cursor = self.next_offset
            self.log(f"{sub.name} 恢复（清空模式）：清除窗口内 {len(moved)} 条命中 "
                     f"{fmt_offsets([r.offset for r in moved])}，游标跳到 m{sub.cursor:02d}；"
                     f"仅改本订阅视图，不影响其他订阅")
        else:
            # 从暂停前读起：游标不动，之后 poll 按「到达时版本」补投仍在册的消息，
            # 已被清理的命中由匹配记录上报为丢失。
            self.log(f"{sub.name} 恢复（补投模式）：游标保持在 m{sub.cursor:02d}，从暂停前读起")
        sub.paused = False
        sub.pause_point = None

    # ---- 保留清理 ----

    def cleanup(self, before_offset: int) -> list[int]:
        """删除 offset < before_offset 的消息，但绝不越过任何活跃订阅的游标。

        暂停的订阅不阻止清理：其未读数据可被回收（丢失由匹配记录上报）。
        """
        active = [s.cursor for s in self.subs if not s.paused]
        limit = min(active) if active else self.next_offset
        hi = min(before_offset, limit)
        removed = sorted(o for o in self.messages if o < hi)
        for o in removed:
            del self.messages[o]
        self.log(f"代理清理：请求 before=m{before_offset:02d}，活跃游标下限 m{limit:02d}"
                 f"（暂停订阅不阻止清理）→ 实际删除 {fmt_offsets(removed)}")
        return removed
