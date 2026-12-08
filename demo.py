"""演示：两条部分重叠的订阅，一条暂停后换条件，期间代理清理部分旧消息。

场景
----
R1: amount>=100（暂停期间改为 amount>=200，即 v1→v2）
R2: region==us（全程活跃；其积压必须完整保留）

消息（offset: amount/region，★=同时命中 R1 与 R2）：
  m01  50/us        m06 150/eu(v1命中,v2不命中)   m11 220/us ★
  m02 150/us ★      m07 250/us ★                  m12  30/us
  m03 300/eu        m08  60/eu                     m13 500/eu（恢复后）
  m04  80/us        m09 180/us(v2不命中)           m14 150/us（恢复后）
  m05 120/us ★←被清理 m10 400/eu

时间线：m1..m4 → 暂停R1 → m5..m8 → R1换条件 → m9..m10 → 代理清理m1..m5
        → m11..m12（R2消费者停滞，开始积压）→ 恢复R1 → m13..m14
"""
from __future__ import annotations

import unicodedata

from middleware import Broker, Subscription, fmt_offsets

WINDOW = None  # 由 build_world 填充


# ---------------------------------------------------------------- 场景构造

def build_world(mode: str) -> tuple[Broker, Subscription, Subscription]:
    """构造到恢复完成的世界；mode ∈ {"catch_up", "skip"}。"""
    b = Broker()
    r1 = b.subscribe("R1", "orders", "amount>=100", lambda a: a["amount"] >= 100)
    r2 = b.subscribe("R2", "orders", "region==us", lambda a: a["region"] == "us")

    def pub(seq):
        for amount, region in seq:
            b.publish("orders", amount=amount, region=region)

    pub([(50, "us"), (150, "us"), (300, "eu"), (80, "us")])           # m1..m4
    b.log(f"暂停前投递：R1←{fmt_offsets(b.poll(r1))} R2←{fmt_offsets(b.poll(r2))}")

    b.pause(r1)
    pub([(120, "us"), (150, "eu"), (250, "us"), (60, "eu")])           # m5..m8
    b.log(f"R2 正常消费：←{fmt_offsets(b.poll(r2))}")

    b.update_condition(r1, "amount>=200", lambda a: a["amount"] >= 200)  # v2 自 m9 起
    pub([(180, "us"), (400, "eu")])                                     # m9..m10
    b.log(f"R2 正常消费：←{fmt_offsets(b.poll(r2))}")

    b.cleanup(before_offset=6)                                          # 删 m1..m5

    pub([(220, "us"), (30, "us")])                                      # m11..m12
    b.log("R2 消费者停滞：游标停在 m11，自此积压")

    b.resume(r1, mode)
    pub([(500, "eu"), (150, "us")])                                     # m13..m14
    b.log(f"恢复后新消息到达；R1 待投递 {fmt_offsets(r1.pending())}（演示保持未消费）")
    return b, r1, r2


# ---------------------------------------------------------------- 展示工具

def pad(s: str, width: int) -> str:
    w = sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in s)
    return s + " " * max(0, width - w)


def render_table(headers, rows) -> str:
    cols = list(zip(*([headers] + rows)))
    widths = [max(sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in cell)
                  for cell in col) for col in cols]
    lines = []
    for i, row in enumerate([headers] + rows):
        lines.append("  ".join(pad(cell, widths[j]) for j, cell in enumerate(row)))
        if i == 0:
            lines.append("  ".join("-" * w for w in widths))
    return "\n".join(lines)


def attrs_of(b: Broker, off: int) -> str:
    msg = b.messages.get(off)
    if msg is None:
        return "（已清理）"
    return " ".join(f"{k}={v}" for k, v in msg.attrs.items())


def phase_of(sub: Subscription, off: int) -> str:
    if sub.last_window is None:
        return "-"
    lo, hi = sub.last_window
    if off < lo:
        return "暂停前"
    if off < hi:
        return "暂停期间"
    return "恢复后"


def shared_with(r2: Subscription, off: int) -> str:
    """该消息是否也命中另一条订阅 R2。"""
    return "；★也命中R2，其投递不受影响" if r2.record_at(off) else ""


# ---------------------------------------------------------------- 逐条解释

def r1_rows(b: Broker, r1: Subscription, r2: Subscription):
    rows = []
    lo, hi = r1.last_window
    for off in range(1, b.next_offset):
        msg = b.messages.get(off)
        v = r1.version_at(off)
        rec = r1.record_at(off)
        clr = r1.cleared_at(off)
        verdict = f"命中{v}" if (rec or clr or (msg and r1.matches_on_arrival(off))) else f"未命中{v}"
        if off in r1.delivered:
            fate = f"已投递（暂停前命中{v}）"
        elif clr:
            extra = "；消息此前已被代理清理" if msg is None else ""
            fate = f"被清除（恢复时选择清空暂停窗口；命中[{clr.label}]{extra}）"
        elif msg is None:
            if rec:
                fate = f"丢失（暂停期间命中[{rec.label}]，但消息已被代理清理，无法补投）"
            else:
                fate = "跳过（未命中；消息已清理）"
        elif off < r1.cursor:
            fate = f"跳过（未命中{v}）"
        elif r1.matches_on_arrival(off):
            if lo <= off < hi:
                fate = f"待投递（恢复补投：暂停期间命中{v}）"
            else:
                fate = f"待投递（恢复后新消息命中{v}）"
        else:
            fate = f"跳过（未命中{v}）"
        rows.append([f"m{off:02d}", attrs_of(b, off), phase_of(r1, off), verdict,
                     fate + shared_with(r2, off)])
    return rows


def r2_rows(b: Broker, r2: Subscription):
    rows = []
    for off in range(1, b.next_offset):
        msg = b.messages.get(off)
        v = r2.version_at(off)
        if off in r2.delivered:
            fate = f"已投递（命中{v}）" + ("；消息后被清理" if msg is None else "")
        elif msg is None:
            fate = "跳过（未命中；消息已清理）"
        elif off >= r2.cursor and r2.matches_on_arrival(off):
            fate = "待投递（积压：消费者停滞，完整保留）"
        else:
            fate = f"跳过（未命中{v}）"
        verdict = f"命中{v}" if r2.record_at(off) else f"未命中{v}"
        rows.append([f"m{off:02d}", attrs_of(b, off), verdict, fate])
    return rows


def window_strategy_rows(b: Broker, r1: Subscription):
    """暂停窗口内：记录法 vs 按版本回算 vs 反例（仅用当前版本回算）。"""
    rows = []
    lo, hi = r1.last_window
    cur = r1.current_version
    for off in range(lo, hi):
        msg = b.messages.get(off)
        v = r1.version_at(off)
        rec = r1.record_at(off)
        a = f"命中[{rec.label}]" if rec else "未命中"
        rb = r1.matches_on_arrival(off)
        if rb is None:
            bcol = "无法判定（消息已清理）"
            ccol = "无法判定（消息已清理）"
        else:
            bcol = (f"命中{v}" if rb else f"未命中{v}") + "（与记录一致）"
            naive = cur.condition(msg.attrs)
            truth = rec is not None
            mark = " ← 误判！" if naive != truth else ""
            ccol = f"{'命中' if naive else '未命中'}（按当前v{cur.version}）{mark}"
        rows.append([f"m{off:02d}", attrs_of(b, off), f"v{v.version}", a, bcol, ccol])
    return rows


# ---------------------------------------------------------------- 主流程

def main() -> None:
    print("=" * 100)
    print("① 场景设定")
    print("=" * 100)
    print(__doc__.strip())

    b1, r1a, r2a = build_world("catch_up")   # 模式一：从暂停前读起
    b2, r1b, r2b = build_world("skip")       # 模式二：清掉暂停期间的消息

    print("\n" + "=" * 100)
    print("② 时间线（两种恢复模式共用同一前置过程）")
    print("=" * 100)
    for e in b1.events:
        print("  " + e)

    print("\n" + "=" * 100)
    print("③ 暂停窗口 m05..m12 内的命中判定：两种策略对比（与恢复模式无关）")
    print("=" * 100)
    print(render_table(
        ["消息", "属性", "到达时版本", "策略A·记录法（到达时评估）", "策略B·按保留版本回算", "反例·仅用当前版本回算"],
        window_strategy_rows(b1, r1a)))

    print("\n" + "=" * 100)
    print("④ 恢复模式一：从暂停前读起（catch_up）—— R1 逐条结局")
    print("=" * 100)
    print(render_table(["消息", "属性", "阶段", "判定（到达时版本）", "结局与原因"],
                       r1_rows(b1, r1a, r2a)))

    print("\n" + "=" * 100)
    print("⑤ 恢复模式二：清掉暂停期间的消息（skip）—— R1 逐条结局")
    print("=" * 100)
    print(render_table(["消息", "属性", "阶段", "判定（到达时版本）", "结局与原因"],
                       r1_rows(b2, r1b, r2b)))

    print("\n" + "=" * 100)
    print("⑥ R2（全程活跃的另一条订阅）逐条结局 —— 两种恢复模式下完全相同")
    print("=" * 100)
    print(render_table(["消息", "属性", "判定", "结局与原因"], r2_rows(b1, r2a)))

    # ---- 策略对比结论（数字均由运行结果算出） ----
    lo, hi = r1a.last_window
    n_records = sum(1 for r in r1a.match_log + r1a.cleared if lo <= r.offset < hi)
    present = [o for o in range(lo, hi) if b1.messages.get(o)]
    missing = [o for o in range(lo, hi) if not b1.messages.get(o)]
    print("\n" + "=" * 100)
    print("⑦ 两种命中判定策略的对比结论")
    print("=" * 100)
    print(f"""\
- 一致性：窗口内仍在册的 {len(present)} 条消息（{fmt_offsets(present)}），两法判定完全一致——都以「到达时版本」为准。
- 已清理的 {fmt_offsets(missing)}：记录法确切报告「命中 v1 后丢失」；回算法只能报「无法判定」。
  若把缺失当未命中，将静默少投 {len(missing)} 条且无任何审计痕迹。
- 版本保留的必要性：m06 在册，到达时 v1(amount>=100) 命中；若回算误用当前版本 v2(amount>=200)
  将判「未命中」→ 版本必须按 offset 区间保留，回算才有意义。
- 成本：记录法在暂停期间评估并存储 {n_records} 条命中记录（∝命中数），与消息清理无关、可审计、
  恢复时无需重扫消息体；回算法只存 {len(r1a.versions)} 条版本（∝变更次数），但依赖消息体留存，
  代理清理会造成判定缺口，且恢复时需重放整个窗口。
- 结论：暂停期间以记录法为准（宁可多存、不可丢失）；回算法适合无清理或允许丢失的场景，
  或作为记录法的交叉校验。""")

    print("\n" + "=" * 100)
    print("⑧ 自动断言")
    print("=" * 100)

    def check(cond, text):
        print(("  ✓ " if cond else "  ✗ ") + text)
        assert cond, text

    check(r1a.pending() == [6, 7, 10, 11, 13],
          f"补投模式：R1 待投递={fmt_offsets(r1a.pending())}（m06/m07 按v1补投，m10/m11 按v2补投，m13 恢复后命中）")
    check(r1a.lost() == [5], f"补投模式：R1 丢失={fmt_offsets(r1a.lost())}（命中v1但已被清理）")
    check([r.offset for r in r1b.cleared] == [5, 6, 7, 10, 11],
          f"清空模式：R1 清除={fmt_offsets([r.offset for r in r1b.cleared])}（窗口内全部命中，含已清理的 m05）")
    check(r1b.pending() == [13], f"清空模式：R1 待投递={fmt_offsets(r1b.pending())}（只剩恢复后新消息）")
    check(r2a.pending() == r2b.pending() == [11, 12, 14],
          f"R2 积压两种模式下一致且完整：{fmt_offsets(r2a.pending())}")
    check(r2a.delivered == r2b.delivered == [1, 2, 4, 5, 7, 9],
          f"R2 已投递两种模式下一致：{fmt_offsets(r2a.delivered)}")
    check(r2a.lost() == [], "R2 无任何丢失（清理未越过活跃游标）")
    check(r1b.cleared_at(11) is not None and 11 in r2b.pending(),
          "m11 同时命中 R1/R2：清空模式下 R1 清除 m11，R2 的 m11 仍待投递")
    check(all(r1a.matches_on_arrival(o) == (r1a.record_at(o) is not None) for o in present),
          "窗口内在册消息：记录法与回算法判定完全一致")
    check(r1a.matches_on_arrival(5) is None and r1a.record_at(5) is not None,
          "m05 已清理：回算法无法判定，记录法仍确知命中v1")
    check(r1a.current_version.condition({"amount": 150}) is False
          and r1a.version_at(6).condition({"amount": 150}) is True,
          "m06：当前版本v2误判为不命中，到达时版本v1命中 → 版本必须按区间保留")
    print("\n全部断言通过。")


if __name__ == "__main__":
    main()
