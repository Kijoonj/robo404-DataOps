"""Offline HTML for one comparison and for the repeated-experiment summary."""
from html import escape
import os

from shared.preview import rows

from .stage import differences

STYLE = """
:root{--ink:#1c2430;--soft:#5d6878;--line:#d9dee6;--base:#c2571a;--cand:#1f6feb}
*{box-sizing:border-box}body{margin:0;background:#f6f7f9;color:var(--ink);font:15px/1.6 system-ui,"Apple SD Gothic Neo","Malgun Gothic",sans-serif}
main{max-width:1080px;margin:auto;padding:28px 20px 60px}h1{font-size:24px;margin:0 0 4px}h2{font-size:17px;margin:0 0 12px}
section{background:#fff;border:1px solid var(--line);border-radius:8px;padding:18px;margin-top:16px;overflow-x:auto}
table{border-collapse:collapse;width:100%}th,td{text-align:left;padding:7px 12px 7px 0;border-bottom:1px solid var(--line);vertical-align:top;font-variant-numeric:tabular-nums}
th{color:var(--soft);font-weight:500;font-size:13px}code{font-size:12px;color:var(--soft);overflow-wrap:anywhere}
.verdict{font-size:22px;font-weight:650}.improved,.review_candidate{color:#19733b}.regressed,.reject{color:#b32626}.no_gain,.hold{color:#7a5200}.ineligible{color:#5d6878}
.note{color:#7a5200}p{margin:8px 0}svg{display:block;width:100%;height:auto}svg text{font-size:12px;fill:var(--soft)}
"""
WORDS = {
    "improved": "개선", "regressed": "악화", "no_gain": "차이 없음", "ineligible": "비교 불가",
    "repeat": "같은 조건으로 반복 실험", "inspect": "원인 확인", "discard": "설정 폐기",
    "repair_data": "데이터 복구 후 재비교",
    "fewer_hard_brakes": "급제동 감소", "unchanged": "급제동 횟수 동일",
    "stop_error": "정지 오차 0.5 m 초과", "not_stopped": "마지막 속력 0.1 m/s 초과",
    "more_hard_brakes": "급제동 증가", "missing_metadata": "주행 설정 파일 없음",
    "link_mismatch": "요청과 주행의 연결 불일치", "quality_failed": "품질 검사 미통과",
    "missing_metrics": "확정 지표 없음", "condition_mismatch": "실험 조건 불일치",
    "rule_mismatch": "판정 규칙 버전 불일치", "trigger_mismatch": "발단 사건 불일치",
    "metric_mismatch": "사건과 지표 불일치", "pending": "후보 대기", "ambiguous": "후보 중복",
    "invalid_record": "형식 오류", "missing_keys": "분류에 필요한 자료 없음",
    "review_candidate": "검토 후보", "reject": "기각", "hold": "보류",
}


def word(code):
    return WORDS.get(code, code)


def number(value, unit=""):
    if value is None:
        return "자료 없음"
    return f"{value:.3f}".rstrip("0").rstrip(".") + (f" {unit}" if unit else "")


def cell(value):
    return value if isinstance(value, Html) else escape(str(value))


class Html(str):
    """Markup built here. Everything else is escaped."""


def table(head, body):
    lines = "".join("<tr>" + "".join(f"<td>{cell(v)}</td>" for v in row) + "</tr>" for row in body)
    return "<table><tr>" + "".join(f"<th>{cell(v)}</th>" for v in head) + f"</tr>{lines}</table>"


def verdict(code):
    return Html(f'<span class="{escape(code)}">{escape(word(code))}</span>')


def page(title, body):
    return (f'<!DOCTYPE html>\n<html lang="ko"><meta charset="utf-8">'
            f'<meta name="viewport" content="width=device-width, initial-scale=1"><title>{title}</title>'
            f"<style>{STYLE}</style><main><h1>{title}</h1>{body}</main></html>\n")


def series(root, run):
    """Relative time, speed and brake from silver, or None when a graph cannot be drawn."""
    folder = root / "silver" / run["id"]
    if run["quality"] is None or run["quality"]["status"] != "pass":
        return None
    try:
        elapsed = {r["frame_id"]: r["elapsed_s"] for r in rows(folder / "features.jsonl")}
        return [(elapsed[r["frame_id"]], r["speed_mps"], r["brake"]) for r in rows(folder / "frames.jsonl")]
    except (OSError, ValueError, KeyError, TypeError):
        return None


def chart(title, lines, place, step=False, top=None):
    """One SVG with the baseline and the candidate on the same relative time axis."""
    drawn = [(name, color, [(p[0], p[place]) for p in points]) for name, color, points in lines if points]
    absent = [name for name, _, points in lines if not points]
    note = f"<p class=note>{', '.join(absent)}: 자료 없음</p>" if absent else ""
    if not drawn:
        return f"<p>{title}</p>{note}"
    end = max(t for _, _, points in drawn for t, _ in points) or 1
    high = top or max(v for _, _, points in drawn for _, v in points) or 1

    def x(t):
        return round(60 + 920 * t / end, 1)

    def y(v):
        return round(170 - 130 * v / high, 1)

    parts = [f'<text x="60" y="16">{title}</text>']
    for value in (0, high / 2, high):
        parts.append(f'<line x1="60" x2="980" y1="{y(value)}" y2="{y(value)}" stroke="#d9dee6"/>'
                     f'<text x="52" y="{y(value) + 4}" text-anchor="end">{number(value)}</text>')
    for i in range(5):
        parts.append(f'<text x="{x(end * i / 4)}" y="190" text-anchor="{"end" if i == 4 else "middle"}">'
                     f"{number(end * i / 4)}초</text>")
    for index, (name, color, points) in enumerate(drawn):
        path = f"M{x(points[0][0])} {y(points[0][1])}"
        for t, v in points[1:]:
            path += f"H{x(t)}V{y(v)}" if step else f"L{x(t)} {y(v)}"
        dash = ' stroke-dasharray="7 4"' if name == "기준" else ""
        parts.append(f'<path d="{path}" fill="none" stroke="{color}" stroke-width="2.4"{dash}/>'
                     f'<line x1="{780 + index * 100}" x2="{806 + index * 100}" y1="12" y2="12" '
                     f'stroke="{color}" stroke-width="2.4"{dash}/>'
                     f'<text x="{812 + index * 100}" y="16">{name}</text>')
    return f'<svg viewBox="0 0 1000 200" role="img" aria-label="{title}">{"".join(parts)}</svg>{note}'


def comparison_page(root, dest, request, proposal, base, candidate, result):
    runs = (base, candidate)

    def pick(run, document, field, unit=""):
        return number(run[document][field], unit) if run[document] else "자료 없음"

    sources = [r["metadata"]["source"] if r["metadata"] else None for r in runs]
    kinds = {"carla": "CARLA 주행", "synthetic": "합성 데이터", None: "자료 없음"}
    note = "<p class=note>합성 데이터입니다. 실제 주행 성능을 뜻하지 않습니다.</p>" if "synthetic" in sources else ""
    failed = ", ".join(word(c) for c in result["failed_checks"]) or "없음"
    changed = differences(*(r["metadata"] for r in runs)) if all(r["metadata"] for r in runs) else []
    head = (f'<section><p class="verdict">{verdict(result["decision"])}</p>'
            f"<p>근거: {escape(word(result['reason']))}<br>통과하지 못한 검사: {escape(failed)}"
            + (f"<br>다른 조건: {escape(', '.join(changed))}" if changed else "")
            + f"<br>다음 행동: {escape(word(result['next_action']))}</p>{note}</section>")
    links = []
    for name, run in zip(("기준", "후보"), runs):
        gold = root / "gold" / run["id"] / "report.html"
        link = Html(f'<a href="{escape(os.path.relpath(gold, dest))}">급제동 보고서</a>') \
            if run["metrics"] and gold.is_file() else "보고서 없음"
        kind = kinds[run["metadata"]["source"] if run["metadata"] else None]
        links.append([name, Html(f"<code>{escape(run['id'])}</code>"), kind, link])
    flow = ("<section><h2>실험 연결</h2>" + table(["구분", "주행 ID", "출처", "분석"], links)
            + f"<p>발단 사건 {escape(request['trigger_event_id'])} → 요청 <code>{escape(request['request_id'])}</code>"
            + "</p></section>")
    if proposal:
        speed, old, new = (proposal[k] for k in ("brake_speed_mps", "old_distance_m", "new_distance_m"))
        policy = (f"<p>제동 시작 거리 <b>{number(old, 'm')} → {number(new, 'm')}</b></p>"
                  f"<p>제동 당시 속력 {number(speed, 'm/s')}, 남은 거리 {number(proposal['brake_remaining_m'], 'm')}, "
                  f"필요 감속 {number(proposal['required_decel_mps2'], 'm/s²')}. 목표 감속 2 m/s²에 필요한 거리는 "
                  f"{number(speed)}² ÷ (2 × 2) = {number(speed ** 2 / 4, 'm')}입니다.</p>"
                  "<p>0.5 m 단위로 올리고, 한 번에 최대 2 m, 정지 목표까지의 거리 이내로 제한합니다. "
                  "등감속 정지를 가정한 실험 가설입니다.</p>")
    else:
        policy = "<p>제안 근거 자료 없음</p>"
    measures = [("급제동 횟수", "metrics", "hard_brake_count", "", result["hard_brake_delta"]),
                ("최대 감속", "profile", "peak_decel_mps2", "m/s²", result["peak_decel_delta_mps2"]),
                ("정지 오차", "metrics", "stop_error_m", "m", result["abs_stop_error_delta_m"]),
                ("마지막 속력", "metrics", "final_speed_mps", "m/s", None)]
    body = [[name, *(pick(r, doc, field, unit) for r in runs),
             "-" if delta is None else (f"{delta:+g}" if delta else "0") + (" (절댓값 기준)" if field == "stop_error_m" else "")]
            for name, doc, field, unit, delta in measures]
    lines = [("기준", "var(--base)", series(root, base)), ("후보", "var(--cand)", series(root, candidate))]
    return page("제동 거리 실험 비교", head + flow + f"<section><h2>제동 거리 제안</h2>{policy}</section>"
                + "<section><h2>결과 비교</h2>" + table(["지표", "기준", "후보", "차이"], body) + "</section>"
                + "<section><h2>주행 그래프</h2>" + chart("속력 (m/s)", lines, 1)
                + chart("제동 명령 (0~1)", lines, 2, True, 1) + "<p>각 주행의 첫 프레임을 0초로 맞췄습니다.</p></section>")


def regression_page(data):
    parts = []
    for group in data["groups"]:
        ratio = "N/A" if group["improved_ratio"] is None else f"{group['improved_ratio']:.0%}"
        facts = [["전체 / 유효 / 제외 쌍", f"{group['total']} / {group['valid']} / {group['excluded']}"],
                 ["개선 비율 (유효 쌍 기준)", ratio], ["악화", f"{group['regressed']}건"],
                 ["급제동 횟수 차이 중앙값", "N/A" if group["median_delta"] is None else number(group["median_delta"])],
                 ["후보의 최대 정지 오차",
                  "N/A" if group["worst_stop_error_m"] is None else number(group["worst_stop_error_m"], "m")],
                 ["사용한 seed", f"{', '.join(map(str, group['seeds'])) or '없음'} ({len(group['seeds'])}개)"],
                 ["조건", f"{group['scenario_id']} · {group['source']} · CARLA {group['carla_version']} · "
                        f"{group['agent_version']} · {group['git_commit'][:8]}"],
                 ["규칙 / 정책", f"{group['rule_version']} / {group['policy_version']}"]]
        note = "<p class=note>합성 데이터는 개선되어도 보류입니다.</p>" if group["source"] == "synthetic" else ""
        parts.append(f"<section><h2>제동 거리 {number(group['old_distance_m'], 'm')} → "
                     f"{number(group['new_distance_m'], 'm')}</h2>"
                     f'<p class="verdict">{verdict(group["status"])}</p>{note}'
                     + table(["항목", "값"], facts) + "</section>")
    if not parts:
        parts.append("<section>아직 비교한 실험이 없습니다.</section>")
    listed = []
    for row in data["requests"]:
        links = [Html(f'<a href="../comparisons/{escape(row["request_id"])}/{escape(c)}/report.html">'
                      f"<code>{escape(c)}</code></a>") if c in row["compared"] else
                 Html(f"<code>{escape(c)}</code>") for c in row["candidates"]]
        why = [word(c) for c in (row["reason"], row.get("ungrouped")) if c]
        listed.append([Html(f"<code>{escape(row['request_id'])}</code>"), verdict(row["status"]),
                       ", ".join(why) or "-", Html("<br>".join(links) or "없음")])
    rule = ("<p>실제 CARLA 유효 쌍 3개 이상, 서로 다른 seed 3개 이상, 악화 0건, 개선 비율 2/3 이상이면 검토 후보입니다. "
            "통계적 유의성이나 자동 채택을 뜻하지 않습니다.</p>")
    return page("반복 실험 요약", rule + "".join(parts) + "<section><h2>요청별 상태</h2>"
                + table(["요청", "상태", "사유", "후보 주행"], listed) + "</section>")
