# -*- coding: utf-8 -*-
"""
Welcome to USA · 실전 블라인드 모수 수집기 (build_replay_pool.py)

2025-11 ~ 2026-11 미국 전 종목 프리장에서, 그 시각 Nice Timing '우선순위' 탭
1~5위 안에 처음 들어온 순간(t0)을 찾아 연습 문제로 저장합니다.

원칙
  1) t0 판정에는 t0까지의 1분봉만 씁니다(미래 정보 0).
  2) 분봉은 raw(당시 실제 가격), 전일종가·10일 평균거래량은 '그날 기준' 분할보정.
     (오늘 기준 split 보정을 쓰면 나중에 병합한 종목의 과거 가격이 부풀어 $0.5~15 필터가 틀어짐)
  3) 상장폐지(inactive) 종목도 포함해 '살아남은 종목만 남는' 편향을 줄입니다.
  4) 확률은 같은 달 케이스를 뺀 나머지 달의 조건대 비율만 씁니다(정답 누수 방지).

사용 (Windows PowerShell)
  pip install requests tzdata
  $env:ALPACA_KEY="..."; $env:ALPACA_SECRET="..."
  python build_replay_pool.py --start 2026-10-01 --end 2026-11-30          # 먼저 2개월 시험
  python build_replay_pool.py --start 2025-11-01 --end 2026-11-30          # 전체 (끊겨도 이어서)
  python build_replay_pool.py --pack-only                                  # 패킹만 다시

결과
  ./replay_work/      일자별 중간 저장 (이어하기용, 저장소에 올리지 않음)
  ./pool/manifest.json.gz, ./pool/bars/YYMM.json.gz   → trade-replay 저장소의 pool/ 폴더로 업로드
"""
import os
import re
import sys
import json
import gzip
import math
import time
import hashlib
import argparse
import random
import threading
from pathlib import Path
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

ET = ZoneInfo("America/New_York")
DATA_URL = "https://data.alpaca.markets"
PAPER_URL = "https://paper-api.alpaca.markets"
LIVE_URL = "https://api.alpaca.markets"
MAIN_EXCH = ("NASDAQ", "NYSE", "AMEX", "ARCA", "BATS")

# ---- Nice Timing(surge-scanner index.html)과 같은 제외 규칙 ----
ETF_TK = set(
    "SOXL SOXS TQQQ SQQQ SPXL SPXS SPXU UPRO TNA TZA LABU LABD FNGU FNGD "
    "NVDL NVDU NVDD TSLL TSLQ TSLZ TSLS UVXY UVIX SVIX SVXY VXX SPY QQQ "
    "IWM DIA ARKK BITX MSTU MSTX MSTZ CONL AMDL NUGT DUST JNUG JDST GUSH "
    "DRIP BOIL KOLD UCO SCO YINN YANG TMF TMV SOXX SMH XLF XLE XBI KRE "
    "ETHU BITO IBIT FBTC GBTC ETHA QID QLD SSO SDS SH PSQ DPST NAIL CURE "
    "FAS FAZ ERX ERY TECL TECS WEBL WEBS HIBL HIBS BULZ".split()
)
ETF_RX = re.compile(
    r"\b(ETF|ETN|ETP|Fund|ProShares|Direxion|iShares|SPDR|Vanguard|WisdomTree|"
    r"GraniteShares|Leveraged|Inverse|UltraPro|UltraShort|T-?Rex|Defiance|"
    r"YieldMax|Tradr|Roundhill|MicroSectors|Daily Target|[2-5]X Long|"
    r"[2-5]X Short|Bull [1-5]X|Bear [1-5]X)\b",
    re.I,
)
WR_RX = re.compile(
    r"\b(Warrants?|Units?|Rights?|Notes? due|Preferred|Depositary Shares? Representing)\b",
    re.I,
)

# ---- Nice Timing 기본 설정(DEF)과 동일 + 모수 규칙 ----
CFG = {
    "pmin": 0.5, "pmax": 15.0,      # 가격대
    "chg": 20.0,                    # 우선순위 탭: 전일대비 최소 (%)
    "min_dv": 200_000.0,            # 거래대금 부족 기준 ($)
    "m5": 5.0, "vr": 2.0, "vs": 3.0,
    "vwap_max": 25.0,               # VWAP 과이격 (%)
    "top_n": 5,                     # 우선순위 몇 위 안에 들면 채택할지
    "min_score": 40,                # 이 점수 미만은 스캐너에서도 '비추천'
    "trig_from": (4, 5), "trig_to": (9, 25),   # 포착 판정 시간 (ET)
    "stale_sec": 600,               # 마지막 체결 후 이 시간 지나면 순위에서 빠짐
    "tp": 7.0, "sl": 7.0,           # 결과 판정 ±7% (Nice Timing 손절 7%)
    "eval_min": 60,
    "fee_rt": 0.26,                 # 왕복 수수료 % (기대값 계산용)
    "min_n": 30,                    # 확률 표본 최소치 (미만이면 더 넓은 조건으로)
}
SALT = "welcome-to-usa-v2"


# =====================================================================
#  Alpaca
# =====================================================================
class AlpacaClient:
    def __init__(self, key, secret, live=False):
        self.trade_base = LIVE_URL if live else PAPER_URL
        self.key, self.secret = key, secret
        self.local = threading.local()

    def sess(self):
        s = getattr(self.local, "s", None)
        if s is None:
            s = requests.Session()
            s.headers.update({"APCA-API-KEY-ID": self.key, "APCA-API-SECRET-KEY": self.secret})
            self.local.s = s
        return s

    def get_json(self, url, params=None, retries=6):
        last = ""
        for attempt in range(retries):
            try:
                r = self.sess().get(url, params=params, timeout=40)
            except requests.RequestException as e:
                last = str(e)
                time.sleep(2 * (attempt + 1))
                continue
            if r.status_code == 200:
                return r.json()
            if r.status_code in (429, 500, 502, 503, 504):
                last = f"HTTP {r.status_code}"
                time.sleep(2 * (attempt + 1))
                continue
            raise RuntimeError(f"HTTP {r.status_code}: {r.text[:200]} ({url})")
        raise RuntimeError(f"{retries}회 재시도 실패: {url} ({last})")

    def calendar(self, start, end):
        return self.get_json(f"{self.trade_base}/v2/calendar", {"start": start, "end": end})

    def assets(self, status):
        return self.get_json(f"{self.trade_base}/v2/assets", {"status": status, "asset_class": "us_equity"})

    def bars_chunk(self, syms, tf, start_iso, end_iso, adjustment):
        out, tok = {}, None
        while True:
            p = {"symbols": ",".join(syms), "timeframe": tf, "start": start_iso, "end": end_iso,
                 "limit": 10000, "feed": "sip", "adjustment": adjustment, "sort": "asc"}
            if tok:
                p["page_token"] = tok
            j = self.get_json(f"{DATA_URL}/v2/stocks/bars", p)
            for s, arr in (j.get("bars") or {}).items():
                out.setdefault(s, []).extend(arr)
            tok = j.get("next_page_token")
            if not tok:
                return out

    def bars(self, syms, tf, start_iso, end_iso, adjustment="raw", chunk=100, workers=6):
        chunks = [syms[i:i + chunk] for i in range(0, len(syms), chunk)]
        merged = {}
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(self.bars_chunk, c, tf, start_iso, end_iso, adjustment) for c in chunks]
            for f in as_completed(futs):
                for s, arr in f.result().items():
                    merged.setdefault(s, []).extend(arr)
        for s in merged:
            merged[s].sort(key=lambda b: b["t"])
        return merged


def universe(client, include_inactive=True):
    out = {}
    for status in (("active", "inactive") if include_inactive else ("active",)):
        for a in client.assets(status):
            sym, name = a.get("symbol", ""), a.get("name", "") or ""
            if status == "active" and not a.get("tradable"):
                continue
            if a.get("exchange") not in MAIN_EXCH:
                continue
            if not re.match(r"^[A-Z]{1,5}$", sym) or sym in ETF_TK:
                continue
            if ETF_RX.search(name) or WR_RX.search(name):
                continue
            if sym not in out or status == "active":
                out[sym] = name
    return out


# =====================================================================
#  시간 도우미
# =====================================================================
def et_epoch(td, h=0, m=0):
    y, mo, d = map(int, td.split("-"))
    return int(datetime(y, mo, d, h, m, tzinfo=ET).timestamp())


def iso_utc(epoch):
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_ts(s):
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())


def cl(x):
    return max(0.0, min(1.0, x))


def band_of(p):
    if (0.5 <= p < 1) or (2 <= p < 5):
        return "good"
    if 1 <= p < 2:
        return "warn"
    return ""


def price_bucket(p):
    return "0.5-1" if p < 1 else "1-2" if p < 2 else "2-5" if p < 5 else "5-15"


def score_bucket(s):
    return "70+" if s >= 70 else "60-69" if s >= 60 else "50-59" if s >= 50 else "40-49"


# =====================================================================
#  일봉 → 그날 기준 전일종가·10일 평균거래량
# =====================================================================
def daily_index(raw, adj, start, end):
    """
    adj(오늘 기준 split 보정)와 raw를 날짜로 맞춰 F(d)=raw_c/adj_c (d 이후 분할 누적배수)를 구하고,
    td 기준 전일종가 = adj_c[td-1]*F(td), 거래량 = adj_v/F(td) 로 '그날 시점 보정값'을 만든다.
    """
    idx = {}
    for sym, ra in raw.items():
        aa = {b["t"][:10]: b for b in adj.get(sym, [])}
        rows = []
        for b in ra:
            d = b["t"][:10]
            a = aa.get(d)
            if not a or float(a["c"]) <= 0:
                continue
            rows.append((d, float(b["c"]), float(a["c"]), float(a["v"])))
        for i in range(1, len(rows)):
            td = rows[i][0]
            if td < start or td > end:
                continue
            F = rows[i][1] / rows[i][2]
            prev_c = rows[i - 1][2] * F
            if not (0 < prev_c <= CFG["pmax"] / (1 + CFG["chg"] / 100) + 1e-9):
                continue
            win = rows[max(0, i - 10):i]
            adv = sum(r[3] for r in win) / len(win) / F if win else 0.0
            idx.setdefault(td, {})[sym] = (round(prev_c, 6), adv)
    return idx


# =====================================================================
#  Nice Timing metrics()/score() 포팅 — t0까지의 분봉만 사용
# =====================================================================
def parse_min(bars, td):
    t4, t16 = et_epoch(td, 4), et_epoch(td, 16)
    out = []
    for b in bars:
        t = parse_ts(b["t"])
        if t < t4 or t >= t16:
            continue
        h, l, c = float(b["h"]), float(b["l"]), float(b["c"])
        vw = b.get("vw")
        out.append({"t": t, "o": float(b["o"]), "h": h, "l": l, "c": c, "v": float(b["v"]),
                    "vw": float(vw) if vw else (h + l + c) / 3})
    return out


def compute_states(P, prev_c, adv, td):
    """프리장 분봉마다 그 순간의 스캐너 상태(점수·우선순위 탭 포함 여부)를 만든다."""
    t930 = et_epoch(td, 9, 30)
    states = []
    pv = vv = dh = 0.0
    k = []  # 5분 버킷
    for i, x in enumerate(P):
        if x["t"] >= t930:
            break
        pv += x["vw"] * x["v"]
        vv += x["v"]
        dh = max(dh, x["h"])
        bt = x["t"] - x["t"] % 300
        if not k or k[-1]["t"] != bt:
            k.append({"t": bt, "o": x["o"], "h": x["h"], "l": x["l"], "c": x["c"], "v": x["v"]})
        else:
            o = k[-1]
            o["h"] = max(o["h"], x["h"]); o["l"] = min(o["l"], x["l"]); o["c"] = x["c"]; o["v"] += x["v"]
        k[-1]["vw"] = pv / vv if vv else x["c"]

        now = x["t"] + 60
        price = x["c"]
        vwap = pv / vv if vv else 0.0
        above = vwap > 0 and price >= vwap
        vdist = (price / vwap - 1) * 100 if vwap > 0 else 0.0
        cur = k[-1]
        if len(k) >= 2:
            p1, p3 = k[-2]["vw"], k[max(0, len(k) - 4)]["vw"]
            vup = vwap > 0 and vwap >= p1 * 0.9995 and (len(k) < 4 or vwap > p3 * 1.0005)
        else:
            vup = vwap > 0 and price >= vwap and price >= cur["o"]
        m5 = (price / cur["o"] - 1) * 100 if cur["o"] > 0 else 0.0
        prev = 0.0
        if len(k) >= 2 and cur["t"] - k[-2]["t"] <= 300 and k[-2]["o"] > 0:
            prev = (k[-2]["c"] / k[-2]["o"] - 1) * 100
        pri = [b["v"] for b in k[-7:-1]]
        avg = sum(pri) / len(pri) if pri else 0.0
        frac = max(min((now - cur["t"]) / 300, 1), 0.4)
        spike = cur["v"] / (avg * frac) if avg > 0 else 0.0
        best = max(m5, prev)
        reclaim = False
        if above and len(k) >= 3:
            for j in (len(k) - 2, len(k) - 3):
                if k[j].get("vw") and k[j]["c"] < k[j]["vw"]:
                    reclaim = True
                    break
        pfade = m5 <= -3 and prev < 0
        vover = vwap > 0 and vdist > CFG["vwap_max"]
        vbad = (not above) or (not vup) or vover or pfade
        st = next((b for b in k if now - b["t"] <= 3600 and (b["h"] / b["o"] - 1) * 100 >= CFG["m5"]), None)
        run_start = (price / st["o"] - 1) * 100 if st else 0.0
        fresh = (now - st["t"]) / 60 if st else 999.0
        late = bool(st) and (fresh > 30 or run_start >= 30)
        fade = (price / dh - 1) * 100 if dh > 0 else 0.0
        faded = fade <= -15
        chg = (price / prev_c - 1) * 100 if prev_c > 0 else 0.0
        vr = vv / adv if adv > 0 else 0.0
        dv = vv * vwap
        band = band_of(price)
        vw_pts = 5 if reclaim else 10 if (above and vup and not vover and not pfade) else (-10 if not above else (-8 if (not vup or pfade) else 0))
        score = round(max(0.0, min(100.0,
            30 * cl(best / 10)
            + 20 * cl(math.log2(max(vr, 1)) / math.log2(10))
            + 15 * cl(chg / 100)
            + 10 * cl(math.log2(max(spike, 1)) / math.log2(10))
            + (10 if fresh <= 15 else 5 if fresh <= 30 else 0)
            + vw_pts
            + (10 if band == "good" else -10 if band == "warn" else 0)
            + (-10 if late else 0)
            + (-8 if faded else 0))))
        in_pri = (CFG["pmin"] <= price <= CFG["pmax"] and chg >= CFG["chg"] and dv >= CFG["min_dv"]
                  and not (vbad and not reclaim))
        states.append({
            "i": i, "t": x["t"], "score": score, "in_pri": in_pri, "dv": dv,
            "f": {"price": round(price, 4), "chg": round(chg, 1), "m5": round(m5, 1), "best": round(best, 1),
                  "vr": round(vr, 1), "spike": round(spike, 1), "dv": round(dv), "vwap": round(vwap, 4),
                  "vd": round(vdist, 1), "late": late, "reclaim": reclaim, "faded": faded,
                  "fade": round(fade, 1), "vup": vup, "sc": score},
        })
    return states


def day_triggers(all_states, td):
    """매 분 우선순위 순위를 매겨, 각 종목이 처음 top_n 안에 든 분을 포착 시점으로."""
    t_from = et_epoch(td, *CFG["trig_from"])
    t_to = et_epoch(td, *CFG["trig_to"])
    ptr = {s: -1 for s in all_states}
    hit = {}
    for m in range(t_from - t_from % 60, t_to + 1, 60):
        live = []
        for s, sts in all_states.items():
            j = ptr[s]
            while j + 1 < len(sts) and sts[j + 1]["t"] <= m:
                j += 1
            ptr[s] = j
            if j < 0:
                continue
            st = sts[j]
            if m - st["t"] < CFG["stale_sec"] and st["in_pri"]:
                live.append((st["score"], st["dv"], s, st))
        live.sort(key=lambda z: (-z[0], -z[1]))
        for rank, (sc, _, s, st) in enumerate(live, 1):
            if s in hit or rank > CFG["top_n"]:
                continue
            if st["t"] == m and sc >= CFG["min_score"]:
                hit[s] = {"st": st, "rank": rank, "npri": len(live)}
    return hit


def outcome(P, i, price):
    """사후 라벨 (시뮬 중 비공개). 같은 1분봉에서 ±7% 둘 다 닿으면 손절 우선."""
    t = P[i]["t"]
    fut = [b for b in P[i + 1:] if b["t"] - t <= CFG["eval_min"] * 60]
    if len(fut) < 3:
        return None
    tp, sl, run = price * (1 + CFG["tp"] / 100), price * (1 - CFG["sl"] / 100), price * 1.15
    fh, hm, up, dn, runner = "CHOP", CFG["eval_min"], 0.0, 0.0, False
    for b in fut:
        up = max(up, (b["h"] / price - 1) * 100)
        dn = min(dn, (b["l"] / price - 1) * 100)
        if fh == "CHOP":
            if b["l"] <= sl:
                fh, hm = "SL", round((b["t"] - t) / 60)
            elif b["h"] >= tp:
                fh, hm = "TP", round((b["t"] - t) / 60)
        if fh != "SL" and b["h"] >= run:
            runner = True
    pat = ("RUNNER" if runner else "WIN_SMALL") if fh == "TP" else (
        ("FAST_FADE" if hm <= 15 else "SLOW_BLEED") if fh == "SL" else "CHOP")
    rest = P[i + 1:]
    return {
        "fh": fh, "hm": hm, "pat": pat, "up": round(up, 1), "dn": round(dn, 1),
        "c60": round((fut[-1]["c"] / price - 1) * 100, 1),
        "cls": round((P[-1]["c"] / price - 1) * 100, 1),
        "dhi": round((max(b["h"] for b in rest) / price - 1) * 100, 1),
        "dlo": round((min(b["l"] for b in rest) / price - 1) * 100, 1),
    }


def process_day(client, td, elig, names, workers):
    if not elig:
        return [], 0
    syms = sorted(elig)
    # 1차: 1시간봉으로 '우선순위 탭에 들어갈 수 있었던' 후보만 (20% 이상·거래대금) — 상위집합으로 넉넉히
    h1 = client.bars(syms, "1Hour", iso_utc(et_epoch(td, 4)), iso_utc(et_epoch(td, 9, 30)), "raw", 100, workers)
    cands = []
    for s, arr in h1.items():
        prev_c, _ = elig[s]
        hi = max(float(b["h"]) for b in arr)
        lo = min(float(b["l"]) for b in arr)
        dv = sum(float(b["v"]) * (float(b["h"]) + float(b["l"]) + float(b["c"])) / 3 for b in arr)
        if hi >= prev_c * (1 + CFG["chg"] / 100) and dv >= CFG["min_dv"] * 0.8 and lo <= CFG["pmax"] and hi >= CFG["pmin"]:
            cands.append(s)
    if not cands:
        return [], 0
    m1 = client.bars(cands, "1Min", iso_utc(et_epoch(td, 4)), iso_utc(et_epoch(td, 16)), "raw", 50, workers)
    parsed, states = {}, {}
    for s in cands:
        P = parse_min(m1.get(s, []), td)
        if len(P) < 10:
            continue
        prev_c, adv = elig[s]
        parsed[s] = P
        states[s] = compute_states(P, prev_c, adv, td)
    hits = day_triggers(states, td)
    t_mid = et_epoch(td)
    t_golden = et_epoch(td, 6)
    out = []
    for s, h in hits.items():
        P, st = parsed[s], h["st"]
        o = outcome(P, st["i"], st["f"]["price"])
        if not o:
            continue
        f = dict(st["f"])
        f["pb"] = price_bucket(f["price"])
        f["sb"] = score_bucket(f["sc"])
        cid = hashlib.sha1(f"{SALT}|{td}|{s}".encode()).hexdigest()[:10]
        out.append({
            "id": cid, "td": td, "sym": s, "name": names.get(s, ""),
            "t0": st["t"] + 60 - t_mid,                     # 결정 시각 (ET 자정부터 초)
            "slot": "early" if st["t"] < t_golden else "late",
            "rank": h["rank"], "npri": h["npri"], "f": f, "o": o,
            "bars": [[b["t"] - t_mid, round(b["o"], 4), round(b["h"], 4), round(b["l"], 4),
                      round(b["c"], 4), int(b["v"]), round(b["vw"], 4)] for b in P],
        })
    return out, len(cands)


# =====================================================================
#  패킹: 같은 달 제외 기저확률 + 월별 분봉 파일
# =====================================================================
SB_LBL = {"70+": "70점 이상", "60-69": "60점대", "50-59": "50점대", "40-49": "40점대"}
PB_LBL = {"0.5-1": "$0.5~1", "1-2": "$1~2", "2-5": "$2~5", "5-15": "$5~15"}
SL_LBL = {"early": "프리장 초반(~06시 ET)", "late": "프리장 후반(06시 ET~)"}


def mech(o):
    """±7% 기계적 대응 결과(%)."""
    return (CFG["tp"] if o["fh"] == "TP" else -CFG["sl"] if o["fh"] == "SL" else o["c60"]) - CFG["fee_rt"]


def keys_of(c):
    f = c["f"]
    return [
        (f"{f['sb']}|{f['pb']}|{c['slot']}", f"{SB_LBL[f['sb']]} · {PB_LBL[f['pb']]} · {SL_LBL[c['slot']]}"),
        (f"{f['sb']}|{c['slot']}", f"{SB_LBL[f['sb']]} · {SL_LBL[c['slot']]}"),
        (f"{f['sb']}", f"{SB_LBL[f['sb']]}"),
        ("all", "전체 포착 케이스"),
    ]


def r5(x):
    return int(round(x / 5.0) * 5)


def pack(work, out_dir):
    days = sorted((work / "days").glob("*.json"))
    cases = []
    for p in days:
        cases.extend(json.loads(p.read_text("utf-8")))
    if not cases:
        print("패킹할 케이스가 없어요.")
        return
    for c in cases:
        c["m"] = c["td"][2:4] + c["td"][5:7]
    # key -> month -> [n,tp,sl,ev_sum]
    agg = {}
    for c in cases:
        for k, _ in keys_of(c):
            a = agg.setdefault(k, {}).setdefault(c["m"], [0, 0, 0, 0.0])
            a[0] += 1
            a[1] += c["o"]["fh"] == "TP"
            a[2] += c["o"]["fh"] == "SL"
            a[3] += mech(c["o"])
    for c in cases:
        br = None
        for k, lbl in keys_of(c):
            n = tp = sl = 0
            ev = 0.0
            for m, a in agg.get(k, {}).items():
                if m == c["m"]:
                    continue  # 같은 달 제외 → 이 케이스의 결과가 확률에 섞이지 않음
                n += a[0]; tp += a[1]; sl += a[2]; ev += a[3]
            br = {"k": lbl, "n": n,
                  "tp": r5(tp / n * 100) if n else None, "sl": r5(sl / n * 100) if n else None,
                  "ev": round(ev / n * 2) / 2 if n else None}
            if n >= CFG["min_n"]:
                break
        c["br"] = br
    # 케이스 번호: 날짜 순서가 드러나지 않게 섞어서 부여
    rnd = random.Random(SALT)
    order = sorted(cases, key=lambda c: c["id"])
    rnd.shuffle(order)
    for n, c in enumerate(order, 1):
        c["no"] = n

    out_dir = Path(out_dir)
    (out_dir / "bars").mkdir(parents=True, exist_ok=True)
    by_m = {}
    for c in cases:
        by_m.setdefault(c["m"], {})[c["id"]] = c["bars"]
    for m, d in by_m.items():
        with gzip.open(out_dir / "bars" / f"{m}.json.gz", "wt", encoding="utf-8") as g:
            json.dump(d, g, separators=(",", ":"))
    man = {
        "ver": 2, "built": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "cfg": {k: CFG[k] for k in ("tp", "sl", "eval_min", "top_n", "min_score", "fee_rt")},
        "range": [min(c["td"] for c in cases), max(c["td"] for c in cases)],
        "count": len(cases),
        "cases": [{k: c[k] for k in ("id", "no", "m", "td", "sym", "name", "t0", "slot", "rank", "npri", "f", "o", "br")}
                  for c in sorted(cases, key=lambda c: c["no"])],
    }
    with gzip.open(out_dir / "manifest.json.gz", "wt", encoding="utf-8") as g:
        json.dump(man, g, ensure_ascii=False, separators=(",", ":"))
    pat = {}
    for c in cases:
        pat[c["o"]["pat"]] = pat.get(c["o"]["pat"], 0) + 1
    fh = {k: sum(1 for c in cases if c["o"]["fh"] == k) for k in ("TP", "SL", "CHOP")}
    print(f"\n패킹 완료: {len(cases):,}건 · 기간 {man['range'][0]} ~ {man['range'][1]} · 월 파일 {len(by_m)}개")
    print(f"  60분 안 먼저 닿은 쪽: +7% {fh['TP']} / −7% {fh['SL']} / 미도달 {fh['CHOP']}")
    print(f"  패턴: {pat}")
    print(f"  → {out_dir.resolve()} 폴더를 trade-replay 저장소의 pool/ 로 올리세요.")


# =====================================================================
#  main
# =====================================================================
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2025-11-01")
    ap.add_argument("--end", default="2026-11-30")
    ap.add_argument("--work", default="./replay_work")
    ap.add_argument("--out", default="./pool")
    ap.add_argument("--live", action="store_true", help="실계좌 키면 지정")
    ap.add_argument("--active-only", action="store_true", help="상장폐지 종목 제외 (비권장)")
    ap.add_argument("--top", type=int, default=CFG["top_n"])
    ap.add_argument("--min-score", type=int, default=CFG["min_score"])
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--pack-only", action="store_true")
    a = ap.parse_args()
    CFG["top_n"], CFG["min_score"] = a.top, a.min_score

    work = Path(a.work)
    (work / "days").mkdir(parents=True, exist_ok=True)
    if a.pack_only:
        pack(work, a.out)
        return

    key, sec = os.environ.get("ALPACA_KEY", "").strip(), os.environ.get("ALPACA_SECRET", "").strip()
    if not key or not sec:
        sys.exit("환경변수 ALPACA_KEY, ALPACA_SECRET를 먼저 설정하세요.")
    cli = AlpacaClient(key, sec, live=a.live)

    print("1) 종목 목록 (상장폐지 포함)" if not a.active_only else "1) 종목 목록 (현재 상장 종목만)")
    names = universe(cli, include_inactive=not a.active_only)
    syms = sorted(names)
    print(f"   {len(syms):,}개")

    d0 = (datetime.fromisoformat(a.start) - timedelta(days=25)).strftime("%Y-%m-%d")
    cal = [c["date"] for c in cli.calendar(d0, a.end)]
    targets = [d for d in cal if a.start <= d <= a.end]
    todo = [d for d in targets if not (work / "days" / f"{d}.json").exists()]
    print(f"2) 거래일 {len(targets)}일 중 남은 {len(todo)}일")
    if todo:
        cache = work / f"daily_{d0}_{a.end}.json.gz"
        if cache.exists():
            with gzip.open(cache, "rt", encoding="utf-8") as g:
                raw, adj = json.load(g)
        else:
            print("   일봉 받는 중 (raw + 분할보정, 몇 분 걸려요)…")
            s_iso, e_iso = iso_utc(et_epoch(d0)), iso_utc(et_epoch(a.end, 23, 59))
            raw = cli.bars(syms, "1Day", s_iso, e_iso, "raw", 100, a.workers)
            adj = cli.bars(syms, "1Day", s_iso, e_iso, "split", 100, a.workers)
            with gzip.open(cache, "wt", encoding="utf-8") as g:
                json.dump([raw, adj], g)
        idx = daily_index(raw, adj, a.start, a.end)

        print("3) 일자별 프리장 우선순위 재현")
        total = 0
        for n, td in enumerate(todo, 1):
            try:
                cases, nc = process_day(cli, td, idx.get(td, {}), names, a.workers)
            except Exception as e:
                print(f"   [{n}/{len(todo)}] {td}: 오류 → 건너뜀, 다시 실행하면 이어서 받아요 ({e})")
                continue
            (work / "days" / f"{td}.json").write_text(json.dumps(cases, separators=(",", ":")), "utf-8")
            total += len(cases)
            top = ", ".join(f"{c['rank']}위" for c in sorted(cases, key=lambda c: c["t0"])[:6])
            print(f"   [{n}/{len(todo)}] {td}: 후보 {nc} → 포착 {len(cases)}건 {('(' + top + ')') if top else ''}")
        print(f"   이번 실행 포착 {total}건")
    pack(work, a.out)


if __name__ == "__main__":
    main()
