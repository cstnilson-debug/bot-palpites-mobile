import asyncio
import math
import os
import time
from datetime import datetime
from typing import Any, Dict, List, Tuple
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse

TZ = ZoneInfo("America/Belem")
API_KEY = os.getenv("FOOTBALL_API_KEY", "").strip()
API_BASE = "https://v3.football.api-sports.io"
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "60"))
CACHE_TTL_SECONDS = max(25, min(POLL_SECONDS, 120))

FINISHED_STATUSES = {"FT", "AET", "PEN", "PST", "CANC", "ABD", "AWD", "WO"}

app = FastAPI(title="Bot Palpites Mobile API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

_CACHE: Dict[str, Any] = {
    "ts": 0.0,
    "data_belem": "",
    "fixtures": [],
    "standings": [],
    "leagues": [],
    "players": [],
    "source": "mock",
    "last_error": None,
}
_CACHE_LOCK = asyncio.Lock()


def hoje_belem() -> str:
    return datetime.now(TZ).strftime("%Y-%m-%d")


def poisson_over(lam: float, threshold: float) -> float:
    if lam <= 0:
        return 0.0
    k_max = int(math.floor(threshold))
    cdf = 0.0
    for k in range(0, k_max + 1):
        cdf += math.exp(-lam) * (lam ** k) / math.factorial(k)
    return max(0.0, min(1.0, 1.0 - cdf))


def calc_ev(prob: float, odd: float) -> float:
    if odd <= 1.0:
        return 0.0
    return round((prob * odd - 1.0) * 100.0, 2)


def mock_dataset(data_str: str) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    fixtures = [
        {
            "id": 2001,
            "league": "Premier League",
            "kickoff": f"{data_str} 15:30",
            "status": "1H",
            "minute": 28,
            "home": "Arsenal",
            "away": "Chelsea",
            "score": "1 - 0",
            "lineup_confirmed": True,
            "lineup_players": {"Bukayo Saka", "Martin Odegaard", "Cole Palmer"},
            "goals_1h_proj": 1.68,
            "corners_1h_proj": 5.5,
            "odd_over_1h_goals_05": 1.48,
            "odd_over_1h_corners_45": 1.82,
            "player_props": [
                {"player": "Bukayo Saka", "team": "Arsenal", "market": "Chutes no Gol 0.5+", "prob": 0.69, "odd": 1.66},
                {"player": "Cole Palmer", "team": "Chelsea", "market": "Finalizações 2.5+", "prob": 0.61, "odd": 1.80},
            ],
        },
        {
            "id": 2002,
            "league": "La Liga",
            "kickoff": f"{data_str} 18:00",
            "status": "NS",
            "minute": None,
            "home": "Real Madrid",
            "away": "Sevilla",
            "score": "vs",
            "lineup_confirmed": False,
            "lineup_players": set(),
            "goals_1h_proj": 1.74,
            "corners_1h_proj": 5.9,
            "odd_over_1h_goals_05": 1.44,
            "odd_over_1h_corners_45": 1.78,
            "player_props": [
                {"player": "Vinícius Jr", "team": "Real Madrid", "market": "Finalizações 2.5+", "prob": 0.65, "odd": 1.75},
            ],
        },
        {
            "id": 2003,
            "league": "Brasileirão Série A",
            "kickoff": "2026-12-21 19:00",
            "status": "FT",
            "minute": 90,
            "home": "Flamengo",
            "away": "Palmeiras",
            "score": "2 - 1",
            "lineup_confirmed": True,
            "lineup_players": set(),
            "goals_1h_proj": 1.25,
            "corners_1h_proj": 4.6,
            "odd_over_1h_goals_05": 1.55,
            "odd_over_1h_corners_45": 1.90,
            "player_props": [],
        },
    ]

    # Classificação completa de exemplo por liga (todos os times simulados)
    pl_teams = [
        ("Liverpool", 42), ("Arsenal", 39), ("Chelsea", 34), ("Manchester City", 33),
        ("Nottingham Forest", 31), ("Newcastle", 29), ("Aston Villa", 28), ("Bournemouth", 28),
        ("Fulham", 26), ("Brighton", 25), ("Brentford", 24), ("Tottenham", 23),
        ("West Ham", 23), ("Crystal Palace", 17), ("Everton", 17), ("Manchester United", 22),
        ("Ipswich", 12), ("Leicester", 14), ("Wolves", 12), ("Southampton", 6),
    ]
    laliga_teams = [
        ("Barcelona", 42), ("Real Madrid", 41), ("Atlético Madrid", 41), ("Athletic Club", 33),
        ("Villarreal", 30), ("Mallorca", 27), ("Real Sociedad", 25), ("Girona", 25),
        ("Betis", 24), ("Osasuna", 25), ("Celta Vigo", 24), ("Sevilla", 28),
        ("Rayo Vallecano", 22), ("Leganés", 18), ("Getafe", 16), ("Las Palmas", 22),
        ("Alavés", 16), ("Espanyol", 15), ("Valencia", 12), ("Valladolid", 12),
    ]
    seriea_teams = [
        ("Flamengo", 70), ("Botafogo", 73), ("Palmeiras", 70), ("Fortaleza", 65),
        ("Internacional", 65), ("São Paulo", 59), ("Corinthians", 56), ("Cruzeiro", 52),
        ("Grêmio", 45), ("Vasco", 44), ("Bahia", 53), ("Fluminense", 46),
        ("Atlético-MG", 47), ("Juventude", 45), ("RB Bragantino", 44), ("Athletico-PR", 42),
        ("Criciúma", 38), ("Cuiabá", 30), ("Atlético-GO", 30),
    ]

    standings: List[Dict[str, Any]] = []
    for league_name, rows in [
        ("Premier League", pl_teams),
        ("La Liga", laliga_teams),
        ("Brasileirão Série A", seriea_teams),
    ]:
        for idx, (team, pts) in enumerate(rows, start=1):
            j = 18 if league_name != "Brasileirão Série A" else 38
            v = max(1, pts // 3)
            e = pts % 3
            d = max(0, j - v - e)
            standings.append(
                {
                    "league": league_name,
                    "pos": idx,
                    "team": team,
                    "j": j,
                    "v": v,
                    "e": e,
                    "d": d,
                    "sg": v - d + (pts // 6),
                    "pts": pts,
                    "forma": "VVDVE" if idx <= 5 else ("EVDVE" if idx <= 12 else "DDVDE"),
                }
            )

    players = [
        {"player": "Bukayo Saka", "team": "Arsenal", "league": "Premier League", "chutes": 58, "no_gol": 27, "gols": 11, "desempenho": 8.4},
        {"player": "Cole Palmer", "team": "Chelsea", "league": "Premier League", "chutes": 62, "no_gol": 29, "gols": 12, "desempenho": 8.5},
        {"player": "Vinícius Jr", "team": "Real Madrid", "league": "La Liga", "chutes": 66, "no_gol": 31, "gols": 13, "desempenho": 8.6},
    ]
    return fixtures, standings, players


def _extract_stat(stats_list: List[Dict[str, Any]], names: Tuple[str, ...], default: float = 0.0) -> float:
    for item in stats_list:
        t = (item.get("type") or "").strip().lower()
        if t in names:
            val = item.get("value")
            if val is None:
                return default
            if isinstance(val, str) and val.endswith("%"):
                try:
                    return float(val[:-1])
                except ValueError:
                    return default
            try:
                return float(val)
            except (TypeError, ValueError):
                return default
    return default


async def _fetch_lineups_and_stats(
    client: httpx.AsyncClient,
    headers: Dict[str, str],
    fixture_id: int,
) -> Tuple[bool, set, float, float]:
    lineup_confirmed = False
    starters = set()
    goals_1h_proj = 1.25
    corners_1h_proj = 4.6

    try:
        r_lin = await client.get(f"{API_BASE}/fixtures/lineups", headers=headers, params={"fixture": fixture_id})
        if r_lin.status_code == 200:
            resp_lin = r_lin.json().get("response", [])
            if len(resp_lin) >= 2:
                lineup_confirmed = True
                for team_block in resp_lin:
                    for p in team_block.get("startXI", []):
                        nm = ((p.get("player") or {}).get("name") or "").strip()
                        if nm:
                            starters.add(nm)
    except Exception:
        pass

    try:
        r_st = await client.get(f"{API_BASE}/fixtures/statistics", headers=headers, params={"fixture": fixture_id})
        if r_st.status_code == 200:
            resp_st = r_st.json().get("response", [])
            if len(resp_st) >= 2:
                s_home = resp_st[0].get("statistics", [])
                s_away = resp_st[1].get("statistics", [])
                xg_h = _extract_stat(s_home, ("expected_goals", "xg"), 0.6)
                xg_a = _extract_stat(s_away, ("expected_goals", "xg"), 0.55)
                c_h = _extract_stat(s_home, ("corner kicks", "corners"), 2.4)
                c_a = _extract_stat(s_away, ("corner kicks", "corners"), 2.2)
                goals_1h_proj = round(max(0.6, (xg_h + xg_a) * 0.52), 2)
                corners_1h_proj = round(max(2.5, (c_h + c_a) * 0.50), 1)
    except Exception:
        pass

    return lineup_confirmed, starters, goals_1h_proj, corners_1h_proj


async def fetch_real_dataset(data_str: str) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    headers = {"x-apisports-key": API_KEY}
    fixtures: List[Dict[str, Any]] = []
    standings: List[Dict[str, Any]] = []
    players: List[Dict[str, Any]] = []

    async with httpx.AsyncClient(timeout=25) as client:
        r_fix = await client.get(
            f"{API_BASE}/fixtures",
            headers=headers,
            params={"date": data_str, "timezone": "America/Belem"},
        )
        r_fix.raise_for_status()
        raw_fixtures = r_fix.json().get("response", [])[:20]

        league_pairs = []
        seen_leagues = set()

        for row in raw_fixtures:
            fix = row.get("fixture", {})
            league = row.get("league", {})
            teams = row.get("teams", {})
            goals = row.get("goals", {})
            fix_id = fix.get("id")
            league_id = league.get("id")
            season = league.get("season") or 2026
            if league_id and (league_id, season) not in seen_leagues:
                seen_leagues.add((league_id, season))
                league_pairs.append((league_id, season, league.get("name", "Liga")))

            status = (fix.get("status") or {}).get("short", "NS")
            home_name = (teams.get("home") or {}).get("name", "Casa")
            away_name = (teams.get("away") or {}).get("name", "Fora")
            hg = goals.get("home")
            ag = goals.get("away")
            score = f"{hg} - {ag}" if hg is not None and ag is not None else "vs"

            lineup_confirmed = False
            starters = set()
            goals_1h_proj = 1.25
            corners_1h_proj = 4.6

            if fix_id and status not in FINISHED_STATUSES:
                lineup_confirmed, starters, goals_1h_proj, corners_1h_proj = await _fetch_lineups_and_stats(
                    client, headers, int(fix_id)
                )

            fixtures.append(
                {
                    "id": fix_id,
                    "league": league.get("name", "Liga"),
                    "kickoff": (fix.get("date") or "")[:16].replace("T", " "),
                    "status": status,
                    "minute": (fix.get("status") or {}).get("elapsed"),
                    "home": home_name,
                    "away": away_name,
                    "score": score,
                    "lineup_confirmed": lineup_confirmed,
                    "lineup_players": starters,
                    "goals_1h_proj": goals_1h_proj,
                    "corners_1h_proj": corners_1h_proj,
                    "odd_over_1h_goals_05": 1.50,
                    "odd_over_1h_corners_45": 1.85,
                    "player_props": [],
                }
            )

        for league_id, season, league_name in league_pairs:
            try:
                r_st = await client.get(
                    f"{API_BASE}/standings",
                    headers=headers,
                    params={"league": league_id, "season": season},
                )
                if r_st.status_code == 200:
                    groups = r_st.json().get("response", [])
                    if groups:
                        standings_groups = (groups[0].get("league") or {}).get("standings", [])
                        for table in standings_groups:
                            for entry in table:  # TODOS os times da liga (sem corte [:8])
                                all_st = entry.get("all", {})
                                standings.append(
                                    {
                                        "league": league_name,
                                        "pos": entry.get("rank"),
                                        "team": (entry.get("team") or {}).get("name", ""),
                                        "j": all_st.get("played", 0),
                                        "v": all_st.get("win", 0),
                                        "e": all_st.get("draw", 0),
                                        "d": all_st.get("lose", 0),
                                        "sg": entry.get("goalsDiff", 0),
                                        "pts": entry.get("points", 0),
                                        "forma": entry.get("form") or "-",
                                    }
                                )
            except Exception:
                pass
