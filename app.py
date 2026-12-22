import asyncio
import html
import math
import os
import time
from datetime import datetime
from typing import Any, Dict, List, Tuple
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, Response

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


def mock_dataset(
    data_str: str,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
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
            "lineup_players": ["Bukayo Saka", "Martin Odegaard", "Cole Palmer"],
            "goals_1h_proj": 1.68,
            "corners_1h_proj": 5.5,
            "odd_over_1h_goals_05": 1.48,
            "odd_over_1h_corners_45": 1.82,
            "player_props": [
                {
                    "player": "Bukayo Saka",
                    "team": "Arsenal",
                    "market": "Chutes no Gol 0.5+",
                    "prob": 0.69,
                    "odd": 1.66,
                },
                {
                    "player": "Cole Palmer",
                    "team": "Chelsea",
                    "market": "Finalizacoes 2.5+",
                    "prob": 0.61,
                    "odd": 1.80,
                },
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
            "lineup_players": [],
            "goals_1h_proj": 1.74,
            "corners_1h_proj": 5.9,
            "odd_over_1h_goals_05": 1.44,
            "odd_over_1h_corners_45": 1.78,
            "player_props": [
                {
                    "player": "Vinicius Jr",
                    "team": "Real Madrid",
                    "market": "Finalizacoes 2.5+",
                    "prob": 0.65,
                    "odd": 1.75,
                },
            ],
        },
        {
            "id": 2003,
            "league": "Brasileirao Serie A",
            "kickoff": "2026-12-21 19:00",
            "status": "FT",
            "minute": 90,
            "home": "Flamengo",
            "away": "Palmeiras",
            "score": "2 - 1",
            "lineup_confirmed": True,
            "lineup_players": [],
            "goals_1h_proj": 1.25,
            "corners_1h_proj": 4.6,
            "odd_over_1h_goals_05": 1.55,
            "odd_over_1h_corners_45": 1.90,
            "player_props": [],
        },
    ]

    pl_teams = [
        ("Liverpool", 42), ("Arsenal", 39), ("Chelsea", 34), ("Manchester City", 33),
        ("Nottingham Forest", 31), ("Newcastle", 29), ("Aston Villa", 28), ("Bournemouth", 28),
        ("Fulham", 26), ("Brighton", 25), ("Brentford", 24), ("Tottenham", 23),
        ("West Ham", 23), ("Crystal Palace", 17), ("Everton", 17), ("Manchester United", 22),
        ("Ipswich", 12), ("Leicester", 14), ("Wolves", 12), ("Southampton", 6),
    ]
    laliga_teams = [
        ("Barcelona", 42), ("Real Madrid", 41), ("Atletico Madrid", 41), ("Athletic Club", 33),
        ("Villarreal", 30), ("Mallorca", 27), ("Real Sociedad", 25), ("Girona", 25),
        ("Betis", 24), ("Osasuna", 25), ("Celta Vigo", 24), ("Sevilla", 28),
        ("Rayo Vallecano", 22), ("Leganes", 18), ("Getafe", 16), ("Las Palmas", 22),
        ("Alaves", 16), ("Espanyol", 15), ("Valencia", 12), ("Valladolid", 12),
    ]
    seriea_teams = [
        ("Botafogo", 73), ("Flamengo", 70), ("Palmeiras", 70), ("Fortaleza", 65),
        ("Internacional", 65), ("Sao Paulo", 59), ("Corinthians", 56), ("Bahia", 53),
        ("Cruzeiro", 52), ("Atletico-MG", 47), ("Fluminense", 46), ("Gremio", 45),
        ("Juventude", 45), ("Vasco", 44), ("RB Bragantino", 44), ("Athletico-PR", 42),
        ("Criciuma", 38), ("Cuiaba", 30), ("Atletico-GO", 30), ("Vitoria", 47),
    ]

    standings: List[Dict[str, Any]] = []
    for league_name, rows in [
        ("Premier League", pl_teams),
        ("La Liga", laliga_teams),
        ("Brasileirao Serie A", seriea_teams),
    ]:
        ordenados = sorted(rows, key=lambda x: x[1], reverse=True)
        for idx, (team, pts) in enumerate(ordenados, start=1):
            j = 18 if league_name != "Brasileirao Serie A" else 38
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
        {"player": "Vinicius Jr", "team": "Real Madrid", "league": "La Liga", "chutes": 66, "no_gol": 31, "gols": 13, "desempenho": 8.6},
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
) -> Tuple[bool, List[str], float, float]:
    lineup_confirmed = False
    starters: List[str] = []
    goals_1h_proj = 1.25
    corners_1h_proj = 4.6

    try:
        r_lin = await client.get(f"{API_BASE}/fixtures/lineups", headers=headers, params={"fixture": fixture_id})
        if r_lin.status_code == 200:
            resp_lin = r_lin.json().get("response", [])
            if len(resp_lin) >= 2:
                lineup_confirmed = True
                seen = set()
                for team_block in resp_lin:
                    for p in team_block.get("startXI", []):
                        nm = ((p.get("player") or {}).get("name") or "").strip()
                        if nm and nm not in seen:
                            seen.add(nm)
                            starters.append(nm)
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


async def fetch_real_dataset(
    data_str: str,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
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
            league_name = league.get("name", "Liga")

            if league_id and (league_id, season) not in seen_leagues:
                seen_leagues.add((league_id, season))
                league_pairs.append((league_id, season, league_name))

            status = (fix.get("status") or {}).get("short", "NS")
            home_name = (teams.get("home") or {}).get("name", "Casa")
            away_name = (teams.get("away") or {}).get("name", "Fora")
            hg = goals.get("home")
            ag = goals.get("away")
            score = f"{hg} - {ag}" if hg is not None and ag is not None else "vs"

            lineup_confirmed = False
            starters: List[str] = []
            goals_1h_proj = 1.25
            corners_1h_proj = 4.6

            if fix_id and status not in FINISHED_STATUSES:
                lineup_confirmed, starters, goals_1h_proj, corners_1h_proj = await _fetch_lineups_and_stats(
                    client, headers, int(fix_id)
                )

            fixtures.append(
                {
                    "id": fix_id,
                    "league": league_name,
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
                            for entry in table:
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

            try:
                r_pl = await client.get(
                    f"{API_BASE}/players/topscorers",
                    headers=headers,
                    params={"league": league_id, "season": season},
                )
                if r_pl.status_code == 200:
                    for row_p in r_pl.json().get("response", [])[:10]:
                        p_info = row_p.get("player") or {}
                        st0 = (row_p.get("statistics") or [{}])[0]
                        shots = st0.get("shots") or {}
                        goals_st = st0.get("goals") or {}
                        team_nm = (st0.get("team") or {}).get("name", "")
                        chutes = int(shots.get("total") or 0)
                        no_gol = int(shots.get("on") or 0)
                        gols = int(goals_st.get("total") or 0)
                        rating_raw = (st0.get("games") or {}).get("rating")
                        try:
                            desempenho = round(float(rating_raw), 1)
                        except (TypeError, ValueError):
                            desempenho = round(min(9.5, 6.2 + gols * 0.15 + no_gol * 0.03), 1)

                        players.append(
                            {
                                "player": p_info.get("name", "Jogador"),
                                "team": team_nm,
                                "league": league_name,
                                "chutes": chutes,
                                "no_gol": no_gol,
                                "gols": gols,
                                "desempenho": desempenho,
                            }
                        )
            except Exception:
                pass

    return fixtures, standings, players


async def get_cached_dataset(force: bool = False) -> Dict[str, Any]:
    now = time.time()
    data_hoje = hoje_belem()
    async with _CACHE_LOCK:
        stale = (now - _CACHE["ts"]) > CACHE_TTL_SECONDS or _CACHE["data_belem"] != data_hoje
        if force or stale or not _CACHE["fixtures"]:
            try:
                if API_KEY:
                    fx, st, pl = await fetch_real_dataset(data_hoje)
                    src = "api-football"
                else:
                    fx, st, pl = mock_dataset(data_hoje)
                    src = "mock-demo"
                leagues_set = sorted(
                    {g["league"] for g in fx if g.get("league")}
                    | {s["league"] for s in st if s.get("league")}
                )
                _CACHE.update(
                    {
                        "ts": now,
                        "data_belem": data_hoje,
                        "fixtures": fx,
                        "standings": st,
                        "leagues": leagues_set,
                        "players": pl,
                        "source": src,
                        "last_error": None,
                    }
                )
            except Exception as exc:
                if not _CACHE["fixtures"]:
                    fx, st, pl = mock_dataset(data_hoje)
                    leagues_set = sorted(
                        {g["league"] for g in fx if g.get("league")}
                        | {s["league"] for s in st if s.get("league")}
                    )
                    _CACHE.update(
                        {
                            "ts": now,
                            "data_belem": data_hoje,
                            "fixtures": fx,
                            "standings": st,
                            "leagues": leagues_set,
                            "players": pl,
                            "source": "mock-fallback",
                            "last_error": str(exc),
                        }
                    )
                else:
                    _CACHE["last_error"] = str(exc)
        return _CACHE


@app.head("/")
async def head_root() -> Response:
    return Response(status_code=200)


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {"ok": True, "tz": "America/Belem", "date": hoje_belem()}


@app.post("/api/ligas/atualizar")
@app.get("/api/ligas/atualizar")
async def atualizar_ligas() -> Dict[str, Any]:
    snap = await get_cached_dataset(force=True)
    return {
        "ok": True,
        "atualizado_em": datetime.now(TZ).strftime("%H:%M:%S"),
        "fonte": snap["source"],
        "ligas": snap["leagues"],
        "total_times_classificacao": len(snap["standings"]),
    }


@app.get("/api/painel")
async def painel(
    min_ev: float = Query(4.0, ge=0.0),
    so_confirmados: bool = Query(True),
    liga: str = Query("TODAS"),
    force: bool = Query(False),
) -> Dict[str, Any]:
    snap = await get_cached_dataset(force=force)
    fixtures = snap["fixtures"]
    liga_filtro = (liga or "TODAS").strip()

    ativos: List[Dict[str, Any]] = []
    encerrados: List[Dict[str, Any]] = []
    for g in fixtures:
        if liga_filtro != "TODAS" and g.get("league") != liga_filtro:
            continue
        st = (g.get("status") or "").upper()
        item = {k: (list(v) if isinstance(v, set) else v) for k, v in g.items()}
        if st in FINISHED_STATUSES:
            encerrados.append(item)
        else:
            ativos.append(item)

    palpites_1t: List[Dict[str, Any]] = []
    props_jogadores: List[Dict[str, Any]] = []

    for g in ativos:
        jogo = f'{g["home"]} vs {g["away"]}'
        liga_nome = g["league"]
        g_proj = float(g.get("goals_1h_proj") or 1.2)
        c_proj = float(g.get("corners_1h_proj") or 4.5)

        odd_g = float(g.get("odd_over_1h_goals_05") or 1.5)
        prob_g = poisson_over(g_proj, 0.5)
        ev_g = calc_ev(prob_g, odd_g)
        if ev_g >= min_ev:
            palpites_1t.append(
                {
                    "id": f'1t-g-{g["id"]}',
                    "jogo": jogo,
                    "liga": liga_nome,
                    "mercado": "1o Tempo - Over 0.5 Gols",
                    "proj": g_proj,
                    "prob_pct": round(prob_g * 100, 1),
                    "odd": odd_g,
                    "ev": ev_g,
                }
            )

        odd_c = float(g.get("odd_over_1h_corners_45") or 1.85)
        prob_c = poisson_over(c_proj, 4.5)
        ev_c = calc_ev(prob_c, odd_c)
        if ev_c >= min_ev:
            palpites_1t.append(
                {
                    "id": f'1t-c-{g["id"]}',
                    "jogo": jogo,
                    "liga": liga_nome,
                    "mercado": "1o Tempo - Over 4.5 Escanteios",
                    "proj": c_proj,
                    "prob_pct": round(prob_c * 100, 1),
                    "odd": odd_c,
                    "ev": ev_c,
                }
            )

        lineup_ok = bool(g.get("lineup_confirmed"))
        starters = set(g.get("lineup_players") or [])
        for idx_p, prop in enumerate(g.get("player_props") or []):
            odd_p = float(prop.get("odd") or 1.7)
            ev_p = calc_ev(float(prop.get("prob") or 0.5), odd_p)
            in_lineup = (prop.get("player") in starters) if starters else lineup_ok
            if ev_p >= min_ev and (not so_confirmados or (lineup_ok and in_lineup)):
                props_jogadores.append(
                    {
                        "id": f'prop-{g["id"]}-{idx_p}',
                        "jogo": jogo,
                        "liga": liga_nome,
                        "jogador": prop.get("player"),
                        "time": prop.get("team"),
                        "mercado": prop.get("market"),
                        "odd": odd_p,
                        "ev": ev_p,
                        "confirmado": lineup_ok and in_lineup,
                    }
                )

    standings_filtrada = [
        s for s in snap["standings"] if liga_filtro == "TODAS" or s.get("league") == liga_filtro
    ]
    players_filtrados = [
        p for p in snap["players"] if liga_filtro == "TODAS" or p.get("league") == liga_filtro
    ]

    return {
        "data_belem": html.escape(snap["data_belem"]),
        "fonte": snap["source"],
        "atualizado_em": datetime.now(TZ).strftime("%H:%M:%S"),
        "ligas": snap["leagues"],
        "liga_ativa": liga_filtro,
        "ativos": ativos,
        "encerrados": encerrados,
        "palpites_1t": palpites_1t,
        "props_jogadores": props_jogadores,
        "standings": standings_filtrada,
        "players": players_filtrados,
    }


@app.get("/", response_class=HTMLResponse)
def ui_mobile() -> str:
    return r"""<!doctype html>
<html lang="pt-BR">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="theme-color" content="#0b1017" />
  <title>Palpites Mobile - America/Belem</title>
  <style>
    * { box-sizing: border-box; }
    body { font-family: system-ui, -apple-system, sans-serif; background: #0b1017; color: #e6edf3; margin: 0; padding: 14px; }
    .top { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }
    .pill { background: #152232; border: 1px solid #28405c; color: #9fd0ff; border-radius: 999px; padding: 4px 10px; font-size: 12px; }
    .bar { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 12px; }
    select, button { min-height: 44px; padding: 10px 12px; border-radius: 10px; border: 1px solid #2b3a4a; background: #131c27; color: #fff; font-size: 14px; touch-action: manipulation; }
    button { background: #16a34a; border: none; font-weight: 700; cursor: pointer; }
    button.sec { background: #1e293b; border: 1px solid #334155; }
    .tabs { display: flex; gap: 6px; overflow-x: auto; margin-bottom: 12px; padding-bottom: 4px; }
    .tab { background: #121a24; border: 1px solid #223041; color: #b7c7d8; font-weight: 600; white-space: nowrap; }
    .tab.active { background: #1d4ed8; border-color: #3b82f6; color: #fff; }
    .card { background: #121a24; border: 1px solid #223041; border-radius: 12px; padding: 12px; margin-bottom: 10px; }
    .card.picked { border-color: #22c55e; background: #11231b; }
    .row { display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap; }
    .muted { color: #9fb0c2; font-size: 13px; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { padding: 7px 6px; border-bottom: 1px solid #202d3d; text-align: left; }
    .hidden { display: none; }
    .btn-pick { min-height: 38px; padding: 6px 12px; font-size: 12px; background: #1d4ed8; flex-shrink: 0; }
    .btn-pick.selected { background: #16a34a; }
    .cart-box { background: #101b29; border: 1px solid #2d4c73; border-radius: 12px; padding: 12px; margin-bottom: 12px; }
    .status-msg { font-size: 12px; color: #86efac; min-height: 18px; margin-bottom: 8px; }
  </style>
</head>
<body>
  <div class="top">
    <strong id="topo">Rodada Belem</strong>
    <span class="pill" id="meta">sync...</span>
  </div>
  <div class="status-msg" id="statusMsg">Pronto.</div>

  <div class="bar">
    <select id="ligaFiltro"><option value="TODAS">Liga: Todas</option></select>
    <select id="minEv">
      <option value="0">+EV: Todos</option>
      <option value="4" selected>+EV: 4.0%+</option>
      <option value="6">+EV: 6.0%+</option>
    </select>
    <select id="conf">
      <option value="true" selected>Props: So escalacao confirmada</option>
      <option value="false">Props: Incluir provaveis</option>
    </select>
    <button id="btnAtualizar" type="button">Atualizar</button>
    <button id="btnAtualizarLigas" class="sec" type="button">Atualizar Ligas</button>
  </div>

  <div class="tabs" id="tabsBar">
    <button class="tab active" data-tab="sec-picks" type="button">Palpites &amp; Escolha</button>
    <button class="tab" data-tab="sec-jogos" type="button">Ativos</button>
    <button class="tab" data-tab="sec-ligas" type="button">Classificacao Geral</button>
    <button class="tab" data-tab="sec-jogadores" type="button">Jogadores</button>
    <button class="tab" data-tab="sec-encerrados" type="button">Relatorios</button>
  </div>

  <section id="sec-picks">
    <div class="cart-box">
      <div class="row">
        <strong>Minha Escolha (<span id="cartCount">0</span>)</strong>
        <div>
          <button id="btnCopiar" class="sec" type="button">Copiar</button>
          <button id="btnLimpar" class="sec" type="button">Limpar</button>
        </div>
      </div>
      <div class="muted" id="cartResumo">Odd multipla estimada: 1.00</div>
      <div id="cartLista" style="margin-top:8px;"></div>
    </div>

    <h3>1o Tempo (Gols &amp; Escanteios)</h3>
    <div id="p1t"></div>
    <h3>Jogadores (Portao Ativo)</h3>
    <div id="props"></div>
  </section>

  <section id="sec-jogos" class="hidden"></section>
  <section id="sec-ligas" class="hidden"></section>
  <section id="sec-jogadores" class="hidden"></section>
  <section id="sec-encerrados" class="hidden"></section>

  <script>
    (function () {
      const escolhidos = new Map();
      const palpitesPorId = new Map();
      let ultimoPainel = null;

      function setStatus(txt, isErr) {
        const el = document.getElementById("statusMsg");
        if (!el) return;
        el.textContent = txt;
        el.style.color = isErr ? "#fca5a5" : "#86efac";
      }

      window.addEventListener("error", function (e) {
        setStatus("JS: " + (e.message || "erro"), true);
      });

      function esc(v) {
        return String(v == null ? "" : v).replace(/[&<>"']/g, function (m) {
          return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[m];
        });
      }

      function renderCart() {
        const arr = Array.from(escolhidos.values());
        document.getElementById("cartCount").textContent = String(arr.length);
        const mult = arr.reduce(function (acc, x) { return acc * (Number(x.odd) || 1); }, 1);
        document.getElementById("cartResumo").textContent = "Odd multipla estimada: " + mult.toFixed(2);
        document.getElementById("cartLista").innerHTML = arr.length
          ? arr.map(function (x) {
              return '<div class="muted">• <b>' + esc(x.titulo) + "</b> - " + esc(x.mercado) +
                " (Odd " + Number(x.odd).toFixed(2) + " | +EV " + esc(x.ev) + "%)</div>";
            }).join("")
          : '<div class="muted">Toque em "Escolher" nos palpites abaixo para montar sua lista.</div>';
      }

      function renderPicks(d) {
        palpitesPorId.clear();

        const p1t = d.palpites_1t || [];
        document.getElementById("p1t").innerHTML = p1t.length
          ? p1t.map(function (p) {
              palpitesPorId.set(p.id, { id: p.id, titulo: p.jogo, mercado: p.mercado, odd: p.odd, ev: p.ev });
              const sel = escolhidos.has(p.id);
              return '<div class="card ' + (sel ? "picked" : "") + '"><div class="row">' +
                "<div><b>" + esc(p.jogo) + '</b> <span class="muted">(' + esc(p.liga) + ")</span><br>" +
                esc(p.mercado) + " • Proj <b>" + esc(p.proj) + "</b> (" + esc(p.prob_pct) + "%) • Odd <b>" +
                esc(p.odd) + "</b> • +EV <b>" + esc(p.ev) + "%</b></div>" +
                '<button class="btn-pick ' + (sel ? "selected" : "") + '" type="button" data-pick-id="' + esc(p.id) + '">' +
                (sel ? "Escolhido" : "Escolher") + "</button></div></div>";
            }).join("")
          : '<div class="muted">Sem palpites de 1o tempo no corte atual.</div>';

        const props = d.props_jogadores || [];
        document.getElementById("props").innerHTML = props.length
          ? props.map(function (p) {
              palpitesPorId.set(p.id, {
                id: p.id,
                titulo: p.jogador + " (" + p.time + ")",
                mercado: p.mercado,
                odd: p.odd,
                ev: p.ev
              });
              const sel = escolhidos.has(p.id);
              return '<div class="card ' + (sel ? "picked" : "") + '"><div class="row">' +
                "<div><b>" + esc(p.jogador) + "</b> (" + esc(p.time) + ") - " + esc(p.mercado) + "<br>" +
                '<span class="muted">' + esc(p.jogo) + " • Odd " + esc(p.odd) + " • +EV " + esc(p.ev) + "% • Escalacao confirmada</span></div>" +
                '<button class="btn-pick ' + (sel ? "selected" : "") + '" type="button" data-pick-id="' + esc(p.id) + '">' +
                (sel ? "Escolhido" : "Escolher") + "</button></div></div>";
            }).join("")
          : '<div class="muted">Nenhum prop aprovado no portao atual.</div>';
      }

      function syncLeaguesSelect(ligas, ativa) {
        const sel = document.getElementById("ligaFiltro");
        const opts = ['<option value="TODAS">Liga: Todas</option>'].concat(
          (ligas || []).map(function (l) {
            return '<option value="' + esc(l) + '"' + (l === ativa ? " selected" : "") + ">" + esc(l) + "</option>";
          })
        );
        sel.innerHTML = opts.join("");
      }

      async function carregar(force) {
        const ev = document.getElementById("minEv").value;
        const conf = document.getElementById("conf").value;
        const liga = encodeURIComponent(document.getElementById("ligaFiltro").value || "TODAS");
        setStatus("Carregando painel...", false);
        try {
          const url = "/api/painel?min_ev=" + ev + "&so_confirmados=" + conf + "&liga=" + liga + "&force=" + Boolean(force);
          const res = await fetch(url, { cache: "no-store" });
          if (!res.ok) throw new Error("HTTP " + res.status);
          const d = await res.json();
          ultimoPainel = d;

          syncLeaguesSelect(d.ligas, d.liga_ativa);
          document.getElementById("topo").textContent = "Belem " + d.data_belem + " • Ativos " + (d.ativos || []).length;
          document.getElementById("meta").textContent = d.fonte + " • " + d.atualizado_em;

          renderPicks(d);
          renderCart();

          document.getElementById("sec-jogos").innerHTML = (d.ativos || []).map(function (g) {
            return '<div class="card"><b>' + esc(g.home) + " " + esc(g.score) + " " + esc(g.away) +
              '</b> <span class="muted">[' + esc(g.status) + ']</span><br><span class="muted">' +
              esc(g.league) + " • " + esc(g.kickoff) + "</span></div>";
          }).join("") || '<div class="muted">Nenhum jogo ativo/futuro.</div>';

          const porLiga = {};
          (d.standings || []).forEach(function (s) {
            if (!porLiga[s.league]) porLiga[s.league] = [];
            porLiga[s.league].push(s);
          });
          const ligasKeys = Object.keys(porLiga);
          document.getElementById("sec-ligas").innerHTML = ligasKeys.length
            ? ligasKeys.map(function (nomeLiga) {
                const linhas = porLiga[nomeLiga].slice().sort(function (a, b) { return (a.pos || 999) - (b.pos || 999); });
                return '<div class="card"><div class="row" style="margin-bottom:8px;"><strong>' + esc(nomeLiga) +
                  '</strong><span class="muted">' + linhas.length + " times</span></div>" +
                  "<table><thead><tr><th>#</th><th>Time</th><th>J</th><th>V</th><th>E</th><th>D</th><th>SG</th><th>Pts</th></tr></thead><tbody>" +
                  linhas.map(function (s) {
                    return "<tr><td>" + esc(s.pos) + "</td><td><b>" + esc(s.team) + "</b></td><td>" +
                      esc(s.j) + "</td><td>" + esc(s.v) + "</td><td>" + esc(s.e) + "</td><td>" +
                      esc(s.d) + "</td><td>" + esc(s.sg) + "</td><td><b>" + esc(s.pts) + "</b></td></tr>";
                  }).join("") + "</tbody></table></div>";
              }).join("")
            : '<div class="muted">Sem classificacao disponivel.</div>';

          document.getElementById("sec-jogadores").innerHTML = '<div class="card"><table><thead><tr><th>Jogador</th><th>Chutes</th><th>No Gol</th><th>Gols</th><th>Nota</th></tr></thead><tbody>' +
            (d.players || []).map(function (p) {
              return "<tr><td><b>" + esc(p.player) + '</b><br><span class="muted">' + esc(p.team) + "</span></td><td>" +
                esc(p.chutes) + "</td><td>" + esc(p.no_gol) + "</td><td>" + esc(p.gols) + "</td><td>" + esc(p.desempenho) + "</td></tr>";
            }).join("") + "</tbody></table></div>";

          document.getElementById("sec-encerrados").innerHTML = (d.encerrados || []).map(function (g) {
            return '<div class="card"><b>' + esc(g.home) + " " + esc(g.score) + " " + esc(g.away) +
              '</b> <span class="muted">[' + esc(g.status) + ']</span><br><span class="muted">' +
              esc(g.league) + " • " + esc(g.kickoff) + "</span></div>";
          }).join("") || '<div class="muted">Nenhum jogo encerrado registrado.</div>';

          setStatus("Atualizado as " + d.atualizado_em + ".", false);
        } catch (err) {
          document.getElementById("meta").textContent = "erro";
          setStatus("Falha ao carregar: " + err.message, true);
        }
      }

      async function copiarTexto(texto) {
        if (navigator.clipboard && navigator.clipboard.writeText) {
          try {
            await navigator.clipboard.writeText(texto);
            return true;
          } catch (_) {}
        }
        const ta = document.createElement("textarea");
        ta.value = texto;
        ta.style.position = "fixed";
        ta.style.opacity = "0";
        document.body.appendChild(ta);
        ta.focus();
        ta.select();
        let ok = false;
        try { ok = document.execCommand("copy"); } catch (_) {}
        document.body.removeChild(ta);
        return ok;
      }

      document.addEventListener("DOMContentLoaded", function () {
        document.getElementById("tabsBar").addEventListener("click", function (ev) {
          const tab = ev.target.closest(".tab[data-tab]");
          if (!tab) return;
          document.querySelectorAll(".tab").forEach(function (x) { x.classList.remove("active"); });
          tab.classList.add("active");
          document.querySelectorAll("section").forEach(function (s) { s.classList.add("hidden"); });
          const alvo = document.getElementById(tab.dataset.tab);
          if (alvo) alvo.classList.remove("hidden");
          setStatus("Aba: " + tab.textContent.trim(), false);
        });

        document.getElementById("sec-picks").addEventListener("click", function (ev) {
          const btn = ev.target.closest("button[data-pick-id]");
          if (!btn) return;
          const id = btn.getAttribute("data-pick-id");
          const item = palpitesPorId.get(id);
          if (!item) return;
          if (escolhidos.has(id)) {
            escolhidos.delete(id);
            setStatus("Removido: " + item.titulo, false);
          } else {
            escolhidos.set(id, item);
            setStatus("Adicionado: " + item.titulo, false);
          }
          renderCart();
          if (ultimoPainel) renderPicks(ultimoPainel);
        });

        document.getElementById("btnAtualizar").addEventListener("click", function () {
          carregar(true);
        });

        document.getElementById("btnAtualizarLigas").addEventListener("click", async function () {
          const btn = document.getElementById("btnAtualizarLigas");
          btn.disabled = true;
          btn.textContent = "Atualizando...";
          setStatus("Atualizando ligas no servidor...", false);
          try {
            const r = await fetch("/api/ligas/atualizar", { cache: "no-store" });
            if (!r.ok) throw new Error("HTTP " + r.status);
            await carregar(true);
          } catch (err) {
            setStatus("Erro ao atualizar ligas: " + err.message, true);
          } finally {
            btn.disabled = false;
            btn.textContent = "Atualizar Ligas";
          }
        });

        document.getElementById("btnLimpar").addEventListener("click", function () {
          escolhidos.clear();
          renderCart();
          if (ultimoPainel) renderPicks(ultimoPainel);
          setStatus("Selecao limpa.", false);
        });

        document.getElementById("btnCopiar").addEventListener("click", async function () {
          const arr = Array.from(escolhidos.values());
          if (!arr.length) {
            setStatus("Escolha ao menos 1 palpite antes de copiar.", true);
            return;
          }
          const txt = arr.map(function (x) {
            return x.titulo + " - " + x.mercado + " (Odd " + Number(x.odd).toFixed(2) + ", +EV " + x.ev + "%)";
          }).join("\n");
          const ok = await copiarTexto(txt);
          setStatus(ok ? "Palpites copiados!" : "Nao foi possivel copiar automaticamente.", !ok);
        });

        document.getElementById("ligaFiltro").addEventListener("change", function () { carregar(false); });
        document.getElementById("minEv").addEventListener("change", function () { carregar(false); });
        document.getElementById("conf").addEventListener("change", function () { carregar(false); });

        carregar(false);
        setInterval(function () { carregar(false); }, 60000);
      });
    })();
  </script>
</body>
</html>
"""
