import asyncio
import math
import os
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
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
LIVE_STATUSES = {"1H", "HT", "2H", "ET", "BT", "P", "LIVE"}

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
    "players": [],
    "source": "mock",
    "last_error": None,
}
_CACHE_LOCK = asyncio.Lock()


def hoje_belem() -> str:
    return datetime.now(TZ).strftime("%Y-%m-%d")


def poisson_over(lam: float, threshold: float) -> float:
    """Probabilidade de total > threshold usando Poisson."""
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
            "result_label": "ACERTO",
            "player_props": [],
        },
    ]

    standings = [
        {"league": "Premier League", "pos": 1, "team": "Arsenal", "j": 17, "v": 12, "e": 3, "d": 2, "sg": 21, "pts": 39, "forma": "VVDVE"},
        {"league": "Premier League", "pos": 2, "team": "Chelsea", "j": 17, "v": 10, "e": 4, "d": 3, "sg": 14, "pts": 34, "forma": "EVVDE"},
        {"league": "La Liga", "pos": 1, "team": "Real Madrid", "j": 17, "v": 13, "e": 2, "d": 2, "sg": 24, "pts": 41, "forma": "VVVEV"},
        {"league": "La Liga", "pos": 2, "team": "Sevilla", "j": 17, "v": 8, "e": 4, "d": 5, "sg": 3, "pts": 28, "forma": "DEDVV"},
    ]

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
    home_name: str,
    away_name: str,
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

    async with httpx.AsyncClient(timeout=20) as client:
        r_fix = await client.get(
            f"{API_BASE}/fixtures",
            headers=headers,
            params={"date": data_str, "timezone": "America/Belem"},
        )
        r_fix.raise_for_status()
        raw_fixtures = r_fix.json().get("response", [])[:12]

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
            if league_id and (league_id, season) not in seen_leagues and len(seen_leagues) < 4:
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
                    client, headers, int(fix_id), home_name, away_name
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
                        table = (groups[0].get("league") or {}).get("standings", [[]])[0]
                        for entry in table[:8]:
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
                    for row_p in r_pl.json().get("response", [])[:6]:
                        p_info = row_p.get("player") or {}
                        st0 = (row_p.get("statistics") or [{}])[0]
                        shots = st0.get("shots") or {}
                        goals_st = st0.get("goals") or {}
                        team_nm = (st0.get("team") or {}).get("name", "")
                        chutes = int(shots.get("total") or 0)
                        no_gol = int(shots.get("on") or 0)
                        gols = int(goals_st.get("total") or 0)
                        rating_raw = st0.get("games", {}).get("rating")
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
                _CACHE.update(
                    {
                        "ts": now,
                        "data_belem": data_hoje,
                        "fixtures": fx,
                        "standings": st,
                        "players": pl,
                        "source": src,
                        "last_error": None,
                    }
                )
            except Exception as exc:
                if not _CACHE["fixtures"]:
                    fx, st, pl = mock_dataset(data_hoje)
                    _CACHE.update(
                        {
                            "ts": now,
                            "data_belem": data_hoje,
                            "fixtures": fx,
                            "standings": st,
                            "players": pl,
                            "source": "mock-fallback",
                            "last_error": str(exc),
                        }
                    )
                else:
                    _CACHE["last_error"] = str(exc)
        return _CACHE


@app.get("/api/painel")
async def painel(
    min_ev: float = Query(4.0, ge=0.0),
    so_confirmados: bool = Query(True),
    force: bool = Query(False),
):
    snap = await get_cached_dataset(force=force)
    fixtures = snap["fixtures"]

    ativos: List[Dict[str, Any]] = []
    encerrados: List[Dict[str, Any]] = []
    for g in fixtures:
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
        liga = g["league"]
        g_proj = float(g.get("goals_1h_proj") or 1.2)
        c_proj = float(g.get("corners_1h_proj") or 4.5)

        prob_g = poisson_over(g_proj, 0.5)
        ev_g = calc_ev(prob_g, float(g.get("odd_over_1h_goals_05") or 1.5))
        if ev_g >= min_ev:
            palpites_1t.append(
                {
                    "jogo": jogo,
                    "liga": liga,
                    "mercado": "1º Tempo — Over 0.5 Gols",
                    "proj": g_proj,
                    "prob_pct": round(prob_g * 100, 1),
                    "ev": ev_g,
                }
            )

        prob_c = poisson_over(c_proj, 4.5)
        ev_c = calc_ev(prob_c, float(g.get("odd_over_1h_corners_45") or 1.85))
        if ev_c >= min_ev:
            palpites_1t.append(
                {
                    "jogo": jogo,
                    "liga": liga,
                    "mercado": "1º Tempo — Over 4.5 Escanteios",
                    "proj": c_proj,
                    "prob_pct": round(prob_c * 100, 1),
                    "ev": ev_c,
                }
            )

        lineup_ok = bool(g.get("lineup_confirmed"))
        starters = set(g.get("lineup_players") or [])
        for prop in g.get("player_props") or []:
            ev_p = calc_ev(float(prop.get("prob") or 0.5), float(prop.get("odd") or 1.7))
            in_lineup = (prop.get("player") in starters) if starters else lineup_ok
            if ev_p >= min_ev and (not so_confirmados or (lineup_ok and in_lineup)):
                props_jogadores.append(
                    {
                        "jogo": jogo,
                        "jogador": prop.get("player"),
                        "time": prop.get("team"),
                        "mercado": prop.get("market"),
                        "ev": ev_p,
                        "confirmado": lineup_ok and in_lineup,
                    }
                )

    return {
        "data_belem": snap["data_belem"],
        "fonte": snap["source"],
        "atualizado_em": datetime.now(TZ).strftime("%H:%M:%S"),
        "ativos": ativos,
        "encerrados": encerrados,
        "palpites_1t": palpites_1t,
        "props_jogadores": props_jogadores,
        "standings": snap["standings"],
        "players": snap["players"],
    }


@app.get("/", response_class=HTMLResponse)
def ui_mobile():
    return """
<!doctype html>
<html lang="pt-BR">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="theme-color" content="#0b1017" />
  <title>Palpites Mobile — America/Belem</title>
  <style>
    * { box-sizing: border-box; }
    body { font-family: system-ui, -apple-system, sans-serif; background: #0b1017; color: #e6edf3; margin: 0; padding: 14px; }
    .top { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }
    .pill { background: #152232; border: 1px solid #28405c; color: #9fd0ff; border-radius: 999px; padding: 4px 10px; font-size: 12px; }
    .bar { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 12px; }
    select, button { min-height: 44px; padding: 10px 12px; border-radius: 10px; border: 1px solid #2b3a4a; background: #131c27; color: #fff; font-size: 14px; }
    button { background: #16a34a; border: none; font-weight: 700; cursor: pointer; }
    .tabs { display: flex; gap: 6px; overflow-x: auto; margin-bottom: 12px; padding-bottom: 4px; }
    .tab { background: #121a24; border: 1px solid #223041; color: #b7c7d8; font-weight: 600; white-space: nowrap; }
    .tab.active { background: #1d4ed8; border-color: #3b82f6; color: #fff; }
    .card { background: #121a24; border: 1px solid #223041; border-radius: 12px; padding: 12px; margin-bottom: 10px; }
    .muted { color: #9fb0c2; font-size: 13px; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { padding: 7px 6px; border-bottom: 1px solid #202d3d; text-align: left; }
    .hidden { display: none; }
  </style>
</head>
<body>
  <div class="top">
    <strong id="topo">Rodada Belém</strong>
    <span class="pill" id="meta">sync...</span>
  </div>

  <div class="bar">
    <select id="minEv">
      <option value="0">+EV: Todos</option>
      <option value="4" selected>+EV: 4.0%+</option>
      <option value="6">+EV: 6.0%+</option>
    </select>
    <select id="conf">
      <option value="true" selected>Props: Só escalação confirmada</option>
      <option value="false">Props: Incluir prováveis</option>
    </select>
    <button id="btnAtualizar" type="button">Atualizar</button>
  </div>

  <div class="tabs">
    <button class="tab active" data-tab="sec-picks" type="button">Palpites 1ºT & Props</button>
    <button class="tab" data-tab="sec-jogos" type="button">Ativos</button>
    <button class="tab" data-tab="sec-ligas" type="button">Ligas</button>
    <button class="tab" data-tab="sec-jogadores" type="button">Jogadores</button>
    <button class="tab" data-tab="sec-encerrados" type="button">Relatórios</button>
  </div>

  <section id="sec-picks">
    <h3>1º Tempo (Gols & Escanteios)</h3>
    <div id="p1t"></div>
    <h3>Jogadores (Portão Ativo)</h3>
    <div id="props"></div>
  </section>

  <section id="sec-jogos" class="hidden"></section>
  <section id="sec-ligas" class="hidden"></section>
  <section id="sec-jogadores" class="hidden"></section>
  <section id="sec-encerrados" class="hidden"></section>

  <script>
    const tabs = document.querySelectorAll(".tab");
    tabs.forEach(t => t.addEventListener("click", () => {
      tabs.forEach(x => x.classList.remove("active"));
      t.classList.add("active");
      document.querySelectorAll("section").forEach(s => s.classList.add("hidden"));
      document.getElementById(t.dataset.tab).classList.remove("hidden");
    }));

    async function carregar(force = false) {
      const ev = document.getElementById("minEv").value;
      const conf = document.getElementById("conf").value;
      const res = await fetch(`/api/painel?min_ev=${ev}&so_confirmados=${conf}&force=${force}`);
      const d = await res.json();

      document.getElementById("topo").textContent = `Belém ${d.data_belem} • Ativos ${d.ativos.length}`;
      document.getElementById("meta").textContent = `${d.fonte} • ${d.atualizado_em}`;

      document.getElementById("p1t").innerHTML = d.palpites_1t.map(p =>
        `<div class="card"><b>${p.jogo}</b> <span class="muted">(${p.liga})</span><br>${p.mercado} • Proj <b>${p.proj}</b> (${p.prob_pct}%) • +EV <b>${p.ev}%</b></div>`
      ).join("") || `<div class="muted">Sem palpites de 1º tempo no corte atual.</div>`;

      document.getElementById("props").innerHTML = d.props_jogadores.map(p =>
        `<div class="card"><b>${p.jogador}</b> (${p.time}) — ${p.mercado}<br><span class="muted">${p.jogo} • +EV ${p.ev}% • Escalação confirmada</span></div>`
      ).join("") || `<div class="muted">Nenhum prop aprovado no portão atual.</div>`;

      document.getElementById("sec-jogos").innerHTML = d.ativos.map(g =>
        `<div class="card"><b>${g.home} ${g.score} ${g.away}</b> <span class="muted">[${g.status}]</span><br><span class="muted">${g.league} • ${g.kickoff} • 1ºT Gols ${g.goals_1h_proj} / Esc ${g.corners_1h_proj}</span></div>`
      ).join("") || `<div class="muted">Nenhum jogo ativo/futuro.</div>`;

      document.getElementById("sec-ligas").innerHTML = `<div class="card"><table><thead><tr><th>#</th><th>Time</th><th>Liga</th><th>J</th><th>SG</th><th>Pts</th></tr></thead><tbody>` +
        d.standings.map(s => `<tr><td>${s.pos}</td><td>${s.team}</td><td class="muted">${s.league}</td><td>${s.j}</td><td>${s.sg}</td><td><b>${s.pts}</b></td></tr>`).join("") +
        `</tbody></table></div>`;

      document.getElementById("sec-jogadores").innerHTML = `<div class="card"><table><thead><tr><th>Jogador</th><th>Chutes</th><th>No Gol</th><th>Gols</th><th>Nota</th></tr></thead><tbody>` +
        d.players.map(p => `<tr><td><b>${p.player}</b><br><span class="muted">${p.team}</span></td><td>${p.chutes}</td><td>${p.no_gol}</td><td>${p.gols}</td><td>${p.desempenho}</td></tr>`).join("") +
        `</tbody></table></div>`;

      document.getElementById("sec-encerrados").innerHTML = d.encerrados.map(g =>
        `<div class="card"><b>${g.home} ${g.score} ${g.away}</b> <span class="muted">[${g.status}]</span><br><span class="muted">${g.league} • ${g.kickoff}</span></div>`
      ).join("") || `<div class="muted">Nenhum jogo encerrado registrado.</div>`;
    }

    document.getElementById("btnAtualizar").addEventListener("click", () => carregar(true));
    document.getElementById("minEv").addEventListener("change", () => carregar(false));
    document.getElementById("conf").addEventListener("change", () => carregar(false));
    carregar(false);
    setInterval(() => carregar(false), 60000);
  </script>
</body>
</html>
"""