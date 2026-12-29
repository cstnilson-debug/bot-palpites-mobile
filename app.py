import asyncio
import html
import math
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, List, Tuple
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, Response

TZ = ZoneInfo("America/Belem")
ESPN_SCOREBOARD_BASE = "https://site.api.espn.com/apis/site/v2/sports/soccer"
ESPN_WEB_BASE = "https://site.web.api.espn.com/apis/site/v2/sports/soccer"

ESPN_LEAGUE_NAMES = {
    "bra.1": "Brasileirao Serie A",
    "eng.1": "Premier League",
    "esp.1": "La Liga",
    "ita.1": "Serie A",
    "ger.1": "Bundesliga",
    "fra.1": "Ligue 1",
    "uefa.champions": "UEFA Champions League",
    "conmebol.libertadores": "CONMEBOL Libertadores",
}

ESPN_LEAGUES = [
    s.strip()
    for s in os.getenv(
        "ESPN_LEAGUES",
        "bra.1,eng.1,esp.1,ita.1,ger.1,fra.1,uefa.champions,conmebol.libertadores",
    ).split(",")
    if s.strip()
]

POLL_SECONDS = int(os.getenv("POLL_SECONDS", "30"))
CACHE_TTL_SECONDS = max(15, min(POLL_SECONDS, 60))
FINISHED_STATUSES = {"FT", "AET", "PEN", "PST", "CANC", "ABD", "AWD", "WO", "STATUS_FINAL"}

_CACHE: Dict[str, Any] = {
    "ts": 0.0,
    "data_belem": "",
    "fixtures": [],
    "standings": [],
    "leagues": [],
    "players": [],
    "source": "espn-init",
    "last_error": None,
}
_CACHE_LOCK = asyncio.Lock()


def hoje_belem() -> str:
    return datetime.now(TZ).strftime("%Y-%m-%d")


def hoje_espn() -> str:
    return datetime.now(TZ).strftime("%Y%m%d")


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


def _normalize_espn_status(state: str, short_detail: str) -> str:
    st = (state or "").lower()
    sd = (short_detail or "").upper()
    if st == "post" or sd in {"FT", "AET", "PEN", "FINAL"}:
        return "FT"
    if st == "in":
        if "HT" in sd or "HALF" in sd:
            return "HT"
        if "2" in sd:
            return "2H"
        return "1H"
    return "NS"


def _parse_stat_num(entries: List[Dict[str, Any]], names: Tuple[str, ...], default: float) -> float:
    for row in entries:
        nm = (row.get("name") or row.get("label") or row.get("abbreviation") or "").strip().lower()
        if nm in names:
            val = row.get("value")
            if val is None:
                return default
            try:
                return float(val)
            except (TypeError, ValueError):
                return default
    return default


def _extract_espn_entries(st_data: Dict[str, Any]) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    for child in st_data.get("children") or []:
        st_block = child.get("standings") or {}
        entries.extend(st_block.get("entries") or [])
    if not entries:
        entries.extend((st_data.get("standings") or {}).get("entries") or [])
    return entries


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
            "lineup_players": ["Bukayo Saka", "Cole Palmer"],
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
                }
            ],
        },
        {
            "id": 2002,
            "league": "Brasileirao Serie A",
            "kickoff": f"{data_str} 19:00",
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
    standings = [
        {"league": "Premier League", "pos": 1, "team": "Liverpool", "j": 18, "v": 14, "e": 3, "d": 1, "sg": 25, "pts": 45},
        {"league": "Premier League", "pos": 2, "team": "Arsenal", "j": 18, "v": 11, "e": 6, "d": 1, "sg": 18, "pts": 39},
        {"league": "Brasileirao Serie A", "pos": 1, "team": "Botafogo", "j": 38, "v": 23, "e": 10, "d": 5, "sg": 30, "pts": 79},
    ]
    players = [
        {"player": "Bukayo Saka", "team": "Arsenal", "league": "Premier League", "chutes": 58, "no_gol": 27, "gols": 11, "desempenho": 8.4},
    ]
    return fixtures, standings, players


async def fetch_espn_dataset(
    date_yyyymmdd: str,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    fixtures: List[Dict[str, Any]] = []
    standings: List[Dict[str, Any]] = []
    players: List[Dict[str, Any]] = []
    discovered_leagues: List[str] = []

    headers = {
        "User-Agent": "Mozilla/5.0 (Mobile; BotPalpitesMobile/1.0)",
        "Accept": "application/json",
    }

    async with httpx.AsyncClient(timeout=20, headers=headers) as client:
        async def _load_slug(slug: str) -> None:
            league_label = ESPN_LEAGUE_NAMES.get(slug, slug)
            discovered_leagues.append(league_label)

            try:
                r_sb = await client.get(
                    f"{ESPN_SCOREBOARD_BASE}/{slug}/scoreboard",
                    params={"dates": date_yyyymmdd},
                )
                if r_sb.status_code == 200:
                    payload = r_sb.json()
                    leagues_meta = payload.get("leagues") or []
                    if leagues_meta:
                        league_label = (leagues_meta[0].get("name") or league_label).strip()
                        discovered_leagues.append(league_label)

                    for ev in payload.get("events") or []:
                        ev_id = ev.get("id")
                        comp = (ev.get("competitions") or [{}])[0]
                        competitors = comp.get("competitors") or []
                        home_c = next((c for c in competitors if c.get("homeAway") == "home"), {})
                        away_c = next((c for c in competitors if c.get("homeAway") == "away"), {})

                        home_name = ((home_c.get("team") or {}).get("displayName") or "Casa").strip()
                        away_name = ((away_c.get("team") or {}).get("displayName") or "Fora").strip()
                        h_score = home_c.get("score")
                        a_score = away_c.get("score")

                        status_obj = comp.get("status") or ev.get("status") or {}
                        status_type = status_obj.get("type") or {}
                        state = status_type.get("state") or "pre"
                        short_detail = status_type.get("shortDetail") or ""
                        status_norm = _normalize_espn_status(state, short_detail)
                        clock = status_obj.get("clock")

                        score_txt = (
                            f"{h_score} - {a_score}"
                            if state in {"in", "post"} and h_score is not None and a_score is not None
                            else "vs"
                        )

                        kickoff_raw = (ev.get("date") or "")[:16].replace("T", " ")
                        try:
                            dt_utc = datetime.fromisoformat((ev.get("date") or "").replace("Z", "+00:00"))
                            kickoff_raw = dt_utc.astimezone(TZ).strftime("%Y-%m-%d %H:%M")
                        except Exception:
                            pass

                        home_stats = home_c.get("statistics") or []
                        away_stats = away_c.get("statistics") or []
                        xg_h = _parse_stat_num(home_stats, ("xg", "expectedgoals"), 0.65)
                        xg_a = _parse_stat_num(away_stats, ("xg", "expectedgoals"), 0.60)
                        goals_1h_proj = round(max(0.7, (xg_h + xg_a) * 0.55), 2)

                        fixtures.append(
                            {
                                "id": f"espn-{slug}-{ev_id}",
                                "league": league_label,
                                "kickoff": kickoff_raw,
                                "status": status_norm,
                                "minute": int(clock) if isinstance(clock, (int, float)) else None,
                                "home": home_name,
                                "away": away_name,
                                "score": score_txt,
                                "lineup_confirmed": False,
                                "lineup_players": [],
                                "goals_1h_proj": goals_1h_proj,
                                "corners_1h_proj": 4.8,
                                "odd_over_1h_goals_05": 1.48,
                                "odd_over_1h_corners_45": 1.85,
                                "player_props": [],
                            }
                        )
            except Exception:
                pass

            try:
                r_st = await client.get(f"{ESPN_WEB_BASE}/{slug}/standings")
                if r_st.status_code == 200:
                    entries = _extract_espn_entries(r_st.json())
                    for idx, item in enumerate(entries, start=1):
                        team_name = ((item.get("team") or {}).get("displayName") or "").strip()
                        stats_map = {
                            (s.get("name") or "").lower(): s.get("value")
                            for s in (item.get("stats") or [])
                        }
                        pts = int(stats_map.get("points") or 0)
                        gp = int(stats_map.get("gamesplayed") or 0)
                        wins = int(stats_map.get("wins") or 0)
                        ties = int(stats_map.get("ties") or 0)
                        losses = int(stats_map.get("losses") or 0)
                        gd = int(stats_map.get("pointdifferential") or stats_map.get("goalsdifferential") or 0)
                        rank = int(stats_map.get("rank") or idx)
                        if team_name:
                            standings.append(
                                {
                                    "league": league_label,
                                    "pos": rank,
                                    "team": team_name,
                                    "j": gp,
                                    "v": wins,
                                    "e": ties,
                                    "d": losses,
                                    "sg": gd,
                                    "pts": pts,
                                }
                            )
            except Exception:
                pass

        await asyncio.gather(*(_load_slug(slug) for slug in ESPN_LEAGUES))

    if not fixtures and not standings:
        raise RuntimeError("ESPN nao retornou eventos nem classificacao para a data")

    _CACHE["extra_leagues"] = sorted(set(discovered_leagues))
    return fixtures, standings, players


async def get_cached_dataset(force: bool = False) -> Dict[str, Any]:
    now = time.time()
    data_hoje = hoje_belem()
    espn_date = hoje_espn()
    async with _CACHE_LOCK:
        stale = (now - _CACHE["ts"]) > CACHE_TTL_SECONDS or _CACHE["data_belem"] != data_hoje
        if force or stale or not _CACHE["fixtures"]:
            try:
                fx, st, pl = await fetch_espn_dataset(espn_date)
                extra = set(_CACHE.get("extra_leagues") or [])
                leagues_set = sorted(
                    {g["league"] for g in fx if g.get("league")}
                    | {s["league"] for s in st if s.get("league")}
                    | extra
                )
                _CACHE.update(
                    {
                        "ts": now,
                        "data_belem": data_hoje,
                        "fixtures": fx,
                        "standings": st,
                        "leagues": leagues_set,
                        "players": pl,
                        "source": "espn-live",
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
                            "source": "espn-fallback-mock",
                            "last_error": str(exc),
                        }
                    )
                else:
                    _CACHE["last_error"] = str(exc)
        return _CACHE


@asynccontextmanager
async def lifespan(_: FastAPI):
    stop_event = asyncio.Event()

    async def _poller():
        while not stop_event.is_set():
            try:
                await get_cached_dataset(force=True)
            except Exception:
                pass
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=CACHE_TTL_SECONDS)
            except asyncio.TimeoutError:
                pass

    task = asyncio.create_task(_poller())
    try:
        yield
    finally:
        stop_event.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="Bot Palpites Mobile API (ESPN)", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.head("/")
async def head_root() -> Response:
    return Response(status_code=200)


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {
        "ok": True,
        "source": _CACHE.get("source"),
        "tz": "America/Belem",
        "date": hoje_belem(),
        "poll_seconds": CACHE_TTL_SECONDS,
        "leagues_count": len(_CACHE.get("leagues") or []),
        "last_error": _CACHE.get("last_error"),
    }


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
    liga_filtro = (liga or "TODAS").strip()

    ativos: List[Dict[str, Any]] = []
    encerrados: List[Dict[str, Any]] = []
    for g in snap["fixtures"]:
        if liga_filtro != "TODAS" and g.get("league") != liga_filtro:
            continue
        st = (g.get("status") or "").upper()
        if st in FINISHED_STATUSES:
            encerrados.append(g)
        else:
            ativos.append(g)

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
        "poll_seconds": CACHE_TTL_SECONDS,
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
  <title>Palpites Mobile - ESPN</title>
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
      let autoMs = 30000;
      let timerId = null;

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
              palpitesPorId.set(p.id, { id: p.id, titulo: p.jogador + " (" + p.time + ")", mercado: p.mercado, odd: p.odd, ev: p.ev });
              const sel = escolhidos.has(p.id);
              return '<div class="card ' + (sel ? "picked" : "") + '"><div class="row">' +
                "<div><b>" + esc(p.jogador) + "</b> (" + esc(p.time) + ") - " + esc(p.mercado) + "<br>" +
                '<span class="muted">' + esc(p.jogo) + " • Odd " + esc(p.odd) + " • +EV " + esc(p.ev) + "%</span></div>" +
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
        setStatus("Sincronizando ESPN...", false);
        try {
          const url = "/api/painel?min_ev=" + ev + "&so_confirmados=" + conf + "&liga=" + liga + "&force=" + Boolean(force);
          const res = await fetch(url, { cache: "no-store" });
          if (!res.ok) throw new Error("HTTP " + res.status);
          const d = await res.json();
          ultimoPainel = d;
          if (d.poll_seconds) autoMs = Math.max(30000, Number(d.poll_seconds) * 1000);

          syncLeaguesSelect(d.ligas, d.liga_ativa);
          document.getElementById("topo").textContent = "Belem " + d.data_belem + " • Ativos " + (d.ativos || []).length;
          document.getElementById("meta").textContent = d.fonte + " • " + d.atualizado_em;

          renderPicks(d);
          renderCart();

          document.getElementById("sec-jogos").innerHTML = (d.ativos || []).map(function (g) {
            return '<div class="card"><b>' + esc(g.home) + " " + esc(g.score) + " " + esc(g.away) +
              '</b> <span class="muted">[' + esc(g.status) + ']</span><br><span class="muted">' +
              esc(g.league) + " • " + esc(g.kickoff) + "</span></div>";
          }).join("") || '<div class="muted">Nenhum jogo ativo/futuro no ESPN para hoje.</div>';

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

          setStatus("ESPN atualizado as " + d.atualizado_em + " (auto " + Math.round(autoMs / 1000) + "s).", false);
        } catch (err) {
          document.getElementById("meta").textContent = "erro";
          setStatus("Falha ao carregar: " + err.message, true);
        }
      }

      async function copiarTexto(texto) {
        if (navigator.clipboard && navigator.clipboard.writeText) {
          try { await navigator.clipboard.writeText(texto); return true; } catch (_) {}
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

      function pararAutoSync() {
        if (timerId !== null) { clearInterval(timerId); timerId = null; }
      }

      function iniciarAutoSync() {
        pararAutoSync();
        timerId = setInterval(function () {
          if (!document.hidden) carregar(false);
        }, autoMs);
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
          if (escolhidos.has(id)) { escolhidos.delete(id); setStatus("Removido: " + item.titulo, false); }
          else { escolhidos.set(id, item); setStatus("Adicionado: " + item.titulo, false); }
          renderCart();
          if (ultimoPainel) renderPicks(ultimoPainel);
        });

        document.getElementById("btnAtualizar").addEventListener("click", function () { carregar(true); });

        document.getElementById("btnAtualizarLigas").addEventListener("click", async function () {
          const btn = document.getElementById("btnAtualizarLigas");
          btn.disabled = true;
          btn.textContent = "Atualizando...";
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
          if (!arr.length) { setStatus("Escolha ao menos 1 palpite antes de copiar.", true); return; }
          const txt = arr.map(function (x) {
            return x.titulo + " - " + x.mercado + " (Odd " + Number(x.odd).toFixed(2) + ", +EV " + x.ev + "%)";
          }).join("\n");
          const ok = await copiarTexto(txt);
          setStatus(ok ? "Palpites copiados!" : "Nao foi possivel copiar automaticamente.", !ok);
        });

        document.getElementById("ligaFiltro").addEventListener("change", function () { carregar(false); });
        document.getElementById("minEv").addEventListener("change", function () { carregar(false); });
        document.getElementById("conf").addEventListener("change", function () { carregar(false); });

        document.addEventListener("visibilitychange", function () {
          if (document.hidden) {
            pararAutoSync();
          } else {
            carregar(true);
            iniciarAutoSync();
          }
        });

        carregar(true);
        iniciarAutoSync();
      });
    })();
  </script>
</body>
</html>
"""
