# -*- coding: utf-8 -*-
"""
EosMeteo - Mappe GFS (NOAA), ICON-EU (DWD), ICON-2I (ItaliaMeteo) ed ECMWF IFS per https://eosmeteo.it/mappe/
Versione 3.1

USO: doppio clic su questo file. Fa tutto da solo:
  - installa le librerie mancanti (solo la prima volta);
  - ogni 10 minuti controlla se e' uscito un nuovo run (00/06/12/18Z);
  - scarica i dati aperti, disegna le mappe (78 per modello) e le carica sul sito via SFTP;
  - se una fonte non risponde lascia online le ultime mappe valide e riprova.
Le impostazioni (SFTP) stanno in impostazioni.ini, creato al primo avvio.
Se sostituisci questo file con una versione nuova, lo script aperto se ne accorge e riparte.
"""
import base64, configparser, ctypes, gc, importlib, json, logging, logging.handlers, os, re, shutil, subprocess
import sys, threading, time, webbrowser, zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

QUI = Path(__file__).resolve().parent


def installa_librerie():
    servono = {"numpy": "numpy", "matplotlib": "matplotlib", "PIL": "pillow", "requests": "requests",
               "paramiko": "paramiko", "eccodes": "eccodes", "tzdata": "tzdata"}
    mancanti = []
    for modulo, pacchetto in servono.items():
        try:
            importlib.import_module(modulo)
        except Exception:
            mancanti.append(pacchetto)
    if mancanti:
        print("Prima installazione, attendi qualche minuto:", ", ".join(mancanti))
        subprocess.check_call([sys.executable, "-m", "pip", "install", "--quiet", *mancanti])
        importlib.invalidate_caches()


try:
    installa_librerie()
    import eccodes as ec
    import numpy as np
    import paramiko
    import requests
    import matplotlib
    matplotlib.use("Agg")
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure
    from matplotlib.cm import ScalarMappable
    from matplotlib.collections import LineCollection
    from matplotlib.colors import BoundaryNorm, LinearSegmentedColormap, ListedColormap
    from matplotlib.patheffects import withStroke
    from matplotlib.tri import Triangulation
    from PIL import Image
    from zoneinfo import ZoneInfo
except Exception as e:
    print("\nNon riesco a preparare le librerie:", e)
    print("Controlla la connessione e riprova. Serve Python 3.10 o successivo a 64 bit.")
    if sys.stdin and sys.stdin.isatty():
        input("Premi Invio per chiudere.")
    sys.exit(1)

# ------------------------------------------------------------------ parametri
SCADENZE = tuple(range(6, 73, 6))  # tutti i run partono a 00/06/12/18Z: gli orari coincidono fra i modelli
LAYER_SEMPRE = ("temperatura", "precipitazioni-6h", "neve-6h", "vento", "pressione")
LAYER_24 = ("precipitazioni-24h", "neve-24h")  # solo da +24h in poi
OVEST, EST, SUD, NORD = 5.0, 20.0, 35.2, 47.5
MINUTI_CONTROLLO = 10
SECONDI_FILE = 240  # oltre questo tempo un singolo scaricamento si interrompe e si ritenta
MINUTI_GIRO = 50  # con una_volta = si: oltre questo tempo il giro si chiude, per non bloccare i successivi
ROMA = ZoneInfo("Europe/Rome")
GIORNI = ("lun", "mar", "mer", "gio", "ven", "sab", "dom")
MESI = ("gen", "feb", "mar", "apr", "mag", "giu", "lug", "ago", "set", "ott", "nov", "dic")
USCITA = QUI / "mappe-dati"
INDICE = "mappe.json"  # la versione 1 usava aggiornamento.json: restano separati per poter tornare indietro
FILE_INI = QUI / "impostazioni.ini"
MODELLI = {
    "gfs": {"titolo": "GFS", "ente": "NOAA", "fonte": "Dati: NOAA GFS (pubblico dominio)"},
    "icon2i": {"titolo": "ICON-2I", "ente": "ItaliaMeteo", "fonte": "Dati: ItaliaMeteo-ARPAE ICON-2I (CC BY 4.0), elaborati"},
    "icon": {"titolo": "ICON-EU", "ente": "DWD", "fonte": "Dati: DWD ICON-EU (CC BY 4.0), elaborati"},
    "ecmwf": {"titolo": "ECMWF", "ente": "ECMWF", "fonte": "Dati: ECMWF IFS (CC BY 4.0), elaborati"},
}
CITTA = (("Torino", 7.69, 45.07), ("Milano", 9.19, 45.46), ("Venezia", 12.33, 45.44),
         ("Bologna", 11.34, 44.49), ("Genova", 8.93, 44.41), ("Firenze", 11.26, 43.77),
         ("Ancona", 13.52, 43.62), ("Roma", 12.50, 41.90), ("L'Aquila", 13.40, 42.35),
         ("Napoli", 14.27, 40.85), ("Bari", 16.87, 41.12), ("Potenza", 15.80, 40.64),
         ("Reggio C.", 15.65, 38.11), ("Palermo", 13.36, 38.12), ("Catania", 15.09, 37.50),
         ("Cagliari", 9.12, 39.22), ("Olbia", 9.50, 40.92), ("Bolzano", 11.35, 46.50))

log = logging.getLogger("eosmeteo")


class ContaErrori(logging.Handler):
    errori = 0

    def emit(self, record):
        self.errori += record.levelno >= logging.ERROR


conta = ContaErrori()


class DatiNonPronti(Exception):
    """Il run non e' ancora completo sul server: si riprova al prossimo giro."""


def testo_data(d):
    l = d.astimezone(ROMA)
    return f"{GIORNI[l.weekday()]} {l.day} {MESI[l.month - 1]} {l.year}, ore {l:%H:%M}"


def layer_di(ora):
    return LAYER_SEMPRE + (LAYER_24 if ora >= 24 else ())


def testo_run(run):
    return f"{run.day} {MESI[run.month - 1]} {run.year}, {run:%H}Z"


# ------------------------------------------------------------------ rete
AGENTE = {"User-Agent": "EosMeteo-mappe/3.1 (+https://eosmeteo.it)"}
sessione = requests.Session()
sessione.headers.update(AGENTE)
_locale = threading.local()


def sessione_mia():
    """Una connessione riutilizzabile per ogni filo di scaricamento."""
    if threading.current_thread() is threading.main_thread():
        return sessione
    if not hasattr(_locale, "s"):
        _locale.s = requests.Session()
        _locale.s.headers.update(AGENTE)
        _locale.s.trust_env = sessione.trust_env
    return _locale.s


def scarica(url, params=None, headers=None, tentativi=3):
    errore = None
    for n in range(tentativi):
        try:
            with sessione_mia().get(url, params=params, headers=headers, timeout=(15, 60), stream=True) as r:
                if r.status_code in (404, 416):
                    raise DatiNonPronti(url)
                r.raise_for_status()
                if headers and "Range" in headers and r.status_code != 206:
                    # senza leggere: potrebbe essere un file enorme
                    raise RuntimeError("il server non consente lo scaricamento parziale: " + url.split("/")[2])
                scade, pezzi = time.monotonic() + SECONDI_FILE, []
                for p in r.iter_content(65536):
                    pezzi.append(p)
                    if time.monotonic() > scade:
                        raise requests.Timeout("scaricamento troppo lento")
                return b"".join(pezzi)
        except requests.RequestException as e:
            errore = e
            time.sleep(5 * (n + 1))
    raise RuntimeError(f"fonte non raggiungibile: {errore}")


def controlla_grib(b, da):
    if b[:4] != b"GRIB" or b[-4:] != b"7777":
        raise DatiNonPronti(f"file GRIB incompleto da {da}")
    return b


# ------------------------------------------------------------------ lettura GRIB
def messaggi(blob):
    """Scorre i messaggi GRIB2 di un blocco di byte (la lunghezza e' nei byte 8-15)."""
    i = 0
    while True:
        i = blob.find(b"GRIB", i)
        if i < 0:
            return
        n = int.from_bytes(blob[i + 8:i + 16], "big")
        h = ec.codes_new_from_message(blob[i:i + n])
        try:
            yield h
        finally:
            ec.codes_release(h)
        i += n


def controlla_run(h, run):
    data, ora = ec.codes_get_long(h, "dataDate"), ec.codes_get_long(h, "dataTime")
    if (data, ora) != (int(run.strftime("%Y%m%d")), run.hour * 100):
        raise RuntimeError(f"il file contiene un run diverso da quello atteso ({data} {ora})")


def valori(h):
    ec.codes_set(h, "missingValue", 1e20)
    v = np.asarray(ec.codes_get_values(h), dtype="f8")
    v[v > 1e19] = np.nan
    return v


# ------------------------------------------------------------------ griglia di disegno
def merc(lat):
    return np.degrees(np.log(np.tan(np.pi / 4 + np.radians(lat) / 2)))


def merc_inv(y):
    return np.degrees(2 * np.arctan(np.exp(np.radians(y))) - np.pi / 2)


class Griglia:
    def __init__(self, passo):
        self.passo = passo
        self.x = np.arange(OVEST - .1, EST + .1, passo)
        self.y = np.arange(merc(SUD) - .1, merc(NORD) + .1, passo)
        self.lon, self.lat = np.meshgrid(self.x, merc_inv(self.y))


GRIGLIE = {"gfs": Griglia(0.05), "icon": Griglia(0.05), "icon2i": Griglia(0.025), "ecmwf": Griglia(0.05)}


class InterpRegolare:
    """Bilineare da griglia lat/lon regolare (GFS, ICON-2I); indici e pesi si calcolano una volta."""

    def __init__(self, lat, lon, g):
        self.totale = lat.size
        lon = (lon + 180) % 360 - 180
        self.m = np.flatnonzero((lat > SUD - .8) & (lat < NORD + 1) & (lon > OVEST - 1) & (lon < EST + 1))
        lat, lon = lat[self.m].round(4), lon[self.m].round(4)
        la, lo = np.unique(lat), np.unique(lon)
        if la.size < 2 or lo.size < 2 or la.size * lo.size != self.m.size or la[0] > SUD - .1 or la[-1] < NORD + .1 \
                or lo[0] > OVEST - .1 or lo[-1] < EST + .1:
            raise RuntimeError("la griglia del modello non copre l'Italia come previsto")
        self.forma = (la.size, lo.size)
        self.pos = np.searchsorted(la, lat) * lo.size + np.searchsorted(lo, lon)
        fi, fj = np.interp(g.lat, la, np.arange(la.size)), np.interp(g.lon, lo, np.arange(lo.size))
        i, j = np.minimum(fi.astype("i4"), la.size - 2), np.minimum(fj.astype("i4"), lo.size - 2)
        self.k, self.a, self.b = i * lo.size + j, (fi - i).astype("f4"), (fj - j).astype("f4")

    def __call__(self, v):
        if v.size != self.totale:
            raise RuntimeError("la griglia del modello e' cambiata")
        z = np.empty(self.m.size, "f4")
        z[self.pos] = v[self.m]
        k, a, b, n = self.k, self.a, self.b, self.forma[1]
        return (1 - a) * ((1 - b) * z[k] + b * z[k + 1]) + a * ((1 - b) * z[k + n] + b * z[k + n + 1])


class InterpTriangolare:
    """Lineare dalla griglia nativa a triangoli di ICON; i pesi si calcolano una volta per run."""

    def __init__(self, lat, lon, g):
        self.totale = lat.size
        self.scelti = np.flatnonzero((lon > OVEST - .4) & (lon < EST + .4) & (lat > SUD - .4) & (lat < NORD + .4))
        if self.scelti.size < 10000:
            raise RuntimeError("coordinate ICON non valide sull'Italia")
        x, y = lon[self.scelti], lat[self.scelti]
        t = Triangulation(x, y)
        k = t.get_trifinder()(g.lon, g.lat)
        if (k < 0).any():
            raise RuntimeError("la griglia ICON non copre tutta l'area")
        self.v = t.triangles[k]
        x, y = x[self.v], y[self.v]
        det = (y[..., 1] - y[..., 2]) * (x[..., 0] - x[..., 2]) + (x[..., 2] - x[..., 1]) * (y[..., 0] - y[..., 2])
        a = ((y[..., 1] - y[..., 2]) * (g.lon - x[..., 2]) + (x[..., 2] - x[..., 1]) * (g.lat - y[..., 2])) / det
        b = ((y[..., 2] - y[..., 0]) * (g.lon - x[..., 2]) + (x[..., 0] - x[..., 2]) * (g.lat - y[..., 2])) / det
        self.w = np.stack([a, b, 1 - a - b], -1).astype("f4")

    def __call__(self, v):
        if v.size != self.totale:
            raise RuntimeError("la griglia ICON e' cambiata")
        return (v[self.scelti][self.v] * self.w).sum(-1)


# ------------------------------------------------------------------ GFS
NOMADS = "https://nomads.ncep.noaa.gov/cgi-bin/filter_gfs_0p25.pl"
AWS = "https://noaa-gfs-bdp-pds.s3.amazonaws.com"
# (disciplina, categoria, numero, tipo superficie, livello) -> nome
GFS_CAMPI = {(0, 0, 0, 103, 2): "t", (0, 2, 2, 103, 10): "u", (0, 2, 3, 103, 10): "v",
             (0, 3, 1, 101, 0): "p", (0, 1, 8, 1, 0): "tp", (0, 1, 195, 1, 0): "quota_neve"}
GFS_IDX = (":PRMSL:mean sea level:", ":TMP:2 m above ground:", ":UGRD:10 m above ground:",
           ":VGRD:10 m above ground:", ":APCP:surface:", ":CSNOW:surface:")


def gfs_byte(run, ora):
    nome = f"gfs.t{run:%H}z.pgrb2.0p25.f{ora:03d}"
    p = {"dir": f"/gfs.{run:%Y%m%d}/{run:%H}/atmos", "file": nome, "subregion": "",
         "toplat": 48.5, "bottomlat": 34.5, "leftlon": 4, "rightlon": 21}
    for x in ("var_TMP", "var_UGRD", "var_VGRD", "var_PRMSL", "var_APCP", "var_CSNOW", "lev_surface",
              "lev_2_m_above_ground", "lev_10_m_above_ground", "lev_mean_sea_level"):
        p[x] = "on"
    try:
        time.sleep(1)  # cortesia verso il server NOAA
        return controlla_grib(scarica(NOMADS, params=p, tentativi=2), "NOMADS")
    except Exception as e:
        log.info("GFS +%dh: NOMADS non disponibile (%s), provo la copia su AWS", ora, str(e)[:90])
    url = f"{AWS}/gfs.{run:%Y%m%d}/{run:%H}/atmos/{nome}"
    righe = [r for r in scarica(url + ".idx").decode().splitlines() if r]
    inizio = [int(r.split(":")[1]) for r in righe]
    pezzi = []
    for n, r in enumerate(righe):
        if any(c in r for c in GFS_IDX):
            fine = inizio[n + 1] - 1 if n + 1 < len(righe) else ""
            pezzi.append(controlla_grib(scarica(url, headers={"Range": f"bytes={inizio[n]}-{fine}"}), "AWS"))
    return b"".join(pezzi)


def gfs_leggi(run, ora, interp):
    """Campi istantanei piu' pioggia e quota di neve delle 6 ore che finiscono a `ora`."""
    out = {}
    for h in messaggi(gfs_byte(run, ora)):
        g = lambda k: ec.codes_get_long(h, k)
        sup = g("typeOfFirstFixedSurface")
        nome = GFS_CAMPI.get((g("discipline"), g("parameterCategory"), g("parameterNumber"), sup,
                              g("level") if sup == 103 else 0))
        if not nome:
            continue
        if nome in ("tp", "quota_neve"):
            tipo = "accum" if nome == "tp" else "avg"
            if ec.codes_get_string(h, "stepType") != tipo or g("endStep") != ora or g("startStep") != ora - 6:
                continue
        elif g("endStep") != ora:
            raise RuntimeError("scadenza GFS inattesa")
        controlla_run(h, run)
        v = valori(h)
        if v.size not in interp:  # la copia AWS e' globale, quella NOMADS e' ritagliata
            interp[v.size] = InterpRegolare(ec.codes_get_array(h, "latitudes"), ec.codes_get_array(h, "longitudes"),
                                            GRIGLIE["gfs"])
        out[nome] = interp[v.size](v)
    mancano = set(GFS_CAMPI.values()) - set(out)
    if mancano:
        raise DatiNonPronti(f"GFS +{ora}h: mancano {sorted(mancano)}")
    return out


def gfs_pronto(run):
    base = f"gfs.{run:%Y%m%d}/{run:%H}/atmos/gfs.t{run:%H}z.pgrb2.0p25.f{max(SCADENZE):03d}.idx"
    return any(esiste(u + "/" + base) for u in
               ("https://nomads.ncep.noaa.gov/pub/data/nccf/com/gfs/prod", AWS))


def gfs_dati(run):
    interp = {}
    for ora in SCADENZE:
        c = gfs_leggi(run, ora, interp)
        c["neve"] = c["tp"] * np.clip(c.pop("quota_neve"), 0, 1)
        yield ora, c


# ------------------------------------------------------------------ ICON-EU
DWD = "https://opendata.dwd.de/weather/nwp/v1/m/icon-eu/p"
ICON_CODICI = {  # gli stessi nomi valgono per ICON-EU e ICON-2I
    "T_2M": (0, 0, 0), "U_10M": (0, 2, 2), "V_10M": (0, 2, 3), "PMSL": (0, 3, 1),
    "TOT_PREC": (0, 1, 52), "SNOW_GSP": (0, 1, 56), "SNOW_CON": (0, 1, 55)}


def icon_url(run, campo, ora):
    return f"{DWD}/{campo}/r/{run:%Y-%m-%dT%H}:00/s/PT{ora:03d}H00M.grib2"


def icon_file(run, campo, ora):
    url = icon_url(run, campo, ora)
    return controlla_grib(scarica(url), url)


def icon_valori(run, campo, blob):
    for h in messaggi(blob):
        controlla_run(h, run)
        cod = tuple(ec.codes_get_long(h, k) for k in ("discipline", "parameterCategory", "parameterNumber"))
        if campo in ICON_CODICI and cod != ICON_CODICI[campo]:
            raise RuntimeError(f"il file ICON {campo} contiene un altro parametro {cod}")
        return valori(h)
    raise DatiNonPronti(campo)


def icon_pronto(run):
    return all(esiste(icon_url(run, c, max(SCADENZE))) for c in ICON_CODICI)


def a_sei_ore(campi_per_ora):
    """Pioggia e neve di ICON ed ECMWF sono cumulate dall'inizio del run: qui diventano somme di 6 ore."""
    prima_tp = prima_neve = 0
    for ora, c in campi_per_ora:
        tp, neve = c["TOT_PREC"], c["SNOW_GSP"] + c["SNOW_CON"]
        yield ora, {"t": c["T_2M"], "u": c["U_10M"], "v": c["V_10M"], "p": c["PMSL"],
                    "tp": np.maximum(tp - prima_tp, 0), "neve": np.maximum(neve - prima_neve, 0)}
        prima_tp, prima_neve = tp, neve


def icon_dati(run):
    lat, lon = (icon_valori(run, c, icon_file(run, c, 0)) for c in ("CLAT", "CLON"))
    if np.nanmax(np.abs(lat)) < 2:  # radianti
        lat, lon = np.degrees(lat), np.degrees(lon)
    f = InterpTriangolare(lat, (lon + 180) % 360 - 180, GRIGLIE["icon"])
    del lat, lon

    def campi():
        # DWD e' lento sul singolo file: 4 per volta, e mentre si disegna una scadenza si scarica la successiva
        with ThreadPoolExecutor(4) as fili:
            chiedi = lambda ora: {k: fili.submit(icon_file, run, k, ora) for k in ICON_CODICI}
            attesa = chiedi(SCADENZE[0])
            try:
                for n, ora in enumerate(SCADENZE):
                    ora_file, attesa = attesa, chiedi(SCADENZE[n + 1]) if n + 1 < len(SCADENZE) else {}
                    c = {}
                    for k in ICON_CODICI:
                        c[k] = f(icon_valori(run, k, ora_file.pop(k).result()))
                    yield ora, c
            finally:
                for x in attesa.values():
                    x.cancel()

    yield from a_sei_ore(campi())


# ------------------------------------------------------------------ ICON-2I
MH = "https://meteohub.agenziaitaliameteo.it/nwp/ICON-2I_SURFACE_PRESSURE_LEVELS"


def scadenza_minuti(b):
    """Legge la scadenza (in minuti) dall'intestazione di un messaggio GRIB2, senza decodificare i dati."""
    num = lambda i, n: int.from_bytes(b[i:i + n], "big")
    minuti = {0: 1, 1: 60}
    p = 16
    while p + 5 < len(b):
        if b[p + 4] == 4:
            modello, fine = num(p + 7, 2), num(p + 18, 4) * minuti[b[p + 17]]
            if modello == 8:
                fine += num(p + 49, 4) * minuti[b[p + 48]]
            elif modello != 0:
                raise RuntimeError(f"ICON-2I: formato non previsto (4.{modello})")
            return fine
        p += num(p, 4)
    raise RuntimeError("ICON-2I: intestazione GRIB non riconosciuta")


class FileOrario:
    """Un file ICON-2I contiene 73 ore: ne scarica solo i messaggi richiesti, uno alla volta."""

    def __init__(self, run, campo):
        self.run, self.campo = run, campo
        cartella = f"{MH}/{run:%Y%m%d%H}/{campo}/"
        nomi = re.findall(r'href="([^"/]+\.grib2?)"', scarica(cartella).decode("utf-8", "replace"))
        if len(nomi) != 1:
            raise DatiNonPronti(cartella)
        self.url, self.pos, self.ora, self.lung = cartella + nomi[0], 0, None, 0

    def testata(self, pos):
        b = scarica(self.url, headers={"Range": f"bytes={pos}-{pos + 399}"})
        if b[:4] != b"GRIB":
            return None
        return scadenza_minuti(b), int.from_bytes(b[8:16], "big")

    def vai(self, pos):
        t = self.testata(pos)
        if t is None:
            raise DatiNonPronti(self.url)
        self.pos, self.ora, self.lung = pos, t[0] / 60, t[1]

    def leggi(self, ora):
        if self.ora is None:
            self.vai(0)
        while self.ora < ora:
            # i messaggi hanno quasi sempre la stessa lunghezza: prova il salto diretto, altrimenti uno alla volta
            salto = self.pos + self.lung * round(ora - self.ora)
            try:
                t = self.testata(salto)
            except (DatiNonPronti, RuntimeError, KeyError):  # punto non valido: si va in sequenza
                t = None
            if t and t[0] == ora * 60:
                self.pos, self.ora, self.lung = salto, ora, t[1]
            else:
                self.vai(self.pos + self.lung)
        if self.ora != ora:
            raise RuntimeError(f"ICON-2I {self.campo}: manca la scadenza +{ora}h")
        b = scarica(self.url, headers={"Range": f"bytes={self.pos}-{self.pos + self.lung - 1}"})
        return controlla_grib(b, self.url)


def icon2i_pronto(run):
    if run.hour not in (0, 12):
        return False
    try:
        for c in ICON_CODICI:
            FileOrario(run, c)
        return True
    except (DatiNonPronti, RuntimeError):
        return False


def icon2i_dati(run):
    file = {c: FileOrario(run, c) for c in ICON_CODICI}
    interp = []

    def campo(nome, ora):
        for h in messaggi(file[nome].leggi(ora)):
            controlla_run(h, run)
            cod = tuple(ec.codes_get_long(h, k) for k in ("discipline", "parameterCategory", "parameterNumber"))
            if cod != ICON_CODICI[nome]:
                raise RuntimeError(f"il file ICON-2I {nome} contiene un altro parametro {cod}")
            if not interp:
                interp.append(InterpRegolare(ec.codes_get_array(h, "latitudes"), ec.codes_get_array(h, "longitudes"),
                                             GRIGLIE["icon2i"]))
            return interp[0](valori(h))

    yield from a_sei_ore((ora, {k: campo(k, ora) for k in ICON_CODICI}) for ora in SCADENZE)


# ------------------------------------------------------------------ ECMWF
ECMWF = ("https://data.ecmwf.int/forecasts", "https://storage.googleapis.com/ecmwf-open-data")  # originale e copia
ECMWF_CAMPI = {"2t": {(0, 0, 0)}, "10u": {(0, 2, 2)}, "10v": {(0, 2, 3)}, "msl": {(0, 3, 0), (0, 3, 1)},
               "tp": None, "sf": None}  # per pioggia e neve il codice dipende dalle unita': vedi in_millimetri


def ecmwf_url(run, ora):
    """Griglia a 0,1 gradi (circa 9 km), pubblicata circa due ore dopo quella a 0,25."""
    return f"{run:%Y%m%d}/{run:%H}z/ifs/0p1/oper/{run:%Y%m%d%H}0000-{ora}h-oper-fc-sfc"


def ecmwf_scarica(percorso, headers=None):
    errore = None
    for base in ECMWF:
        try:
            return scarica(f"{base}/{percorso}", headers=headers, tentativi=2)
        except (DatiNonPronti, RuntimeError) as e:
            errore = errore or e
    raise errore


def ecmwf_indice(run, ora):
    """Dove si trova ogni campo dentro il file: cosi' si scaricano solo i pezzi che servono."""
    pos = {}
    for riga in ecmwf_scarica(ecmwf_url(run, ora) + ".index").decode("utf-8").splitlines():
        if riga.strip():
            d = json.loads(riga)
            if d.get("levtype") == "sfc" and d.get("param") in ECMWF_CAMPI and str(d.get("step")) == str(ora):
                pos[d["param"]] = (int(d["_offset"]), int(d["_length"]))
    mancano = set(ECMWF_CAMPI) - set(pos)
    if mancano:
        raise DatiNonPronti(f"ECMWF +{ora}h: mancano {sorted(mancano)}")
    return pos


def ecmwf_pronto(run):
    try:
        ecmwf_indice(run, max(SCADENZE))
        return True
    except (DatiNonPronti, RuntimeError, ValueError):
        return False


def ecmwf_file(run, ora):
    """I campi di una scadenza, come byte (gira in un filo separato: qui non si decodifica nulla)."""
    out = {}
    for nome, (inizio, lung) in ecmwf_indice(run, ora).items():
        b = ecmwf_scarica(ecmwf_url(run, ora) + ".grib2", {"Range": f"bytes={inizio}-{inizio + lung - 1}"})
        if len(b) != lung:
            raise DatiNonPronti(f"ECMWF +{ora}h: {nome} incompleto")
        out[nome] = controlla_grib(b, "ECMWF")
    return out


def in_millimetri(tp, sf, peso, ora):
    """Pioggia e neve possono arrivare in metri o in millimetri: lo dice la media mondiale, circa 3 mm al giorno."""
    media = lambda v: float(np.nansum(v * peso) / peso.sum()) * 24 / ora
    k = 1000.0 if media(tp) < 0.1 else 1.0
    if not 1 < media(tp) * k < 8 or not 0 <= media(sf) * k < media(tp) * k:
        raise RuntimeError(f"ECMWF: unita' di pioggia o neve non riconosciute (media {media(tp):.3g}, {media(sf):.3g})")
    return k


def ecmwf_dati(run):
    interp, peso = None, None

    def scadenza(ora, blob):
        nonlocal interp, peso
        out, mondo = {}, {}
        for nome in ECMWF_CAMPI:
            for h in messaggi(blob.pop(nome)):
                controlla_run(h, run)
                if ec.codes_get_long(h, "endStep") != ora:
                    raise RuntimeError("scadenza ECMWF inattesa")
                cod = tuple(ec.codes_get_long(h, k) for k in ("discipline", "parameterCategory", "parameterNumber"))
                if ECMWF_CAMPI[nome] and cod not in ECMWF_CAMPI[nome]:
                    raise RuntimeError(f"il file ECMWF contiene {cod} al posto di {nome}")
                v = valori(h)
                if interp is None:
                    lat, lon = ec.codes_get_array(h, "latitudes"), ec.codes_get_array(h, "longitudes")
                    interp = InterpRegolare(lat, lon, GRIGLIE["ecmwf"])
                    peso = np.cos(np.radians(lat)).astype("f4")
                out[nome] = interp(v)
                if nome in ("tp", "sf"):
                    mondo[nome] = v.astype("f4")
        k = in_millimetri(mondo["tp"], mondo["sf"], peso, ora)
        return {"T_2M": out["2t"], "U_10M": out["10u"], "V_10M": out["10v"], "PMSL": out["msl"],
                "TOT_PREC": out["tp"] * k, "SNOW_GSP": out["sf"] * k, "SNOW_CON": 0}

    def campi():
        with ThreadPoolExecutor(3) as fili:
            attese = {}
            try:
                for n, ora in enumerate(SCADENZE):
                    for o in SCADENZE[n:n + 3]:  # al massimo tre scadenze in memoria
                        if o not in attese:
                            attese[o] = fili.submit(ecmwf_file, run, o)
                    yield ora, scadenza(ora, attese.pop(ora).result())
            finally:
                for x in attese.values():
                    x.cancel()

    yield from a_sei_ore(campi())  # anche qui pioggia e neve sono cumulate dall'inizio del run


def esiste(url):
    try:
        return sessione.head(url, timeout=20, allow_redirects=True).status_code == 200
    except requests.RequestException:
        return False


SCARICA = {"gfs": (gfs_pronto, gfs_dati), "icon": (icon_pronto, icon_dati), "icon2i": (icon2i_pronto, icon2i_dati),
           "ecmwf": (ecmwf_pronto, ecmwf_dati)}


LIMITI = {"t": (200, 335), "u": (-90, 90), "v": (-90, 90), "p": (90000, 108000), "tp": (-1, 1000), "neve": (-1, 1000)}


def verifica_valori(ora, campi):
    """Ferma la pubblicazione se un campo e' fuori da limiti fisici."""
    for k, (a, b) in LIMITI.items():
        z = campi[k]
        if not np.isfinite(z).all() or z.min() < a or z.max() > b:
            raise RuntimeError(f"valori anomali nel campo {k} a +{ora}h")


# ------------------------------------------------------------------ disegno
def scala(livelli, colori):
    assert len(colori) == len(livelli) + 1  # un colore per intervallo piu' i due estremi
    return livelli, colori


def sfuma(punti, n):
    m = LinearSegmentedColormap.from_list("x", punti)
    return [m(i / (n - 1)) for i in range(n)]


_T = list(range(-20, 42, 2))
SCALE = {
    # blu sotto zero, toni caldi sopra: lo zero si legge a colpo d'occhio
    "temperatura": scala(_T, sfuma(["#3b1f6e", "#1f4e9e", "#4f94d4", "#d3e8f6"], 11)
                         + sfuma(["#fdf6da", "#fbd777", "#f39a3c", "#d9482b", "#8c1524", "#4a0a1c"], 21)),
    "precipitazioni": scala([1, 2, 5, 10, 20, 30, 50, 75, 100, 150],
                            ["#f7f8f8"] + sfuma(["#d6e8f7", "#7fb6e6", "#2f7fcb", "#154a94", "#0a1f4d"], 10)),
    "neve": scala([1, 2, 5, 10, 20, 30, 50, 75, 100],
                  ["#f7f8f8"] + sfuma(["#e2dcf4", "#ab9be0", "#7657c4", "#4a2a94", "#220c52"], 9)),
    "vento": scala([10, 20, 30, 40, 50, 60, 75, 90, 110],
                   ["#f7f8f8"] + sfuma(["#dcefe6", "#8fd0b2", "#3fa07f", "#146653", "#06302b"], 9)),
    "pressione": scala(list(range(980, 1046, 4)),
                       sfuma(["#2b5c9e", "#8db8de", "#f1f1ee", "#f1b98a", "#b4532a"], 18)),
}
TITOLI = {"temperatura": ("Temperatura a 2 m", "°C"), "precipitazioni-6h": ("Precipitazioni in 6 ore", "mm"),
          "precipitazioni-24h": ("Precipitazioni in 24 ore", "mm"), "neve-6h": ("Neve fresca in 6 ore (stima)", "cm"),
          "neve-24h": ("Neve fresca in 24 ore (stima)", "cm"), "vento": ("Vento a 10 m", "km/h"),
          "pressione": ("Pressione al livello del mare", "hPa")}
CONFINI_B85 = "c-ozv$*wHDa-HAhj?aL7qgT1O1Hmw40fq$F9@+4_JJ(tfQOT;T`Xx^`zRfH)$z&4@27~|SZ~x`r|L6bu=fC~a-~XOdS$}G4=}%5IfeL6jwR%y<(>6i*qK>D%UNrD@fMx-Wi&nm9P7q=&#9ae~-);PEO{aauxQg(n_Edv5=!(&EzbIen^^!pdD<!Cb5@;euyQngieo-5qN@IHaB9vag>qsRb<sKy%$zzQ8-Dv(hzT2LljyJ;7$#+BCStD#l*h0NT*gy&92I1-TW7TBesOOHby{w)`Mm=8zucHimIx1sy5PsM3l;3Ue>9(&h8q1PE-QH~=-<+?nH5Ti%fu_~V*d=IK{moRYHfDN-EvpR@YlBbIP9WCH2BGv5x$R_cIo9&`n26C(KGs@g7~&SZ`9f`!Ze>mxrD7Ypn!rWXpDxB=$}QqnYsE^XcF(tFd&^Xi8|yhQloT=Y^f$uO$+{OY-wG;Lf|-#U+TYBK%csNB%PW5OqG9DzSVm2v?WVMXklyvB_hwN4v)8f^G^Kf!VXtAZ8ImuseDveo?Z<#Q?Kg@w4X*B?M}!8remuH`ph?ZE{&r``6}@$f-k9l?S8Xcv=DVRhs*L?-qsJikwYRElsa;&a=6JQ2HMYUkKiNE1wHCMvp<Ync5?8VhICs_;pDU~3&dKk+FR<texuQ?ywLJts&Ps5OX^+@>0Bx(~&c>$RF0i&d>r%6reC2edQ<H`8Ya)cr<mx#y`;W`eE2EB-d*++wKQq}2j@?ywyc;V4ucSwd?X&+G!)k2wrd~Ew!Yfv@Ootb2s66ElMhitRNh$YbovO1xUOlAq-LJao980dc>HHQ~-E{VyYs~8`{M9Zx%X|$hJ+s5EE5!O{PgyB9eS-9-b^BheHNA4HD#kzl{GEsfYOpV8fN3Gu+Z(j&=Os<>_1-15tCsfFD4f<sXf^x#`9%|9`=Y|I8ics0klpY*ywaUAsDK&>sa&ny!*;|C>Jj4_#+(p_Z@)Y8#b{vEK@)_O`|{rn#6_*{tHSf%B;=9sz8D8N2<(Z{ql)*cL5u;q{#?{pTNhoOyCsaj`|2P@*SBgIVlsMs!w_@PRmTbA+irM@S#?*?Rg)QAyP-NWs<S1`|N9!9FG3#INYNk;WQ+yZ??_0wc2BQ$e~LMGSESNQ5K?I<L1zh&UXK`k#qVB(r&rNh8YH~sWSNmKW(9o4hUwN~tQKL@-;H(E@NT<%33il)zvI)jgAmqHD$E)C5`Wq?MthkVhBvpc24dJ%zMMTbOtK!<Jw`?z*Xy^8ao-5<dsSG=HCt`uTI@Y?_1efSTbXn7vSfZE=EiTtRGODQv!0npul~Ev5+D`UbDt4*)m0uyZy*L_pgr*BgC)g#KnAkkZI27tM!%a(4<+FDU`h2A@Vmt?h?H5+8Dabi8Kv6W=<4GaUCs8Q<-|I@8udkdnvE8Qm;#A#VLU0Q$+hsis{vnBBdmBBdPRY}xF+JF6|aFX$WQBfK_{ewzOY7d>Ig%PFVsdsjjwBzvKUN{PnjO%Pt0}~El&^qW1%(aDZY_X>5Q8}C^NqAEetJ3zbmLANUW<MF20}$-)*t3&{I}I`7pj%7zuG9v95$X@C7FZ?Se69V$?49mXkFJ*$b0xE7zav8{;YZ+nmS^a@L&41K)hk?r}wki;+e#(CP}>foL-fsi0p%{<!EWJ*1V3kX}wsiE}~<LcZ6(7op6FQwQTVC-fA>ZA`g=hUdZW#(XDBg{S<2EFZrhTIb{!gyd*3kT2T-QyIy__$@czjb+IerjoYmr9uhrVJ(Pp<Bc%dR>+kT{iEjPZ;8<YLdiu}80XlEwlM}$LAx4gO%**JO93O63ghlzZWvET=I;s!Pcc$sxpB~yN8czjR(@EPC`RAg(zB-|raVCS3fG{Jv7~Y0(;Z<!ST**I5)7t-IzZd)y9Xiem=U%;kD1~rN;*+0wBn90Sh2q7_<|Mfuj9K_v{)?RF3Rx~Z^SQyZ`m=sG<>6uap)R;KnTMuiKXa8C@E^FVO3_oLkTiuo`Mn-K1G?Yq5h&BVWjIVA>?F8S{`Hh(;80;^2ONH(NmOOPo6Kv2!*xoaWPjk%o@FtkTUvy<2S;H+3-CYrL(IO=Y|?@S2wV*ON6+>kQ>&34WlSm;#kx-6g)SK{3u#RQVj+7F#HasLgpD_;604LLmTf{!Q!<p>Y(glWqOQ)r<gBM?H65j&``TZ8-zUYWmG;9V&Hpp$T<xyyQAkdem9H<4Wmj!Uv2174YELE4PowSiE&#{il>N+(MR=yrw#4plAb`<@9LgG_~sZl6t?&~<cn5US-Us7p4PRU7&aM~UuHTn2EK>IKnXCL))~1irZ?m1j;A1u<M^~!*tGYk{HlpmK!`h<)oC59d&a0%_Z6cazf9FPPaalYVI#t}hoMC%J+w{?6pdOM3?6C+mF)#HEC#Ks!8Rw1VHh$RbvR17GZlPav}|<yhK0;UjIq7UBioycFy2#hgW<smaWTFq#^f83rspxYmrsPc!uV3zvS*8@AhvOgNELFYsPT6wL1SE$zD|!(x~Et86frWxP`+HeEEse2JB1-GS|{~RMk(SZ55vfcDe$7}cbKeISA}IkJww27LP;_5LriHHZZ4Wu_acU|4j4wl_b5G5=2yj+Df)sFaT!)4<qYy~X@nT8HH8(=twvcmS}<SM8p|v~dKfV~<R*n(gLy8jQ?#(cQKhyBLmsRvv`!IPY{}k=OJOUXPBnR4{!YY{QL55BkHX(gCziS3%`4MGzL?{CM#>xsbNmkDno-0+Z!DGla(N9U*43~PuCO&F#@+FBTAwah5pWDEoIgkk+Yv^pHahaVakQ|f#baQG;J0kczY)hFh3#amiDM4SVliI7OE!jC*ejJ}?*>(Z-n^}5HK`b!B^d+Xw@rR?<S~*zW!pgQa`saRSmS&n)-L*VW1T`WuYB_b$%AiBiGt%K@}QJaDM4`r=`OW!T%&Zuv6Hfo5y$6hGF;uwWZ)(#97JgyE3`&Q6{B85&qKkl`4ZA5+DoG>3i+>5QpMND0DlplVxB4Z=9u`dS&{MvS5(!cg1jl`WDlEs3aJls8CPCID=$id!`5X3J-`Snxk*BL(<QPT@*3BOqL2hLMv#HIF+*2CsWcbLr$`U76qH%lYz*19aDBdP9l(|Pq$WWt41{TQf>pUzEYJa9%$|@5lU6%9h`&otTq$L07m}@>5?5Ya<#QFtRX*2}BK(deNc<f%1n6a}QR{;B7Bx?(HPIqL$Ad4upmP>MHx1p*MbzCOk2Fnpvmg~f<#Q48O*sgX{&tOx{cieOqI`2xi?eL~26cFbhO|LVb=4JW2&2?QyQgM{D-3FECPp)AcBX0rxs`790(EY~21K6Jx`@2~pxTsX2l`JB>rR<EBd*_u>3Fzep#}&lcg3YzkeZ?~UGp@km%@k%wWqXJMpbK^tJWskP?PHLYJ;r%?1Y(fbo>r8ELt74Y8T;qKyNVy!>aPFP;z9blq;0oc~ZZ|ccX5OHI#?+gc-W*3iVjV<^VO2c~Zky;weTI#o!m@H&3>btD7rB(1P@Z6>eQz2_v_~RVDUmpwM7lU4$MA4W9_w+qIVZQH4HT?+XQl-g4=E5x2AFAvg8Gt1M`u*UAvY6(q}&n^t^vvUa%(fze_>7ddy)dP`vtKa2)+-H@LlVAREN=&It1PRI4uMOc$yUx9f*{HRb=SQyt)&>FKWeX)E=V@ZX&gKNYJg-gap+4XKUs9X6KWFL%8MulN`H)v)T=AMDCur$JTtNVdnm(3QI&|a#i2lW`oFlu$L+?KTsmTz;-Ij8k$qiyR;wpgyqL>eu)rfb&Exh`XS=IYL9nYPx#IF7S-PaE5fl4)z3`gsfDs*QSEKCRZzIYT5!L5d5>2ov+w8!_Xs=M54^QOquw5jl!tL)WNtJVnZlPmwa;h^f?S+FFG{2gO+}VTNcNMNw;wT4H>o#&H*NtbRu-uD9jf$dSKsl!}>CVWi2`80UrU#JI_|wOn~oGs_hfHM13UmATr%I*R((I(=rUnwh$-PN<pX9M9Q`>l7nuYbgO>&MTDVnF`hhg&JH+;oG#jl-reZ+8#GGBdDpa7@)OHs|%Hsw7O8s8I5jQ-7@&Jn<Skn)#EE<$wPRGwLzgQfYG8bH%d30lhGzI<x9_+sUhXgJ2iKZS~7K@C_N_i1_3-n2`yb@F0SRwd71nImA7=D*hBWG$#j<3t9Np3sHhiz$~}0rdy%B2s=a1uFB2smyk(+Pg||$hV@%XVavxZl%I#s?^F@0uoBQb0Kz8k;ONW=Jg%u^!7-AZ`Xxmfj@E8LNtcxJw;j3c$yn4abF19piiLxVir%^+d`J!H+MA%diBy99j+jMQCa>1T6_iibhZZ7o`wrnAjr|u!$Lz@5iN(Y)OC_b>S)S&I)P7E|vRQD6G8i0z$;K~B?Jf!4J)f6^*sVBi6aOR^cW$H_=7>kOD>*G_iF2HZDsbxVnC7_E#b+wx5#Fpp2xF#so;QI25+O4dO-Uhu4b=Y{pg<@Re>IGAEx2XQS<^@WAsMkq#-@=Y>la5a+*SY^llX`V*ij#sW%^`&sL6XkV;Mx_=rg6lMK81a3@>5%i>6xNFc800%lp^|iG^7>n+|8xvZ-CugZf;^X7nxo)0YQTbTNpYtr~)YRC<HC1V#jwnAlB8OC;~y@OWC<zUvNO6uh*-L5h11?9@J@G@1)=4X|b*fhuB1AG9&@E;lYXmRO*?pywJrlN)60O49Sdsm5}v=ZDv8YM}#GH_FzR_bu(Cpd{jLa_kpk6rNakM&3$c7bH#N%ms<CV(U;{emGAXqg<R=$R_2u#)Fk%E(^=Wl;UlCo?FIWVMS7>E{3>`?{fs|QPOzdnJNeZWI-AYa7(1(_U`L!i{7MkRd%gNaFCN0zxt>$I3YCvSu5a3<Sx2lYbvl;*Y#US>W1yfO8O?^%JeroGUn8Iryb1*c9ku)V4HD$;2YM2#4xNk}=vYRpjU@}g8&IhZVAbJOxH!e9p2K3X6Ja(XpeER~F#oZMVzAS1kVWwXt<kn_)k2l9G+Wz>!DTYFO59W6*JEC>y$^A+q(Q+F8|e@ov3_yFRylt+N5okLoAfZ`SOweb5JneG0wiQIc9KA8VKfO4A+7{t#Km&L2;yPIHavyu8#OaKSQRB~45Lv(j;G1Pupm^vwR=fn<gg0EkV@{JN?uMZbL;*d6xa2XLi&y{l%NlZ*M(+PSlt##Xhy7|v|hDElLiXsZFs%Wq=ABXXC1K?mesmZ_L|Yt?lEXK!IW!x<x;1oU6(&^x91D>G`Mhy@+i!Nc6%=xLh!55bb?DA8cgtaqei)x)5zWiM)EvH)Wkp;hVKsAXoV4NYF`nH22S*Yvo=HY<0~H87o|pg<_oT=kg^tLF0^FGJ@{fbz;DpyVLXUsKLydnHS*p9JyOcZ1WU5bSrIFbJUJOw7*#D=oxqF=25%dg=*P)nBZ0;>=j4oQ4?P~05e(_FrJ))F%OL)Exg8ev))#GSQiM#TjZO^}Co23B53f=(1f@hb7eLN})fWXvl#)BD1gfrvL$lvpUx1J?(Np-QWmuM8%HS&X9MWE`m8H<)?mcV@)})yMQtq-Xut(QRPudtDdXag8@|s-*gMe&MEfzxv#Ztb~px6UDhlSzvT13-`joL5$xNi%&>PE4ynxKpX!Ff@TzlIPj-!B18=5bVy8C)V31YLzp3(2N9qx6Lp0VT9+v2sCi==K{vy1u9$y+R<@O)VKVn<a9G{Dbn)jt6BHjAXwdY%MD6QE`9_xn%z#V~(rC!IX*>CAg;RO_@5we9)SN00Jk?8c=xIP&5m<p3`QfT;H6AD$vkUg2k2sC0ML^6mnHIjc6dEZ|&|Q`cMz1-3)p;%Z#o}dm%{nunD8#fnY%r&RQ_g<_R_qg4tCGSaWO|TU<?oAEjKaMJ6bCcfnB0MBxQ!5_9Xl*!=K1G7MoOVaU}aAd^5Vt?qEWoSBSF55aGWmQrh&g^A2h>T<B2f(6>*3Wp&{s$_eV{ZaWNTa+>_IwW)T?&6TI9xtn%D@?{m#XmUgJo%krQ)<8A&xcG-^o7u3UZ6+()zq?D)=<7S!79+~qvjv~4Sqhibhog9qdFI+s?<_I3q!R5RC?49Y^p8r0f%V{paG;(z(S_~IAUGtj4Xq%J(~0eG-iSVn$}(ktwtd-i{(HLLs<^wOh+N6Vqm+*a&=Q(fF&9=-&pg}*owc&4*bpbSW6uxd)L7Xqv$W_Rzn1ju3D`2vGPzSz{*?}V_EjP`f8fHw%Y!s4zTY2f?^{9L;Q<zHbXPW9>To>q|EIDlqWIwVnZf|`L*<>G`xb@9mn#-Av~+Xmufz#%_a=t-Sj_;sxpL7AB|Xop-DAyfw(OsFMTF^l(m|~S6)=5VVI{r31d0l0wN96lGJB$#R)-UNozeU<xwmhbZ$mR4`vAZG?i8(SyAz*nqlLj%^|vSH6uy^x+&FPwf@l#!<7c++6HU#Mg1D4>Sn5crIT#kj7<pJdB`@?ujMdo&fdvF2*Z9%T{uD@VQtoPm+oATt}mmIiJ>J)g^nSCI#2tJ3P$@>WidTdzB^UsQ{n}N2W^O8tZJq?hbEc^yLyCChd<6CxC9i-i(txH6)bHl&nsludl8liH<T6$)Twt5No;i$#)1ZegE95)7@jYHP%x!6UQ|ru$Am2v2-WbL8e@zAQrlyCuO8AQQSlKba)ZtZpYN{UU{K}01Ns-YhG6-hn*_qmjROD$Lj0I!%^aMqqBbkRMhWF5(14~)Q7ue|A?U&*%Vc^F`zSErr0KN5;J{chnCmxPqaRJ01sL?lQfq-JbH%W|X|%ok5eC><WZSJrfWc;r;obD*8ds^rvV9-}{3gpLS#v>!dMs(Tipnr7(tN(a)UleB1+;@ENLf%755m9wrbw+;T?bbw@k&+4t=c3tBvg)^?xE<`Qz*avcZ^e$rr(?>Jk+WqC)(7dYEVz@cZ?&mNGcJt86YMaLt;})aYWS&F0o&EP}1=e`yCaoJaR;JEDzb_?y6FZpGMuEGL;$SVi-%Uu;yVj)}-o{8`ZM}@pn6ZSIzj--;M9N-9R?26*NqBoT!RsEm5t@nzI;+J?vN+k0P~E>_C{pu#MJSJ?x|yh@D~7PeZEALvE<C%tLOAs_bru(lGT^nqC?4h!o?FAp9=#klV7OR4N10<5Lk7-Ig!PP*SoZO3=OQU{cokk0w>Tjx8CXTzCVV&&bfsUj&7|4qeP37%o`K%4OOn9-mJdHX!z-!AJ59JO3Ty@X*L^GPuxoAIwUqi=hdLw)-GOT5OBK*fd_jrm+lKT6Lq87Un73sIcEDPMGV|FwLP!3%5CBfK=R&MJXx<WAoS?jfXJeo8eJ)!k8xWAp0HT;M5b2z+`l_+G&u26EU3zDIz}A?+~YQYm|ms*|$}zHW#xtcl@b-$2dH~uxK!nZF8#XctQGeJQXnxx9z4I5T;pzumQzwe42c%X=V`IywdNumB*4<Do7FP_QqC8GfE!Jq-ka279Q2^dWtOqZu(ga#YVfMp$QJE3>i|A>K}iawe5F=EykwCtJA=9oYb{J=%n8<4$W7&l}OVdZ8Va$Z7RxC6|F!er;!j1X=tvixFu+s!7Dc!jj-d=lNqC8S2FTt8E72Dv>AKmpy|I{zKLnn%`8e`+sh!M(J;blHB3}VdAi9fsVp~TtzouW!yJ`+CEGVj@09)BMKsZBwvB3GZiK}RS{b1-#$sLa-G<ln?4GjTydJf|EnU@6@fu{SQdkdC3+n7+TcH)Z`A${!R=eJWH1)={^NnkXFs8CptF<r7`JxnL#!?qmnIo%5dkIvUB~77zX~cH8?UxW8bEB3~q!^4nxHE>D9m!0}XbRo9(T>Fn4Yd7tj5CXWjXB)Jcy@0i3Zo%c4oYUcM;*J`jR-Nu3?pn14w5#R;qoaB313Fo)t}NlKt|X-jIdu}th?f7*4+(!xnXZK%rKGdK_zHmW=+FR_J5fU7tfcaSD2d-=q;^YR7cIsoVj1oXdr;GPCcFbn(TSg4GmR;{JLX1&FZ~zx`{MR=4e2u@AP^)-Oxep-b$d-3^SltC{5M*OBz<tgu2AHD{5DZ?ZLkux~e^I#i<T|$`-WTB;VsIou(bz%w3trugmx6*Igx^Hf{0B0MJNrl}?PZYe{p?Us{W&nT^8qJH_GAfH3*z_()@O%%Gj7?U;YL?}XvO4ihvUiYO7bwMA@)B6#Q^`&)PIBxf^C)WHUY(e$PGQ|&=B?CoibxX6QspA1u3Xx!3lOjo}60xEN(i45n1V#YG9$Ds(uVBB8KL`Jj4j(LbR^r9Xuma`ArAKUJXS=H*4^}B8Vgk|9VNyc!%-Id&E;DwsTz+RV1Sb~yvW+D}(=;mCOPLh!icb<5_gL^OWJH*jmBMr6qt~5E~w@q$T)M&26<00(j*mZ5}`MYV8-rhQ|d;7Dv-M+jI&~Q_DO*`gNX&jZ^q*h@&*|)t@{u3o-sS8crtYsKU>e`A^u|m&0qfA3MkD=JKl_=ht^rpl5SLe}>T)h?3OpOP1WQ3JuRbg#XVI@c@E0+=PTAeWO>UfdN5ayrw9ph9tH0Dtw2yRZrjCNILE$WO1x%9i`aVf>o<j&G#+S;p3%DX~cma$`97Y{F$?&f#J_9d<Mc%0~+nhrG8r5Zyj*~S9yUs@Z>W_rfGN^7fmt8ds-?zvK;<o+e+hc<%vv`a><i}MIpDn`Yg!mvYYo5~$Ons#yara>2HbRJsqJ<?pc4~tfe4e1J{9}Trs2UTy0-xb?w&6Nh3D1A+Cv<U5irILodM`7PgG}$U12E$0EQuO9ngHV@r3*+&NWaTT||IEH>;d>Oy9&WO)I)DMb-nX<^mq8;oY1#!P*<7}As*^_ar~`O8P<j&*8grXGh(Tjc8m`m8lLu(HO62hxy1^i!mEe40hVe<onaW)034-Qreaa^UP3Y=m?XGIBF)AH^a0HQSj4WA~z7;5G(mw&^a;;-2bqz`cW0)%tEKcMe1fs%4$!0f&Vf-9C4oDvaG|i-=0v;Qrn-d-kOzu3S%LhZzd{PJdR5AAuqUlDOa(#j`N^)d^(;_N;*L!s9Ta#mpd_oMToUE78Wk{FvkRD;fMlcbbMid|E=n6znZ&a*b&SGYwbh=^b=@?>?`wqSD)NJVAT&c{+gNGy4u4uBlWSx*ZWn|Ix5oB~X(Y5h~V+{?BSkt5X0Zm#eiQ-5ntwu)u6EP6m_Sa!<ECV4JEvN2bY1vU&qbjpxnc$g`QI=t^J=Mnj2%-V-OP@D5D)TTb$KoEbX^hTsRixi3&X#pcmN66$+LjcQ&FF7%rx6l~(!n?IxJ;)fKd?*VBYdqv#Uy&qpqUP2PuYuA8l+dxSr#@(n~F<?WhdI`V7}MEUY3S42%jnprD@s8%EEFnHpZmkc2_drR~U_j(5q#mmWSt;`6fdqQZzMpVwfNIFj_LV@|^KISyd&ELGyDf3(K|qNIBos$aRyf5u<F!)-9~rv4S%Fo%B0u7nO=qMlQ7S)1hr1gx|~4p?NqrX|W<5Bc5^xmnQO~nXxGAK}3fGkY_NM*uikwmGBUOa%0YngVIh~Pms9%&13X+`r&!%RC#!wdSHc3dn-MC9k=JP7)zNJH#)#Try<Lons9T1E+XhOgf1d5mqFj3=~2k2+93((#Hr+`a}je^qOj#OBgSOPU7G+N#@}^2A_Mii4#vc0LDtp+U7m1DfvJdc{EiMOmgmde1eRrXIaA5l2jIR$hJO@$w`Ff`Wf5hs7aroE#g-0stUpm}tU+$Ul;#dyL`}y%%%KbIvr2NZ82|XkpTGUvKmYH4{r7+SS2$P0Owu|%{y-}PJ0o;;jA-orBbjL^MnHpo2mA&Wn3GT)@Z+ml!R-$XN-+@eG!4cfOsZ|rvUC8hSXlSNeGnq(HyFbPOiVFoVr0}KB#0poBPi`QaYk$;%an)yQ4D$nfDx5KuEaQmGgcZ7C`N%HXhL3>X%&S0aaFrgz64dpf;B9&Kv5aJnXM@bPJaa$O;p0G6>xaN%NfWcQo~5WF%X?ykFGC1pb5l~Kx0~b2U^V1SrUdGOzbqBrHdt0CZ=#G-5X|bc#Ue9dJVQLf#DL0jwsMA`I%sG%<*QT<~NNdi;RTf_ku$M`Z`3427_gujbaGuhaovamcvwZ9@avFaLUynnoSyU0vhwW%$QrYSPB6!`l6RBWdR+}yas6txuCN=RYueV{ie}L)&&?eZx+@|%bm#?4IZ>cmreSlb_Pzd1Xs4hG#4D6u!Nk{>0b3Z<vSs(V&DjYwFt$DIgrY#&PMBLYFALxwq&QNHI^5wX(%H3eIPdSbfF+gA0$}*W3&#Prne7{r3<Gz*wk|Thgb<&k}9n+OdmI-db8F65sT%4yvZ_S5zDuLjLG>(K>rC@mg5izSwe>JSohWWXl4#MlSk*UL&8RZtrWWd=y><NbatBWj)U$>c{Dl=<FRi}mN;Y1!2rh43c<UxsLLu-A=5&b;6gDpT;YTJ$fcse2OCdG0}98otBh22!}S^ueQ*2V-8`--I<v)ZSVOS$!`Hw@0^QJHlvo;Qs_Zpz7FBSKuC)HgAhI-?Oj&0@SfjxuBnsMMLhPbZ1_r)`S#$7M0v@$a>jQ&szu}PK2Ned*p|Zv@8l+&@p;Z=!FIsM4)S{Ue%gpf?){=AT-DxHWt93dhLPf1@bx#vO0L%j#l-HY002XP<Dr)ibVpm)>zx89x5d1L)#?4B|W`l$A7n2VwiY9=AHUg}cDuX`^jI?9JFlZrLra%zOXw`?&mL^>cVQthUJ1z{?G*%k45#YDj+LOm8prsY&9(ovqH#$fX{3tx%!swhTD)-Z?rkad1t_`R3a>`b0x>WS1TZ!ew38O_^%;JjMW`r##IwWO#>5&Te@!4YNq!hXuoC7uDjy_vY_rp9mDnS>V_7qxg#b8q!-0|i-G;Qyjt4}@Uez;Fg+BcW$N~TPglr}%1hfx^j5tS+TH5|a<o`Q~&Dy2CegEfT0^AP(O+!D=^9elvXXJ81u^5MsugZiciMLuFj!pe|#Q*+3=*kBu={~#7S338`t79T-y=OZ2vfCZGG%90nQWB*|YO9(Sbn9>p2u-{bvcsgtuKH&{$97TZGGHI2BS6<0-UuH9ggFrNs#G;nwWD409GLr*;(><hE2r^}j!MaIM)Uh#q!8S<0!4QTzX2-^K$1aKx9+tveY*i+VMw8x@hI0hIMdzT3GGdL5`fvCWsM`iD7rjeiXe2<}#YfnlpL*%#&@|r8g*m&bh7>ZZP3KqfXSXt{1>sQBZ90eY3d;OR7rj?=Lt*ICmuBeL-hv*mVrJ#>bxf#BW({5T=#9QR;eD5e@z~{~`C64{-o^dAqEVTCc?B)eoW8>2hknB>u$9M@oA&g0dLDxxe*<BVS#X@DTUVIVVSAawJVP+L)7>Nt(WvEV+W_xHN3va0K^@i>sZXLI+L+T}$?R+_vwkCtCX)@cY5MM5a?nYGRn|4El}48UXdvS&ieR^9pfHT*{GiFKXBC3ahtq%zft4i%HP~-jCPxBnEciJ?ve{rmY*gBq8Q3&1Gw@MqXG$v7pBHFUDKfQX2!&#pW6!0&Pva_v2%2oM_+$2(ZZiQxcK492s>q4`hleGTNwKoAn$7L5W*uh9G-)Tqj;1iAQq8%pJr(tMnruFymNHRxF6IW<p4RDcB`hZ!n;}SR<W~9kRC7YsxM{zO*+Eacy+55DbD-4$)Jccg96|VW?Fj3h2UixX11%Dg9f76Zl}Bay6t+oR1LzR0e#dv?@3b&zc39VF+Z$!RFJ?{niBt))<b0%}kB_i!vqR3q=75}+O#(Ty%yg5zn+6pfHJ)<9V#A};G>1Af4ku%TlJgvlxfX_XeJM5z$l^y~tZ|01#+kB4wJIwg%Yy?xV{p~RFxI^&;<B-_%yWC0)ug+*Nn#C^ZL6kS)MBR{+LmrSd5cgOoxi-(I%#U|bQ+!t?TNUGWDT($kl0F~`A`XHtHdQGZM4|MHZ7SdCJjF<uH6IF0e3AF#$5)~hG_BZo~#yqt!z>b4?a^M<iY0~alM?Z|IkIaq$WAko<T^D2dOEHZo1LN@0Ryqth=C^;m<f!VC_K{z{o&@#|w&$qa5jy4V5<by}dza>Ue_@VUto9ozr)hzh=l}({u;+l(Z<tEje&^nl8_6#-NSiGRjn7&}xtJ<~BF=s->*@LLX`*_CLNX`&#j*dO7qfmR?~m8lS|{Gd)Up+>xSYf$pE!>*(f);s|%CidA4P*-KR@U(?1fo4Q0Um-xj*(;ZOB`jE0O+bG|Ny|YtB?$#$UwdTSl0^N`CE0DNkqAMjXXwd&E^Pu}Srp&!5%FXOeT!WCfHskNm+XtP%O-k-Xn)aggOCBsM9bHn!r*5Au6XT_nThx~O@==bCjG8}X9aVFR!Ud62HTOnb)9?f`S1p~bh<iDs1tl%hGM4LHK++Wo7mk@nl!siVOfC7eQ_{CPtL!Vnmbp>k@=?3RM%5h0ac7tg=DOU<Wpgk>M|7Qbn4)Q};kbiL*KnOK%Z59qq(x<y4QIq{-5g!gGLt*@q7=X5VpbLo#T>mg`2}}7icXsdDkYjbBB9l$ES!1`3R|ZUt|#fRq(@kb7<?n<TikJ6quzpJ_nz)bkO~uy;#_UFWtNn*I;9guzL8u6w&5-j-^d&i(uUL8ptnor$6ngHITJKWT7%1R;HYjNI%>3iIuU86gUGeDAYUWb9#1<p6U$sH8nvJ<J&N3tjT~|5=8?TB(P1H#(Rj)kAi0y1uHE)*tx_%`cQ{2{BgoyMbvmh(*2%3`<z$idOSfrsDasj<-=8FBjOpdRk-eE?=^ExBmLs=_J3Yxq9`!>xh}{;}sXS*d&<LNrM>33GguQ@YWJKR&81>`|%ce8v(g0+$#?TIPaa}-9KK9WfhGDci;^@XR`qUn<?JI1JAlE_A&TMqI0_2!Q3nPwbjasNStY?T=W?BPvQ`o3yjOKQ!qq#LL+Z`=HMbxa5LW4plr9=H;#Q3_bRL4jg-)3l*Z$8p;e~fY*cW5zYa84T`KS)i#&3%`LnKoWeMcwBr>hn2&4Xupm%GlOA_B6YDV+(6qIC<Felto#qA`2_cOHkr>v4ctpdr-#bzHf7xoEqUt7iPodLTx6{)!A^Fk}70M(;~VYlTO5UNGTWU-A25d$aE+6M#Fb_Dd`Sh=F<sSo9q`<vP|C{rmRi1w&JejaVf<!uB$jQZ*Sn!nOtJm2F0YyZPUNVb>E~*aLTP{2h>p0B89r*DQ9K~<4!1dH|X?CPp4d`U2{Nwo4MJ3yYHs6_YLXVygt}BM@SxnZJG|yM8)TSzFl=`j%|^Wp!Sg1dO6pVtVN?VQrV*1Jh|BEs*j@;iR0U%JNM~fnv>xGUL#^L7w?>tsmr44SgN8qHm>SUU#VxKt5=>~)bDZ)O6LBRIy<9fG`FWrhwVngpVILyzmwz$xVYnn2Hl%;2HWn0oHp51J}OLV{b5cSjZDLz=}?Drf$ak<+oc|K(@v?1&h994$;o4uI$dpH$nId;Or{M{SwT#xjAaEOnM*`lgy}Ne42kSTnsbM_ndC^u{>2&jPHJtk15hip)=HZ+w*DpO@>nya;bC;Vn7E><=FX5dZhRA4QQcC^%T{KrIofb(H%|4BUP+hp?6Y)s$u)pzNt2nUbdhKu)P%6jXdT_{Is*QVhsNjhiw>9y9V0Lg5p1sLhJihhr_^~$h}zAiOBa%@A?cui?@l)a3M<9K@ZD)~$6W&>)`wp=Vf8^hDcw@9<?dkFhnjlRG;4YGuomUwIf^AKc)w18Ht0)Ra=cg}n}s^n&wAQ>P!0046+B>T<j!{0|Ijj7tF*7@S>H~Fpy6zsXM~koim>Ds^pku0xtSAAI_lN77h4bInjHNvPrFor`D*8k)ciaM_ga;n?C`5yoxt*O-&ap5v*&GnO;1&3Z@+Xx%+Z^t1Gx80`+uWm<2aw%MrF4)&8ONL6cuyj&OXUhwC_k8AAYxNPB`spb2s6m**2-Hqxil<r(QTt``H;<CGcbcZ3b8yv<zUajpXMYL>xVmyH)NgbCKglC;uJ&LNOJiB!`wdv(VKNx5<nx9Om+@ff2*pS+R)r$h7UJl&Mn;$x6WU3|+3=N!iX^b!}O1D|6%QM*D2a0<ucqCg;*Bon{iWV;^$qU+o$Pg=If`z&VX46K<p{2ZpV4dBTB`8?QCsDwvkhoFi!s&e@k%(DV{!)XeHw)?BiWqA5T#`zYEw%W6&1gI_o?-Q$&7Y?Y(gE$>wp2ANA?;jWezW7-L0d!}0{_N`I<x(wN1u}9HiA5WNYLsyriR6ngt4?aBA%LDr&U7S+Q$*!!ic=nW%4lTwon{yQANnKrtqU%GpUu81G(u-HT=<Lz040MCRGRUpT@GD>xw&gZNBbBakp??lu+0y(v6{W{<ogPq@J13?yL#9l-NbZYOjhZc}$fcUbPg?OUxsNM0chF*Q$@Z|=EJEAEwcYk`(H|SH%h~37PUAbj7#-Nqf{`2Aw3A%C+@nQYUSJ~{c6AT07va3ama^pu4XI@FiI%ycR=IC-)GDZLuR&d+Lzk1~O^)N3On1%NpidsAd1=^scF8`X*gH!;<Cr)7U8sLh+!4RySKRLOUYqx{MazDH0loZC>!8j4cxP%8cJfoNvH;*!LZaz0>ae=uiCNCcyh6b!SuN3VJvaF|V$)v>$HA=`Z~5=?u*;S>I@7(4QM1{D5<t&>6%*$)<;IJyk~@`WT%&3y-nOpS$W|L|dz-n1@k9hKVxv}!Hgz;HE86qVw75$i#&s%7v&}*z^UyzK$t`Wiw9BWAW{{<#%dr$gVSf1;H6ZkgB4Q2lor+7nY>y(Y7E}w<WL<rm9bZ$Fjm)y62SwYVrA@SOld+73U6w;>OGIm9Udu&80bQr&SME>(qbqv8=Pisjl61jGYfjO$tI2p-4jm<NB&YQVPxEm9n$AmE3yoKu@r)_oSm#!zT|-t`GnyGl5ysPztS$N{rJOl@R-rDRXKT16*(6C$JNG94rTpqVy~?Z8Xg^l`S~$*TtSg?<+u2X^sa@7){g5*uTQ^U&sjc#2y6jivY|f6ldX8tis<jSEt*m=qai9{2vbX87f|{KTmS<IkB`4;=+T}dH*3lpCErFiuy2s%tN=Hnz`QBk$O&3R1{lUC`>f%2fXvyZ+V#~spa{w(~Y1Le~SBlxQ$kzisFv<hP4w5}AuM_L+i9Q0;z^AZ;w7e!QzubU(#vGsN<fE{Lr+d-3lh1nGZsz4>Y$=?f*`G`ID+lQ@f}<M!M9@c3VJ#GTryEvBh40Stt7lKYV2<9*_IO=M$67}n^5g@3Nr~od6~o;#g<`G897R43@l+JwUSX&a`D5hziRst{kGks7eCqg>ki3Ah%CfoedRusya^iKD=9j1N%3ECyDO!Gc<w}0><;s37=8UT{`Ba45YSASImh#@_pHjr@0+M;Eq&Fh^qBQDuB>}x=8qtFby;4Fmk~n_T*;Y1xkPVxHPV!G_ElgKwQtB$)$uE36x|g0!R_wHQ*F1o2P1Ybik*J2zZlaYkZC*{dru<6Mn;?Bi^6RVIC7B0Mda5hj11<8{X+BAce5Hu0TAh`Z{w~>n=qa>F^3b)PZ1;D%m+Lj-QB%TtqNZPEuvv@#H#t|S#;zIfEw*N>ZvC{gKXbjsUMx-2miJC->Gg%6B~psr&I-J~fn4nQ_r>LR^hrwD)@o;Wc}2DHgJ(EWmM2o9VNUq;^=q_<%2G@IELJX~q;boLo>J+&w^a8Z%Ii9nVrB~*Rc_OipNJ0I<rmfbq|s|CeV^&=GB1fG(QhlAxQpmoaaeoEyd+jvX*Q2RU#PlrbK5t|J@V+oY6b=rmh!CD((>G%vg%iDGu|%CCo26{Hme)8-4Rb;apWhZ#w9y-`z1;|>03DG$2C8k!7Z%l9HGwMdMY@v@IU_Rzr=|JZqmTr_A<SpL2<}58e>y3SPsLid>;VmYy(QrSI?fi98evK{bnqO=`id!FX(s3+Syd5uz%E*S64b*?8A|_E({y;9xkW`zVRrXDSpgOb3!xdW`!*k4xu^}%T!ljE!ox+nwLkLm+OyoJV>y4d8m_x^YIsCtuLnEl_ec5jP(V&ZknqM-r*uB+T)}GmXK}#Q?}fMb_X6p_$$bdPz|*0iUD474;*_6F0&5FSo@EOUGi~8sZ0LnPpA&Xe;kk>fmxi8&5u2RtCk_>YdkzaX&w3(3hRxQok^$pDXL??ZAnLSfE_ScI)t!f-z_K~ke^{ZLQ*l7oDZ}QsE=UpWzi3?N_dB407G8E`ha<dbilAo3DcoD)DI{Jv^!)ev>t%oH+uO1^8<|iPU(>U3WmoDn4aMDyv6}dj)iZ~?Xm-UcCA($Z(uH7-@t2??ohg!EDQ28EZH~TV1B^(4*ff{8}x0j%vD%7+ipVhkk%cVRUI7!bvr*H$o`vvWRL1TAjzraFM!GJ3#P-6&kk;#eS_vd4yX><vj|8A#Y<ScNj!kJ4LX1zG>789@!BY!1p&Ep^g{^+c7%lxA%by-d_ezz`T@nG=Nl-m1Ew6g++f@RCuwvW$da2>UIHQ*4*d?c)?PU~B>8bMC^~f@SPoPEU)~|zVch}7<S&?V((?}e1KI~vhjND{o%mPqV&r{?DSti7U5qU1>c2p9s1C&;JES+@_7W5#-0{6ZyTd-9dh{Pq9>AjKI~0H9zmc;d9PP>umNK>CEXJG;;{*B!v;(RnGUoLS@^5HzV)F#%>Ba$0?rCWQkFtX9&>X6RogBGA);J2Ko<aVAWMGE|sChPM4)r^D%F7&ecY5w6q^~gTgbt*0rGwKI+%=u%TwKs3aBFMz0kT7S2ONzNtUHVkm>*!qeD5$E`UkW-%<nLckg6j;xbejxy@OBDozr-d2yP((-J$8bcS;I&`|S-(2wu}Jt<~Yc0L%t%@Ti?`ObayCXw|`vAmI?GVqrXH%5^zR2_u4jz>o;@1l@nrt<1IEA!}FRD-;K>%on5^jO{S(H~c6sFxTJAbl4rxvZ8sxxI-~u!>)GYgrFZVbW-dFaCU81|MCbMbMO8ZZ;<}TaOV>+;k+PgBm4&Cfa%chU{3gM(2kJmQ0~yQfvp!Tb^`7JvfU4WT^<9ks60NPTV-auLjXJNs&Kf`_Jhy*g2~RoVqab#H+hrbFxVZYJ!0#{D7wsAgDVw<e1Y--`8%X1*mjYzmMkYU2fGSh3%D;}9zEY-ICO`0hb6tfmXEkifOGy@cNhmue-to2pnpK~=<SbfArxEJ9*~PebLjGt_ypsCWQ%fm^QO#*J23>!mh!j?;{{n34z|j_t^AjV(a<k*!LYj>MrzxfCx1}cC-sw-84caZoo(jWVBsN*59%J{M$O}<$d@%MO7YYw?fs3K9St#>LCs2Vry5jj%ZP`=xKVVc6;J0$)f{Py<Xp4`_5UD^pESRbbtN6Lxzn~oHbyxpebU%LD=6}i`%oU~@q5Ur1~rOW>*<qP)SB)l_k-Db^XBeXxzW+$xKoScPI_A7ExDBBQ!3R`v)di%=#*R57UphHc@W*Gn>$x-U(odEPQ?tJ5={bNrV+GdSypwJ62CG)h#86PWnNniia$yQyisyFG<&qFgWWA}V7E>R$^mxVli)^F+#6%T{zK63z;rx|VO9ovm=WKW*A0hkcLFf_Fr&G5sQw!}#wzg2>}I;RHT7j3k>zhRVII&9C?Amh$9BS&MRmJFZnEo<e+!x)X1l>i;GaOgqqlBxVI@>+TDzJ<VcTo24!Gqg9grQ;J1o2M<p#@ACRB%J(^2goFl=7>2Hl~0I@z+A%QBtQVL0?V6q`>3#UXz{@>mC$*KnCA5T-qP!8jo6CaoKkdq_JV*(0Xh4p?@b>TAAx(|()#Z2Q##&7u2`1BU6bUoidAa@Ypd^QvY%s89ETW#6Y;;}Yxxwr+TO0Wxj*4t(Tl`4=>4CUx_yU+D#{;|n-6<1~0Ph1)wMiw^fBGy%bx`8J+m>i(}cXz~_hP(PqJ<U4eS<*@z74n2K<Y2I$&c~Obl?D{CdHsCx)@Jxqk-fl3Zc{7;0;Of%6>B@#}hL(kfI`1?eXasdL_qkIGDi4%@Qj*(}Txg<lqju7IpcygT2&v>KRgO~8MdUk03376xv&d-|T!`}aI><CS<n<ogZVc8P*dpF9%WFAqRD()TJ_!;fT{H3`4_!)3T6X_459!i1aONGqF!#ArJ_ypvost=1-H1k;H);<wPI9-wJUYy6VIC~5am4tES{y~Dv6oS?R6b~ZBQHJ8zCNg1ZO}#Yo!k&v1Su&`yCnOdE|s8DJ*hoV4Jw~BcF+onJVpzuLCL8{-0##5;!Y3DhJMh9JVwMt4ROOpG#_YuqhYQdjA~E`N*<#{9vmTI{*;^fY;!6nRq57kr6<Zk>619`e5d8P-Dn1lpePkZnH!~VRLq=E>&iTRH7SZ3f2aPF+BeE4Rb4$~E$2q#fx5T$8%3{BdMR>yQ8w2EG^xyT{!WS*>GiueD)GBFik|XLEq>P`m4lM+Pkd7SYg$$Ut*CF5&3OvnNbBe{Ps%~bX_<FITU)1n(g<=__|H_m1iGjpoBIfrPa{qD6)@UR8vTL%3J9%szmwOq5$a`lYf3$8sLu%VK7FHRyH-D_qzB685{>;lMeo+?xwM0-ZO2{YX1Q8Ni`;0J7o{1+?@E858ow)M+?#Y^L^AgxyhOsNm<yl}ns%{7(ynDQ*K@qGB58B7+p68juklE_0%P8Y>vGC(+l9vMvf>A5Ip5^t=qojk(C^SpwB5FaOiw8S7l>DPXdh6tg}il5N!PNS0;sMl$sdrkHpd?D6EufnLh4KhgtYnt#$BR)g(=DEx!E;+Xi0j-7xeGYKA_&gri^zme>3O>PcXm3^5_BEfM1M|?|@h@NOFp5Fu%j_SVI~hLG$1A1Mp}%tONRYXdh6mCAuQ&0Bg6R98`j0cuX;5-Y5py8}*Zx`Fgz5e3AVB4EOsekBucL+u+5M<+SCz5xs8p7Bt<DB)w(O1DMDM;X5@Ow&`ENC^_+V!yDC;A`g-Kn7LDO>N{vWP`9(v@_fW0OVs?0IPmf0GY80bN}t5R^_^Bwl&bWg7F6SR*-Mc3NyGe;7>%G3l>Ob_smSlD6I012O;Z8Ww@C`$CU;tPc1Nw`M%le!(a#laGO6xueirDN=1KD)>i+(MMo<rGC*_lTa_^xAzf(Rb+le>P+Cl4qrpI0G(e6(5r2ar=DEvt|D4jHe+?&Cj_CfreOd^u?8Kuk(;&<vn<ALTkDnF^(R)y;2FKC<J1=-s(jJu|y8c$!;9%w|27fmNQcgFAJ@8LzwL{uZ40^pcw?6Je|8U0nHX=dA&-*oS3^ed&)1jENY*g8A8Sj*FmqBc%y=0oaE-R=uDs{WNIH{Hm6G^s9cl$<!C%06M*7Sx?aJnca>;+FWG3-2G)g1U?bJ}I3vWG`^gjHgeuBE1*wPg;KJQ{R#!^o_b~5S-|_uG=|yE~a?alMAdHaXGAwrxz_-*cqjh=1&@bP3{@tPBo}KP=BCdCsi%%MfE3@Z)Cew7uimYHiSQDJLPmz)*Z#4)Pnj+<)jfbol2x!-1CKnCENC<zl$H_sttOjP%5H%QZ>JY^vxi3jQkenpmI{zsg&lv|LE83Mm&{L9>_gr6?xWrQGK9t(h8bE;~V)+!XMOvYEX%|IVhPAFsjatT2MBRUZU=P7cJ}+Hz>P*BPzo6<~Qm=;X5(Ax3VI?=5MsT#zp;sT2M7Lxylm07z=$_vh?(^-dE5(shWqyAJk4NLD`7DWGScT<(|$&jh<#(&@|sYRL>jjlg2?ioz&y$i&~`DB99kQwLiX53CjK+b)D3LYETJs8Q*9;Q2$2FBzwy(KT!IlvL0yqd%V;BB-Z33v7Yk-6<aCXsXmZ<H~gS-Qa#CTO6Tnd+U$8G&SsC~s}XJr-D!FrqHO*HjGDjsjjFdMQL{CTzBxy2-Wwru-viv3Fv_}T;-GX8M{>~$njVAW_l=SaneRmZl&PKM-VcnDQICxxBfHi^8xt0meo@~iZQHg`9`BTG1LK3nNyRoWj9O6g-)XJqTNKKd_7yBk-4C=*nnB}%`UAC-X3((pnh{E>)4Ffef@;M0O3gMfJ}Cbp`D&}S(V^Um`>^|<WSbCN9ZG7TkK=a=DP-<1MA?H|uX%l=8NVAR*~w9pjV9%#Did^*t4NgC`1D2*gVN(W)gU`?YBH$8oFo~~^hsm8Ed5R+em5elf1_n4fge<ZO2l|k^783O?Td<SWf;wGRO5I3Cyk#pqb%zuMVYy7XGvE+Y56+)wo<(rj5ap~)Mli}O)fKSFhnJ&yU{1NN!X&fbs}m(cK?%Y`fBUlz1C>!nCZ<h6P4*BN7)e+2CXwpM`uXR)4k<n`MGmxz{q`%<rTl%IVgU&YtRgGqs6@UNz3FzmVnYDOI75r=ZU%*S@3=D)PlTDOPJK&X~yqf<mR|EDlw`L)E+2uE0JE9{Fbs$sz0gxq#P-~D4n!rKIgQ8<^v5|F&v~8J>)S$Uf>HQ$s54~1LaKlv^q)Nt=yb|9<OdR__Ti`c-5dpESf<pXrGjvFdLViAE<nzZ604fs6Ws!DZpr-G`%eElusJgzdvZ2ry2I|AGFQqOqL&-H=;+HY$hZ|?z!ff=)<jjqj6F{X+6+BX$1KQQ#coja!|2R=b5TWrgv&5CA(?$MoM{{WIkG)mW_%=-Ms1<<&)ggo?^Vy3ffLA%gQI^plZJID2W#uWi7^)rh<lRT-VFXTz8YR?l&PAm7p9%4^8EP@?TRik9U?wP}>i*9%y<hq8yaWtDX$uS`TV&68BCch~61%P<fzyQV*IBv`$L?wC<qgPj562;#<}*{ClTnUI~p_PzlOG>7*Vsg60FQpR^;79r*^ag}qbu7&mhNiK4RoX>lDAZ;w_<OBhMMQw=H)luzp3UfzgzYnOJ?il>nq+rf=o=kq}&QXys2{@f{@l+3Hyizv<1Sh-iN(nnA?pJy`c6cxK!I=j!aPs%?jnY2aEX+|q(1`W^mk;3rwoyG&rpcSe3P3Rv~gG$7GQ9g-zBr8FYgxJh$s?o4F;?31Y<s|bD=c&9XebU-L$@MIE@;VjW#%gDOJ|ms!EkUymZ{EJqc%c51TBP?z&F9A()sxBt<&*rT?mKbDU)IV=Z23hx-C{F7`_vB_CJ(URisTc`$AJ&357ZvW{m_1pk4d89p8HCPJW7<lw3C|2_LP&1l9P1j?lISB*c!mX-sttTo6Js$)2IaHgDNG-<ivTGe%}<<B5a%F%zX>W+8<QEQGK8m)J^XHpnOsbs<wJiSoNFHjK%{^C$1huIjEe3Z%OZNoPlrDf_nUJMO@ZUI%p(+BdsW2RD;?B^`A6Oa$l2os`2ziEmG-`+jN?~M&gZCM&%^lXH~z^JgL~K%4q*0wlzw>e?h#nZU#lm7FD~~O?_dlljZ}hpM>(!4>tFQG&cE7bw4PdRDy8#Pbv>ogW3c2NM!_Vf2t9Vlx<Y0*~grkYfy`){UkmeKWW-%W;BCvPY%65VjTZYSdo1YYDm5<UsO)oC)M{=3uK}Zhio*qrjz2RPK?Gz)x7`e=#R$l9t638ce?RV(L3=-PYUvJw9XP#ZQt~nd{<TJ)$)y&?a1EA@1au(=nGjT7?JWg^3Wlr*MTV!Z|$;rjT*++<}8Ldcghb`f@)BEpl%Y$orcLUqLm&fdyE@ZPZ?|3JJplAmv2S;UBz4cjp|8}-goNW)7J9dM`Dj$+wQic6sZ2Xv-ja$ykEal4Jt+&Z5}EAr1VMD*WG9Z%`c?5Gg6*Wf+rd#G2e;r*6g-U`sOe6j!ZqPX!__%9j$2pAWH8alpm-(P(5hz4uuxfgGSJb7(2p(c&{jr$;EA=MqHCIkM@(Qt<H>kJbfaTs(+&y`MzlVr0sFJ2E9?T8x4$>-4UyGIK#L~pRwwnvDUv)ckRVHtxuvvCn^tAZSI$j=AB&nFv_m;d8FiVc`Q&8*o#(B=!Qn*MlZeZR3E5BD*1tu6MfH9hLMl@VzMlK*~=sCJC&2F-8}k1p^dANa$P~i^?aNe{({C&nkSW@8q^-B|0H_*Uq5L_jG&QD8g@Ux4=NGkjdJ|%Md_q;P~1y!rxi5fcYbSuNgSc~3frj<lB6T6GCwYRr)<Y+@03nj-V(mkdZ6K{ux4&Fg1Ud#<<??#MZK*Q2eMxh(~H&v$)~g2F$`-*O}V_NeWUh7Op)UV=N;@y@QAQceW3D_@&l!ls@LHo6|c>iK8d3d-~EyNIQ274J9d4i`amUOyeLN=(T+y69+9tbZ^ZYd$MYBI>HJ3Pq;b+b!}>}47pVm8q-^W`>kCFpkR9U;3qRhR*JscO>Ot*+eD*L}cIt+;|3M?Dn}r|eksEO>%%|UJm?fZ6exw;RzR?KkLCvY}pm^H-+z+)QcWO41(Gsxe*41=S^P3E170dkzQP{ImilFUk_0gI3da_BS1R|P0X`D37s!sN?C31Ts-7@UjsymgF>Ph*e7StbToRpj>k3G^nX_}nClR`I&8-0vwP<)S^A1FmCZ?w$5PNn}&&8+W!(DWKgt}~?dol!f<e2RM9WJDV@=G*1H|3$+r&x%eNy^-5^m7aofke?J{%YLRDlx$4mnUW7`HlB&xU#Z5?4=O?Rf!YK4>7f#*bBvOWKBAd|BE1=@%pMeFj*~NYTK;Y~+IB10jpD3LiL*8z)P54zKjne^R`)x_dpuH)l*dWkR%J%(q;}H&M)eDAzay>e{*y+;h<e_h3U!8eDnU6YIZ<2kPRq0hv_>=PKdGJ6%nGh1Kil+4)D-F7K;+DO1NpqV?L;khM@_C}KG1le{y@#?rtjmu>C&h0Rwe3KWGMkn5-m-54?A_wq7syYl520?sRh-8XbE$pa?%P4Z51`_qWVB3C<nRK2JeoS_KWsI?=((gjQ&9FfuaPxL@L>K4)2s)JNHhgzqU{657bVIHqqj%>mEncX=^8;CR;rz2cgW|PZDJ(Yn5y#=yjPb6fGt*9gF~(xnNW<YC*WChULPzl=&trInDi(R?rL@K|QFQG#+SL>&^TQH!8X_N9|a|yMNSndQf{Hq{44KA{E}Eqi?-DU)~BO>OoN|-sJO6<)rnEqRcl+UMhUU%-+?K6XdcFT0t{t{G_h?gFdOp?`F_CiFxc#;`sAU+2e|Mr&_UAX@pwaEEVcyHyc0i)NLevCyc2gYME2)`@GW%nn69N+3j!AGT*4VzWGM|q-=M{eNgsPaybe4=IUk1&C8ejH`;b%ozXmqZ!T*7J8JV8m$L+kyAsSzR9*isszEKNpA@sxJFWQLi?$PIz#Fx1luzm>C4aX^%3cTDmlv_j-gb@r7Qj1=2kJpBs2o(%N%<S)2P!9}Phw4$deZz!b|;;EtsBMuQ<*2R^y`7Px00HFQt=(I8at4+`o3swKPmQ4>v*8)yPS1@QcEYzAh(3LQ!}fAJGqU;2eqL7lSbt6qUoi-(TeizlYH0yPQGhzVNX=PQM29sAJiVGpVWg!&^&2)-QQ@P<o8tHh^?eYyAl<T!8R!x4>W_^HbLXd8`T_CAE*UQFF{>qQN-C)HUgq{lG|24(+nC9)ZH@RM(w01AFT!6NwOOyrxMas2}w-E+Y84}nzla3?CCeEK}|OwW+**B2_>lMq<K<)ppY`z`$Z#&`SPB{ebUtJik2Ju?K{=@U3Hn3ggwd3zKng;58}OzBM9|E$ymgcscCOqLqR)pr*3n<QG1{oR8FF#an%g&hSTk`jnXP)m_}*!k=g^*Af!B6P&H`_PJShyHOjJB<F)QGV577OIoK$H%0ZKHT{3OF<q~o${ESJyh08Ff{-2@sK>L$e7T%wEBb2$-Z&ZTn1GR5dO!{q-t5H(P)n92o(C~VeH2p>`epi1|F<IMapA=seBOhh$XIdxalV&`vp4%f8FMY`;p|0}w`pYY51oe~f6>{@$^iDZ`_o5W(1+i`1XnGsEk+0nDw13jF)#jaieX8<_vaN>UnoKKXxFOR@`c5;RzGwvX_#IQmyQLbGZH<1X<m+~5#*9XgR`pupj~K_6?w|cZlsX<rIrs8F^?_PY4;m+>ljfcDPMqKMb|t8ugz|Aty%Fk{GwFAVQGLWn&)M}>Z=I!qwAM5y;7wqcV^o|tKVcSWoEI_MG|r!*5|ke(MckmdgO=wp*BM5d->BN`#Ch>fEMK-+$EZ3DpItToyi*V2y~p@o*!TLN^+5Ba6|{Z+d8ZnbgOZbOR8BtYu=Jwh^N*+n#rLRDe;lJ(yBud5$KzyuMdKpBKF7ryahz>I#ff7_i?K*lgNpa0{ECr1<r_r_Uc^y^<x9~bzEk@~E(=-8FDg-j7v%>^pTzHx(<d=EQG8X7Z7*su%DvM|R@?S&A2ed@8mENTIW}WP6JcI7TA+H;1o=$g`A(RhKBxwjpd6H(<~}Led}1_Ca{cKCMZPogo#mu*Qa-5$^`P;MlGo7KC)J>Q((?DX5#Exm4dZO*EQj&<P9vzFg!g5e5LFxBaif<;|2yRmY8uPyN&P3alZub-kCdITMpO*WUGLO`TEwU)wV-bEsLwQPz1?o9&z<8K_J%tpQRopn^}jd5H>4)`MtDkzRkWN+gq3v?;$m%`p^Y@ECowmCuaZt0KM8Guk|VTaouj6RE6DUf`6m@mrPK(ElD-qy#O)jT+SyVWCpB9gcaHBQj_-wiU_H>Z6|?%(cZ!tRyK3~?8vUE3@w0fJs`VsaI~(-}8sEt0<^K?^D9cGP(toFxf=W>JR9d`8YbOmG=`}XAaZ<He@g<+#`_F(327lrQHBdgOg33t+R8PvF21=l-3<DAx9JL;_f@V;Ep!Ps4!8!>gz$h}Xiv>5S9|SFxQS%sM1kDFp5o4c}{*q=o3F%=DF+%-epBGLqolq+5_!{*fyd`EkBb0d*r@n($&^*KXN%Mhv#Ax5Bf1@brcd93~pn4Kxlt}sYmid9wFKSVft$U5P=3k-JpyJ=C<p@hoHQo}V9USIl7;rVX`*cEX828{}C&LJ<!2!=fNDngBjW8C%%}|EvmD6~j_CWQdd{Q|HCCK?3;ddBeNO0lR;4Ue{N!LN+q<zx76O5~VQGOtnbUn~Ef-BQJIG&{(RN`r|@<|%tx;3#>As0}BfNfc)d?5-M;6*EDd1^*Eqf=Xoy|vC&E5o>YWDKqpNh73-9#TV(-$`0QzT5|A`AmYLG=ueHV)@@`exv@4)=7+koUv|ADl5L1-UQ!<Z}%cS9S7;@JPF?rdxM=L8|9TpszGSSlwoevgHTe+FgHTGqckI8nNcdrCZhg8<ALT$D+u*MnM3)$XnXl;`bKy+$|ii@8<mstNi}GmgxaOt@FIQ%N((nyK{IIlB%jgy@Oiv*F1Zm(HSz<cPvYz&;*8#dhP8a7VY4?|{s%Ri$3KXDr3N9arw7VG<s`}lBZ#@7^qngOlpbr8&e=jVgT_IF>xll1@_&#@q*pz+8#OP>JE5dp0lw2XX`M79w>N4g-*nD|!`Drm3GbAHd`{$Q=}yJgO`OM#Q06*MnnCM<_DSOiqsHJb2r;N*xDnox8VH5eh!Lft9z##Z14a2(lw~LXTB4Xc*}`_Tzg>fx_W;h5oDWj+IU>buk?J`g4E8;&G6!SlkdqWvK8atQzhi4tSdXywjhf3u?^NP<PZZ^Qr|g8;$7s4_l|~SxD7GT({e4h<pd6IG(fU(2<%UO^p!Gl~-}TiG8bSS}eo~XH_(^<PztK3UJWzh16sf#Xi{HHw)2lzJL|I;xPvRRTr!s<~4oVG*xbIX>N?y`SJaJkNG=rixQa_2(VDsEk@o$v!HyRH#Bkp>jeNwWgkba%k1I?4RNv3SEcj_lmCT~F{p1vsG$Wu<AwDwP0p304e=ewdT)ClnDTvk_*oK$~z^0wi`vr+W-wZga8i+E};zs~BVpH$=Q-;3J+ALaiH)lbTPiRm-V_?_Ndr!3>_r6|SO+8rlvcbv=JacVb6G2*1B!s2xAa345E<$-d<P+9)*k3WC=@BjQS|LtG@_D_HRd*MADn9~Yx3c;LKc&8FpSqj72#lx0|WrR(xfS_F(%MOGMdiuVyA9U({jr{iL0=mq`Bc12Ue+CazU1Qp)cK;IYM-tGJ|Mfw**u}`9kZVX9yix#p@x;$HJyTJDnQ`!zCxDgbD%zq?_N%;W+JPg3a)G(BUh=-3FR;TSi>Gj|HmHz^knPZQXhOfazP`bgh0X${KTAi3+7)8Hs+G>wVV1m!Uyt1BxI(UZbjgMJ^&2ZQE^@<?V&bM}6n6HaTiyf{kaS`C^edldvwNmz$NlE~&C+ez^ZIrh^*FDn7IHm;24do_a4fXvD)tEXiKF>XzcidbW)?^X^3KE!)>cAYf;0SLBpsGncJt%ynx4`9;+Y;-%ZPA{q`$79@vFfgf!Vc0J+3rjSbv2fx8D5{B&Me@zbXqW8M|mn7wsUA5myGub+bxO2WfO`q01eTJ0IQQc6GaHAl>`ZKu#{zMm!zvSndi#ij!>;0_UXDb*Qc;59C3tp4f0O!pBE>X5sIyH=Vp%Lov|kF|18?BMhgLj`1-iPF^g4`k!>5uQ23+0eaz0CWiC{wef^-wxAlC5Y83`u8E<4L7BuDlh*_=Ju5xlgjaggXj=qvZ}T_>DGZ>ujHj<}v1#0hW&NhJ6D;O8-3p1anbd9?a$`}=W=eBh-o1V&<RN3?5rnujEfhs6a_!aPY4tL*eD)sy_{abKe>79wm;"
_CONFINI = {k: [np.c_[np.array(l[::2]) / 100, merc(np.array(l[1::2]) / 100)] for l in v]
            for k, v in json.loads(zlib.decompress(base64.b85decode(CONFINI_B85))).items()}


def liscia(z, giri):
    for _ in range(giri):
        q = np.pad(z, 1, mode="edge")
        z = (q[:-2, 1:-1] + q[2:, 1:-1] + q[1:-1, :-2] + q[1:-1, 2:] + 4 * q[1:-1, 1:-1]) / 8
    return z


def campo_layer(layer, c):
    if layer == "temperatura":
        return c["t"] - 273.15
    if layer == "vento":
        return np.hypot(c["u"], c["v"]) * 3.6
    if layer == "pressione":
        return c["p"] / 100
    return c[layer]  # pioggia in mm; neve: 1 mm d'acqua = circa 1 cm di neve fresca (rapporto 10:1)


def ingrandisci(z, g, bx, by):
    """Bilineare dalla griglia di lavoro ai pixel dell'immagine."""
    fj, fi = (bx - g.x[0]) / g.passo, (by - g.y[0]) / g.passo
    j, i = fj.astype("i4"), fi.astype("i4")
    b, a = (fj - j).astype("f4"), (fi - i).astype("f4")[:, None]
    z = z.astype("f4")
    r = z[:, j] * (1 - b) + z[:, j + 1] * b
    return r[i] * (1 - a) + r[i + 1] * a


def libera_memoria():
    """Restituisce subito al sistema la memoria usata per una mappa (serve su macchine condivise)."""
    gc.collect()
    if sys.platform.startswith("linux"):
        try:
            ctypes.CDLL("libc.so.6").malloc_trim(0)
        except (OSError, AttributeError):
            pass


LARG, TESTA, PIEDE = 1000, 118, 112
Y0, Y1 = merc(SUD), merc(NORD)
ALT_MAPPA = round(LARG * (Y1 - Y0) / (EST - OVEST))
PX = OVEST + (np.arange(LARG) + .5) * (EST - OVEST) / LARG
PY = Y0 + (np.arange(ALT_MAPPA) + .5) * (Y1 - Y0) / ALT_MAPPA


def disegna(modello, layer, run, ora, c, dove):
    g = GRIGLIE[modello]
    z = campo_layer(layer, c)
    gx, gy = g.x, g.y
    tipo = layer.split("-")[0]
    if tipo in ("pressione", "temperatura"):  # le linee si calcolano su una griglia di 0,05 gradi
        n = round(0.05 / g.passo)
        gx, gy, zl = gx[::n], gy[::n], liscia(z[::n, ::n], 30 if tipo == "pressione" else 3)
    livelli, colori = SCALE[tipo]
    titolo, unita = TITOLI[layer]
    alt = ALT_MAPPA + TESTA + PIEDE
    if tipo == "pressione":
        g2 = Griglia.__new__(Griglia)
        g2.x, g2.y, g2.passo = gx, gy, 0.05
        pixel = ingrandisci(zl, g2, PX, PY)
    else:
        pixel = ingrandisci(z, g, PX, PY)
    tinte = np.array([[int(round(255 * v)) for v in matplotlib.colors.to_rgb(k)] for k in colori], "u1")
    sfondo = tinte[np.digitize(pixel, livelli)]
    fig = Figure(figsize=(LARG / 100, alt / 100), dpi=100, facecolor="none")
    FigureCanvasAgg(fig)
    try:
        ax = fig.add_axes([0, PIEDE / alt, 1, ALT_MAPPA / alt])
        ax.set(xlim=(OVEST, EST), ylim=(Y0, Y1))
        ax.set_axis_off()
        for nome, col, sp in (("regioni", "#33415599", .7), ("laghi", "#334155", .7), ("nazioni", "#0f172a", 1.3),
                              ("costa", "#0f172a", 1.4)):
            ax.add_collection(LineCollection(_CONFINI[nome], colors=col, linewidths=sp, zorder=3))
        alone = [withStroke(linewidth=4, foreground="white")]
        if tipo == "temperatura" and zl.min() < 0 < zl.max():
            ax.contour(gx, gy, zl, levels=[0], colors="#1e3a8a", linewidths=1.6, zorder=3)
        if tipo == "pressione":
            cs = ax.contour(gx, gy, zl, levels=np.arange(900, 1080, 2), colors="#0f172a", linewidths=1.3, zorder=4)
            for t in ax.clabel(cs, levels=[l for l in cs.levels if l % 4 == 0], fontsize=15, fmt="%d"):
                t.set_path_effects(alone)
        if tipo == "vento":
            s = round(0.7 / g.passo)
            q = (slice(s // 2, None, s), slice(s // 2, None, s))
            u, v, f = c["u"][q] * 3.6, c["v"][q] * 3.6, z[q]
            ok = f > 5
            yy = np.broadcast_to(gy[q[0], None], f.shape)
            ax.quiver(g.lon[q][ok], yy[ok], u[ok] / f[ok], v[ok] / f[ok], color="#0f172a", scale=30, width=.0028,
                      headwidth=4.5, pivot="mid", zorder=4, path_effects=[withStroke(linewidth=2, foreground="#ffffffaa")])
        if tipo in ("temperatura", "precipitazioni", "neve"):
            for _, lo, la in CITTA:
                y = merc(la)
                val = float(z[np.abs(g.y - y).argmin(), np.abs(g.x - lo).argmin()])
                if tipo != "temperatura" and val < 1:
                    continue
                ax.plot(lo, y, "o", ms=5, mfc="#0f172a", mec="white", mew=1, zorder=5)
                ax.annotate(str(int(round(val))), (lo, y), xytext=(0, 5), textcoords="offset points", ha="center",
                            va="bottom", fontsize=17, fontweight="bold", color="#0f172a", path_effects=alone, zorder=6)
        # intestazione
        t = fig.add_axes([0, 1 - TESTA / alt, 1, TESTA / alt], facecolor="#0a2540")
        t.set(xticks=[], yticks=[], xlim=(0, 1), ylim=(0, 1))
        t.spines[:].set_visible(False)
        info = MODELLI[modello]
        valida = run + timedelta(hours=ora)
        t.text(.022, .69, titolo, color="white", fontsize=24, fontweight="bold", va="center")
        t.text(.978, .69, info["titolo"], color="white", fontsize=24, fontweight="bold", va="center", ha="right")
        # temperatura, vento e pressione sono istantanei; pioggia e neve sommano le ore precedenti
        pre = "fino a " if tipo in ("precipitazioni", "neve") else ""
        t.text(.022, .27, pre + testo_data(valida), color="#fbbf77", fontsize=19, va="center")
        t.text(.978, .27, f"run {testo_run(run)}  +{ora}h", color="#cbd5e1", fontsize=16, va="center", ha="right")
        # legenda
        cax = fig.add_axes([.03, 72 / alt, .94, 24 / alt])
        mappa = ScalarMappable(BoundaryNorm(livelli, len(colori), extend="both"), ListedColormap(colori))
        cb = fig.colorbar(mappa, cax=cax, orientation="horizontal", spacing="uniform", extendfrac=.03)
        passo = {"temperatura": 5, "pressione": 2}.get(tipo, 1)
        cb.set_ticks(livelli[::passo])
        cb.set_ticklabels([str(l) for l in livelli[::passo]])
        cb.ax.tick_params(labelsize=17, length=0, pad=4, colors="#1e293b")
        cb.minorticks_off()
        cb.outline.set_visible(False)
        fig.text(.03, 13 / alt, unita, fontsize=16, fontweight="bold", color="#1e293b")
        fig.text(.97, 13 / alt, info["fonte"] + "  ·  eosmeteo.it", fontsize=13, color="#64748b", ha="right")
        fig.canvas.draw()
        # linee, testi e legenda si sovrappongono qui ai colori: farlo in matplotlib costa 130 MB di memoria in piu'
        sopra = Image.fromarray(np.asarray(fig.canvas.buffer_rgba()))
        img = Image.new("RGB", sopra.size, "white")
        img.paste(Image.fromarray(sfondo[::-1]), (0, TESTA))
        img.paste(sopra, (0, 0), sopra)
    finally:
        fig.clear()
    img.save(dove, "WEBP", quality=80, method=4)
    del fig, img, sopra, pixel, sfondo
    libera_memoria()


# ------------------------------------------------------------------ stato e anteprima
def leggi_json(p):
    try:
        return json.loads(Path(p).read_text("utf-8"))
    except Exception:
        return {}


def scrivi_json(p, d):
    tmp = Path(str(p) + ".tmp")
    tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), "utf-8")
    os.replace(tmp, p)


def descrizione_run(run):
    return {"run": f"{run:%Y-%m-%dT%H:00:00Z}", "testo": testo_run(run),
            "generato": f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}",
            "scadenze": {f"{run + timedelta(hours=o):%Y-%m-%dT%H:00:00Z}": o for o in SCADENZE}}


def nomi_mappe():
    return [f"{l}-{o:03d}.webp" for o in SCADENZE for l in layer_di(o)]


def genera(modello, run):
    log.info("%s: scarico il run %s", MODELLI[modello]["titolo"], testo_run(run))
    inizio = time.time()
    cart, lavoro = USCITA / modello / "attuali", USCITA / modello / "in-corso"
    shutil.rmtree(lavoro, ignore_errors=True)
    lavoro.mkdir(parents=True)
    ultime = []  # le ultime quattro somme di 6 ore, per ricavare le 24 ore
    for ora, c in SCARICA[modello][1](run):  # una scadenza alla volta: la memoria resta bassa
        verifica_valori(ora, c)
        ultime = (ultime + [(c["tp"], c["neve"])])[-4:]
        c["precipitazioni-6h"], c["neve-6h"] = ultime[-1]
        if ora >= 24:
            c["precipitazioni-24h"], c["neve-24h"] = (sum(x[i] for x in ultime) for i in (0, 1))
        for layer in layer_di(ora):
            disegna(modello, layer, run, ora, c, lavoro / f"{layer}-{ora:03d}.webp")
    mancano = [n for n in nomi_mappe() if not (lavoro / n).exists()]
    if mancano:
        raise RuntimeError(f"mancano {len(mancano)} mappe")
    shutil.rmtree(cart, ignore_errors=True)  # sostituzione solo quando sono pronte tutte
    os.replace(lavoro, cart)
    stato = leggi_json(USCITA / INDICE)
    stato.setdefault("modelli", {})[modello] = descrizione_run(run)
    scrivi_json(USCITA / INDICE, stato)
    log.info("%s: %d mappe pronte in %.0f secondi", MODELLI[modello]["titolo"], len(nomi_mappe()), time.time() - inizio)


def anteprima():
    st = leggi_json(USCITA / INDICE).get("modelli", {})
    h = ["<!doctype html><meta charset=utf-8><title>Anteprima mappe EosMeteo</title><style>body{font:16px sans-serif;"
         "margin:20px;background:#f8fafc}div{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}img{width:100%}</style>"]
    for m, d in st.items():
        h.append(f"<h2>{MODELLI[m]['titolo']} - run {d['testo']}</h2><div>")
        h += [f"<img loading=lazy src='mappe-dati/{m}/attuali/{l}-{o:03d}.webp' alt='{l} +{o}h'>"
              for l in LAYER_SEMPRE + LAYER_24 for o in SCADENZE if l in layer_di(o)]
        h.append("</div>")
    p = QUI / "anteprima.html"
    p.write_text("\n".join(h), "utf-8")
    return p


# ------------------------------------------------------------------ SFTP
INI = """; Impostazioni EosMeteo mappe. Compila server, utente e password, poi salva.
; Con la password vuota lo script crea le mappe solo su questo computer, senza pubblicare.
; NON condividere questo file: contiene la password.
[sftp]
server =
porta = 22
utente =
password =
; automatica = lo script capisce da solo se l'utente e' limitato alla cartella delle mappe.
; Altrimenti scrivi il percorso, per esempio: /mappe-dati
cartella = automatica

[sito]
indirizzo_mappe = https://eosmeteo.it/wp-content/mappe-dati

[avvio]
; no = resta aperto e controlla ogni 10 minuti (doppio clic)
; si = un solo giro e poi si chiude (per chi usa un pianificatore esterno, ogni 15-30 minuti)
una_volta = no
"""


def impostazioni():
    if not FILE_INI.exists():
        FILE_INI.write_text(INI, "utf-8")
        try:
            os.chmod(FILE_INI, 0o600)
        except OSError:
            pass
    c = configparser.ConfigParser(interpolation=None)
    c.read_string(INI)
    c.read(FILE_INI, "utf-8-sig")
    # chi ha scritto il file a mano puo' aver messo una voce nella sezione sbagliata: vale lo stesso
    giuste = {"una_volta": "avvio", "indirizzo_mappe": "sito",
              **dict.fromkeys(("server", "porta", "utente", "password", "cartella"), "sftp")}
    for sez in c.sections():
        for k in list(c[sez]):
            if k in giuste and giuste[k] != sez:
                c[giuste[k]][k] = c[sez][k]
    # le variabili d'ambiente, se presenti, vincono sul file (utile su un server)
    for k in ("server", "porta", "utente", "password", "cartella"):
        v = os.environ.get("EOSMETEO_SFTP_" + k.upper())
        if v:
            c["sftp"][k] = v
    return c


class Sito:
    def __init__(self, cfg):
        s = cfg["sftp"]
        self.t = paramiko.SSHClient()
        self.noti = QUI / "server_noti.txt"
        if self.noti.exists():
            self.t.load_host_keys(str(self.noti))
        if os.environ.get("GITHUB_ACTIONS"):
            # macchina sempre nuova: accettare una chiave mai vista esporrebbe la password, quindi deve gia' essere nota
            self.t.set_missing_host_key_policy(paramiko.RejectPolicy())
        else:
            # la chiave del server si memorizza al primo collegamento; se poi cambia, il collegamento viene rifiutato
            self.t.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        for n in range(3):
            try:
                self.t.connect(s["server"].strip(), int(s["porta"]), s["utente"].strip(), s["password"], timeout=30,
                               banner_timeout=60, auth_timeout=60, allow_agent=False, look_for_keys=False)
                break
            except (paramiko.AuthenticationException, paramiko.BadHostKeyException):
                raise
            except (paramiko.SSHException, OSError, EOFError):
                if n == 2:
                    raise
                time.sleep(15 * (n + 1))
        self.t.save_host_keys(str(self.noti))
        self.f = self.t.open_sftp()
        self.f.get_channel().settimeout(120)  # senza limite, una connessione caduta bloccherebbe tutto
        self.base = self.trova_cartella(s["cartella"].strip())

    def trova_cartella(self, scelta):
        if scelta.lower() != "automatica":
            self.crea(scelta)
            return scelta.rstrip("/") or "/"
        dentro = {n for n in self.f.listdir(".") if not n.startswith(".")}
        if dentro & {"wp-config.php", "wp-content", "mappe-dati"}:
            self.crea("mappe-dati")
            return "mappe-dati"
        if "mappe.json" in dentro or not dentro - {*MODELLI, "citta", INDICE + ".tmp", "aggiornamento.json", "aggiornamento.json.tmp"}:
            return "."
        raise RuntimeError("non riconosco la cartella del sito: scrivi il percorso in impostazioni.ini alla voce "
                           "'cartella' (contenuto trovato: " + ", ".join(sorted(dentro)[:8]) + ")")

    def crea(self, p):
        try:
            self.f.stat(p)
        except FileNotFoundError:
            self.f.mkdir(p)

    def leggi(self):
        try:
            with self.f.open(self.base + "/" + INDICE) as h:
                return json.loads(h.read().decode("utf-8"))
        except FileNotFoundError:
            return {}
        except ValueError:
            return {}

    def carica(self, locale, remoto):
        """Per l'indice: scrive a parte e poi scambia, cosi' la pagina non legge mai un file a meta'."""
        r = f"{self.base}/{remoto}"
        self.f.put(str(locale), r + ".tmp")  # put controlla anche la dimensione finale
        try:
            self.f.posix_rename(r + ".tmp", r)
        except OSError:
            try:
                self.f.remove(r)
            except FileNotFoundError:
                pass
            self.f.rename(r + ".tmp", r)

    def chiudi(self):
        self.t.close()


def pubblica(cfg, prova=False):
    """Carica solo i modelli piu' recenti di quelli gia' online.

    Ogni modello ha sul sito due cartelle, "a" e "b": si riempie quella che la pagina non sta usando e solo alla
    fine l'indice passa alla nuova. Chi guarda il sito non vede mai mappe di run diversi mescolate.
    """
    qui = leggi_json(USCITA / INDICE).get("modelli", {})
    sito = Sito(cfg)  # si collega anche se non c'e' nulla da pubblicare: cosi' ogni giro prova utente, password e cartella
    fatti = []
    try:
        online = sito.leggi()
        if prova:
            log.info("Collegamento al sito: OK")
        mod = online.setdefault("modelli", {})
        for m, d in qui.items():
            if d["run"] <= mod.get(m, {}).get("run", ""):
                continue
            cart = "b" if mod.get(m, {}).get("cartella") == "a" else "a"
            sito.crea(f"{sito.base}/{m}")
            sito.crea(f"{sito.base}/{m}/{cart}")
            for nome in nomi_mappe():
                sito.f.put(str(USCITA / m / "attuali" / nome), f"{sito.base}/{m}/{cart}/{nome}")
            mod[m] = {**d, "cartella": cart}
            online["aggiornato"] = f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}"
            tmp = QUI / "indice-online.json"
            scrivi_json(tmp, online)
            sito.carica(tmp, INDICE)
            tmp.unlink()
            fatti.append(m)
            log.info("%s: run %s PUBBLICATO sul sito", MODELLI[m]["titolo"], d["testo"])
    finally:
        sito.chiudi()
    if fatti:
        controlla_online(cfg, fatti)
    return bool(fatti)


def controlla_online(cfg, fatti):
    url = cfg["sito"]["indirizzo_mappe"].rstrip("/")
    qui = leggi_json(USCITA / INDICE)["modelli"]
    try:
        d = sessione.get(f"{url}/{INDICE}", params={"t": int(time.time())}, timeout=30)
        d.raise_for_status()
        if all(d.json()["modelli"][m]["run"] == qui[m]["run"] for m in fatti):
            log.info("Verifica: le mappe nuove sono visibili su %s", url)
            return
        log.warning("Verifica: il sito mostra ancora un run vecchio (possibile cache), ricontrolla tra poco")
    except Exception as e:
        log.warning("ATTENZIONE: file caricati ma non visibili su %s (%s). Controlla la voce 'cartella'.", url, str(e)[:120])


# ------------------------------------------------------------------ ciclo
def gia_online(cfg):
    """I run gia' sul sito. Su una macchina nuova o temporanea evita di rifare mappe gia' pubblicate."""
    if not (cfg["sftp"]["server"].strip() and cfg["sftp"]["password"]):
        return {}
    try:
        r = sessione.get(cfg["sito"]["indirizzo_mappe"].strip().rstrip("/") + "/" + INDICE,
                         params={"t": int(time.time())}, timeout=30)
        r.raise_for_status()
        return {m: d["run"] for m, d in r.json()["modelli"].items()}
    except Exception as e:
        log.info("Indice del sito non leggibile (%s): procedo con i dati locali.", str(e)[:80])
        return {}


def run_recente(modello, online=""):
    """Il run piu' nuovo completo sul server, senza scendere sotto quello gia' elaborato."""
    ora = datetime.now(timezone.utc)
    r = ora.replace(hour=ora.hour // 6 * 6, minute=0, second=0, microsecond=0)
    fatto = leggi_json(USCITA / INDICE).get("modelli", {}).get(modello, {}).get("run", "")
    fatto = max(fatto, online)
    for _ in range(4):
        if f"{r:%Y-%m-%dT%H:00:00Z}" <= fatto:
            return None
        if SCARICA[modello][0](r):
            return r
        r -= timedelta(hours=6)
    if not fatto or ora - datetime.fromisoformat(fatto.replace("Z", "+00:00")) > timedelta(hours=18):
        log.warning("%s: nessun run disponibile, la fonte sembra ferma. Riprovo.", MODELLI[modello]["titolo"])
    return None


def giro(cfg):
    novita = False
    online = gia_online(cfg)
    for m in MODELLI:
        try:
            r = run_recente(m, online.get(m, ""))
            if r:
                genera(m, r)
                novita = True
        except DatiNonPronti as e:
            log.info("%s: run non ancora completo, riprovo (%s)", MODELLI[m]["titolo"], str(e)[-100:])
        except Exception as e:
            log.error("%s: %s. Restano valide le ultime mappe, riprovo.", MODELLI[m]["titolo"], e)
        else:
            if r:
                anteprima()
                invia(cfg)  # subito, senza aspettare gli altri modelli
    invia(cfg, prova=True)  # recupera eventuali caricamenti non riusciti prima e verifica il collegamento
    if novita and not cfg["sftp"]["password"]:
        log.info("SFTP non configurato: mappe create solo qui. Compila impostazioni.ini per pubblicare.")
    return novita


def invia(cfg, prova=False):
    if cfg["sftp"]["server"].strip() and cfg["sftp"]["password"]:
        try:
            pubblica(cfg, prova)
        except paramiko.AuthenticationException:
            log.error("SFTP: utente o password rifiutati. %s", "Aggiorna i Secrets EOSMETEO_SFTP_UTENTE e _PASSWORD su GitHub."
                      if os.environ.get("GITHUB_ACTIONS") else "Correggi impostazioni.ini (non serve riavviare).")
        except paramiko.BadHostKeyException:
            log.error("SFTP: l'identita' del server e' cambiata, non carico nulla. Se IONOS ha spostato il sito, "
                      "cancella server_noti.txt.")
        except Exception as e:
            log.error("SFTP: caricamento non riuscito (%s). Riprovo.", e)


def file_nuovo(firma):
    """Se lo script e' stato sostituito con una versione valida, riparte da solo."""
    try:
        if os.path.getmtime(__file__) == firma:
            return
        compile(Path(__file__).read_text("utf-8"), __file__, "exec")
    except Exception:
        return
    log.info("Trovata una nuova versione dello script: riparto.")
    logging.shutdown()
    sys.exit(subprocess.call([sys.executable, os.path.abspath(__file__)]))


def main():
    f = logging.Formatter("%(asctime)s  %(levelname)-7s  %(message)s", "%d/%m/%Y %H:%M")
    for h in (logging.StreamHandler(sys.stdout),
              logging.handlers.RotatingFileHandler(QUI / "eosmeteo.log", maxBytes=500_000, backupCount=3, encoding="utf-8")):
        h.setFormatter(f)
        log.addHandler(h)
    log.addHandler(conta)
    log.setLevel(logging.INFO)
    USCITA.mkdir(exist_ok=True)
    firma = os.path.getmtime(__file__)
    primo = not (USCITA / INDICE).exists()
    cfg = impostazioni()
    if cfg["avvio"]["una_volta"].strip().lower() in ("si", "sì", "yes", "true", "1"):
        def basta():
            log.error("Giro interrotto dopo %d minuti: riprendera' al prossimo avvio.", MINUTI_GIRO)
            logging.shutdown()
            os._exit(1)

        limite = threading.Timer(MINUTI_GIRO * 60, basta)
        limite.daemon = True
        limite.start()
        log.info("Giro iniziato")  # anche senza novita': nel log si vede se il pianificatore e' vivo
        giro(cfg)
        log.info("Giro finito")
        if conta.errori:
            logging.shutdown()
            os._exit(1)  # il pianificatore vede il giro come non riuscito e puo' avvisare
        return
    log.info("EosMeteo mappe avviato. Lascia aperta questa finestra (chiudila per fermare).")
    while True:
        try:
            cfg = impostazioni()
            if giro(cfg) and primo and not cfg["sftp"]["password"]:
                webbrowser.open((QUI / "anteprima.html").as_uri())
            primo = False
        except Exception as e:
            log.error("Errore inatteso: %s. Riprovo al prossimo giro.", e)
        fine = time.time() + MINUTI_CONTROLLO * 60
        while time.time() < fine:
            time.sleep(5)
            file_nuovo(firma)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
