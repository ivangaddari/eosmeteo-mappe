# -*- coding: utf-8 -*-
"""
EosMeteo - "Il tuo giorno": dati per dire se si puo' gia' decidere, non solo che tempo fara'.
Versione 1.1 - prepara anche dove.json, un solo file con tutte le localita' per la pagina "Dove vado?"

Raccoglie ogni run (00 e 12) di ECMWF e GFS fino a 15 giorni e quelli di ICON-2I fino a 3, citta' per citta', e li
conserva: la pagina confronta i modelli fra loro e mostra com'e' cambiata la previsione di un giorno.
ICON-2I non viene riscaricato: si prende dall'archivio scritto da eosmeteo_citta.py.
Usa le funzioni di eosmeteo_mappe.py ed eosmeteo_citta.py, che devono stare accanto.
USO: doppio clic, oppure dal pianificatore di GitHub. Impostazioni in impostazioni.ini, come per le mappe.
"""
import gzip, json, logging, logging.handlers, os, re, shutil, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import eosmeteo_citta as C
import eosmeteo_mappe as E
from eosmeteo_mappe import DatiNonPronti, ec, log, np, paramiko

QUI = E.QUI
LOCALE = QUI / "giorno-dati"
ARCHIVIO = f"{C.CARTELLA}/archivio"
CARTELLA = f"{C.CARTELLA}/giorno"
STORIA = "storia.json.gz"
UTC = timezone.utc
GIORNI_STORIA = 16
NOMI = {"I": "ICON-2I", "E": "ECMWF", "G": "GFS"}
SLUG = [c["slug"] for c in C.CITTA]
# una fascia: [ore dal run, durata in ore, temperatura, pioggia mm, vento km/h, raffica km/h, neve mm, temporale]


def chiave(run):
    return f"{run:%Y%m%d%H}"


def istante(r):
    return datetime.strptime(r, "%Y%m%d%H").replace(tzinfo=UTC)


def impacchetta(fasce):
    """[(ora, durata, {campo: valori per citta'})] -> {slug: lista di fasce}"""
    out = {s: [] for s in SLUG}
    for ora, durata, d in fasce:
        for i, s in enumerate(SLUG):
            g = lambda k: float(d[k][i])
            neve = g("s") if g("t") <= 2.5 else 0.0
            vento = round(g("w") * 3.6)
            out[s].append([ora, durata, round(g("t"), 1), round(g("p"), 1), vento, max(vento, round(g("g") * 3.6)),
                           round(neve, 1), 0])
    return out


def fascia(a, b, correzione, raffica):
    """Unisce due scadenze consecutive: pioggia per differenza, il resto come media."""
    return {"t": (a["t"] + b["t"]) / 2 + correzione,
            "p": C.controlla("pioggia", b["p"] - a["p"], -2, 600).clip(0), "s": (b["s"] - a["s"]).clip(0),
            "w": (np.hypot(a["u"], a["v"]) + np.hypot(b["u"], b["v"])) / 2,
            "g": C.controlla("raffiche", raffica, -1, 90)}


# ------------------------------------------------------------------ ECMWF
EC_ORE = list(range(6, 145, 3)) + list(range(150, 361, 6))
EC_CAMPI = ("2t", "tp", "sf", "10u", "10v", "10fg")


def ec_pronto(run):
    try:
        C.ec_indice(run, EC_ORE[-1], EC_CAMPI)
        return True
    except C.CampoMancante:
        raise
    except (DatiNonPronti, RuntimeError, ValueError):
        return False


def ec_run(run):
    primo = C.ec_file(run, EC_ORE[0], EC_CAMPI + C.EC_FISSI)
    lat, lon = C.coordinate(primo["sp"])
    sp, msl, t0 = (C.leggi(primo[k], run, EC_ORE[0]) for k in ("sp", "msl", "2t"))
    C.controlla("pressione", sp, 45000, 110000)
    quota = t0 / C.GRADI_PER_METRO * ((msl / sp) ** 0.190263 - 1)
    punti, q = C.scegli_punti(lat, lon, quota, C.leggi(primo["lsm"], run))
    correzione = (q - C.QUOTA) * C.GRADI_PER_METRO
    peso = np.cos(np.radians(lat)).astype("f4")
    del lat, lon, sp, msl, t0, quota

    def scadenza(ora, blob):
        d = {k: C.leggi(blob[k], run, ora) for k in EC_CAMPI}
        mm = E.in_millimetri(d["tp"], d["sf"], peso, ora)
        d = {k: v[punti] for k, v in d.items()}
        return {"t": C.controlla("temperatura", d["2t"] - 273.15, -45, 50), "p": d["tp"] * mm, "s": d["sf"] * mm,
                "u": d["10u"], "v": d["10v"], "g": d["10fg"]}

    fasce, attese = [], {}
    with ThreadPoolExecutor(3) as fili:  # nei fili solo lo scaricamento, la decodifica resta qui
        a = scadenza(EC_ORE[0], primo)
        for n in range(1, len(EC_ORE)):
            for h in EC_ORE[n:n + 3]:
                if h not in attese:
                    attese[h] = fili.submit(C.ec_file, run, h, EC_CAMPI)
            prima, ora = EC_ORE[n - 1], EC_ORE[n]
            b = scadenza(ora, attese.pop(ora).result())
            fasce.append((prima, ora - prima, fascia(a, b, correzione, np.maximum(a["g"], b["g"]) if ora <= 90 else b["g"])))
            a = b
    return impacchetta(fasce)


# ------------------------------------------------------------------ GFS
GFS_ORE = list(range(6, 241, 3)) + list(range(246, 361, 6))
GFS_CAMPI = {(0, 0, 0, 103, 2): "t", (0, 2, 2, 103, 10): "u", (0, 2, 3, 103, 10): "v", (0, 2, 22, 1, 0): "g",
             (0, 1, 8, 1, 0): "p", (0, 1, 195, 1, 0): "neve", (0, 3, 5, 1, 0): "quota", (2, 0, 0, 1, 0): "terra"}
GFS_IDX = (":TMP:2 m above ground:", ":UGRD:10 m above ground:", ":VGRD:10 m above ground:", ":GUST:surface:",
           ":APCP:surface:", ":CSNOW:surface:", ":HGT:surface:", ":LAND:surface:")


def gfs_pronto(run):
    base = f"gfs.{run:%Y%m%d}/{run:%H}/atmos/gfs.t{run:%H}z.pgrb2.0p25.f{GFS_ORE[-1]:03d}.idx"
    return any(E.esiste(u + "/" + base) for u in
               ("https://nomads.ncep.noaa.gov/pub/data/nccf/com/gfs/prod", E.AWS))


def gfs_byte(run, ora, primo):
    nome = f"gfs.t{run:%H}z.pgrb2.0p25.f{ora:03d}"
    p = {"dir": f"/gfs.{run:%Y%m%d}/{run:%H}/atmos", "file": nome, "subregion": "",
         "toplat": 48.5, "bottomlat": 34.5, "leftlon": 4, "rightlon": 21}
    for x in ("var_TMP", "var_UGRD", "var_VGRD", "var_GUST", "var_APCP", "var_CSNOW", "lev_surface",
              "lev_2_m_above_ground", "lev_10_m_above_ground") + (("var_HGT", "var_LAND") if primo else ()):
        p[x] = "on"
    try:
        time.sleep(1)  # cortesia verso il server NOAA
        return E.controlla_grib(E.scarica(E.NOMADS, params=p, tentativi=2), "NOMADS")
    except Exception as e:
        log.info("GFS +%dh: NOMADS non disponibile (%s), provo la copia su AWS", ora, str(e)[:90])
    url = f"{E.AWS}/gfs.{run:%Y%m%d}/{run:%H}/atmos/{nome}"
    righe = [r for r in E.scarica(url + ".idx").decode().splitlines() if r]
    inizio, pezzi = [int(r.split(":")[1]) for r in righe], []
    for n, r in enumerate(righe):
        if any(c in r for c in (GFS_IDX if primo else GFS_IDX[:-2])):
            fine = inizio[n + 1] - 1 if n + 1 < len(righe) else ""
            pezzi.append(E.controlla_grib(E.scarica(url, headers={"Range": f"bytes={inizio[n]}-{fine}"}), "AWS"))
    return b"".join(pezzi)


def gfs_run(run):
    punti, griglie, correzione, totale, fasce, a, prima = {}, {}, None, {}, [], None, None
    for ora in GFS_ORE:
        primo, campi, somme = a is None, {}, {}
        for h in E.messaggi(gfs_byte(run, ora, primo)):
            g = lambda k: ec.codes_get_long(h, k)
            sup = g("typeOfFirstFixedSurface")
            nome = GFS_CAMPI.get((g("discipline"), g("parameterCategory"), g("parameterNumber"), sup,
                                  g("level") if sup == 103 else 0))
            if not nome or g("endStep") != ora:
                continue
            E.controlla_run(h, run)
            v = E.valori(h)
            if nome == "p":
                somme[g("startStep")] = v
                continue
            if nome == "neve" and nome in campi and ec.codes_get_string(h, "stepType") == "instant":
                continue  # fra istantanea e media si preferisce la media
            campi[nome] = v
            if v.size not in griglie:
                griglie[v.size] = ec.codes_get_array(h, "latitudes"), (ec.codes_get_array(h, "longitudes") + 180) % 360 - 180
        mancano = {"t", "u", "v", "g", "neve"} | ({"quota"} if primo else set())
        mancano -= set(campi)
        if mancano or not somme:
            raise DatiNonPronti(f"GFS +{ora}h: mancano {sorted(mancano) or ['pioggia']}")
        misura = campi["t"].size
        if primo:
            scelti, q = C.scegli_punti(*griglie[misura], campi["quota"], campi.get("terra", np.ones(misura)))
            punti[misura], correzione = scelti, (q - C.QUOTA) * C.GRADI_PER_METRO
            luogo = [x[scelti] for x in griglie[misura]]
        if misura not in punti:  # NOMADS e' ritagliato, la copia AWS e' mondiale: stessi punti, numerazione diversa
            la, lo = griglie[misura]
            punti[misura] = np.array([np.argmin(np.abs(la - y) + np.abs(lo - x)) for y, x in zip(*luogo)])
        k = punti[misura]
        # pioggia dall'inizio del run; se manca si ricostruisce dagli accumuli parziali
        if 0 in somme:
            totale[ora] = somme[0][k]
        else:
            da = next((s for s in sorted(somme) if s in totale), None)
            if da is None:
                raise DatiNonPronti(f"GFS +{ora}h: pioggia non ricostruibile")
            totale[ora] = totale[da] + somme[da][k]
        b = {n: campi[n][k] for n in ("t", "u", "v", "g", "neve")}
        b["t"], b["p"] = C.controlla("temperatura", b["t"] - 273.15, -45, 50), totale[ora]
        if a is not None:
            b["s"] = a["s"] + (b["p"] - a["p"]).clip(0) * b["neve"].clip(0, 1)
            fasce.append((prima, ora - prima, fascia(a, b, correzione, np.maximum(a["g"], b["g"]))))
        else:
            b["s"] = np.zeros(len(SLUG))
        a, prima = b, ora
    return impacchetta(fasce)


# ------------------------------------------------------------------ ICON-2I dall'archivio del meteo citta'
def da_archivio(blob):
    d = json.loads(gzip.decompress(blob))
    run, c = C.istante(d["run"]), {n: i for i, n in enumerate(d["campi"])}
    ore = [round((C.istante(o) - run).total_seconds() / 3600) for o in d["fasce"]]
    return chiave(run), {s: [[h, 3, f[c["t"]], f[c["p"]], f[c["w"]], f[c["g"]], f[c["s"]], int(f[c["i"]] == "temporale")]
                             for h, f in zip(ore, d["citta"][s])] for s in SLUG if s in d["citta"]}


# ------------------------------------------------------------------ file per la pagina
def differenze(storia):
    """Differenza sistematica di temperatura fra ogni modello e ICON-2I, per citta' e ora del giorno."""
    out = {}
    if not storia["I"]:
        return out
    ri = max(storia["I"])
    for m in ("E", "G"):
        if not storia[m]:
            continue
        r = max(storia[m])
        for s in SLUG:
            icon = {istante(ri) + timedelta(hours=f[0]): f[2] for f in storia["I"][ri].get(s, [])}
            d = {}
            for f in storia[m][r].get(s, []):
                t = istante(r) + timedelta(hours=f[0])
                if f[1] == 3 and t in icon:
                    d.setdefault(t.hour, []).append(icon[t] - f[2])
            if len(d) == 8:
                v = [sum(d[h]) / len(d[h]) for h in range(0, 24, 3)]
                out[m, s] = [max(-8, min(8, (v[i - 1] + 2 * v[i] + v[(i + 1) % 8]) / 4)) for i in range(8)]
    return out


def riduci(storia):
    """Toglie i run vecchi e, oltre i 3 giorni, tiene solo quello delle 00."""
    ora = datetime.now(UTC)
    for m in storia:
        for r in list(storia[m]):
            eta = ora - istante(r)
            if eta > timedelta(days=GIORNI_STORIA if m != "I" else 4) or (eta > timedelta(days=3) and r[-2:] != "00"):
                del storia[m][r]


# ------------------------------------------------------------------ "Dove vado?"
MARE = set("""alghero cagliari olbia tortoli arzachena badesi bari-sardo bosa budoni buggerru cabras cala-gonone calasetta carloforte
castelsardo castiadas costa-rei golfo-aranci la-maddalena muravera orosei palau porto-cervo porto-torres portoscuso posada pula
quartu-sant-elena san-teodoro santa-teresa-gallura sant-antioco sorso stintino trinita-d-agultu valledoria villaputzu villasimius
genova imperia la-spezia savona alassio albenga bordighera camogli chiavari diano-marina finale-ligure lerici levanto
monterosso-al-mare portofino rapallo sanremo santa-margherita-ligure sestri-levante varazze ventimiglia
livorno castiglione-della-pescaia cecina follonica forte-dei-marmi monte-argentario orbetello piombino portoferraio san-vincenzo viareggio
rimini bellaria-igea-marina cattolica cervia cesenatico comacchio riccione ancona pesaro civitanova-marche fano gabicce-mare numana
porto-recanati san-benedetto-del-tronto senigallia sirolo pescara alba-adriatica francavilla-al-mare giulianova ortona pineto
roseto-degli-abruzzi san-vito-chietino vasto campomarino termoli anzio civitavecchia fiumicino formia fregene gaeta ladispoli nettuno
ponza sabaudia san-felice-circeo santa-marinella sperlonga tarquinia terracina napoli salerno agropoli amalfi capri castellabate ischia
marina-di-camerota mondragone paestum palinuro positano pozzuoli procida sapri sorrento vico-equense maratea metaponto nova-siri-scalo
policoro bari barletta brindisi taranto trani gallipoli manfredonia molfetta monopoli otranto peschici polignano-a-mare porto-cesareo
rodi-garganico vieste crotone reggio-calabria amantea ciro-marina diamante gioia-tauro isola-di-capo-rizzuto locri pizzo praia-a-mare
roccella-ionica scalea scilla soverato tropea catania messina palermo siracusa trapani acireale avola bagheria castellammare-del-golfo
cefalu favignana gela giardini-naxos lampedusa licata lipari marina-di-ragusa marsala mazara-del-vallo milazzo pantelleria
porto-empedocle pozzallo san-vito-lo-capo sciacca taormina venezia bibione caorle cavallino-treporti chioggia jesolo rosolina
trieste grado lignano-sabbiadoro""".split())
LAGO = set("""verbania arona orta-san-giulio stresa bardolino garda lazise malcesine peschiera-del-garda como lecco bellagio
desenzano-del-garda gargnano iseo limone-sul-garda lovere luino menaggio salo sirmione tremezzina varenna levico-terme riva-del-garda
bolsena bracciano castiglione-del-lago""".split())
TRAGHETTO = set("la-maddalena carloforte favignana lampedusa lipari pantelleria capri ischia procida ponza portoferraio".split())
assert not (MARE | LAGO | TRAGHETTO) - set(SLUG), (MARE | LAGO | TRAGHETTO) - set(SLUG)
GIORNI_DOVE, ORE_DOVE = 8, (9, 19)


def riassunto(m, r, ff, da, a):
    """Un run nelle ore scelte: [pioggia, vento, raffica, minima, massima, neve, temporali]; 0 se non le copre tutte.
    Stessi conti di leggiRun nella pagina."""
    p = s = 0.0
    w, g, tn, tx, x, coperto = 0, 0, 99, -99, 0, 0.0
    t0 = istante(r)
    for f in ff:
        i = t0 + timedelta(hours=f[0])
        e = i + timedelta(hours=f[1])
        c = (min(e, a) - max(i, da)).total_seconds() / 3600
        if c <= 0:
            continue
        coperto += c
        p, s = p + f[3] * c / f[1], s + f[6] * c / f[1]
        w, g, tn, tx, x = max(w, f[4]), max(g, f[5]), min(tn, f[2]), max(tx, f[2]), x or f[7]
    if coperto < (a - da).total_seconds() / 3600 - 0.02:
        return 0
    if m == "G":
        g = max(g, int(w * 1.6 + 0.5))
    return [round(p, 1), w, g, tn, tx, round(s, 1), 1 if x else 0]


def dove(previsioni, oggi, adesso):
    """Un file solo, leggero: per ogni localita' posizione, tipo e l'ultima previsione di ogni modello, giorno per giorno."""
    giorni, luoghi = [], []
    for n in range(GIORNI_DOVE):
        d = (oggi.replace(tzinfo=None) + timedelta(days=n))
        giorni.append((f"{d:%Y-%m-%d}", *(d.replace(hour=h, tzinfo=E.ROMA).astimezone(UTC) for h in ORE_DOVE)))
    recente = max((x["r"] for rr in previsioni.values() for x in rr), default="")
    for c in C.CITTA:
        rr = previsioni.get(c["slug"])
        if not rr:
            continue
        ult = {x["m"]: x for x in rr}  # sono in ordine di run: resta l'ultimo
        ult = {m: x for m, x in ult.items() if istante(recente) - istante(x["r"]) <= timedelta(hours=36)}
        s = c["slug"]
        luoghi.append([s, c["nome"], c["regione"], round(c["lat"], 3), round(c["lon"], 3),
                       {"Sardegna": "S", "Sicilia": "C"}.get(c["regione"], "I"),
                       "mare" if s in MARE else "lago" if s in LAGO else "monti" if c["quota"] >= 700 else "",
                       1 if s in TRAGHETTO else 0,
                       [[riassunto(m, ult[m]["r"], ult[m]["f"], da, a) if m in ult else 0 for m in "IEG"] for _, da, a in giorni]])
    return {"aggiornato": adesso, "giorni": [g[0] for g in giorni], "luoghi": luoghi}


def prepara(storia):
    oggi = datetime.now(E.ROMA).replace(hour=0, minute=0, second=0, microsecond=0)
    diff = differenze(storia)
    shutil.rmtree(LOCALE, ignore_errors=True)
    LOCALE.mkdir()
    previsioni = {}
    adesso, senza, pronti = f"{datetime.now(UTC):%Y-%m-%dT%H:%M:%SZ}", [], []
    for c in C.CITTA:
        s, runs = c["slug"], []
        for m in storia:
            for r in sorted(storia[m]):
                ff = []
                for f in storia[m][r].get(s, []):
                    t = istante(r) + timedelta(hours=f[0])
                    if t + timedelta(hours=f[1]) > oggi:
                        d = diff.get((m, s))
                        ff.append([f[0], f[1], round(f[2] + (d[t.hour // 3] if d else 0)), *f[3:6], round(f[6], 1), f[7]])
                if ff:
                    runs.append({"m": m, "r": r, "f": ff})
        if not runs:
            senza.append(c["nome"])
            continue
        pronti.append(s)
        previsioni[s] = runs
        (LOCALE / f"{s}.json").write_text(json.dumps({"aggiornato": adesso, "nome": c["nome"], "regione": c["regione"],
                                                      "runs": runs}, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
    if not pronti:
        raise RuntimeError("nessun dato per nessuna localita'")
    if senza:
        log.warning("Giorno: %d localita' ancora senza dati (%s...)", len(senza), ", ".join(senza[:5]))
    (LOCALE / STORIA).write_bytes(gzip.compress(json.dumps(storia, separators=(",", ":")).encode(), 6, mtime=0))
    E.scrivi_json(LOCALE / "stato.json", {"aggiornato": adesso, **{NOMI[m]: max(storia[m], default="") for m in storia},
                                          "run conservati": {NOMI[m]: len(storia[m]) for m in storia}})
    extra = []
    try:  # se qualcosa va storto qui, il resto si pubblica lo stesso
        (LOCALE / "dove.json").write_text(json.dumps(dove(previsioni, oggi, adesso), separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
        extra = ["dove.json"]
    except Exception as e:
        log.error("Giorno: dove.json non preparato: %s", e)
    return [f"{s}.json" for s in pronti] + extra + ["stato.json", STORIA]


# ------------------------------------------------------------------ giro
def ultimo(pronto, fatti):
    """Il run 00 o 12 piu' recente non ancora preso. None se non c'e' niente di nuovo."""
    r = datetime.now(UTC)
    r = r.replace(hour=r.hour // 12 * 12, minute=0, second=0, microsecond=0)
    for _ in range(3):
        if chiave(r) in fatti:
            return None
        if pronto(r):
            return r
        r -= timedelta(hours=12)
    log.warning("Giorno: nessun run utilizzabile da oltre un giorno")
    return None


def incompleto(run):
    return any(s not in run for s in SLUG)


def leggi_remoto(sito, nome):
    with sito.f.open(f"{sito.base}/{nome}") as h:
        h.prefetch()
        return h.read()


def giro(cfg):
    sito = None
    try:
        if not (cfg["sftp"]["server"].strip() and cfg["sftp"]["password"]):
            log.error("Giorno: serve il collegamento SFTP, perche' la storia delle previsioni sta sul sito.")
            return
        sito = E.Sito(cfg)
        log.info("Collegamento al sito: OK")
        sito.crea(f"{sito.base}/{C.CARTELLA}")
        sito.crea(f"{sito.base}/{ARCHIVIO}")
        sito.crea(f"{sito.base}/{CARTELLA}")
        try:
            storia = json.loads(gzip.decompress(leggi_remoto(sito, f"{CARTELLA}/{STORIA}")))
        except FileNotFoundError:
            storia = {}
            log.info("Giorno: prima volta, la storia parte da oggi")
        storia = {m: storia.get(m, {}) for m in NOMI}
        nuovi = []
        vecchio = chiave(datetime.now(UTC) - timedelta(days=4))
        for n in sorted(sito.f.listdir(f"{sito.base}/{ARCHIVIO}")):
            x = re.fullmatch(r"(\d{10})-icon2i\.json\.gz", n)
            # si rilegge anche l'ultimo run gia' preso, se allora mancavano le localita' aggiunte dopo
            if x and x[1] >= vecchio and (x[1] not in storia["I"] or (x[1] == max(storia["I"]) and incompleto(storia["I"][x[1]]))):
                r, dati = da_archivio(leggi_remoto(sito, f"{ARCHIVIO}/{n}"))
                if len(dati) <= len(storia["I"].get(r, {})):
                    continue
                storia["I"][r] = dati
                nuovi.append(("I", r))
                log.info("Giorno: ICON-2I %s preso dall'archivio", r)
        manca = "dove.json" not in sito.f.listdir(f"{sito.base}/{CARTELLA}")  # prima volta: si prepara anche senza run nuovi
        sito.chiudi()  # lo scaricamento dura minuti: ci si ricollega per pubblicare
        sito = None

        for m, pronto, scarica in (("G", gfs_pronto, gfs_run), ("E", ec_pronto, ec_run)):
            try:
                fatti = dict(storia[m])
                if fatti and incompleto(fatti[max(fatti)]):  # localita' aggiunte dopo: l'ultimo run si riprende per tutte
                    del fatti[max(fatti)]
                r = ultimo(pronto, fatti)
                if r:
                    log.info("Giorno: scarico %s fino a 15 giorni, run %s", NOMI[m], E.testo_run(r))
                    inizio = time.time()
                    storia[m][chiave(r)] = scarica(r)
                    nuovi.append((m, chiave(r)))
                    log.info("Giorno: %s elaborato in %.0f secondi", NOMI[m], time.time() - inizio)
            except C.CampoMancante as e:
                log.error("Giorno: %s. Lo script va aggiornato.", e)
            except DatiNonPronti as e:
                log.info("Giorno: %s non ancora completo, riprovo (%s)", NOMI[m], str(e)[-100:])
            except Exception as e:
                log.error("Giorno: %s: %s. Restano valide le previsioni precedenti.", NOMI[m], e)
        if not nuovi and not (manca and any(storia.values())):
            log.info("Giorno: nessuna novita'")
            return
        originali = {(m, r): storia[m][r] for m, r in nuovi if m != "I"}
        riduci(storia)
        nomi = prepara(storia)
        sito = E.Sito(cfg)
        for (m, r), dati in originali.items():  # archivio permanente, un file per run
            f = LOCALE / f"{r}-{NOMI[m].lower()}15.json.gz"
            f.write_bytes(gzip.compress(json.dumps({"run": r, "fascia": ["ora", "durata", "t", "p", "w", "g", "s", "tuono"],
                                                    "citta": dati}, separators=(",", ":")).encode(), mtime=0))
            sito.carica(f, f"{ARCHIVIO}/{f.name}")
        for n in nomi:
            sito.carica(LOCALE / n, f"{CARTELLA}/{n}")
        log.info("Giorno: PUBBLICATO, run conservati: %s", ", ".join(f"{NOMI[m]} {len(storia[m])}" for m in storia))
    except paramiko.AuthenticationException:
        log.error("SFTP: utente o password rifiutati. Controlla i Secrets su GitHub o impostazioni.ini.")
    except Exception as e:
        log.error("Giorno: %s. Restano online i dati precedenti.", e)
    finally:
        if sito:
            sito.chiudi()


def main():
    f = logging.Formatter("%(asctime)s  %(levelname)-7s  %(message)s", "%d/%m/%Y %H:%M")
    for h in (logging.StreamHandler(sys.stdout),
              logging.handlers.RotatingFileHandler(QUI / "eosmeteo-giorno.log", maxBytes=500_000, backupCount=3, encoding="utf-8")):
        h.setFormatter(f)
        log.addHandler(h)
    log.addHandler(E.conta)
    log.setLevel(logging.INFO)

    def basta():
        log.error("Giro interrotto dopo %d minuti.", E.MINUTI_GIRO)
        logging.shutdown()
        os._exit(1)

    limite = threading.Timer(E.MINUTI_GIRO * 60, basta)
    limite.daemon = True
    limite.start()
    log.info("Giro giorno iniziato")
    giro(E.impostazioni())
    log.info("Giro giorno finito")
    logging.shutdown()
    if sys.stdin and sys.stdin.isatty():
        input("Premi Invio per chiudere.")
    os._exit(1 if E.conta.errori else 0)


if __name__ == "__main__":
    main()
