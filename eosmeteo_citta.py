# -*- coding: utf-8 -*-
"""
EosMeteo - Meteo citta': previsioni automatiche per i capoluoghi italiani e alcune localita' sarde.
Versione 1.3 - raccorda le temperature di ECMWF a quelle di ICON-2I; conserva ogni previsione in citta/archivio (servira' a "Il tuo giorno")

Primi 3 giorni: ICON-2I (ItaliaMeteo, 2 km). Giorni successivi, fino al sesto: ECMWF IFS (9 km).
Per ogni citta' sceglie il punto del modello piu' rappresentativo (terraferma, quota simile) e corregge la
temperatura in base alla differenza di quota. Usa le funzioni di eosmeteo_mappe.py, che deve stare accanto.
USO: doppio clic, oppure dal pianificatore di GitHub. Impostazioni in impostazioni.ini, come per le mappe.
"""
import gzip, json, math, os, re, shutil, sys, threading, time, unicodedata
import logging, logging.handlers
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import eosmeteo_mappe as E
from eosmeteo_mappe import DatiNonPronti, ec, log, np, paramiko

QUI = E.QUI
LOCALE = QUI / "citta-dati"
CARTELLA = "citta"  # dentro la cartella delle mappe sul sito
STATO = "serie.json"
METODO = 2  # cambia quando cambiano i calcoli di ECMWF: il run gia' usato viene rielaborato una volta
SOVRAPPOSTE = 24  # ore in cui si confrontano i due modelli per il raccordo
da_archiviare = []  # (nome del file, run, previsioni) di ogni run elaborato in questo giro
GRADI_PER_METRO = 0.0065
UTC = timezone.utc

ELENCO = """Agrigento|Sicilia|37.3107|13.5766|277
Alessandria|Piemonte|44.9092|8.6101|101
Alghero|Sardegna|40.5597|8.3195|7
Ancona|Marche|43.5942|13.5034|38
Andria|Puglia|41.2312|16.298|160
Aosta|Valle d'Aosta|45.7376|7.3172|587
Arezzo|Toscana|43.4628|11.8807|297
Ascoli Piceno|Marche|42.8535|13.5739|159
Asti|Piemonte|44.9016|8.2075|131
Avellino|Campania|40.9149|14.791|340
Bari|Puglia|41.1207|16.8698|17
Barletta|Puglia|41.3143|16.2816|19
Belluno|Veneto|46.1426|12.2156|391
Benevento|Campania|41.1307|14.7782|146
Bergamo|Lombardia|45.696|9.6672|262
Biella|Piemonte|45.563|8.058|434
Bologna|Emilia-Romagna|44.4938|11.3387|74
Bolzano|Trentino-Alto Adige|46.4907|11.3398|279
Brescia|Lombardia|45.5356|10.2147|161
Brindisi|Puglia|40.6322|17.9361|16
Cagliari|Sardegna|39.2305|9.1192|10
Caltanissetta|Sicilia|37.4903|14.0622|580
Campobasso|Molise|41.5595|14.6674|708
Carbonia|Sardegna|39.1647|8.5213|108
Carrara|Toscana|44.0793|10.0979|101
Caserta|Campania|41.0726|14.3323|81
Catania|Sicilia|37.4922|15.0704|19
Catanzaro|Calabria|38.8825|16.6009|325
Cesena|Emilia-Romagna|44.1391|12.2431|58
Chieti|Abruzzo|42.3483|14.1649|342
Como|Lombardia|45.8082|9.0832|213
Cosenza|Calabria|39.2989|16.2531|241
Cremona|Lombardia|45.1332|10.0213|61
Crotone|Calabria|39.0808|17.1276|13
Cuneo|Piemonte|44.3907|7.5483|545
Enna|Sicilia|37.5655|14.2743|928
Fermo|Marche|43.163|13.7227|294
Ferrara|Emilia-Romagna|44.838|11.6206|13
Firenze|Toscana|43.7792|11.2463|64
Foggia|Puglia|41.4584|15.5519|79
Forlì|Emilia-Romagna|44.2218|12.0414|37
Frosinone|Lazio|41.6398|13.3411|245
Genova|Liguria|44.4048|8.9444|34
Gorizia|Friuli-Venezia Giulia|45.9409|13.6217|86
Grosseto|Toscana|42.763|11.1094|19
Iglesias|Sardegna|39.3092|8.5372|200
Imperia|Liguria|43.8892|8.0393|32
Isernia|Molise|41.596|14.234|419
L'Aquila|Abruzzo|42.3505|13.3995|722
La Spezia|Liguria|44.103|9.8238|9
Lanusei|Sardegna|39.8793|9.5402|605
Latina|Lazio|41.4661|12.9043|27
Lecce|Puglia|40.3548|18.1724|52
Lecco|Lombardia|45.8559|9.397|216
Livorno|Toscana|43.5443|10.3262|17
Lodi|Lombardia|45.3099|9.5008|83
Lucca|Toscana|43.8437|10.5045|26
Macerata|Marche|43.2979|13.4529|323
Mantova|Lombardia|45.1603|10.7978|32
Massa|Toscana|44.0354|10.1393|66
Matera|Basilicata|40.666|16.6046|406
Messina|Sicilia|38.1939|15.5526|12
Milano|Lombardia|45.4643|9.1895|138
Modena|Emilia-Romagna|44.6478|10.9254|47
Monza|Lombardia|45.58|9.2725|178
Napoli|Campania|40.8522|14.2681|42
Novara|Piemonte|45.4469|8.6212|170
Nuoro|Sardegna|40.3199|9.3257|550
Olbia|Sardegna|40.9234|9.498|6
Oristano|Sardegna|39.9036|8.5926|14
Padova|Veneto|45.408|11.8859|28
Palermo|Sicilia|38.132|13.3356|27
Parma|Emilia-Romagna|44.7993|10.3262|70
Pavia|Lombardia|45.1921|9.1592|88
Perugia|Umbria|43.1122|12.3888|484
Pesaro|Marche|43.9092|12.9164|20
Pescara|Abruzzo|42.4584|14.2028|11
Piacenza|Emilia-Romagna|45.0524|9.6934|68
Pisa|Toscana|43.7085|10.4036|8
Pistoia|Toscana|43.9306|10.9237|78
Pordenone|Friuli-Venezia Giulia|45.9569|12.6605|25
Potenza|Basilicata|40.6418|15.8079|827
Prato|Toscana|43.8805|11.097|72
Ragusa|Sicilia|36.9257|14.7244|495
Ravenna|Emilia-Romagna|44.4134|12.2012|14
Reggio Calabria|Calabria|38.1105|15.6613|21
Reggio Emilia|Emilia-Romagna|44.6983|10.6312|68
Rieti|Lazio|42.4048|12.8574|409
Rimini|Emilia-Romagna|44.0575|12.5653|9
Roma|Lazio|41.8919|12.5113|43
Rovigo|Veneto|45.0698|11.7902|9
Salerno|Campania|40.6754|14.7933|10
Sanluri|Sardegna|39.5618|8.8997|137
Sassari|Sardegna|40.7259|8.5555|207
Savona|Liguria|44.309|8.4771|14
Siena|Toscana|43.3182|11.3306|333
Sinnai|Sardegna|39.3029|9.2028|134
Siracusa|Sicilia|37.0754|15.2866|27
Sondrio|Lombardia|46.1685|9.8713|317
Taranto|Puglia|40.4644|17.2471|13
Tempio Pausania|Sardegna|40.9007|9.1046|568
Teramo|Abruzzo|42.6612|13.699|274
Terni|Umbria|42.5633|12.6433|134
Torino|Piemonte|45.0705|7.6868|258
Tortolì|Sardegna|39.9263|9.6557|19
Trani|Puglia|41.2773|16.4101|12
Trapani|Sicilia|38.0176|12.5362|12
Trento|Trentino-Alto Adige|46.0679|11.1211|205
Treviso|Veneto|45.6667|12.2416|19
Trieste|Friuli-Venezia Giulia|45.6495|13.7768|16
Udine|Friuli-Venezia Giulia|46.0693|13.2371|121
Urbino|Marche|43.7262|12.6363|455
Varese|Lombardia|45.8206|8.8251|389
Venezia|Veneto|45.4386|12.3267|11
Verbania|Piemonte|45.9214|8.5518|206
Vercelli|Piemonte|45.3216|8.4199|141
Verona|Veneto|45.4299|10.9844|64
Vibo Valentia|Calabria|38.6762|16.1009|474
Vicenza|Veneto|45.5467|11.5475|56
Villacidro|Sardegna|39.4573|8.741|279
Viterbo|Lazio|42.4194|12.1056|330"""


def slug(nome):
    s = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", "-", s).strip("-")


CITTA = []
for _r in ELENCO.strip().splitlines():
    _n, _reg, _la, _lo, _q = _r.split("|")
    CITTA.append({"nome": _n, "regione": _reg, "slug": slug(_n), "lat": float(_la), "lon": float(_lo), "quota": int(_q)})
LA, LO = np.array([c["lat"] for c in CITTA]), np.array([c["lon"] for c in CITTA])
QUOTA = np.array([c["quota"] for c in CITTA], float)


# ------------------------------------------------------------------ scelta del punto del modello
def scegli_punti(lat, lon, quota, terra):
    """Per ogni citta' il punto vicino che le somiglia di piu': sulla terraferma e a quota simile."""
    lon = (lon + 180) % 360 - 180
    zona = np.flatnonzero((lat > 34.5) & (lat < 48.5) & (lon > 5) & (lon < 20))
    la, lo, qu, te = lat[zona], lon[zona], quota[zona], terra[zona]
    passo = np.diff(np.unique(la.round(4))).min()
    scelti = []
    for i in range(len(CITTA)):
        km = np.hypot((la - LA[i]) * 111.2, (lo - LO[i]) * 111.2 * math.cos(math.radians(LA[i])))
        vicini = np.flatnonzero(km < max(5.0, passo * 111.2 * 1.6))
        costo = km[vicini] + np.abs(qu[vicini] - QUOTA[i]) / 30 + np.where(te[vicini] < 0.5, 8, 0)
        scelti.append(vicini[costo.argmin()])
    scelti = np.array(scelti)
    return zona[scelti], qu[scelti]


def leggi(blob, run, ora=None):
    """Decodifica un messaggio GRIB (sempre nel filo principale)."""
    for h in E.messaggi(blob):
        E.controlla_run(h, run)
        if ora is not None and ec.codes_get_long(h, "endStep") != ora:
            raise RuntimeError("scadenza inattesa nel file")
        return E.valori(h)
    raise DatiNonPronti("messaggio GRIB vuoto")


def coordinate(blob):
    for h in E.messaggi(blob):
        return ec.codes_get_array(h, "latitudes"), ec.codes_get_array(h, "longitudes")
    raise DatiNonPronti("messaggio GRIB vuoto")


def controlla(nome, v, minimo, massimo):
    if not np.isfinite(v).all() or v.min() < minimo or v.max() > massimo:
        raise RuntimeError(f"valori anomali in {nome}: da {np.nanmin(v):.4g} a {np.nanmax(v):.4g}")
    return v


def umidita(t, td):
    """Umidita' relativa in % da temperatura e punto di rugiada in gradi C (formula di Magnus)."""
    e = lambda x: np.exp(17.625 * x / (243.04 + x))
    return np.clip(100 * e(td) / e(t), 1, 100)


def percento(v):
    return v * 100 if v.max() <= 1.5 else v


# ------------------------------------------------------------------ ICON-2I
ORE = list(range(0, 73))
TRE = list(range(0, 73, 3))
ICON_CAMPI = {"T_2M": ORE, "VMAX_10M": ORE, "TD_2M": TRE, "TOT_PREC": TRE, "SNOW_GSP": TRE, "SNOW_CON": TRE,
              "U_10M": TRE, "V_10M": TRE, "CLCT": TRE, "WW": TRE}


motivo = {}  # perche' un run non e' ancora utilizzabile


def icon_pronto(run):
    if run.hour not in (0, 12):
        return False
    try:
        for c in (*ICON_CAMPI, "HSURF", "FR_LAND"):
            E.FileOrario(run, c)
        return True
    except (DatiNonPronti, RuntimeError) as e:
        motivo["ICON-2I"] = str(e)[-160:]
        return False


def icon_fasce(run):
    """Fasce di 3 ore dal run ICON-2I: {inizio: {campo: valori per citta'}}"""
    fisso = {c: E.FileOrario(run, c).leggi(0) for c in ("HSURF", "FR_LAND")}
    lat, lon = coordinate(fisso["HSURF"])
    quota, terra = leggi(fisso["HSURF"], run), leggi(fisso["FR_LAND"], run)
    controlla("quota", quota, -500, 5000)
    punti, q = scegli_punti(lat, lon, quota, percento(terra) / 100)
    correzione = (q - QUOTA) * GRADI_PER_METRO
    log.info("ICON-2I: differenza di quota punto-citta', mediana %.0f m, massima %.0f m",
             np.median(np.abs(q - QUOTA)), np.abs(q - QUOTA).max())

    def prendi(campo):  # in un filo separato: solo byte, nessuna decodifica
        f = E.FileOrario(run, campo)
        return [f.leggi(h) for h in ICON_CAMPI[campo]]

    d = {}
    with ThreadPoolExecutor(3) as fili:
        attese = {c: fili.submit(prendi, c) for c in ICON_CAMPI}
        for c in ICON_CAMPI:
            blob = attese.pop(c).result()
            d[c] = {h: leggi(b, run, h)[punti] for h, b in zip(ICON_CAMPI[c], blob)}
            del blob
    t = {h: controlla("temperatura", v - 273.15, -45, 50) for h, v in d["T_2M"].items()}
    nubi = {h: percento(v) for h, v in d["CLCT"].items()}
    out = {}
    for k in range(0, 72, 3):
        ore = range(k, k + 4)
        u, v = (d["U_10M"][k] + d["U_10M"][k + 3]) / 2, (d["V_10M"][k] + d["V_10M"][k + 3]) / 2
        td = (d["TD_2M"][k] + d["TD_2M"][k + 3]) / 2 - 273.15
        tm = np.mean([t[h] for h in ore], 0)
        ww = np.stack([d["WW"][k], d["WW"][k + 3]])
        out[run + timedelta(hours=k)] = {
            "t": tm + correzione, "tn": np.min([t[h] for h in ore], 0) + correzione,
            "tx": np.max([t[h] for h in ore], 0) + correzione,
            "p": controlla("pioggia", d["TOT_PREC"][k + 3] - d["TOT_PREC"][k], -1, 500).clip(0),
            "s": (d["SNOW_GSP"][k + 3] + d["SNOW_CON"][k + 3] - d["SNOW_GSP"][k] - d["SNOW_CON"][k]).clip(0),
            "u": u, "v": v,
            "w": (np.hypot(d["U_10M"][k], d["V_10M"][k]) + np.hypot(d["U_10M"][k + 3], d["V_10M"][k + 3])) / 2,
            "g": controlla("raffiche", np.max([d["VMAX_10M"][h] for h in range(k + 1, k + 4)], 0), -1, 90),
            "n": controlla("nubi", (nubi[k] + nubi[k + 3]) / 2, -1, 101),
            "r": umidita(tm, np.minimum(td, tm)),
            "tuono": ((ww >= 95) & (ww <= 99)).any(0), "nebbia": ((ww >= 45) & (ww <= 49)).any(0)}
    return out


# ------------------------------------------------------------------ ECMWF
EC_CAMPI = ("2t", "mx2t3", "mn2t3", "tp", "sf", "10u", "10v", "10fg", "tcc")
EC_FISSI = ("sp", "msl", "lsm")
EC_FINE = 144


EC_ALTRI_NOMI = {"10fg3": "10fg"}  # nelle scadenze piu' lontane ECMWF chiama cosi' la raffica massima


class CampoMancante(DatiNonPronti):
    """Il file c'e' ma non contiene un campo che serve: aspettare non basta, va sistemato lo script."""


def ec_indice(run, ora, campi):
    pos = {}
    for riga in E.ecmwf_scarica(E.ecmwf_url(run, ora) + ".index").decode("utf-8").splitlines():
        if riga.strip():
            d = json.loads(riga)
            nome = EC_ALTRI_NOMI.get(d.get("param"), d.get("param"))
            if d.get("levtype") == "sfc" and nome in campi and str(d.get("step")).split("-")[-1] == str(ora):
                pos[nome] = (int(d["_offset"]), int(d["_length"]))
    mancano = set(campi) - set(pos)
    if mancano:
        raise CampoMancante(f"ECMWF +{ora}h: mancano {sorted(mancano)}")
    return pos


def ec_pronto(run):
    if run.hour not in (0, 12):
        return False
    try:
        ec_indice(run, EC_FINE, EC_CAMPI)
        return True
    except CampoMancante:
        raise
    except (DatiNonPronti, RuntimeError, ValueError) as e:
        motivo["ECMWF"] = str(e)[-160:]
        return False


def ec_file(run, ora, campi):
    out = {}
    for nome, (a, n) in ec_indice(run, ora, campi).items():
        b = E.ecmwf_scarica(E.ecmwf_url(run, ora) + ".grib2", {"Range": f"bytes={a}-{a + n - 1}"})
        if len(b) != n:
            raise DatiNonPronti(f"ECMWF +{ora}h: {nome} incompleto")
        out[nome] = E.controlla_grib(b, "ECMWF")
    return out


def ec_fasce(run, da):
    """Fasce di 3 ore da ECMWF a partire dall'istante `da` fino a +144 ore."""
    ore = [h for h in range(0, EC_FINE + 1, 3) if run + timedelta(hours=h) >= da]
    if len(ore) < 2 or ore[0] == 0:
        raise RuntimeError("run ECMWF non compatibile con ICON-2I")
    primo = ec_file(run, ore[0], EC_CAMPI + EC_FISSI)
    lat, lon = coordinate(primo["sp"])
    sp, msl, t0 = (leggi(primo[k], run, ore[0]) for k in ("sp", "msl", "2t"))
    controlla("pressione", sp, 45000, 110000)
    # la quota del modello si ricava dalle due pressioni (al suolo e al livello del mare)
    quota = t0 / GRADI_PER_METRO * ((msl / sp) ** 0.190263 - 1)
    punti, q = scegli_punti(lat, lon, quota, leggi(primo["lsm"], run))
    correzione = (q - QUOTA) * GRADI_PER_METRO
    log.info("ECMWF: differenza di quota punto-citta', mediana %.0f m, massima %.0f m",
             np.median(np.abs(q - QUOTA)), np.abs(q - QUOTA).max())
    peso = np.cos(np.radians(lat)).astype("f4")
    del lat, lon, sp, msl, t0, quota

    def scadenza(ora, blob):
        d = {k: leggi(blob[k], run, ora) for k in EC_CAMPI}
        mm = E.in_millimetri(d["tp"], d["sf"], peso, ora)
        nubi = 100 if np.nanmax(d["tcc"]) <= 1.5 else 1
        d = {k: v[punti] for k, v in d.items()}
        d["tp"], d["sf"], d["tcc"] = d["tp"] * mm, d["sf"] * mm, d["tcc"] * nubi
        for k in ("2t", "mx2t3", "mn2t3"):
            d[k] = controlla(k, d[k] - 273.15, -45, 50)
        return d

    out = {}
    with ThreadPoolExecutor(3) as fili:
        attese = {}
        a = scadenza(ore[0], primo)
        for n in range(1, len(ore)):
            for h in ore[n:n + 3]:
                if h not in attese:
                    attese[h] = fili.submit(ec_file, run, h, EC_CAMPI)
            b = scadenza(ore[n], attese.pop(ore[n]).result())
            tm = (a["2t"] + b["2t"]) / 2
            out[run + timedelta(hours=ore[n - 1])] = {
                "t": tm + correzione, "tn": np.minimum(b["mn2t3"], tm) + correzione,
                "tx": np.maximum(b["mx2t3"], tm) + correzione,
                "p": controlla("pioggia", b["tp"] - a["tp"], -1, 500).clip(0), "s": (b["sf"] - a["sf"]).clip(0),
                "u": (a["10u"] + b["10u"]) / 2, "v": (a["10v"] + b["10v"]) / 2,
                "w": (np.hypot(a["10u"], a["10v"]) + np.hypot(b["10u"], b["10v"])) / 2,
                "g": controlla("raffiche", np.maximum(a["10fg"], b["10fg"]) if ore[n] <= 90 else b["10fg"], -1, 90), "n": controlla("nubi", (a["tcc"] + b["tcc"]) / 2, -1, 101)}
            a = b
    return out


def raccorda(fasce, serie, da):
    """Toglie da ECMWF la differenza sistematica di temperatura rispetto a ICON-2I, citta' per citta'.

    ECMWF (9 km) non vede bene le valli: a Bolzano puo' essere molto piu' freddo del vero. Nelle ore coperte da
    entrambi i modelli si misura la differenza, distinta per ora del giorno, e la si applica ai giorni seguenti.
    Restituisce solo le fasce da pubblicare, cioe' da `da` in poi."""
    diff = {}
    for inizio, d in fasce.items():
        if inizio < da:
            iso = f"{inizio:%Y-%m-%dT%H:00:00Z}"
            icon = [serie[c["slug"]].get(iso, {}) for c in CITTA]
            if all(f.get("m") == "I" for f in icon):
                diff.setdefault(inizio.hour, []).append(np.array([f["t"] for f in icon]) - d["t"])
    dopo = {k: v for k, v in fasce.items() if k >= da}
    if len(diff) < 8:
        log.warning("Citta': fasce in comune insufficienti, temperature ECMWF senza raccordo")
        return dopo
    ore = sorted(diff)
    medie = np.array([np.mean(diff[h], 0) for h in ore])
    # media con le ore vicine, perche' un solo giorno di confronto e' poco; mai oltre 8 gradi
    medie = ((np.roll(medie, 1, 0) + 2 * medie + np.roll(medie, -1, 0)) / 4).clip(-8, 8)
    for inizio, d in dopo.items():
        for k in ("t", "tn", "tx"):
            d[k] = d[k] + medie[ore.index(inizio.hour)]
    media = medie.mean(0)
    peggio = np.argsort(-np.abs(media))[:5]
    log.info("Citta': raccordo ECMWF, correzione mediana %.1f gradi; le maggiori: %s", np.median(np.abs(media)),
             ", ".join(f"{CITTA[i]['nome']} {media[i]:+.1f}" for i in peggio))
    return dopo


def controlla_salto(serie, da):
    """Scrive nel registro di quanto cambia la temperatura nel punto in cui si passa da un modello all'altro."""
    prima, dopo = (f"{da + timedelta(hours=h):%Y-%m-%dT%H:00:00Z}" for h in (-3, 0))
    s = [(abs(f[dopo]["t"] - f[prima]["t"]), c["nome"]) for c in CITTA for f in [serie[c["slug"]]] if prima in f and dopo in f]
    if s:
        s.sort(reverse=True)
        log.info("Citta': cambio di modello, salto mediano %.1f gradi; i maggiori: %s", s[len(s) // 2][0],
                 ", ".join(f"{n} {v:.1f}" for v, n in s[:5]))


# ------------------------------------------------------------------ dalla fascia al simbolo
def simbolo(p, s, nubi, tuono, nebbia):
    if tuono and p >= 0.3:
        return "temporale"
    if p >= 0.3:
        if s >= 0.6 * p:
            return "neve"
        if s >= 0.25 * p:
            return "pioggia-neve"
        return "pioggia-forte" if p >= 10 else "pioggia" if p >= 2 else "pioggia-debole"
    if nebbia:
        return "nebbia"
    return "sereno" if nubi < 20 else "poco-nuvoloso" if nubi < 50 else "nuvoloso" if nubi < 85 else "coperto"


def in_serie(fasce, fonte):
    """Trasforma le fasce in valori arrotondati per ogni citta': {slug: {inizio ISO: fascia}}"""
    out = {c["slug"]: {} for c in CITTA}
    for inizio, d in fasce.items():
        iso = f"{inizio:%Y-%m-%dT%H:00:00Z}"
        for i, c in enumerate(CITTA):
            g = lambda k: float(d[k][i])
            # con temperature nettamente positive in citta' la neve del modello arriva come pioggia
            neve = g("s") if g("t") <= 2.5 else 0.0
            f = {"m": fonte, "t": round(g("t"), 1), "tn": round(g("tn"), 1), "tx": round(g("tx"), 1),
                 "p": round(g("p"), 1), "s": round(neve, 1), "w": round(g("w") * 3.6), "g": round(g("g") * 3.6),
                 "d": round(math.degrees(math.atan2(-g("u"), -g("v"))) % 360), "n": round(g("n")),
                 "i": simbolo(g("p"), neve, g("n"), "tuono" in d and bool(d["tuono"][i]),
                              "nebbia" in d and bool(d["nebbia"][i]))}
            f["g"] = max(f["g"], f["w"])
            if "r" in d:
                f["r"] = round(g("r"))
            out[c["slug"]][iso] = f
    return out


GRAVITA = ("temporale", "neve", "pioggia-neve", "pioggia-forte", "pioggia", "pioggia-debole")


def istante(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00"))


def alba_tramonto(giorno, lat, lon):
    """Alba e tramonto in ora italiana (formula semplificata, errore di un paio di minuti)."""
    n = (giorno - date(2000, 1, 1)).days + 0.0008 - lon / 360
    m = math.radians((357.5291 + 0.98560028 * n) % 360)
    c = 1.9148 * math.sin(m) + 0.02 * math.sin(2 * m) + 0.0003 * math.sin(3 * m)
    l = math.radians((math.degrees(m) + c + 282.9372) % 360)
    mezzodi = 2451545.0 + n + 0.0053 * math.sin(m) - 0.0069 * math.sin(2 * l)
    dec = math.asin(math.sin(l) * math.sin(math.radians(23.4397)))
    f = math.radians(lat)
    w = math.degrees(math.acos((math.sin(math.radians(-0.833)) - math.sin(f) * math.sin(dec)) / (math.cos(f) * math.cos(dec))))
    ora = lambda jd: (datetime(2000, 1, 1, 12, tzinfo=UTC) + timedelta(days=jd - 2451545.0)).astimezone(E.ROMA).strftime("%H:%M")
    return ora(mezzodi - w / 360), ora(mezzodi + w / 360)


def giorni(serie, c):
    """Raggruppa le fasce per giorno italiano e calcola il riassunto."""
    gruppi = {}
    for iso in sorted(serie):
        gruppi.setdefault(istante(iso).astimezone(E.ROMA).date(), []).append((iso, serie[iso]))
    out = []
    for g, lista in sorted(gruppi.items()):
        if len(lista) < 8 and out:
            continue  # ultimo giorno incompleto
        f = [x for _, x in lista]
        di_giorno = [x for iso, x in lista if 6 <= istante(iso).astimezone(E.ROMA).hour < 21] or f
        pioggia, neve = sum(x["p"] for x in f), sum(x["s"] for x in f)
        bagnate = [x for x in di_giorno if x["i"] in GRAVITA]
        if bagnate and sum(x["p"] for x in di_giorno) >= 1:
            ico = min((x["i"] for x in bagnate), key=GRAVITA.index)
        elif sum(x["i"] == "nebbia" for x in di_giorno) >= 3:
            ico = "nebbia"
        else:
            ico = simbolo(0, 0, sum(x["n"] for x in di_giorno) / len(di_giorno), False, False)
        vento = max(f, key=lambda x: x["w"])
        alba, tramonto = alba_tramonto(g, c["lat"], c["lon"])
        out.append({"data": g.isoformat(), "tmin": round(min(x["tn"] for x in f)), "tmax": round(max(x["tx"] for x in f)),
                    "pioggia": round(pioggia, 1), "neve": round(neve, 1), "vento": vento["w"], "dir": vento["d"],
                    "raffica": max(x["g"] for x in f), "ico": ico, "intero": len(lista) >= 8, "alba": alba, "tramonto": tramonto,
                    "fonte": "ECMWF" if sum(x["m"] == "E" for x in f) > len(f) / 2 else "ICON-2I",
                    "fasce": [{"da": iso, **{k: v for k, v in x.items() if k not in ("m", "tn", "tx")}} for iso, x in lista]})
    return out


CAMPI_ARCHIVIO = ("t", "tn", "tx", "p", "s", "w", "g", "d", "n", "r", "i")


def archivia(sito=None):
    """Conserva le previsioni di ogni run cosi' come sono uscite. Un problema qui non tocca il sito."""
    cartella = LOCALE.parent / "citta-archivio"
    cartella.mkdir(exist_ok=True)
    for nome, run, serie in da_archiviare:
        try:
            ore = sorted(next(iter(serie.values())))
            d = {"run": f"{run:%Y-%m-%dT%H:00:00Z}", "campi": CAMPI_ARCHIVIO, "fasce": ore,
                 "citta": {s: [[f[o].get(c) for c in CAMPI_ARCHIVIO] for o in ore] for s, f in serie.items()}}
            (cartella / nome).write_bytes(gzip.compress(json.dumps(d, separators=(",", ":")).encode("utf-8"), mtime=0))
            if sito:
                sito.crea(f"{sito.base}/{CARTELLA}/archivio")
                sito.carica(cartella / nome, f"{CARTELLA}/archivio/{nome}")
            log.info("Citta': previsione archiviata (%s)", nome)
        except Exception as e:
            log.error("Citta': archivio non aggiornato per %s: %s. Le previsioni sul sito sono a posto.", nome, e)


# ------------------------------------------------------------------ giro
def piu_recente(pronto, fatto):
    r = datetime.now(UTC)
    r = r.replace(hour=r.hour // 12 * 12, minute=0, second=0, microsecond=0)
    for _ in range(3):
        if f"{r:%Y-%m-%dT%H:00:00Z}" <= fatto:
            return None
        if pronto(r):
            return r
        r -= timedelta(hours=12)
    nome = "ICON-2I" if pronto is icon_pronto else "ECMWF"
    log.warning("Citta': nessun run %s utilizzabile da oltre un giorno (%s)", nome, motivo.get(nome, "?"))
    return None


def aggiorna(stato):
    """Scarica cio' che e' nuovo e lo unisce alla serie. True se lo stato e' cambiato."""
    serie, cambiato = stato.setdefault("serie", {}), False
    for c in CITTA:
        serie.setdefault(c["slug"], {})

    def unisci(nuove, da):
        iso = f"{da:%Y-%m-%dT%H:00:00Z}"
        for s, fasce in nuove.items():
            serie[s] = {k: v for k, v in serie[s].items() if k < iso}
            serie[s].update(fasce)

    vecchio_icon = stato.get("icon", "")
    try:
        r = piu_recente(icon_pronto, vecchio_icon)
        if r:
            log.info("Citta': scarico ICON-2I, run %s", E.testo_run(r))
            inizio = time.time()
            nuove = in_serie(icon_fasce(r), "I")
            da_archiviare.append((f"{r:%Y%m%d%H}-icon2i.json.gz", r, nuove))
            fine = f"{r + timedelta(hours=72):%Y-%m-%dT%H:00:00Z}"
            code = {s: {k: v for k, v in f.items() if k >= fine} for s, f in serie.items()}  # tiene i giorni ECMWF
            unisci(nuove, r)
            for s in code:
                serie[s].update(code[s])
            stato["icon"], cambiato = f"{r:%Y-%m-%dT%H:00:00Z}", True
            log.info("Citta': ICON-2I elaborato in %.0f secondi", time.time() - inizio)
    except DatiNonPronti as e:
        log.info("Citta': ICON-2I non ancora completo, riprovo (%s)", str(e)[-100:])
    except Exception as e:
        log.error("Citta': ICON-2I: %s. Restano valide le ultime previsioni.", e)
    if not stato.get("icon"):
        return False
    try:
        # se ICON-2I e' avanzato, ECMWF gia' usato va bene lo stesso: copre comunque i giorni successivi
        r = piu_recente(ec_pronto, stato.get("ecmwf", "") if stato.get("metodo") == METODO else "")
        if r:
            log.info("Citta': scarico ECMWF, run %s", E.testo_run(r))
            inizio = time.time()
            # se ICON-2I restasse fermo per giorni, ECMWF parte comunque dalla sua prima fascia
            da = max(istante(stato["icon"]) + timedelta(hours=72), r + timedelta(hours=3))
            fasce = ec_fasce(r, max(da - timedelta(hours=SOVRAPPOSTE), r + timedelta(hours=3)))
            # in archivio va la previsione originale di ECMWF, comprese le ore in comune con ICON-2I
            da_archiviare.append((f"{r:%Y%m%d%H}-ecmwf.json.gz", r, in_serie(fasce, "E")))
            unisci(in_serie(raccorda(fasce, serie, da), "E"), da)
            controlla_salto(serie, da)
            stato["metodo"] = METODO
            stato["ecmwf"], cambiato = f"{r:%Y-%m-%dT%H:00:00Z}", True
            log.info("Citta': ECMWF elaborato in %.0f secondi", time.time() - inizio)
    except CampoMancante as e:
        log.error("Citta': %s. Lo script va aggiornato; restano valide le ultime previsioni.", e)
    except DatiNonPronti as e:
        log.info("Citta': ECMWF non ancora completo, riprovo (%s)", str(e)[-100:])
    except Exception as e:
        log.error("Citta': ECMWF: %s. Restano valide le ultime previsioni.", e)
    return cambiato


def prepara(stato):
    """Scrive i file da pubblicare; l'indice e lo stato vanno caricati per ultimi."""
    oggi = datetime.now(E.ROMA).replace(hour=0, minute=0, second=0, microsecond=0)
    limite = f"{oggi.astimezone(UTC):%Y-%m-%dT%H:00:00Z}"
    shutil.rmtree(LOCALE, ignore_errors=True)
    LOCALE.mkdir()
    testata = {"aggiornato": f"{datetime.now(UTC):%Y-%m-%dT%H:%M:%SZ}", "icon": stato["icon"], "ecmwf": stato.get("ecmwf", "")}
    indice, nomi = {**testata, "citta": []}, []
    for c in CITTA:
        s = stato["serie"][c["slug"]] = {k: v for k, v in stato["serie"][c["slug"]].items() if k >= limite}
        gg = giorni(s, c)
        if not gg:
            raise RuntimeError(f"nessuna previsione per {c['nome']}")
        E.scrivi_json(LOCALE / (c["slug"] + ".json"), {**testata, "nome": c["nome"], "regione": c["regione"], "giorni": gg})
        nomi.append(c["slug"] + ".json")
        indice["citta"].append({"s": c["slug"], "n": c["nome"], "r": c["regione"]})
    E.scrivi_json(LOCALE / "indice.json", indice)
    E.scrivi_json(LOCALE / STATO, stato)
    return nomi + ["indice.json", STATO]


def giro(cfg):
    con_sito = bool(cfg["sftp"]["server"].strip() and cfg["sftp"]["password"])
    sito = None
    try:
        if con_sito:
            sito = E.Sito(cfg)
            base = f"{sito.base}/{CARTELLA}"
            sito.crea(base)
            try:
                with sito.f.open(f"{base}/{STATO}") as h:
                    h.prefetch()
                    stato = json.loads(h.read().decode("utf-8"))
            except (FileNotFoundError, ValueError):
                stato = {}
            log.info("Collegamento al sito: OK")
            sito.chiudi()  # lo scaricamento dei modelli dura minuti: ci si ricollega per pubblicare
            sito = None
        else:
            stato = E.leggi_json(LOCALE / STATO)
        if not aggiorna(stato):
            log.info("Citta': nessuna novita'")
            return
        nomi = prepara(stato)
        log.info("Citta': previsioni pronte per %d localita'", len(CITTA))
        if not con_sito:
            archivia()
            log.info("SFTP non configurato: previsioni create solo qui, nella cartella citta-dati.")
            return
        sito = E.Sito(cfg)
        for n in nomi:
            sito.carica(LOCALE / n, f"{CARTELLA}/{n}")
        log.info("Citta': ICON-2I %s, ECMWF %s PUBBLICATO sul sito", stato["icon"][:13], stato.get("ecmwf", "-")[:13])
        archivia(sito)
    except paramiko.AuthenticationException:
        log.error("SFTP: utente o password rifiutati. Controlla i Secrets su GitHub o impostazioni.ini.")
    except Exception as e:
        log.error("Citta': %s. Restano online le ultime previsioni.", e)
    finally:
        if sito:
            sito.chiudi()


def main():
    f = logging.Formatter("%(asctime)s  %(levelname)-7s  %(message)s", "%d/%m/%Y %H:%M")
    for h in (logging.StreamHandler(sys.stdout),
              logging.handlers.RotatingFileHandler(QUI / "eosmeteo-citta.log", maxBytes=500_000, backupCount=3, encoding="utf-8")):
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
    log.info("Giro citta' iniziato")
    giro(E.impostazioni())
    log.info("Giro citta' finito")
    logging.shutdown()
    if sys.stdin and sys.stdin.isatty():
        input("Premi Invio per chiudere.")
    os._exit(1 if E.conta.errori else 0)


if __name__ == "__main__":
    main()
