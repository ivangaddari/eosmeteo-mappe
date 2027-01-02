# -*- coding: utf-8 -*-
"""
EosMeteo - Meteo citta': previsioni automatiche per capoluoghi, mare, montagna, laghi e molte localita' sarde.
Versione 1.6 - un run ICON-2I con ore mancanti alla fonte viene scartato: restano le previsioni del run precedente
Versione 1.5 - ICON-2I si aggiorna anche se nel run mancano quota e terra/mare: sono fisse, si riprendono da un run precedente
Versione 1.4 - 398 localita' in piu'; una localita' nuova non ferma piu' quelle gia' online
Versione 1.3 - raccorda le temperature di ECMWF a quelle di ICON-2I; conserva ogni previsione in citta/archivio (servira' a "Il tuo giorno")

Primi 3 giorni: ICON-2I (ItaliaMeteo, 2 km). Giorni successivi, fino al sesto: ECMWF IFS (9 km).
Per ogni citta' sceglie il punto del modello piu' rappresentativo (terraferma, quota simile) e corregge la
temperatura in base alla differenza di quota. Usa le funzioni di eosmeteo_mappe.py, che deve stare accanto.
USO: doppio clic, oppure dal pianificatore di GitHub. Impostazioni in impostazioni.ini, come per le mappe.
"""
import gzip, json, math, os, re, shutil, sys, threading, time, unicodedata, zlib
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

# coordinate e quote: GeoNames (CC BY 4.0); sette da OpenStreetMap (ODbL) con quota Copernicus DEM. Si possono aggiungere righe: al primo giro i dati arrivano da soli
ELENCO += """
Abano Terme|Veneto|45.3575|11.7873|12
Abbasanta|Sardegna|40.1281|8.8176|317
Abetone|Toscana|44.1459|10.6641|1373
Acireale|Sicilia|37.6089|15.1658|155
Acqui Terme|Piemonte|44.6755|8.4693|161
Aglientu|Sardegna|41.0791|9.1127|438
Agnone|Molise|41.8104|14.3752|817
Agropoli|Campania|40.3492|14.9907|21
Alà dei Sardi|Sardegna|40.6501|9.3278|663
Alagna Valsesia|Piemonte|45.8518|7.9375|1170
Alassio|Liguria|44.0039|8.1671|12
Alba|Piemonte|44.6999|8.0347|178
Alba Adriatica|Abruzzo|42.8318|13.9259|5
Albenga|Liguria|44.05|8.2183|4
Alberobello|Puglia|40.7845|17.2362|417
Ales|Sardegna|39.7683|8.8152|186
Altamura|Puglia|40.8266|16.5495|475
Amalfi|Campania|40.6349|14.6024|25
Amantea|Calabria|39.1266|16.0751|13
Andalo|Trentino-Alto Adige|46.1665|11.0043|1024
Anzio|Lazio|41.4526|12.6216|20
Aprica|Lombardia|46.1522|10.1488|1176
Arabba|Veneto|46.4972|11.8741|1605
Arbus|Sardegna|39.5262|8.5997|297
Aritzo|Sardegna|39.959|9.1927|811
Arona|Piemonte|45.7589|8.5572|213
Arzachena|Sardegna|41.0762|9.3905|54
Asiago|Veneto|45.8759|11.5122|1000
Assemini|Sardegna|39.2912|8.9988|8
Assisi|Umbria|43.0667|12.6211|410
Auronzo di Cadore|Veneto|46.5592|12.4246|887
Avezzano|Abruzzo|42.029|13.4264|688
Avola|Sicilia|36.9084|15.1394|34
Badesi|Sardegna|40.9646|8.8824|82
Bagheria|Sicilia|38.0789|13.5124|80
Bardolino|Veneto|45.5411|10.733|119
Bardonecchia|Piemonte|45.0746|6.6989|1293
Bari Sardo|Sardegna|39.8413|9.6461|45
Barolo|Piemonte|44.6109|7.9428|298
Barumini|Sardegna|39.7022|9.0034|202
Bassano del Grappa|Veneto|45.7666|11.7274|112
Battipaglia|Campania|40.6086|14.9821|78
Baunei|Sardegna|40.0313|9.6637|482
Bellagio|Lombardia|45.9877|9.2618|227
Bellaria-Igea Marina|Emilia-Romagna|44.1425|12.4715|5
Berchidda|Sardegna|40.7848|9.1651|276
Bibione|Veneto|45.6356|13.0362|5
Bitti|Sardegna|40.4796|9.384|522
Bobbio|Emilia-Romagna|44.7683|9.3841|293
Bolsena|Lazio|42.6433|11.9851|316
Bonorva|Sardegna|40.4184|8.7683|500
Bordighera|Liguria|43.7806|7.6645|11
Borgosesia|Piemonte|45.7204|8.2747|414
Bormio|Lombardia|46.4672|10.3701|1204
Bosa|Sardegna|40.2993|8.4983|18
Bra|Piemonte|44.6978|7.8513|283
Bracciano|Lazio|42.1027|12.1656|314
Bressanone|Trentino-Alto Adige|46.715|11.656|563
Brunico|Trentino-Alto Adige|46.7994|11.9343|829
Buddusò|Sardegna|40.5772|9.2584|692
Budoni|Sardegna|40.7047|9.7038|7
Buggerru|Sardegna|39.3983|8.4019|35
Busto Arsizio|Lombardia|45.6113|8.8491|229
Cabras|Sardegna|39.9287|8.5324|7
Cala Gonone|Sardegna|40.2809|9.6297|52
Calangianus|Sardegna|40.9203|9.1934|499
Calasetta|Sardegna|39.107|8.368|28
Camigliatello Silano|Calabria|39.3409|16.4415|1272
Camogli|Liguria|44.3494|9.1549|35
Campitello Matese|Molise|41.4619|14.3935|1438
Campo di Giove|Abruzzo|42.0101|14.0394|1067
Campomarino|Molise|41.9569|15.0355|54
Canazei|Trentino-Alto Adige|46.4763|11.7693|1445
Caorle|Veneto|45.5966|12.8758|1
Capalbio|Toscana|42.4534|11.4217|168
Capoterra|Sardegna|39.1752|8.972|50
Capri|Campania|40.5507|14.2426|142
Carloforte|Sardegna|39.1408|8.3039|2
Carpi|Emilia-Romagna|44.7824|10.8777|28
Cassino|Lazio|41.4858|13.8284|40
Castellabate|Campania|40.2978|14.9521|23
Castellammare del Golfo|Sicilia|38.0265|12.8818|42
Castelnovo ne' Monti|Emilia-Romagna|44.4356|10.4033|711
Castelsardo|Sardegna|40.9126|8.7145|52
Castiadas|Sardegna|39.237|9.4998|167
Castiglione del Lago|Umbria|43.1246|12.0398|264
Castiglione della Pescaia|Toscana|42.7685|10.8775|95
Castrignano del Capo|Puglia|39.8328|18.3509|123
Cattolica|Emilia-Romagna|43.9618|12.7363|11
Cavalese|Trentino-Alto Adige|46.2905|11.4586|989
Cavallino-Treporti|Veneto|45.4537|12.4573|3
Cecina|Toscana|43.3062|10.5173|8
Cefalù|Sicilia|38.0386|14.0229|42
Cerignola|Puglia|41.2652|15.8956|126
Cervia|Emilia-Romagna|44.262|12.3481|3
Cervinia|Valle d'Aosta|45.9339|7.6318|2050
Cesenatico|Emilia-Romagna|44.1999|12.3991|3
Champoluc|Valle d'Aosta|45.8316|7.726|1559
Châtillon|Valle d'Aosta|45.7499|7.6167|513
Chiavari|Liguria|44.3177|9.3224|7
Chiavenna|Lombardia|46.3206|9.3982|327
Chioggia|Veneto|45.2186|12.2777|5
Cirò Marina|Calabria|39.3688|17.1248|8
Città di Castello|Umbria|43.4656|12.2375|281
Cividale del Friuli|Friuli-Venezia Giulia|46.0902|13.4286|122
Civitanova Marche|Marche|43.3049|13.7207|16
Civitavecchia|Lazio|42.0932|11.7967|22
Cles|Trentino-Alto Adige|46.3629|11.0328|666
Clusone|Lombardia|45.8866|9.9465|600
Cogne|Valle d'Aosta|45.6074|7.358|1559
Comacchio|Emilia-Romagna|44.6948|12.1819|2
Conegliano|Veneto|45.888|12.302|63
Cortina d'Ampezzo|Veneto|46.5369|12.139|1205
Cortona|Toscana|43.2747|11.9853|503
Corvara in Badia|Trentino-Alto Adige|46.5504|11.8734|1532
Costa Rei|Sardegna|39.2561|9.5758|37
Courmayeur|Valle d'Aosta|45.7966|6.9689|1224
Crema|Lombardia|45.3626|9.6818|77
Cuglieri|Sardegna|40.188|8.5681|459
Decimomannu|Sardegna|39.3103|8.9696|11
Desenzano del Garda|Lombardia|45.4713|10.5356|88
Desulo|Sardegna|40.0146|9.2306|914
Diamante|Calabria|39.6807|15.8217|43
Diano Marina|Liguria|43.9109|8.0803|6
Dobbiaco|Trentino-Alto Adige|46.7288|12.2223|1217
Dolianova|Sardegna|39.3779|9.177|225
Domodossola|Piemonte|46.1165|8.2931|284
Domus de Maria|Sardegna|38.9445|8.8625|73
Dorgali|Sardegna|40.2922|9.587|380
Edolo|Lombardia|46.178|10.3332|672
Empoli|Toscana|43.718|10.9476|31
Erice|Sicilia|38.0378|12.5878|762
Fabriano|Marche|43.3394|12.9033|315
Faenza|Emilia-Romagna|44.2901|11.8795|41
Falcade|Veneto|46.3566|11.8721|1148
Fano|Marche|43.8405|13.0167|14
Fasano|Puglia|40.8362|17.3601|120
Favignana|Sicilia|37.9295|12.3296|17
Finale Ligure|Liguria|44.1695|8.3436|12
Fiumicino|Lazio|41.7709|12.2366|1
Fluminimaggiore|Sardegna|39.4388|8.4976|79
Folgaria|Trentino-Alto Adige|45.9154|11.1682|1151
Foligno|Umbria|42.9549|12.7027|242
Follonica|Toscana|42.9278|10.7645|11
Fonni|Sardegna|40.1193|9.2535|979
Foppolo|Lombardia|46.043|9.7577|1613
Formia|Lazio|41.2563|13.6089|8
Forni di Sopra|Friuli-Venezia Giulia|46.4203|12.5831|877
Forte dei Marmi|Toscana|43.9639|10.1748|3
Francavilla al Mare|Abruzzo|42.4216|14.2822|13
Frascati|Lazio|41.8091|12.6794|326
Fregene|Lazio|41.8505|12.1967|4
Gabicce Mare|Marche|43.9647|12.7564|15
Gaeta|Lazio|41.2141|13.5708|9
Gallipoli|Puglia|40.0559|17.9909|16
Garda|Veneto|45.5789|10.7176|92
Gargnano|Lombardia|45.6859|10.6587|107
Gavoi|Sardegna|40.1613|9.1946|770
Gela|Sicilia|37.0738|14.2404|33
Ghilarza|Sardegna|40.1212|8.8361|292
Giardini-Naxos|Sicilia|37.8276|15.2671|19
Giba|Sardegna|39.0715|8.6358|64
Ginosa|Puglia|40.5769|16.7566|254
Gioia Tauro|Calabria|38.4251|15.8975|37
Giulianova|Abruzzo|42.7538|13.9665|2
Golfo Aranci|Sardegna|41.0065|9.6145|14
Gonnesa|Sardegna|39.2653|8.4704|44
Grado|Friuli-Venezia Giulia|45.6777|13.4032|0
Gravina in Puglia|Puglia|40.8175|16.4191|368
Gressoney-Saint-Jean|Valle d'Aosta|45.7727|7.828|1383
Gubbio|Umbria|43.35|12.5731|487
Guspini|Sardegna|39.5395|8.635|141
Imola|Emilia-Romagna|44.3592|11.7132|47
Ischia|Campania|40.7379|13.9486|25
Iseo|Lombardia|45.6588|10.0502|197
Isili|Sardegna|39.7395|9.1111|507
Isola di Capo Rizzuto|Calabria|38.9584|17.0924|90
Ittiri|Sardegna|40.5915|8.5698|393
Ivrea|Piemonte|45.4672|7.8762|265
Jerzu|Sardegna|39.7929|9.5178|490
Jesi|Marche|43.5214|13.2437|95
Jesolo|Veneto|45.5069|12.6469|6
La Maddalena|Sardegna|41.2142|9.4083|5
La Thuile|Valle d'Aosta|45.7137|6.951|1465
Laconi|Sardegna|39.8533|9.052|515
Ladispoli|Lazio|41.9507|12.075|8
Lamezia Terme|Calabria|38.9626|16.3094|165
Lampedusa|Sicilia|35.5014|12.6096|14
Lanciano|Abruzzo|42.2272|14.3902|281
Lazise|Veneto|45.505|10.7392|86
Legnano|Lombardia|45.5979|8.9151|206
Lerici|Liguria|44.0759|9.9112|12
Levanto|Liguria|44.1742|9.6167|13
Levico Terme|Trentino-Alto Adige|46.0122|11.3043|523
Licata|Sicilia|37.1027|13.9397|14
Lignano Sabbiadoro|Friuli-Venezia Giulia|45.6759|13.1173|6
Limone Piemonte|Piemonte|44.2009|7.5786|1017
Limone sul Garda|Lombardia|45.8145|10.7928|87
Lipari|Sicilia|38.4674|14.954|13
Livigno|Lombardia|46.5363|10.1335|1819
Loceri|Sardegna|39.8582|9.5837|213
Locorotondo|Puglia|40.7566|17.3239|384
Locri|Calabria|38.2387|16.2596|16
Loiri Porto San Paolo|Sardegna|40.8426|9.4982|86
Lovere|Lombardia|45.8138|10.07|215
Luino|Lombardia|46.0018|8.7451|209
Luogosanto|Sardegna|41.0468|9.2055|350
Luras|Sardegna|40.9364|9.1748|510
Macomer|Sardegna|40.2623|8.7673|568
Macugnaga|Piemonte|45.9693|7.9678|1315
Madesimo|Lombardia|46.4282|9.3442|1405
Madonna di Campiglio|Trentino-Alto Adige|46.2267|10.8258|1553
Malcesine|Veneto|45.7614|10.8086|88
Malles Venosta|Trentino-Alto Adige|46.6879|10.5465|1031
Mamoiada|Sardegna|40.2149|9.2819|645
Mandas|Sardegna|39.6551|9.1296|480
Manfredonia|Puglia|41.6307|15.9188|19
Maratea|Basilicata|39.9993|15.7154|179
Marina di Camerota|Campania|40.0036|15.3672|42
Marina di Ragusa|Sicilia|36.7858|14.5547|23
Marsala|Sicilia|37.7992|12.4367|20
Martina Franca|Puglia|40.7035|17.3381|427
Mazara del Vallo|Sicilia|37.6553|12.5899|17
Melfi|Basilicata|40.9957|15.6558|529
Menaggio|Lombardia|46.0207|9.2391|207
Merano|Trentino-Alto Adige|46.6682|11.1595|310
Metaponto|Basilicata|40.3714|16.8112|10
Milazzo|Sicilia|38.2201|15.2402|13
Modica|Sicilia|36.8587|14.7597|322
Moena|Trentino-Alto Adige|46.3766|11.6594|1175
Mogoro|Sardegna|39.6842|8.7766|142
Molfetta|Puglia|41.2004|16.599|27
Mondovì|Piemonte|44.396|7.8176|418
Mondragone|Campania|41.114|13.8916|8
Monopoli|Puglia|40.9492|17.2972|26
Monserrato|Sardegna|39.2564|9.1444|8
Montalcino|Toscana|43.054|11.4885|565
Monte Argentario|Toscana|42.4345|11.1195|28
Montecatini-Terme|Toscana|43.8815|10.7723|30
Montepulciano|Toscana|43.1|11.787|492
Monterosso al Mare|Liguria|44.1467|9.6549|12
Monti|Sardegna|40.8072|9.3255|289
Muravera|Sardegna|39.4197|9.5747|15
Nardò|Puglia|40.1795|18.0317|47
Nettuno|Lazio|41.4579|12.6639|12
Nicolosi|Sicilia|37.6215|15.0279|758
Norcia|Umbria|42.791|13.096|604
Noto|Sicilia|36.8924|15.0698|138
Nova Siri Scalo|Basilicata|40.1318|16.6359|12
Numana|Marche|43.5114|13.6212|26
Oliena|Sardegna|40.2762|9.4019|317
Orbetello|Toscana|42.4416|11.2214|1
Orgosolo|Sardegna|40.2053|9.3544|605
Orosei|Sardegna|40.3783|9.6925|14
Orta San Giulio|Piemonte|45.7973|8.4144|329
Ortisei|Trentino-Alto Adige|46.576|11.6718|1238
Ortona|Abruzzo|42.3509|14.4034|74
Orune|Sardegna|40.4079|9.3696|755
Orvieto|Umbria|42.7192|12.1125|315
Oschiri|Sardegna|40.7198|9.101|205
Ostuni|Puglia|40.7291|17.5768|236
Otranto|Puglia|40.1479|18.4868|5
Ozieri|Sardegna|40.5863|9.0034|380
Padru|Sardegna|40.7662|9.521|163
Paestum|Campania|40.4066|14.9976|9
Palau|Sardegna|41.1794|9.3819|11
Palinuro|Campania|40.0368|15.2881|59
Pantelleria|Sicilia|36.8284|11.9461|44
Perdasdefogu|Sardegna|39.6796|9.4408|600
Pescasseroli|Abruzzo|41.8034|13.7871|1153
Peschici|Puglia|41.9452|16.0161|100
Peschiera del Garda|Veneto|45.4391|10.6861|82
Piancavallo|Friuli-Venezia Giulia|46.1093|12.5191|1288
Piazza Armerina|Sicilia|37.3842|14.3692|703
Pietrasanta|Toscana|43.9595|10.2278|12
Pinerolo|Piemonte|44.8853|7.3313|379
Pineto|Abruzzo|42.6088|14.0664|6
Piombino|Toscana|42.9255|10.5259|26
Pizzo|Calabria|38.7526|16.187|6
Policoro|Basilicata|40.2128|16.6779|25
Polignano a Mare|Puglia|40.9922|17.2215|32
Ponte di Legno|Lombardia|46.259|10.5105|1247
Ponza|Lazio|40.8954|12.9589|26
Porto Cervo|Sardegna|41.1406|9.5327|18
Porto Cesareo|Puglia|40.2623|17.899|5
Porto Empedocle|Sicilia|37.2894|13.5249|70
Porto Recanati|Marche|43.433|13.6616|3
Porto Torres|Sardegna|40.8338|8.4053|22
Portoferraio|Toscana|42.8123|10.313|2
Portofino|Liguria|44.3035|9.2094|11
Portoscuso|Sardegna|39.2074|8.3809|31
Posada|Sardegna|40.632|9.719|6
Positano|Campania|40.6283|14.4843|120
Pozzallo|Sicilia|36.7303|14.8467|11
Pozzuoli|Campania|40.8439|14.0952|28
Praia a Mare|Calabria|39.8941|15.7842|17
Predazzo|Trentino-Alto Adige|46.3114|11.5996|1009
Procida|Campania|40.7564|14.0146|34
Pula|Sardegna|39.0073|9.0022|13
Quartu Sant'Elena|Sardegna|39.2293|9.25|33
Rapallo|Liguria|44.3496|9.228|11
Riccione|Emilia-Romagna|43.9994|12.6569|9
Riva del Garda|Trentino-Alto Adige|45.8858|10.8412|81
Roccaraso|Abruzzo|41.8487|14.0785|1248
Roccella Ionica|Calabria|38.3212|16.3969|16
Rodi Garganico|Puglia|41.9275|15.8822|62
Roseto degli Abruzzi|Abruzzo|42.6716|14.0148|7
Rosolina|Veneto|45.0767|12.2298|0
Rossano|Calabria|39.5762|16.6345|271
Rovereto|Trentino-Alto Adige|45.8904|11.0405|202
Sabaudia|Lazio|41.3002|13.0282|19
Sadali|Sardegna|39.8146|9.2725|766
Saint-Vincent|Valle d'Aosta|45.7508|7.6482|571
Salò|Lombardia|45.6069|10.5205|79
Salsomaggiore Terme|Emilia-Romagna|44.8159|9.9864|152
Saluzzo|Piemonte|44.6467|7.4931|348
Samassi|Sardegna|39.4821|8.9054|54
San Benedetto del Tronto|Marche|42.9568|13.8768|7
San Candido|Trentino-Alto Adige|46.7324|12.2785|1177
San Felice Circeo|Lazio|41.2372|13.0942|9
San Gavino Monreale|Sardegna|39.5501|8.7906|60
San Gimignano|Toscana|43.4738|11.0297|264
San Giovanni in Fiore|Calabria|39.2545|16.697|1017
San Giovanni Rotondo|Puglia|41.7064|15.7277|570
San Martino di Castrozza|Trentino-Alto Adige|46.2623|11.8028|1474
San Teodoro|Sardegna|40.7735|9.6693|9
San Vero Milis|Sardegna|40.0138|8.5983|14
San Vincenzo|Toscana|43.0906|10.5425|7
San Vito Chietino|Abruzzo|42.2901|14.4427|144
San Vito Lo Capo|Sicilia|38.1739|12.736|11
Sanremo|Liguria|43.8173|7.7772|22
Sant'Antioco|Sardegna|39.0702|8.4524|28
Santa Margherita Ligure|Liguria|44.3346|9.212|9
Santa Marinella|Lazio|42.0343|11.8542|11
Santa Teresa Gallura|Sardegna|41.2386|9.1887|24
Santadi|Sardegna|39.0936|8.7126|115
Sappada|Friuli-Venezia Giulia|46.5666|12.6842|1251
Sapri|Campania|40.0746|15.6321|9
Scalea|Calabria|39.806|15.7964|7
Scanno|Abruzzo|41.9044|13.8796|997
Sciacca|Sicilia|37.5069|13.084|69
Scilla|Calabria|38.252|15.7184|101
Selargius|Sardegna|39.2578|9.1632|13
Selva di Val Gardena|Trentino-Alto Adige|46.5547|11.7604|1567
Senigallia|Marche|43.7163|13.2088|6
Senorbì|Sardegna|39.5334|9.1317|199
Serramanna|Sardegna|39.4233|8.9224|45
Sestola|Emilia-Romagna|44.2299|10.7735|993
Sestri Levante|Liguria|44.2732|9.3968|5
Sestriere|Piemonte|44.9586|6.8775|2041
Seui|Sardegna|39.8391|9.3235|780
Siliqua|Sardegna|39.301|8.8058|64
Siniscola|Sardegna|40.5734|9.6969|30
Sirmione|Lombardia|45.4974|10.6051|91
Sirolo|Marche|43.5225|13.615|97
Sorgono|Sardegna|40.026|9.102|677
Sorrento|Campania|40.6268|14.3777|69
Sorso|Sardegna|40.7995|8.5757|131
Soverato|Calabria|38.685|16.5499|9
Sperlonga|Lazio|41.259|13.433|10
Spoleto|Umbria|42.7407|12.739|326
Stintino|Sardegna|40.952|8.2198|33
Stresa|Piemonte|45.8816|8.5383|218
Sulmona|Abruzzo|42.0495|13.9258|410
Susa|Piemonte|45.1368|7.0581|487
Taormina|Sicilia|37.8536|15.2885|215
Tarquinia|Lazio|42.2542|11.7566|128
Tarvisio|Friuli-Venezia Giulia|46.5057|13.5869|787
Telti|Sardegna|40.8757|9.3533|320
Terminillo|Lazio|42.4568|12.9773|1610
Termoli|Molise|41.9999|14.9939|30
Terracina|Lazio|41.2917|13.2436|3
Terralba|Sardegna|39.7206|8.635|13
Teulada|Sardegna|38.9666|8.7715|50
Thiesi|Sardegna|40.524|8.72|461
Tivoli|Lazio|41.9595|12.8016|241
Todi|Umbria|42.7788|12.412|340
Tolmezzo|Friuli-Venezia Giulia|46.4|13.0205|312
Tonara|Sardegna|40.0247|9.172|895
Tremezzina|Lombardia|45.973|9.1908|237
Treviglio|Lombardia|45.5208|9.591|128
Trinità d'Agultu|Sardegna|40.9859|8.9138|357
Tropea|Calabria|38.6745|15.895|67
Ugento|Puglia|39.9272|18.1583|89
Valledoria|Sardegna|40.9287|8.8232|15
Varazze|Liguria|44.3641|8.5963|73
Varenna|Lombardia|46.0108|9.2846|275
Vasto|Abruzzo|42.1115|14.7065|149
Ventimiglia|Liguria|43.7896|7.6087|10
Viareggio|Toscana|43.8669|10.2502|4
Vico Equense|Campania|40.6598|14.4339|165
Vieste|Puglia|41.8821|16.1714|16
Vigevano|Lombardia|45.3141|8.8544|112
Villanova Monteleone|Sardegna|40.5026|8.4711|573
Villaputzu|Sardegna|39.4406|9.5756|16
Villasimius|Sardegna|39.1448|9.5182|36
Vipiteno|Trentino-Alto Adige|46.8931|11.4296|946
Volterra|Toscana|43.4025|10.8615|529"""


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
    if run.hour not in (0, 12) or run in scartati:
        return False
    try:
        for c in ICON_CAMPI:
            E.FileOrario(run, c)
        return True
    except (DatiNonPronti, RuntimeError) as e:
        motivo["ICON-2I"] = str(e)[-160:]
        return False


class RunIncompleto(DatiNonPronti):
    """Alla fonte mancano delle ore: il run non si usa, inventarle potrebbe nascondere una raffica o un temporale."""


scartati = set()  # run ICON-2I incompleti trovati in questo giro
punti_noti = {}  # punti del modello gia' scelti, conservati insieme allo stato


def icon_punti(run):
    """Punto del modello e sua quota per ogni citta'. Quota e terra/mare non cambiano da un run all'altro:
    se in questo run mancano si usano quelle di un run precedente, e in ultimo i punti scelti l'ultima volta."""
    firma = f"{zlib.crc32(ELENCO.encode('utf-8')):08x}"
    for k in range(6):  # la fonte conserva circa tre giorni
        r = run - timedelta(hours=12 * k)
        try:
            fisso = {c: E.FileOrario(r, c).leggi(0) for c in ("HSURF", "FR_LAND")}
        except (DatiNonPronti, RuntimeError):
            continue
        lat, lon = coordinate(fisso["HSURF"])
        quota, terra = leggi(fisso["HSURF"], r), leggi(fisso["FR_LAND"], r)
        controlla("quota", quota, -500, 5000)
        punti, q = scegli_punti(lat, lon, quota, percento(terra) / 100)
        if k:
            log.info("ICON-2I: quota e terra/mare assenti in questo run, riprese dal run %s", E.testo_run(r))
        punti_noti.clear()
        punti_noti.update(firma=firma, n=len(lat), punti=[int(x) for x in punti], quota=[round(float(x), 1) for x in q])
        return punti, q, len(lat)
    if punti_noti.get("firma") == firma:
        log.info("ICON-2I: quota e terra/mare assenti alla fonte, uso i punti gia' scelti")
        return np.array(punti_noti["punti"]), np.array(punti_noti["quota"], float), punti_noti["n"]
    raise DatiNonPronti("ICON-2I: quota e terra/mare non disponibili")


def stessa_griglia(blob, punti, n):
    """I punti scelti valgono solo se la griglia e' la stessa: devono cadere accanto alle citta'."""
    lat, lon = coordinate(blob)
    if len(lat) != n:
        raise RuntimeError("la griglia di ICON-2I e' cambiata")
    lo = (lon[punti] + 180) % 360 - 180
    km = np.hypot((lat[punti] - LA) * 111.2, (lo - LO) * 111.2 * np.cos(np.radians(LA)))
    if km.max() > 8:
        raise RuntimeError(f"ICON-2I: punto a {km.max():.0f} km dalla citta', la griglia e' cambiata")


def icon_fasce(run):
    """Fasce di 3 ore dal run ICON-2I: {inizio: {campo: valori per citta'}}"""
    punti, q, n = icon_punti(run)
    correzione = (q - QUOTA) * GRADI_PER_METRO
    log.info("ICON-2I: differenza di quota punto-citta', mediana %.0f m, massima %.0f m",
             np.median(np.abs(q - QUOTA)), np.abs(q - QUOTA).max())

    def prendi(campo):  # in un filo separato: solo byte, nessuna decodifica
        f = E.FileOrario(run, campo)
        try:
            return [f.leggi(h) for h in ICON_CAMPI[campo]]
        except RuntimeError as e:
            if "manca la scadenza" in str(e):
                raise RunIncompleto(str(e)) from e
            raise

    d = {}
    with ThreadPoolExecutor(3) as fili:
        attese = {c: fili.submit(prendi, c) for c in ICON_CAMPI}
        for c in ICON_CAMPI:
            blob = attese.pop(c).result()
            if c == "T_2M":
                stessa_griglia(blob[0], punti, n)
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

    # localita' appena aggiunte: si riprende l'ultimo run di tutti e due i modelli, anche se gia' usato
    nuove_loc = [c["nome"] for c in CITTA if not serie[c["slug"]]]
    if nuove_loc:
        log.info("Citta': %d localita' nuove, riprendo gli ultimi dati per tutte", len(nuove_loc))
    punti_noti.clear()
    punti_noti.update(stato.get("punti") or {})
    vecchio_icon = "" if nuove_loc else stato.get("icon", "")
    try:
        scartati.clear()
        r = piu_recente(icon_pronto, vecchio_icon)
        fasce_icon = None
        while r and fasce_icon is None:
            log.info("Citta': scarico ICON-2I, run %s", E.testo_run(r))
            inizio = time.time()
            try:
                fasce_icon = icon_fasce(r)
            except RunIncompleto as e:
                log.warning("Citta': run ICON-2I %s incompleto alla fonte (%s), non lo uso", E.testo_run(r), e)
                scartati.add(r)
                r = piu_recente(icon_pronto, vecchio_icon)
        if r:
            nuove = in_serie(fasce_icon, "I")
            da_archiviare.append((f"{r:%Y%m%d%H}-icon2i.json.gz", r, nuove))
            fine = f"{r + timedelta(hours=72):%Y-%m-%dT%H:00:00Z}"
            code = {s: {k: v for k, v in f.items() if k >= fine} for s, f in serie.items()}  # tiene i giorni ECMWF
            unisci(nuove, r)
            for s in code:
                serie[s].update(code[s])
            stato["icon"], cambiato = f"{r:%Y-%m-%dT%H:00:00Z}", True
            stato["punti"] = dict(punti_noti)
            log.info("Citta': ICON-2I elaborato in %.0f secondi", time.time() - inizio)
    except DatiNonPronti as e:
        log.info("Citta': ICON-2I non ancora completo, riprovo (%s)", str(e)[-100:])
    except Exception as e:
        log.error("Citta': ICON-2I: %s. Restano valide le ultime previsioni.", e)
    if not stato.get("icon"):
        return False
    if any(not serie[c["slug"]] for c in CITTA):
        # senza ICON-2I delle nuove localita' mancherebbero il primo giorno e il raccordo: meglio lasciare online quello che c'e'
        log.warning("Citta': dati delle localita' nuove non ancora disponibili, riprovo al prossimo giro")
        return False
    senza_ec = any(all(f.get("m") != "E" for f in serie[c["slug"]].values()) for c in CITTA)  # localita' nuove, o ECMWF mancato
    try:
        # se ICON-2I e' avanzato, ECMWF gia' usato va bene lo stesso: copre comunque i giorni successivi
        r = piu_recente(ec_pronto, stato.get("ecmwf", "") if stato.get("metodo") == METODO and not senza_ec else "")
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
