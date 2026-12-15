import json
import os
import sys
from collections import Counter, defaultdict
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from outils import client_hdfs, lire_json  # noqa: E402

hdfs = client_hdfs()
DOSSIER = os.path.dirname(os.path.abspath(__file__))


def villes():
    liste = []
    if hdfs.status("/hdfs-data", strict=False) is None:
        return liste
    for pays in hdfs.list("/hdfs-data"):
        for ville in hdfs.list(f"/hdfs-data/{pays}"):
            liste.append({"pays": pays, "ville": ville})
    return liste


def fichiers(dossier, nom):
    # tous les fichiers "nom" sous un dossier (anomalies/{annee}/{mois}/...)
    if hdfs.status(dossier, strict=False) is None:
        return []
    return [f"{racine}/{nom}" for racine, _, contenu in hdfs.walk(dossier) if nom in contenu]


def temps_reel(base):
    return lire_json(hdfs, f"{base}/alerts.json")[-300:]


def historique(base):
    jours = lire_json(hdfs, f"{base}/weather_history_raw/history.json")
    return [{"date": j["date"], "tmin": j["temperature_2m_min"], "tmax": j["temperature_2m_max"],
             "pluie": j["precipitation_sum"]} for j in jours]


def profil(base):
    dossier = f"{base}/seasonal_profile_enriched"
    if hdfs.status(dossier, strict=False) is None:
        return []
    annee = max(hdfs.list(dossier))
    return lire_json(hdfs, f"{dossier}/{annee}/profile.json")


def records(base):
    r = lire_json(hdfs, f"{base}/weather_records/records.json")
    return r[0] if r else None


def anomalies(base):
    liste = []
    for f in fichiers(f"{base}/anomalies", "anomalies.json"):
        liste += lire_json(hdfs, f)
    return sorted(liste, key=lambda a: a["event_time"], reverse=True)


def vue_globale():
    niveaux = {"vent": Counter(), "chaleur": Counter()}
    codes = defaultdict(Counter)
    for v in villes():
        for m in lire_json(hdfs, f"/hdfs-data/{v['pays']}/{v['ville']}/alerts.json"):
            niveaux["vent"][m["wind_alert_level"]] += 1
            niveaux["chaleur"][m["heat_alert_level"]] += 1
            codes[m["country"]][m["weathercode"]] += 1
    code_frequent = [{"pays": p, "code": c.most_common(1)[0][0], "nb": c.most_common(1)[0][1]}
                     for p, c in codes.items()]
    return {"niveaux": niveaux, "codes": code_frequent}


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=DOSSIER, **kwargs)

    def do_GET(self):
        url = urlparse(self.path)
        if not url.path.startswith("/api/"):
            return super().do_GET()

        q = parse_qs(url.query)
        base = f"/hdfs-data/{q.get('pays', [''])[0]}/{q.get('ville', [''])[0]}"
        routes = {
            "/api/villes": lambda: villes(),
            "/api/temps-reel": lambda: temps_reel(base),
            "/api/historique": lambda: historique(base),
            "/api/profil": lambda: profil(base),
            "/api/records": lambda: records(base),
            "/api/anomalies": lambda: anomalies(base),
            "/api/global": lambda: vue_globale(),
        }
        if url.path not in routes:
            return self.send_error(404)
        try:
            corps = json.dumps(routes[url.path](), ensure_ascii=False).encode()
        except Exception as e:
            return self.send_error(500, str(e))
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.end_headers()
        self.wfile.write(corps)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print("frontend sur http://localhost:8050")
    ThreadingHTTPServer(("0.0.0.0", 8050), Handler).serve_forever()
