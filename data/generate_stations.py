#!/usr/bin/env python3
"""
Genere le referentiel statique des stations Pedali.ma (stations.json, 400 lignes JSON)
et le fichier scenarios.json qui decrit les scenarios injectes par producer.py.

    python data/generate_stations.py            # ecrit data/stations.json + data/scenarios.json

Chaque ligne de stations.json :
  {"station_id": "S-CAS-001", "name": "Casa-Voyageurs", "city": "Casablanca",
   "district": "Casa-Voyageurs", "zone_type": "gare", "capacity": 36,
   "lat": 33.58971, "lon": -7.59110}
"""
import json
import math
import random
from pathlib import Path

SEED = 2026
OUT_DIR = Path(__file__).resolve().parent

# zone_type : gare | universite | plage | centre_affaires | residentiel | tourisme | commercial
# (district, zone_type, lat, lon, poids = part des stations de la ville)
CITIES = {
    "Casablanca": {
        "code": "CAS", "n": 160,
        "districts": [
            ("Casa-Voyageurs", "gare", 33.5897, -7.5911, 3),
            ("Casa-Port", "gare", 33.6006, -7.6157, 3),
            ("Sidi Maarouf", "centre_affaires", 33.5310, -7.6440, 10),
            ("Casablanca Finance City", "centre_affaires", 33.5650, -7.6600, 8),
            ("Gauthier", "centre_affaires", 33.5890, -7.6290, 9),
            ("Maarif", "commercial", 33.5800, -7.6350, 12),
            ("Ain Diab", "plage", 33.5930, -7.6830, 7),
            ("Corniche", "plage", 33.6000, -7.6650, 5),
            ("Hay Hassani", "residentiel", 33.5600, -7.6800, 12),
            ("Oulfa", "residentiel", 33.5450, -7.6950, 8),
            ("Ain Sebaa", "residentiel", 33.6050, -7.5300, 9),
            ("Hay Mohammadi", "residentiel", 33.5900, -7.5600, 9),
            ("Sbata", "residentiel", 33.5450, -7.5550, 7),
            ("Bourgogne", "residentiel", 33.5980, -7.6400, 8),
            ("Universite Hassan II", "universite", 33.5440, -7.5910, 7),
            ("Medina - Mosquee Hassan II", "tourisme", 33.6080, -7.6320, 6),
            ("Habous", "tourisme", 33.5770, -7.6030, 4),
        ],
    },
    "Rabat": {
        "code": "RAB", "n": 90,
        "districts": [
            ("Rabat-Ville", "gare", 34.0150, -6.8340, 3),
            ("Rabat-Agdal", "gare", 34.0005, -6.8530, 2),
            ("Centre-ville", "centre_affaires", 34.0180, -6.8380, 8),
            ("Hay Riad", "centre_affaires", 33.9600, -6.8700, 10),
            ("Agdal", "commercial", 33.9950, -6.8450, 10),
            ("Tour Hassan", "tourisme", 34.0240, -6.8230, 5),
            ("Medina - Oudayas", "tourisme", 34.0320, -6.8350, 6),
            ("Plage de Rabat", "plage", 34.0360, -6.8380, 4),
            ("Souissi", "residentiel", 33.9800, -6.8300, 8),
            ("Yacoub El Mansour", "residentiel", 34.0000, -6.8800, 10),
            ("Takaddoum", "residentiel", 33.9950, -6.8100, 8),
            ("Madinat Al Irfane", "universite", 33.9800, -6.8650, 8),
        ],
    },
    "Marrakech": {
        "code": "MAR", "n": 80,
        "districts": [
            ("Gare de Marrakech", "gare", 31.6300, -8.0170, 3),
            ("Jemaa el-Fna", "tourisme", 31.6258, -7.9891, 6),
            ("Jardin Majorelle", "tourisme", 31.6417, -8.0033, 4),
            ("Palais Bahia", "tourisme", 31.6216, -7.9831, 4),
            ("Menara", "tourisme", 31.6130, -8.0230, 4),
            ("Palmeraie", "tourisme", 31.6700, -7.9700, 4),
            ("Gueliz", "commercial", 31.6350, -8.0100, 10),
            ("Hivernage", "centre_affaires", 31.6230, -8.0130, 7),
            ("Avenue Mohammed VI", "centre_affaires", 31.6150, -8.0200, 7),
            ("Universite Cadi Ayyad", "universite", 31.6500, -8.0150, 7),
            ("Massira", "residentiel", 31.6100, -8.0600, 9),
            ("Sidi Youssef Ben Ali", "residentiel", 31.6100, -7.9700, 8),
            ("Targa", "residentiel", 31.6550, -8.0500, 7),
        ],
    },
    "Tanger": {
        "code": "TNG", "n": 70,
        "districts": [
            ("Tanger-Ville", "gare", 35.7700, -5.7900, 3),
            ("Centre-ville - Bd Pasteur", "centre_affaires", 35.7800, -5.8130, 9),
            ("Tanger Free Zone", "centre_affaires", 35.7250, -5.8900, 6),
            ("Malabata", "plage", 35.7790, -5.7700, 6),
            ("Plage municipale", "plage", 35.7760, -5.8000, 5),
            ("Medina - Kasbah", "tourisme", 35.7880, -5.8130, 6),
            ("Cap Spartel", "tourisme", 35.7900, -5.9200, 3),
            ("Marshan", "residentiel", 35.7900, -5.8250, 8),
            ("Iberia", "residentiel", 35.7750, -5.8300, 8),
            ("Beni Makada", "residentiel", 35.7500, -5.8200, 9),
            ("Universite Abdelmalek Essaadi", "universite", 35.7300, -5.8800, 7),
        ],
    },
}

CAPACITY = {
    "gare": (30, 40), "centre_affaires": (20, 30), "universite": (20, 30),
    "commercial": (15, 25), "plage": (15, 25), "tourisme": (15, 25), "residentiel": (10, 20),
}


def allocate(n, weights):
    """Repartit n stations entre districts proportionnellement aux poids (somme exacte = n)."""
    total = sum(weights)
    raw = [n * w / total for w in weights]
    alloc = [max(1, int(r)) for r in raw]
    # ajuste au plus grand reste
    order = sorted(range(len(raw)), key=lambda i: raw[i] - int(raw[i]), reverse=True)
    i = 0
    while sum(alloc) < n:
        alloc[order[i % len(order)]] += 1
        i += 1
    while sum(alloc) > n:
        j = max(range(len(alloc)), key=lambda k: alloc[k])
        alloc[j] -= 1
    return alloc


def jitter(lat, lon, rng, radius_m=450):
    r = radius_m * math.sqrt(rng.random())
    a = rng.random() * 2 * math.pi
    dlat = r * math.cos(a) / 111_320
    dlon = r * math.sin(a) / (111_320 * math.cos(math.radians(lat)))
    return round(lat + dlat, 5), round(lon + dlon, 5)


def main():
    rng = random.Random(SEED)
    stations = []
    first_of = {}            # (city, district) -> premiere station du district
    for city, cfg in CITIES.items():
        dists = cfg["districts"]
        alloc = allocate(cfg["n"], [d[4] for d in dists])
        idx = 1
        for (district, zone, lat, lon, _), k in zip(dists, alloc):
            for j in range(k):
                sid = f"S-{cfg['code']}-{idx:03d}"
                if j == 0:
                    # la 1re station du district porte son nom et est placee au centre
                    name, slat, slon = district, round(lat, 5), round(lon, 5)
                    first_of[(city, district)] = sid
                else:
                    name = f"{district} {j + 1:02d}"
                    slat, slon = jitter(lat, lon, rng)
                lo, hi = CAPACITY[zone]
                stations.append({
                    "station_id": sid, "name": name, "city": city, "district": district,
                    "zone_type": zone, "capacity": rng.randint(lo, hi),
                    "lat": slat, "lon": slon,
                })
                idx += 1

    assert len(stations) == 400, len(stations)

    scenarios = {
        "description": "Scenarios injectes par producer.py (a retrouver dans les Parties 5 et 6)",
        # gare principale de chaque ville : stations de reference pour ShortestPaths (GraphX)
        "main_stations": {
            "Casablanca": first_of[("Casablanca", "Casa-Voyageurs")],
            "Rabat": first_of[("Rabat", "Rabat-Ville")],
            "Marrakech": first_of[("Marrakech", "Gare de Marrakech")],
            "Tanger": first_of[("Tanger", "Tanger-Ville")],
        },
        # station residentielle qui se vide en continu (beaucoup de departs, ~aucune arrivee)
        "draining_station": first_of[("Casablanca", "Hay Hassani")],
        # boucle touristique A -> B -> C -> A a Marrakech
        "tourist_loop": [
            first_of[("Marrakech", "Jemaa el-Fna")],
            first_of[("Marrakech", "Jardin Majorelle")],
            first_of[("Marrakech", "Palais Bahia")],
        ],
        # vehicule qui accumule les signalements de panne
        "faulty_vehicle": "V-SC-0666",
        # flux pendulaires : residentiel -> (centre_affaires | gare | universite) le matin, inverse le soir
        "commute": {"morning_hours_local": [7, 8, 9], "evening_hours_local": [17, 18, 19],
                    "home_zones": ["residentiel"],
                    "work_zones": ["centre_affaires", "gare", "universite"]},
    }

    with open(OUT_DIR / "stations.json", "w", encoding="utf-8") as f:
        for s in stations:
            f.write(json.dumps(s, ensure_ascii=False) + "\n")
    with open(OUT_DIR / "scenarios.json", "w", encoding="utf-8") as f:
        json.dump(scenarios, f, ensure_ascii=False, indent=2)

    print(f"{len(stations)} stations ecrites dans {OUT_DIR / 'stations.json'}")
    print(json.dumps(scenarios, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
