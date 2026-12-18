#!/usr/bin/env python3
"""
Generateur d'evenements de trajets Pedali.ma.

Mode fichier (historique pour les Parties 2-3) :
    python producer/producer.py --mode file --n 50000
        -> data/trips_history.jsonl (une ligne JSON par evenement, 7 jours simules)

Mode Kafka (temps reel pour les Parties 4-5) :
    python producer/producer.py --mode kafka --rate 20 --bootstrap kafka:9092
        -> topic "trips" (cle = trip_id, valeur = JSON)

Chaque trajet produit une sequence d'evenements :
    RESERVED -> UNLOCKED -> ENDED                       (cas nominal)
    RESERVED -> CANCELLED                               (~7 %)
    RESERVED -> UNLOCKED -> FAULT_REPORTED              (~2.5 %, ~85 % pour le vehicule defectueux)

Cas reels simules volontairement :
  * ~5 % d'evenements en retard (1 a 15 min ; borne/telephone hors reseau)
  * ~2 % de doublons (meme trip_id et meme status)
  * scenarios injectes (cf. data/scenarios.json) :
      - flux pendulaires residentiel -> centres d'affaires le matin, inverse le soir
      - une station (Casablanca / Hay Hassani) qui se vide sans reapprovisionnement
      - une boucle touristique A -> B -> C -> A a Marrakech
      - un vehicule (V-SC-0666) qui accumule les signalements de panne
  * quelques trajets termines vers une station decommissionnee (absente du referentiel)
    -> aretes orphelines a exclure en Partie 6
"""
import argparse
import bisect
import heapq
import json
import math
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOCAL_OFFSET = timedelta(hours=1)               # Maroc : UTC+1

# --------------------------------------------------------------------------- parametres
PRICING = {"BIKE": (4.0, 0.25), "EBIKE": (8.0, 0.50), "SCOOTER": (6.0, 0.90)}   # MAD : deverrouillage, par minute
SPEED_KMH = {"BIKE": (10, 15), "EBIKE": (15, 22), "SCOOTER": (14, 20)}
BATTERY_PER_KM = {"EBIKE": 3.0, "SCOOTER": 5.0}
FLEET = {"BIKE": ("BK", 1500), "EBIKE": ("EB", 1200), "SCOOTER": ("SC", 900)}
VEHICLE_MIX = [("BIKE", 0.40), ("EBIKE", 0.35), ("SCOOTER", 0.25)]
CITY_WEIGHTS = [("Casablanca", 0.45), ("Rabat", 0.20), ("Marrakech", 0.20), ("Tanger", 0.15)]
ZONE_ATTRACT = {"gare": 3.0, "centre_affaires": 2.0, "universite": 1.8, "commercial": 1.6,
                "tourisme": 1.6, "plage": 1.3, "residentiel": 1.0}
# profil horaire (heure locale) des departs : pointes a 8h et 18h
HOURLY_PROFILE = [0.2, 0.1, 0.05, 0.05, 0.1, 0.3, 0.8, 1.8, 2.6, 1.9, 1.1, 1.0,
                  1.3, 1.4, 1.1, 1.1, 1.4, 2.2, 2.7, 2.0, 1.4, 1.0, 0.7, 0.4]
N_USERS = 25_000

P_LATE, P_DUP = 0.05, 0.02
P_CANCEL, P_FAULT = 0.07, 0.025
P_DRAIN = 0.03            # part des departs de Casablanca forces depuis la station qui se vide
P_LOOP = 0.05             # part des trajets de Marrakech remplaces par une boucle touristique
P_COMMUTE = 0.55          # part des trajets pendulaires aux heures de pointe
P_FAULTY_VEHICLE = 0.003  # part des trajets effectues avec le vehicule defectueux
P_SAME_STATION = 0.02     # trajets avec depart = arrivee (boucles)
P_ORPHAN = 0.002          # arrivee vers une station decommissionnee
P_CHAIN = 0.25            # l'usager reprend un vehicule peu apres avoir depose le precedent


def haversine_km(a, b):
    lat1, lon1, lat2, lon2 = map(math.radians, (a["lat"], a["lon"], b["lat"], b["lon"]))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


def iso(t):
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def weighted_choice(rng, items, weights):
    return rng.choices(items, weights=weights, k=1)[0]


class Simulator:
    """Genere des trajets complets (liste d'evenements horodates)."""

    def __init__(self, stations, scenarios, rng, speed=1.0, trip_seq_start=1):
        self.rng = rng
        self.speed = speed           # >1 : le temps simule s'ecoule plus vite (mode kafka)
        self.sc = scenarios
        self.by_id = {s["station_id"]: s for s in stations}
        self.by_city = {}
        for s in stations:
            self.by_city.setdefault(s["city"], []).append(s)
        self.drain = scenarios["draining_station"]
        self.loop = scenarios["tourist_loop"]
        self.faulty = scenarios["faulty_vehicle"]
        cm = scenarios["commute"]
        self.morning, self.evening = set(cm["morning_hours_local"]), set(cm["evening_hours_local"])
        self.home_zones, self.work_zones = set(cm["home_zones"]), set(cm["work_zones"])
        self.seq = trip_seq_start
        self.pending_ends = []       # heap (end_time, user, station_id, city) pour chainer les trajets
        self.available = []          # fins de trajet recentes reutilisables
        # poids de destination pre-calcules : attractivite * decroissance avec la distance
        self.dest = {}
        for city, sts in self.by_city.items():
            for o in sts:
                cands, ws = [], []
                for d in sts:
                    if d["station_id"] == o["station_id"]:
                        continue
                    km = haversine_km(o, d)
                    w = ZONE_ATTRACT[d["zone_type"]] * math.exp(-km / 2.5) * (1.0 if km > 0.3 else 0.2)
                    if d["station_id"] == self.drain:
                        w *= 0.02      # personne ne ramene de vehicule a la station qui se vide
                    cands.append(d)
                    ws.append(w)
                self.dest[o["station_id"]] = (cands, ws)
        self.start_w = {city: [ZONE_ATTRACT[s["zone_type"]] for s in sts] for city, sts in self.by_city.items()}

    # ------------------------------------------------------------------ helpers
    def _vehicle(self, forced_type=None):
        vtype = forced_type or weighted_choice(self.rng, [v for v, _ in VEHICLE_MIX], [w for _, w in VEHICLE_MIX])
        prefix, n = FLEET[vtype]
        while True:
            vid = f"V-{prefix}-{self.rng.randint(1, n):04d}"
            if vid != self.faulty:
                return vid, vtype

    def _pick_station(self, city, zones=None):
        sts = self.by_city[city]
        if zones:
            cands = [s for s in sts if s["zone_type"] in zones and s["station_id"] != self.drain]
            return weighted_choice(self.rng, cands, [ZONE_ATTRACT[s["zone_type"]] for s in cands])
        return weighted_choice(self.rng, sts, self.start_w[city])

    def _pick_dest(self, origin):
        cands, ws = self.dest[origin["station_id"]]
        return weighted_choice(self.rng, cands, ws)

    def _next_trip_id(self):
        tid = f"T-{self.seq % 100_000_000:08d}"
        self.seq += 1
        return tid

    def _user(self):
        return f"U-{self.rng.randint(1, N_USERS):05d}"

    def _take_chain(self, t0):
        """Recupere un usager qui vient de deposer un vehicule (pour les sessions)."""
        while self.pending_ends and self.pending_ends[0][0] <= t0:
            self.available.append(heapq.heappop(self.pending_ends))
        horizon = t0 - timedelta(minutes=4) / self.speed
        self.available = [a for a in self.available if a[0] >= horizon]
        if self.available and self.rng.random() < P_CHAIN:
            return self.available.pop(self.rng.randrange(len(self.available)))
        return None

    # ------------------------------------------------------------------ un trajet
    def _one_trip(self, t0, city, user, start, end=None, vehicle=None, allow_cancel=True, force_end=False):
        """Retourne (events, end_time, end_station_id) ; events = [(event_time, dict)]"""
        rng, k = self.rng, 1.0 / self.speed
        vid, vtype = vehicle or self._vehicle()
        faulty = vid == self.faulty
        battery = None if vtype == "BIKE" else rng.randint(25, 100)
        tid = self._next_trip_id()

        def ev(status, t, **kw):
            e = {"trip_id": tid, "user_id": user, "vehicle_id": vid, "vehicle_type": vtype,
                 "start_station": start["station_id"], "end_station": None, "city": city,
                 "status": status, "duration_s": None, "distance_km": None,
                 "battery_pct": battery, "price_mad": None, "event_time": None}
            e.update(kw)
            return (t, e)

        events = [ev("RESERVED", t0)]
        if allow_cancel and not force_end and rng.random() < P_CANCEL:
            events.append(ev("CANCELLED", t0 + timedelta(seconds=rng.randint(30, 240)) * k))
            return events, None, None
        t_unlock = t0 + timedelta(seconds=rng.randint(20, 180)) * k
        events.append(ev("UNLOCKED", t_unlock))
        if not force_end and rng.random() < (0.85 if faulty else P_FAULT):
            b = None if battery is None else max(1, battery - rng.randint(0, 5))
            events.append(ev("FAULT_REPORTED", t_unlock + timedelta(seconds=rng.randint(30, 300)) * k,
                             battery_pct=b))
            return events, None, None

        # destination
        orphan = False
        if end is None:
            r = rng.random()
            if r < P_ORPHAN:
                orphan = True
                end_id = f"S-{start['station_id'][2:5]}-{rng.randint(900, 999)}"   # station decommissionnee
            elif r < P_ORPHAN + P_SAME_STATION:
                end = start
            else:
                end = self._pick_dest(start)
        end_id = end_id if orphan else end["station_id"]
        if orphan or end is start:
            dist = rng.uniform(1.0, 6.0)
        else:
            dist = haversine_km(start, end) * rng.uniform(1.2, 1.5)
        dist = round(max(0.3, dist), 1)
        speed = rng.uniform(*SPEED_KMH[vtype])
        duration = int(dist / speed * 3600 + rng.randint(60, 240))
        base, per_min = PRICING[vtype]
        price = round(base + per_min * math.ceil(duration / 60), 2)
        b_end = None if battery is None else max(1, int(battery - BATTERY_PER_KM[vtype] * dist))
        t_end = t_unlock + timedelta(seconds=duration) * k
        events.append(ev("ENDED", t_end, end_station=end_id, duration_s=duration,
                         distance_km=dist, price_mad=price, battery_pct=b_end))
        return events, t_end, (None if orphan else end_id)

    def trips_at(self, t0):
        """Genere un ou plusieurs trajets demarrant a t0 (UTC). Retourne la liste d'evenements."""
        rng = self.rng
        hour_local = (t0 + LOCAL_OFFSET).hour
        out = []

        chained = self._take_chain(t0)
        if chained:
            _, user, sid, city = chained
            start = self.by_id[sid]
            events, t_end, end_id = self._one_trip(t0, city, user, start)
        else:
            city = weighted_choice(rng, [c for c, _ in CITY_WEIGHTS], [w for _, w in CITY_WEIGHTS])
            user = self._user()

            # scenario : boucle touristique A -> B -> C -> A (meme usager, meme vehicule)
            if city == "Marrakech" and rng.random() < P_LOOP:
                vehicle = self._vehicle()
                a, b, c = (self.by_id[s] for s in self.loop)
                t = t0
                for s, e in ((a, b), (b, c), (c, a)):
                    evs, t_end, _ = self._one_trip(t, city, user, s, end=e, vehicle=vehicle, force_end=True)
                    out.extend(evs)
                    t = t_end + timedelta(minutes=rng.randint(8, 25)) / self.speed   # visite
                return out

            # scenario : vehicule defectueux
            vehicle = (self.faulty, "SCOOTER") if rng.random() < P_FAULTY_VEHICLE else None

            # scenario : station qui se vide (departs forces depuis cette station)
            if city == "Casablanca" and rng.random() < P_DRAIN:
                start = self.by_id[self.drain]
                end = None
            # scenario : flux pendulaires
            elif hour_local in self.morning and rng.random() < P_COMMUTE:
                start = self._pick_station(city, self.home_zones)
                end = self._pick_station(city, self.work_zones)
            elif hour_local in self.evening and rng.random() < P_COMMUTE:
                start = self._pick_station(city, self.work_zones)
                end = self._pick_station(city, self.home_zones)
            else:
                start = self._pick_station(city)
                end = None
            events, t_end, end_id = self._one_trip(t0, city, user, start, end=end, vehicle=vehicle)

        out.extend(events)
        if t_end is not None and end_id is not None:
            heapq.heappush(self.pending_ends, (t_end, user, end_id, city))
        return out


def late_delay(rng):
    """Retard d'un evenement en retard : 60 % entre 1 et 10 min, 40 % entre 10 et 15 min."""
    if rng.random() < 0.6:
        return timedelta(seconds=rng.randint(60, 600))
    return timedelta(seconds=rng.randint(600, 900))


def load_reference():
    stations = [json.loads(l) for l in open(ROOT / "data" / "stations.json", encoding="utf-8")]
    scenarios = json.load(open(ROOT / "data" / "scenarios.json", encoding="utf-8"))
    return stations, scenarios


# =========================================================================== mode fichier
def run_file(args):
    rng = random.Random(args.seed)
    stations, scenarios = load_reference()
    start = datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
    span = timedelta(days=args.days)

    # estimation du nombre moyen d'evenements par trajet (simulation a blanc)
    probe = Simulator(stations, scenarios, random.Random(args.seed + 1))
    t = start
    n_probe_events = 0
    for _ in range(3000):
        n_probe_events += len(probe.trips_at(t))
        t += timedelta(seconds=60)
    per_trip = n_probe_events / 3000 * (1 + P_DUP)
    n_trips = int(args.n / per_trip)

    # instants de depart selon le profil horaire (heure locale)
    hours_cdf, acc = [], 0.0
    for w in HOURLY_PROFILE:
        acc += w
        hours_cdf.append(acc)

    def sample_start():
        day = rng.randrange(args.days)
        h_local = bisect.bisect_left(hours_cdf, rng.random() * acc)
        # start = instant UTC de minuit heure locale : start + h heures = h heures locales
        return min(start + timedelta(days=day, hours=h_local, seconds=rng.randint(0, 3599)), start + span)

    starts = sorted(sample_start() for _ in range(n_trips))
    sim = Simulator(stations, scenarios, rng)
    records = []                     # (arrivee, seq, json)
    seq = 0
    n_late = n_dup = 0

    def add(events):
        nonlocal seq, n_late, n_dup
        for et, e in events:
            e["event_time"] = iso(et)
            arrival = et
            if rng.random() < P_LATE:
                arrival = et + late_delay(rng)
                n_late += 1
            line = json.dumps(e)
            records.append((arrival, seq, line)); seq += 1
            if rng.random() < P_DUP:
                records.append((arrival + timedelta(seconds=rng.randint(1, 60)), seq, line)); seq += 1
                n_dup += 1

    for t0 in starts:
        add(sim.trips_at(t0))
    while len(records) < args.n:     # complement eventuel
        add(sim.trips_at(sample_start()))

    records.sort()
    records = records[: args.n]
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        for _, _, line in records:
            f.write(line + "\n")
    print(f"{len(records)} evenements ecrits dans {out}  "
          f"(~{n_late} en retard, ~{n_dup} doublons, periode {iso(start)} + {args.days} j)")


# =========================================================================== mode kafka
def run_kafka(args):
    from kafka import KafkaProducer

    rng = random.Random(args.seed)
    stations, scenarios = load_reference()
    # numerotation des trajets differente a chaque lancement pour eviter les collisions
    seq0 = (int(time.time()) % 1_000_000) * 100
    sim = Simulator(stations, scenarios, rng, speed=args.speed, trip_seq_start=seq0)

    producer = None
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=args.bootstrap.split(","),
                key_serializer=lambda k: k.encode(),
                value_serializer=lambda v: json.dumps(v).encode(),
                acks="all", linger_ms=20, retries=5)
            break
        except Exception as exc:  # broker pas encore pret
            print(f"Kafka indisponible ({exc}), nouvel essai dans 2 s...", file=sys.stderr)
            time.sleep(2)
    if producer is None:
        sys.exit("Impossible de se connecter a Kafka")

    heap, hseq = [], 0                       # (instant d'emission, seq, evenement)
    per_trip = 3.0                           # estimation, ajustee en continu
    credit, created_events, created_trips = 0.0, 0, 0
    sent = late = dups = 0
    t_start = last = time.time()
    last_stats, last_demo = t_start, t_start
    print(f"Production vers {args.bootstrap} / topic {args.topic} a ~{args.rate} evt/s "
          f"(acceleration du temps x{args.speed}). Ctrl+C pour arreter.", file=sys.stderr)
    try:
        while True:
            now = time.time()
            if args.duration and now - t_start >= args.duration:
                break
            credit += (now - last) * args.rate / per_trip
            last = now
            now_dt = datetime.fromtimestamp(now, tz=timezone.utc)
            while credit >= 1:
                evs = sim.trips_at(now_dt)
                for et, e in evs:
                    heapq.heappush(heap, (et.timestamp(), hseq, e)); hseq += 1
                created_events += len(evs); created_trips += 1
                per_trip = max(1.5, created_events / created_trips) * (1 + P_DUP)
                credit -= 1

            while heap and heap[0][0] <= now:
                ts, _, e = heapq.heappop(heap)
                if "_dup" in e:                         # doublon deja horodate
                    e = dict(e); e.pop("_dup")
                    producer.send(args.topic, key=e["trip_id"], value=e)
                    sent += 1
                    continue
                et = datetime.fromtimestamp(ts, tz=timezone.utc)
                tag = None
                if args.late_demo_every and now - last_demo >= args.late_demo_every:
                    delay, tag, last_demo = timedelta(minutes=15), "LATE-DEMO", now
                elif rng.random() < P_LATE:
                    delay, tag = late_delay(rng), "LATE"
                if tag:                                # evenement arrive en retard : horodate dans le passe
                    et -= delay
                    late += 1
                e["event_time"] = iso(et)
                if tag:
                    print(f"[{tag}] {e['trip_id']} {e['status']:<15} {e['city']:<10} event_time={e['event_time']} "
                          f"envoye a {iso(datetime.fromtimestamp(now, tz=timezone.utc))} (retard {delay})",
                          file=sys.stderr)
                producer.send(args.topic, key=e["trip_id"], value=e)
                sent += 1
                if rng.random() < P_DUP:
                    d = dict(e); d["_dup"] = True
                    heapq.heappush(heap, (now + rng.uniform(1, 20), hseq, d)); hseq += 1
                    dups += 1
            if now - last_stats >= 10:
                el = now - t_start
                print(f"[STATS] {sent} evenements envoyes en {el:.0f} s ({sent / el:.1f} evt/s), "
                      f"{late} en retard, {dups} doublons, {len(heap)} en attente", file=sys.stderr)
                last_stats = now
            time.sleep(0.05)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"Arret : {sent} evenements envoyes ({late} en retard, {dups} doublons).", file=sys.stderr)


def main():
    p = argparse.ArgumentParser(description="Generateur de trajets Pedali.ma")
    p.add_argument("--mode", choices=["file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50_000, help="[file] nombre d'evenements")
    p.add_argument("--out", default=str(ROOT / "data" / "trips_history.jsonl"), help="[file] fichier de sortie")
    p.add_argument("--start", default="2026-11-08T23:00:00", help="[file] debut (UTC) = lundi 9/11 00h locale")
    p.add_argument("--days", type=int, default=7, help="[file] nombre de jours simules")
    p.add_argument("--rate", type=float, default=20, help="[kafka] evenements par seconde")
    p.add_argument("--bootstrap", default="kafka:9092", help="[kafka] serveurs Kafka (localhost:9094 depuis l'hote)")
    p.add_argument("--topic", default="trips")
    p.add_argument("--speed", type=float, default=10.0,
                   help="[kafka] acceleration du temps simule (10 : un trajet de 20 min se termine en 2 min)")
    p.add_argument("--duration", type=int, default=0, help="[kafka] duree en secondes (0 = infini)")
    p.add_argument("--late-demo-every", type=int, default=120,
                   help="[kafka] toutes les N s, envoie un evenement avec exactement 15 min de retard (0 = jamais)")
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()
    if args.mode == "file":
        run_file(args)
    else:
        if args.seed == 42:
            args.seed = int(time.time())
        run_kafka(args)


if __name__ == "__main__":
    main()
