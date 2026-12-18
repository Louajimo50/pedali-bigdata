---
title: "Pedali.ma : suivi des trajets en temps réel et analyse du réseau de stations"
subtitle: "Jalon 2 — Parties 4, 5 et 6 : Structured Streaming, pipeline de production Spark–Kafka, analyse de graphes avec GraphFrames et GraphX"
kind: "Rapport du jalon 2"
school: "École Marocaine des Sciences de l'Ingénieur"
module: "Écosystème Big Data 2 — 5e année"
author: "MOHAFID Yassine — BARKAT Aymane"
supervisor: "Pr. Mohammed SALIHOUN"
year: "Année universitaire 2026-2027"
date: "20 décembre 2026"
body_pt: "9.8"
---

# 1. Introduction

## 1.1 Contexte

Pedali.ma est une entreprise fictive de vélos, vélos électriques et trottinettes en libre-service, présente à
Casablanca, Rabat, Marrakech et Tanger. Son application et ses bornes reposent sur une API Spring Boot et une base
PostgreSQL qui enregistrent chaque étape d'un trajet. L'objectif du projet est de construire, à côté de ce système
opérationnel et sans le surcharger, une chaîne analytique distribuée capable de suivre les trajets presque en temps
réel et d'analyser le réseau de stations.

## 1.2 Rappel du jalon 1

Le jalon 1 (Parties 1 à 3, rendu le 29/11/2026) a mis en place l'environnement et les traitements batch : un cluster
Spark 3.5.3 standalone (un Master, deux Workers, quatre cœurs) avec Kafka et MinIO sous Docker Compose, puis l'analyse
d'un historique de 50 000 événements avec les RDD, les DataFrames et Spark SQL. Il a fourni les chiffres de référence
(15 153 trajets terminés après suppression de 955 doublons), montré l'apport de Catalyst (jointure diffusée 38 fois plus
rapide, expression native six fois plus rapide qu'une UDF Python) et alimenté la couche Silver en Parquet.

## 1.3 Objectifs du jalon 2

Ce second jalon couvre les Parties 4, 5 et 6 :

- **passer du batch au temps réel** en lisant le flux Kafka avec Structured Streaming, en gérant les événements en
  retard par un watermark (Partie 4) ;
- **produire des indicateurs fiables et durables** : nettoyage, enrichissement, fenêtres temporelles, couches Silver
  et Gold en Delta Lake, reprise après panne et garantie exactly-once (Partie 5) ;
- **analyser le réseau stations–trajets** avec GraphFrames et GraphX : motifs, centralité, soldes nets et
  recommandations de rééquilibrage (Partie 6).

Le générateur `producer.py` publie environ 20 événements par seconde, dont environ 5 % arrivent en retard (jusqu'à 15
minutes) et 2 % sont des doublons. Il injecte aussi quatre scénarios à retrouver sans les coder en dur : des flux
pendulaires, une station qui se vide (`S-CAS-073`), une boucle touristique à Marrakech et un véhicule défectueux
(`V-SC-0666`). Les captures exigées sont rassemblées dans l'**annexe de preuves** (`Annexe_Preuves_Pedali.pdf`) et le
code est publié sur https://github.com/Louajimo50/pedali-bigdata.

# 2. Architecture et environnement technique

## 2.1 Vue d'ensemble

La chaîne suit le schéma de la figure 1. Le générateur publie les événements dans le topic Kafka `trips`, découpé en
trois partitions. La clé de chaque message est l'identifiant du trajet : tous les événements d'un même trajet arrivent
donc dans la même partition, dans l'ordre. Un cluster Spark lit ce flux, le nettoie, l'enrichit et l'agrège, puis écrit
les résultats dans MinIO, un stockage objet compatible S3. L'analyse de graphes s'appuie sur les données nettoyées, et
le tableau de bord lit les tables Gold.

![Figure 1 — Architecture de la plateforme Pedali.ma](../results/captures/00_architecture.png)

## 2.2 Organisation du lac de données

Le bucket `lake` suit une architecture en médaillon à trois couches :

- **Bronze** conserve les données brutes, telles que reçues : l'historique en JSON (`bronze/history/`) et le flux Kafka
  en JSON (`bronze/trips_raw/`, partitionné par date d'ingestion) ;
- **Silver** contient les données dédoublonnées, typées et enrichies, au format Parquet, partitionnées par ville
  (`silver/trips_history/`) ou par ville et par date (`silver/trips_clean/`) ;
- **Gold** regroupe les indicateurs agrégés en Delta Lake (`gold/kpi_city_10min/`, `gold/kpi_city_sliding/`,
  `gold/user_sessions/`) ainsi que les tables et résultats de graphes (`gold/graph_input/`, `gold/graph_analysis/`).

Les checkpoints de Structured Streaming sont rangés dans `checkpoints/`, un dossier par requête.

## 2.3 Environnement et versions

L'environnement complet est décrit dans un seul fichier `docker-compose.yml` et se lance avec la commande
`docker compose up -d --build`. Toutes les dépendances JVM sont intégrées à une image Spark commune, ce qui évite tout
téléchargement au lancement.

<p class="tcap">Tableau 1 — Composants et versions</p>

| Composant | Version et rôle |
|---|---|
| Apache Spark | 3.5.3 (Scala 2.12.18, Java 17, Python 3.10), mode standalone : 1 Master et 2 Workers de 2 cœurs et 1 Go |
| Apache Kafka | 3.9.0 en mode KRaft (sans ZooKeeper), connecteur `spark-sql-kafka` 3.5.3 |
| MinIO | stockage objet S3, accès depuis Spark par S3A (`hadoop-aws` 3.3.4) |
| Delta Lake | `delta-spark` 3.2.1, compatible avec Spark 3.5 |
| GraphFrames / GraphX | GraphFrames 0.8.3-spark3.5-s_2.12 ; GraphX intégré à Spark |
| Restitution | Jupyter Lab 4.2.5 (driver Spark), tableau de bord Streamlit 1.39 |

# 3. Partie 4 — Structured Streaming depuis Kafka

## 3.1 Requêtes mises en place

Le flux est lu avec `spark.readStream.format("kafka")` ; la fonction `from_json`, associée au schéma de la Partie 3,
transforme la valeur de chaque message en colonnes typées. Quatre requêtes s'exécutent en parallèle dans la même
session :

- l'affichage du flux brut dans la console, en mode `append` ;
- l'écriture du flux brut en JSON dans `lake/bronze/trips_raw/`, avec son propre checkpoint ;
- le comptage des trajets par ville et par statut, en mode `complete` ;
- un comptage par fenêtre de 5 minutes avec un watermark de 10 minutes, en mode `update`.

Avec un producteur réglé à 20 événements par seconde, chaque micro-batch de 10 secondes contient 180 à 210 événements et
s'exécute en 0,7 à 3,7 s en régime établi. Le premier batch de chaque requête est plus long (50 à 80 s), car il inclut
le démarrage des executors et la lecture de l'arriéré.

![Figure 2 — Onglet Structured Streaming de la Spark UI (requête city_status) : débit d'entrée d'environ 20 événements par seconde et durée des micro-batches](../results/captures/05b_streaming_partie4_stats.png)

## 3.2 Watermark et événements en retard

Le watermark d'un micro-batch vaut le plus grand `event_time` observé jusqu'au batch précédent, moins 10 minutes. Nos
journaux montrent concrètement le sort d'un événement arrivé avec 15 minutes de retard :

```
[batch 1] T-61401301 RESERVED Rabat  event_time=13:27:06 arrivé=13:42:06 retard=15m00s
          watermark=13:31:54 -> IGNORÉ (event_time < watermark)
[batch 1] T-61401293 UNLOCKED Tanger event_time=13:32:37 arrivé=13:42:10 retard=9m33s
          watermark=13:31:54 -> accepté (encore au-dessus du watermark)
```

L'événement de 13:27:06 se situe sous le watermark de 13:31:54 : Spark l'exclut de l'agrégation fenêtrée et la fenêtre
13:25–13:30, déjà finalisée et dont l'état a été purgé, ne sera plus modifiée. L'événement en retard de 9 min 33 s
reste au-dessus du watermark : il est intégré et sa fenêtre est réémise en mode `update`. Sur la durée du test, 50
événements tardifs ont été ignorés et 76 acceptés. Ce compromis est volontaire : le watermark borne la mémoire de l'état
et garantit qu'une fenêtre finit par être close, au prix des événements trop tardifs.

## 3.3 Modèle d'exécution, déclencheurs et modes de sortie

Structured Streaming considère le flux comme une **table infinie** à laquelle chaque événement ajoute une ligne. Nous
écrivons sur cette table une requête DataFrame ordinaire (la **transformation**) ; à chaque déclenchement, le moteur
l'exécute de manière incrémentale sur les seules nouvelles lignes lues à la **source**, en conservant l'état nécessaire
(compteurs, fenêtres ouvertes), puis écrit la mise à jour dans le **sink**.

Avec `trigger(processingTime="10 seconds")`, un micro-batch démarre toutes les dix secondes et traite tous les offsets
disponibles : la latence est de l'ordre de la seconde et toutes les opérations sont permises, avec la garantie
exactly-once. Le mode `trigger(continuous="1 second")`, encore expérimental, traite chaque enregistrement dès son
arrivée (latence de l'ordre de la milliseconde), mais n'accepte que des projections et des filtres et ne garantit que
l'*at-least-once*. Pour des indicateurs fenêtrés, le micro-batch est donc le seul choix possible.

Les trois **modes de sortie** répondent à des besoins différents : `append` n'émet que les lignes définitives (flux brut
ou fenêtres closes par le watermark) ; `update` n'émet que les lignes modifiées depuis le batch précédent ; `complete`
réémet toute la table de résultat à chaque batch, ce qui ne convient qu'aux petites agrégations, puisque l'état n'est
jamais purgé.

# 4. Partie 5 — Pipeline de production Spark–Kafka

## 4.1 Chaîne de traitement

Le pipeline de production enchaîne quatre étapes. Un watermark de 10 minutes est d'abord posé sur `event_time`, puis
`dropDuplicatesWithinWatermark(["trip_id", "status"])` supprime les doublons ; cette variante de `dropDuplicates`,
apparue avec Spark 3.5, purge son état selon le watermark sans ajouter `event_time` à la clé. Une **jointure
stream-static** avec le référentiel diffusé ajoute ensuite le quartier, le type de zone et la tranche de durée. Le flux
enrichi est enfin écrit dans la couche **Silver**, en Parquet partitionné par ville et par date. Trois requêtes Gold
calculent les indicateurs fenêtrés (tableau 2).

<p class="tcap">Tableau 2 — Requêtes Gold du pipeline</p>

| Table Delta | Fenêtre et indicateurs, par ville | Écriture |
|---|---|---|
| `kpi_city_10min` | fenêtre fixe (*tumbling*) de 10 min : trajets terminés, CA, durée et distance moyennes | `update` + `MERGE` sur (ville, début de fenêtre) |
| `kpi_city_sliding` | fenêtre glissante de 10 min avançant de 5 min : taux de pannes et taux d'annulation | `update` + `MERGE` |
| `user_sessions` | `session_window` de 5 min d'inactivité par usager : durée et trajets enchaînés | `append`, seul mode accepté |

La table `kpi_city_10min` se relit en batch avec `spark.read.format("delta")`, et `DESCRIBE HISTORY` en liste les
versions : un `WRITE` à la création, puis un `MERGE` par micro-batch (versions 0 à 6).

## 4.2 Débit et latence

Le premier lancement démarre sur un arriéré de 10 000 messages : le batch 0 (5 000 lignes, démarrage compris) dure 77 s
et le batch 1 traite 113 lignes par seconde. En régime établi, après la reprise, la requête Silver traite **112 à 388
lignes par seconde**, soit 5 à 20 fois le débit du producteur. Les requêtes Gold, qui exécutent un `MERGE` Delta, sont
nettement plus lentes (150 à 185 s pour leur premier batch), car les quatre requêtes se partagent les quatre cœurs du
cluster.

## 4.3 Reprise après arrêt

Pour la reprise, nous avons arrêté le pipeline pendant l'écriture du batch 2 : la copie d'un fichier de métadonnées vers
MinIO a été interrompue, ce qui constitue une véritable panne. Le producteur a continué à publier pendant l'arrêt. Au
redémarrage, chaque requête reprend avec le même identifiant, lu dans son checkpoint, et un nouvel identifiant
d'exécution. Spark constate que `offsets/2` existe sans `commits/2` : il **rejoue le batch 2 avec exactement les mêmes
offsets** (1 135 lignes), puis rattrape l'arriéré. Le fichier `offsets/7` contient alors
`{"trips":{"2":12071,"1":12094,"0":11962}}`, ainsi que le watermark et la configuration figée.

Spark ne valide pas d'offsets dans Kafka. Un `StreamingQueryListener` recopie donc les offsets de fin de chaque
micro-batch dans des consumer groups dédiés : `kafka-consumer-groups.sh --describe` affiche ainsi des CURRENT-OFFSET
identiques, partition par partition, à ceux du checkpoint. Pour prouver l'absence de perte et de doublon, nous relisons
Kafka en batch sur la plage traitée et la comparons au contenu de Silver (tableau 3).

<p class="tcap">Tableau 3 — Comptages de contrôle avant l'arrêt et après la reprise</p>

| Contrôle | Avant l'arrêt (batch 1) | Après la reprise (batch 7) |
|---|---:|---:|
| Messages Kafka dans la plage traitée | 9 998 | 36 127 |
| Clés distinctes `(trip_id, status)` | 9 797 | 35 402 |
| Lignes dans Silver | 9 797 | 35 339 |
| **Doublons dans Silver** | **0** | **0** |
| Clés absentes de Silver | 0 | 63, toutes arrivées avec plus de 10 min de retard |
| **Pertes inexpliquées** | **0** | **0** |

Les 725 doublons injectés par le producteur sont tous supprimés. Les 63 clés absentes présentent toutes un retard
compris entre 10 et 15 minutes : elles ont été écartées volontairement par le watermark et ne constituent pas une perte.
Un contrôle final, mené sur 53 695 messages, confirme ces résultats : aucun doublon et aucune perte inexpliquée.

## 4.4 Garantie exactly-once

La garantie exactly-once de bout en bout repose sur trois éléments complémentaires :

1. **une source rejouable** : Kafka conserve les messages pendant sept jours et permet de les relire à partir de
   n'importe quel offset ;
2. **un checkpoint** : avant chaque micro-batch, le driver inscrit dans `offsets/<batchId>` la plage exacte qu'il va
   lire, puis écrit `commits/<batchId>` une fois le sink validé ; l'état des agrégations est versionné. Après une panne,
   le batch non validé est rejoué avec les mêmes offsets et le même état ;
3. **un sink idempotent ou transactionnel** : le sink fichier de Silver n'expose que les fichiers inscrits dans
   `_spark_metadata`, si bien qu'un batch rejoué n'ajoute pas de doublons ; le sink Delta enregistre l'identifiant de la
   requête et du batch dans son journal de transactions, et le `MERGE` sur (ville, début de fenêtre) réécrit les mêmes
   valeurs en cas de rejeu.

Un **sink console** ne peut pas offrir cette garantie : il n'a ni transaction ni mémoire des batches déjà affichés. Un
batch rejoué après une panne est donc réaffiché (*at-least-once*), et ce qui a été imprimé ne peut pas être annulé.

# 5. Partie 6 — Analyse de graphes avec GraphFrames et GraphX

## 5.1 Modélisation du graphe

Les **sommets** sont les stations (identifiant, nom, ville, quartier, type de zone, capacité, coordonnées). Les
**arêtes** sont orientées de la station de départ vers la station d'arrivée et agrégées par couple de stations : nombre
de trajets, durée et distance moyennes, et nombre de trajets par période (matin de 6 h à 10 h, soir de 16 h à 20 h,
journée le reste du temps). Les arêtes orphelines, qui mènent à des stations décommissionnées, sont exclues, et les
boucles (départ égal à l'arrivée) sont conservées à part. Pour GraphX, chaque station reçoit un identifiant numérique
(`VertexId`) unique.

À partir de la couche Silver, le graphe compte **400 sommets et 10 895 arêtes**, qui portent 14 921 trajets ; 23 trajets
orphelins ont été exclus et 209 boucles traitées à part. Les contrôles confirment qu'il ne reste aucune arête orpheline
et qu'aucune arête ne relie deux villes. GraphX trouve d'ailleurs quatre composantes connexes, une par ville. À
Casablanca, la station `S-CAS-073` forme à elle seule une composante fortement connexe : elle n'a **aucune arrivée**.

## 5.2 Motifs de déplacement

La méthode `find()` de GraphFrames permet de rechercher des motifs structurels (tableau 4).

<p class="tcap">Tableau 4 — Motifs recherchés avec GraphFrames</p>

| Motif | Résultat | Interprétation |
|---|---|---|
| Aller-retour `(a)-[e1]->(b); (b)-[e2]->(a)` | 2 128 paires | En tête, Jemaa el-Fna ↔ Palais Bahia (129 trajets) ; ensuite des paires de stations d'une même gare ou d'un même quartier d'affaires. |
| Boucle de trois stations, au moins 3 trajets par arête | 61 boucles | La première, **Jemaa el-Fna → Jardin Majorelle → Palais Bahia**, compte au moins 127 trajets par arête ; la deuxième n'en a que 5. |
| Corridors très fréquentés (au-delà du 99e percentile) | 205 arêtes | Les trois arêtes de la boucle touristique, puis `S-CAS-073 → Hay Hassani 15`, puis des liaisons entre gares et centres d'affaires. |

La boucle touristique se détache donc nettement de tous les autres motifs, comme le montre la carte du réseau de
Marrakech (figure 3).

![Figure 3 — Réseau de Marrakech : la taille d'une station est proportionnelle à son PageRank et l'épaisseur d'une arête au nombre de trajets](../results/part6_network_Marrakech.png)

## 5.3 Centralité et flux pendulaires

Les stations de plus fort degré sont les gares de Casablanca (Casa-Port 03 compte 131 voisins). Le **PageRank**, calculé
sur 20 itérations avec une probabilité de réinitialisation de 0,15, place en tête **Rabat-Agdal (2,20)**, puis Casa-Port 03
(2,09), Casa-Port 02, Rabat-Ville 02 et la gare de Marrakech : neuf des dix premières stations sont des gares ou des
centres d'affaires. Le PageRank pondéré par le nombre de trajets, calculé avec GraphX sur le multigraphe, fait entrer
dans le top 10 les trois stations de la boucle touristique ; sa corrélation de Spearman avec le PageRank classique vaut
0,938.

Les **flux pendulaires** apparaissent clairement lorsque l'on compare les trajets des zones résidentielles vers les zones
d'emploi et le sens inverse : 1 436 contre 165 le matin (ratio 8,7), 383 contre 1 517 le soir (ratio 0,25) et 911 contre
679 en journée. Sur les huit jours, les stations d'emploi gagnent 1 212 véhicules le matin et en perdent 1 159 le soir.

Le PageRank mesure l'**attractivité** d'une station et son rôle de **correspondance** : une station obtient un score
élevé si elle reçoit des trajets de stations elles-mêmes bien reliées. Cette mesure a toutefois des limites : la
version classique ignore le poids des arêtes, elle ne tient compte ni des durées ni des heures, elle est sensible aux
scénarios artificiels, et une station centrale n'est pas forcément déséquilibrée. Dans notre démarche, la centralité
sert donc seulement à prioriser.

## 5.4 Recommandations de rééquilibrage

Une station est signalée lorsque son **solde net journalier par période** (arrivées moins départs), rapporté à sa
capacité, dépasse **0,10** en valeur absolue. Un premier seuil de 0,25 ne faisait ressortir que `S-CAS-073`. La
priorité combine ce ratio et la racine du PageRank relatif dans la ville ; pour une station à réapprovisionner, nous
utilisons le PageRank du graphe inversé, qui mesure son importance comme point de départ. Avec le PageRank classique,
`S-CAS-073`, qui ne reçoit aucun trajet, n'arrivait qu'en cinquième position.

Le résultat comprend **73 couples station × période à traiter : 45 à réapprovisionner et 28 à délester**. Le profil
horaire confirme le scénario pendulaire : 38 stations, presque toutes résidentielles, sont à réapprovisionner le matin, et
23 sont à délester le soir.

<p class="tcap">Tableau 5 — Stations prioritaires (extrait)</p>

| Priorité | Ville | Période | Station | Solde par jour | Capacité | Ratio | Action |
|---:|---|---|---|---:|---:|---:|---|
| 0,623 | Casablanca | journée | S-CAS-073 Hay Hassani | −8,63 | 20 | −0,43 | réapprovisionner |
| 0,415 | Casablanca | soir | S-CAS-073 Hay Hassani | −5,75 | 20 | −0,29 | réapprovisionner |
| 0,407 | Casablanca | matin | S-CAS-073 Hay Hassani | −5,63 | 20 | −0,28 | réapprovisionner |
| 0,233 | Casablanca | journée | S-CAS-045 Maarif 03 | +3,13 | 16 | +0,20 | délester |
| 0,211 | Marrakech | soir | S-MAR-058 Massira 02 | +2,75 | 12 | +0,23 | délester |

Chaque recommandation est motivée par le corridor qui explique le déséquilibre. Les **89 mouvements de camion** proposés
sont appariés de façon gloutonne, par priorité décroissante, dans la même ville et la même période : une station à
réapprovisionner est servie d'abord par les stations à délester les plus proches, puis par les stations en excédent,
enfin par le dépôt. Sur 113 véhicules déplacés par jour, 24 proviennent de stations à délester, 82 de stations
excédentaires et 7 seulement du dépôt ; un transfert parcourt en moyenne 3,8 km.

## 5.5 Comparaison GraphX / GraphFrames

Sur le même graphe, les degrés entrants, sortants et pondérés sont **identiques** pour les 400 stations. Les PageRank
coïncident également : écart maximal de 1,25·10⁻⁹ après normalisation, corrélations égales à 1 et top 10 identique. Ce
résultat est attendu, puisque `GraphFrame.pageRank` convertit le graphe en `Graph` GraphX et appelle la même
implémentation.

<p class="tcap">Tableau 6 — Temps d'exécution comparés (plusieurs exécutions, cluster de 4 cœurs partagé)</p>

| Étape | GraphFrames (PySpark) | GraphX (Scala) |
|---|---:|---:|
| Degrés | 2,8 à 5,0 s | 2,4 s |
| PageRank, 20 itérations | 13,7 à 21,5 s | 6,7 s (pondéré : 8,0 s) |
| Motifs aller-retour / boucle de trois stations | 1,4 à 3,5 s / 2,0 s | pas d'équivalent direct |
| Composantes connexes / fortement connexes | — | 0,6 s / 3,8 s |
| Plus courts chemins vers la gare principale | — | 0,7 s (1,3 à 1,6 saut en moyenne) |

GraphX est deux à trois fois plus rapide sur le PageRank, car il évite la conversion entre DataFrame et RDD ainsi que les
échanges entre Python et la JVM. GraphFrames est en revanche plus expressif : un motif s'écrit en une ligne, alors que
GraphX demanderait d'écrire à la main des `aggregateMessages` ou des jointures de triplets, et le résultat est un
DataFrame directement exploitable. En résumé, GraphFrames convient à l'exploration et à la recherche de motifs, GraphX
aux algorithmes itératifs sur de grands graphes.

## 5.6 Restitution, versions et lancement

Tous les résultats sont écrits en Parquet dans `lake/gold/graph_analysis/`, partitionnés par type de résultat puis par
ville (motifs, degrés, soldes nets, PageRank, composantes, plus courts chemins, recommandations et mouvements). Une
carte par ville est produite dans `results/` et le tableau de bord Streamlit présente ces indicateurs aux côtés des KPI
Gold de la Partie 5.

![Figure 4 — Tableau de bord d'exploitation (Streamlit), onglet Rééquilibrage : stations prioritaires et volumes à déplacer](../results/captures/09c_dashboard_reequilibrage.png)

Le projet utilise Spark 3.5.3, Scala 2.12.18 et Java 17. Le jar GraphFrames `0.8.3-spark3.5-s_2.12` est placé dans
`/opt/spark/jars` et ajouté au `PYTHONPATH`, puisqu'il contient aussi le module Python ; l'équivalent sans image dédiée
est l'option `--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12`. Le code GraphX en Scala est exécuté sur le
cluster avec `spark-shell -i` par le script `graphx/run_graphx.sh` ; une version compilée avec sbt est également fournie.

# 6. Conclusion et perspectives

## 6.1 Bilan du jalon 2

La plateforme traite désormais le flux des trajets en temps réel, de Kafka jusqu'aux couches Silver et Gold, puis
jusqu'au tableau de bord. Le watermark écarte proprement les événements trop tardifs, et la garantie exactly-once n'est
pas seulement affirmée : elle est vérifiée en relisant Kafka et en comptant les lignes de Silver, avant comme après une
véritable panne (aucun doublon, aucune perte inexpliquée). L'analyse du réseau, menée avec deux moteurs dont les
résultats coïncident, retrouve les scénarios injectés : la station qui se vide est la première priorité de
rééquilibrage, la boucle touristique est le premier motif à trois stations, le ratio pendulaire s'inverse entre le
matin (8,7) et le soir (0,25), et le véhicule défectueux concentre 31 signalements de panne, contre 3 au plus pour les
autres véhicules.

## 6.2 Limites

- **Données synthétiques** : les scénarios sont nets par construction ; sur des données réelles, les seuils devraient
  être recalibrés.
- **Ressources et petits fichiers** : avec quatre cœurs, les `MERGE` Gold sont lents, et chaque micro-batch ajoute de
  petits fichiers Parquet dans Silver, qu'il faudrait compacter.
- **Pas de haute disponibilité ni de sécurité** : un seul broker Kafka (réplication 1), un seul nœud MinIO, des
  identifiants en clair et aucun chiffrement, ce qui n'est acceptable qu'en local.
- **Sessions** : une session n'est émise qu'après 5 minutes d'inactivité ; si le flux s'arrête, la dernière ne l'est
  jamais.
- **Rééquilibrage statique** : les recommandations reposent sur des moyennes historiques et ignorent le stock réel, la
  capacité des camions et l'ordre des tournées.

## 6.3 Perspectives

Ce travail pourrait être prolongé en publiant l'occupation des bornes dans un second topic, pour déclencher des alertes
de rééquilibrage à partir du stock réel, en passant Silver en Delta Lake pour le compacter avec `OPTIMIZE`, en
orchestrant les traitements batch avec un ordonnanceur, et en exposant les tables Gold par un moteur SQL (Spark Thrift
Server ou Trino).
