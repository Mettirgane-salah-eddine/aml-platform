# AML decision platform (Lambda, Delta Lake, Spark 4.0)

Plateforme décisionnelle de détection du blanchiment : ingestion CDC (MySQL → Debezium → Kafka),
lakehouse médaillon Delta Lake (Bronze → Silver → Gold), cube Spark SQL, modèle MLlib
(GBT retenu, AUC 0,976 au run du 14/12), orchestration Airflow, dashboards Superset + Grafana, gouvernance RGPD.

**Livrables dans ce dépôt :** rapport technique `RAPPORT_AML.pdf`,
slides `SOUTENANCE_AML.pptx`, fiche de contribution
`CONTRIBUTION.pdf`, catalogue RGPD dans `governance/`.
Dépôt **GitHub** : https://github.com/Mettirgane-salah-eddine/aml-platform (branche `master`).
⚠️ **Avant compression : supprimer `.env`** (il contient les vrais mots de passe internes
de cette machine ; au dézippage, `Copy-Item .env.example .env` suffit pour repartir) et
**exclure `data\external\` et `.git\`** (le CSV IBM de 475 Mo est re-téléchargeable, cf.
`benchmark\README.md` ; zip attendu ~15–20 Mo). Garder les CSV de `data\`, le PDF et le PPTX.

## Prérequis
- **Docker Desktop démarré** — c'est son moteur qui exécute tout le projet
  (ne pas utiliser le Docker interne de WSL).
- PowerShell, depuis la racine du projet (ce dossier, quel que soit son emplacement).
- **Arrêter l'ancien stack TP CDC** (`lundi\tp_cdc`) s'il tourne : les deux stacks
  partagent le port 8083 (Kafka Connect) et le second échouera en silence.

## Démarrage — séquence complète (dans l'ordre)
```powershell
# 1) Configuration (uniquement la première fois)
Copy-Item .env.example .env

# 2) Services de base : MySQL, Kafka, Debezium Connect
docker compose up -d

# 3) Brancher Debezium sur la table transactions (retry intégré si Connect démarre)
powershell -ExecutionPolicy Bypass -File connect\register.ps1

# 4) Reste de la stack (hors flux live) : Airflow/Spark, MLflow, Superset, Grafana
#    Le profil live démarre à l'étape 6bis, APRÈS l'entraînement du modèle (étape 6)
docker compose --profile pipeline --profile bi --profile monitoring up -d --build

# 5) Mot de passe Airflow = admin/admin (régénéré au hasard à chaque recréation du conteneur)
powershell -ExecutionPolicy Bypass -File reset_airflow_admin.ps1

# 6) Pipeline batch complet (~10 min) : ingest -> clean -> aggregate -> train -> retention
#    OBLIGATOIRE avant la démo : sans modèle entraîné, le stream ne score rien (silencieusement)
powershell -ExecutionPolicy Bypass -File run_pipeline.ps1

# 6bis) Démarrer le flux temps réel (producteur + stream de scoring)
#    Avant l'entraînement, les transactions live seraient insérées en Silver sans jamais être scorées.
docker compose --profile live up -d producer stream

# 7) Provisionnement Superset (base, datasets, graphiques, dashboard) — idempotent
#    D'abord attendre le premier boot de Superset (migrations : quelques minutes)
for ($i = 1; $i -le 60; $i++) { if ((curl.exe -s -o NUL -w "%{http_code}" --max-time 5 http://localhost:8088/health) -eq "200") { break }; Start-Sleep -Seconds 5; if ($i -eq 60) { throw "Superset jamais prêt après 5 min" } }
docker cp create_superset.py aml-superset-1:/tmp/create_superset.py
docker exec aml-superset-1 python /tmp/create_superset.py
docker cp fix_superset_all.py aml-superset-1:/tmp/fix_superset_all.py
docker exec aml-superset-1 python /tmp/fix_superset_all.py
docker cp fix_dashboard_v3.py aml-superset-1:/tmp/fix_dashboard_v3.py
docker exec aml-superset-1 python /tmp/fix_dashboard_v3.py
docker cp fix_count_metric.py aml-superset-1:/tmp/fix_count_metric.py
docker exec aml-superset-1 python /tmp/fix_count_metric.py
# Rôle lecture seule AnalysteRO (clone Alpha sans écriture), dans le conteneur Superset :
docker cp scripts/make_ro_role.py aml-superset-1:/tmp/make_ro_role.py
docker exec aml-superset-1 python /tmp/make_ro_role.py
# Compte analyste lecture seule (Superset AnalysteRO + Grafana Viewer), depuis WSL dans ce dossier :
wsl python3 create_users.py

# 8) Vérification complète (services, UIs, base de restitution, MLflow, logs stream)
powershell -ExecutionPolicy Bypass -File verify_all.ps1
```
> Si `docker` n'est pas dans le PATH, utilise le CLI de Docker Desktop :
> `& "C:\Program Files\Docker\Docker\resources\bin\docker.exe" compose ...`
> (les scripts `.ps1` du projet résolvent le chemin automatiquement).

**Données :** les CSV de démonstration (50 000 transactions) sont versionnés dans `data\` —
aucune génération requise. Pour régénérer (optionnel), depuis un terminal WSL *dans ce dossier* :
```bash
python3 generator/generate_history.py --rows 50000 --end-date <date-du-jour>
```
⚠️ `--end-date` doit être proche d'aujourd'hui : les features live regardent 31 jours en arrière,
un historique trop ancien donne des alertes stream à zéro.

**Comptes `.env` :** les valeurs par défaut de `.env.example` correspondent aux comptes
de démonstration (mot de passe = nom d'utilisateur pour les UIs). Les mots de passe internes
MySQL (`root`/`app`/`debezium` dans l'exemple) ne sont appliqués qu'au **premier** lancement
(volume vide) : tout changement de `.env` après coup exige `docker compose down -v`
puis la séquence complète ci-dessus (ré-enregistrement du connecteur inclus).
Les modifications des 3 mots de passe UI (Superset/Grafana/Airflow) se font dans leurs interfaces, **en dernier** : les scripts de provisionnement supposent `admin/admin` et échoueraient après un changement.

## Interfaces (mot de passe = nom d'utilisateur)
| Service | URL | Compte |
|---|---|---|
| Superset (dashboard métier) | http://localhost:8088/superset/dashboard/1/ | admin / admin (exploitation) · analyste / analyste (rôle AnalysteRO : lecture seule, écriture refusée côté serveur) |
| Grafana (monitoring temps réel) | http://localhost:3000/d/aml-live/aml-temps-reel (première connexion admin : si un écran « Update your password » apparaît, cliquer **Skip** — démo non-production) | admin / admin · analyste / analyste (Viewer) |
| Airflow (orchestration) | http://localhost:8080/dags (favori à utiliser : après login via `/`, cette build peut atterrir sur une 404 `/home`) | admin / admin (simple auth : pas de rôles) |
| MLflow (suivi ML) | http://localhost:5000/#/experiments/1/runs (lien direct : la racine MLflow ouvre un overview « Traces » vide) | — |

Le dashboard Superset, les panneaux Grafana et la règle d'alerte Grafana sont provisionnés
par les scripts de l'étape 7 (dashboard) et les fichiers de `grafana\provisioning\` (Grafana).
Horaires affichés : Grafana en heure de Casablanca, Airflow/MLflow en UTC ou heure du
navigateur — même événement, affichage décalé, rien d'anormal.

## Démo temps réel
Le producteur insère une transaction dans MySQL toutes les ~5 s ; Debezium la capture,
Spark la score (**~1–2 min mesurées** entre l'insertion et l'alerte visible :
micro-batches de 30 s + features sur 31 jours — prévoir une narration pendant l'attente).

**Script de démo (recommandé, mesuré en répétition) :**
```powershell
docker compose stop producer          # figer le bruit de fond pour des KPI lisibles
docker compose --profile live run --rm producer --scenario structuring
# 2 à 4 virements ~9 500 € créés ; la PREMIÈRE transaction du groupe n'alerte pas
# (la feature nb_10min monte à partir d'elle) — les suivantes scorent ~0,96.
# Sous ~1-2 min : elles apparaissent dans « Détail des alertes » (source Temps réel).
docker compose --profile live run --rm producer --scenario structuring   # 2e salve si besoin
docker compose --profile live up -d producer   # relancer le flux continu après la démo
```
La règle Grafana (moyenne > 3/min sur 10 min, confirmée 2 min) **ne se déclenche pas sur une seule
salve** : elle réagit aux pics soutenus du flux continu (le trafic de fond peut déjà la mettre
en *Firing*) — ne pas l'attribuer au scénario devant le jury ; montrer plutôt le détail des
alertes + les panneaux temps réel.
(L'entonnoir filtres du dashboard Superset est sans effet — aucun filtre natif configuré :
ne pas cliquer dessus pendant la démo. Ne pas cliquer non plus les en-têtes du tableau
« Détail des alertes » : le tri changerait pour la session.)
⚠️ Le producteur tourne en continu : arrêter `producer`/`stream` après la démo
(`docker compose stop producer stream`) pour ne pas remplir les disques.

## Pipeline batch (Airflow)
Le DAG `aml_pipeline` (ingest → clean → aggregate → train → retention) est planifié à
02:00 heure de Casablanca. À la main : onglet Airflow → *Trigger dag*.
Vue graphe : sélectionner le dernier run pour voir les tâches en vert (vue par défaut = gris) ;
les descriptions des tâches sont derrière le bouton *Documentation* de chaque tâche.
**Après une recréation du conteneur Airflow**, le mot de passe est régénéré au hasard et
le DAG revient en pause : relancer `reset_airflow_admin.ps1` (il remet `admin/admin` et réactive le DAG).
Chaque run du DAG ajoute 3 runs MLflow identiques : après un run manuel,
nettoyer avec `mlflow_cleanup.py` (garde le trio le plus récent) :
```powershell
docker cp mlflow_cleanup.py aml-airflow-1:/tmp/mlflow_cleanup.py
docker exec aml-airflow-1 python /tmp/mlflow_cleanup.py
```

## RGPD
Arrêter d'abord le flux : `docker compose stop producer stream`, puis :
```powershell
docker compose exec airflow bash -c "cd /opt/project/jobs && /opt/jobs-venv/bin/python forget_client.py CL0000042"
docker compose exec airflow bash -c "cd /opt/project/jobs && /opt/jobs-venv/bin/python retention.py"
```
Le catalogue des métadonnées est dans `governance\catalogue.csv` (+ `quality_report.json` du dernier run).
Rétention appliquée chaque nuit par le DAG : Bronze 30 j, Silver 13 mois, Gold 26 mois.

## Avant la démo finale
1. Régénérer l'historique pour qu'il se termine près de la date de démo
   (`python3 generator/generate_history.py --rows 50000 --end-date <date-du-jour>`, voir ci-dessus).
2. Réinitialiser les volumes puis rejouer **toute** la séquence de démarrage :
```powershell
docker compose --profile pipeline --profile live --profile bi --profile monitoring down -v
```
(les étapes 2–8 ci-dessus, connecteur et provisioning Superset inclus.)

## Arrêt
```powershell
docker compose --profile pipeline --profile live --profile bi --profile monitoring down
# volumes conservés : données, modèle entraîné, dashboards et historique MLflow survivent à l'arrêt
```

## Scripts annexes
La séquence canonique ci-dessus ne rejoue que les scripts canoniques (racine, `connect\register.ps1`, `scripts\make_ro_role.py`).
