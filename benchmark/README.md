# Benchmark externe — IBM AMLWorld HI-Small

Validation externe de l'approche (features fenêtrées Spark SQL + GBT MLlib) sur le
dataset de référence **IBM AMLWorld** (IBM Research, *Realistic Synthetic Financial
Transactions for Anti-Money Laundering Models*, NeurIPS 2023 Datasets & Benchmarks).
Le pipeline principal reste inchangé : ce benchmark est une annexe hors-ligne
(rapport, Annexe C), les données brutes ne sont **pas** versionnées (dossier gitignoré).

## Provenance et téléchargement

- Source officielle : <https://kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml>
  (compte Kaggle requis) — licence CDLA-Sharing-1.0.
- Miroir utilisé ici (mêmes fichiers, sans compte) :
  <https://huggingface.co/datasets/OsamaMIT/IBM-AML-HI-Small>

```bash
mkdir -p data/external
curl -L -o data/external/HI-Small_Trans.csv \
  https://huggingface.co/datasets/OsamaMIT/IBM-AML-HI-Small/resolve/main/HI-Small_Trans.csv
curl -L -o data/external/HI-Small_Patterns.txt \
  https://huggingface.co/datasets/OsamaMIT/IBM-AML-HI-Small/resolve/main/HI-Small_Patterns.txt
```

Contrôle de conformité au téléchargement : 475 664 283 octets, 5 078 345 transactions,
01/09/2022 → 18/09/2022, 5 177 blanchiment (0,102 %), 370 tentatives de motifs
(8 typologies : fan-in/out, cycle, stack, bipartite, scatter-gather, gather-scatter, random).
⚠️ L'activité normale s'arrête le 10/09 ; les 1 108 lignes du 11→18/09 sont des queues de
motifs (artefact documenté par IBM) — d'où un split temporel par **quantiles de lignes**
(70/85 %), pas par durée.

## Méthode (mêmes réglages que `jobs/train.py`)

Mapping : `Timestamp→date_transaction`, `From Bank+Account→expéditeur`,
`To Bank+Account→destinataire`, `Amount Paid→montant` (brut, devises mélangées),
`Payment Format→canal`, `Is Laundering→label`.
Features conservées (7/10) : `montant, ratio_moy_30j, nb_24h, nb_10min, montant_rond,
sous_seuil, aller_retour`. Abandonnées (non calculables) : `nb_pays_30j` et `pays_risque`
(aucun pays), `age_compte_jours` (aucune date d'ouverture).
Split temporel 70/15/15 par quantiles de dates ; poids de classe positifs (×1023) ;
GBT (30 itérations, profondeur 5, seed 42) ; seuil choisi sur validation (max F1) = 0,90.

## Résultats (14/12/2026, `results.json`)

| Métrique (test, seuil 0,90) | IBM HI-Small | Notre historique (pour mémoire) |
|---|---|---|
| Transactions test / positives | 758 947 / 1 560 (0,21 %) | 8 308 / 174 (2,1 %) |
| AUC | **0,857** | 0,976 |
| PR-AUC (prévalence test) | 0,022 (0,21 %) | 0,840 |
| Précision / Rappel / F1 | 4,2 % / 11,9 % / 0,061 | 90,8 % / 67,8 % / 0,776 |

Lecture : le classement transféré reste correct (AUC 0,86), mais à prévalence réelle
(0,1 %) la précision s'effondre mathématiquement, et nos features **centrées expéditeur**
ne voient pas les motifs centrés destinataire/graphe (fan-in, cycles multi-sauts,
bipartite) qui dominent AMLWorld — là où la littérature (Altman et al.) utilise des
features de graphe/GNN. Importances : montant 0,33, nb_24h 0,29, ratio_moy 0,22,
nb_10min 0,13 ; montant_rond/sous_seuil ≈ 0 (devises non converties : pas de taux dans
le dataset, Bitcoin inclus).

## Rejouer

```powershell
docker cp benchmark\ibm_benchmark.py aml-airflow-1:/tmp/ibm_benchmark.py
docker exec aml-airflow-1 /opt/jobs-venv/bin/python -u /tmp/ibm_benchmark.py `
  /data/raw/external/HI-Small_Trans.csv /tmp/ibm_results.json
docker cp aml-airflow-1:/tmp/ibm_results.json benchmark\results.json
```

(Prérequis : stack démarrée — le CSV est lu via le montage `./data:/data/raw:ro`.)
