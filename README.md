# Historisation des opportunités Salesforce — SCD Type 2 & snapshots quotidiens (PySpark)

Salesforce ne conserve que l'**état courant** d'une opportunité : quand une affaire passe de
*Proposal* à *Negotiation* ou que sa date de clôture glisse d'un mois, l'ancienne valeur est perdue
pour le reporting. Ce projet construit une **historisation** des opportunités afin de répondre à des
questions comme :

- Quel était le pipeline au 30 septembre, et comment a-t-il évolué depuis ?
- Combien de temps une affaire reste-t-elle en moyenne dans chaque étape ?
- Quelles opportunités voient leur date de clôture repoussée (*slippage*) ?

L'architecture suit le modèle **médaillon** (bronze → silver → gold) d'un Lakehouse Microsoft
Fabric. Le code tourne en local avec PySpark (tables Parquet) et se transpose sur Fabric en tables
Delta (voir plus bas).

```
Files/landing/salesforce/opportunity/extract_date=YYYY-MM-DD/*.json   (extraction incrémentale quotidienne)
        │
        ▼
bronze_sf_opportunity              brut, tout en texte, partitionné par date d'extraction (rejouable)
        │  typage, règles qualité, dédoublonnage, hash des colonnes suivies
        ▼
silver_sf_opportunity_changes      dernière version valide de chaque opportunité modifiée ce jour
silver_sf_opportunity_quarantine   lignes rejetées + liste des règles en échec
        │  SCD Type 2 (nouvelle version seulement si une colonne suivie change)
        ▼
silver_opportunity_history         1 ligne par version : valid_from / valid_to / is_current
        │
        ▼
gold_fact_opportunity_snapshot_daily   état de chaque opportunité, chaque jour
gold_fact_stage_transition             chaque changement d'étape + durée passée dans l'étape précédente
gold_dim_opportunity / gold_dim_date / gold_dim_stage      → modèle en étoile pour Power BI
ops_pipeline_runs                      métriques de chaque exécution (volumes, rejets, versions créées)
```

## Choix de conception

| Sujet | Choix | Pourquoi |
|---|---|---|
| Stockage de l'historique | **SCD Type 2** (intervalles de validité) plutôt que des snapshots complets stockés chaque jour | Seules les modifications sont stockées ; les snapshots quotidiens sont **recalculés** à la demande dans la couche gold. |
| Détection des changements | Hash SHA-256 des colonnes suivies (étape, montant, date de clôture, propriétaire…) | Une modification Salesforce sans impact métier (ex. description) ne crée pas de version inutile. |
| Rejouabilité | Écriture par partition (`partitionOverwriteMode=dynamic`) + rollback de la charge du jour dans le SCD2 | Relancer un jour donne exactement le même résultat (idempotence testée). |
| Chargements dans le désordre | Refusés (erreur explicite) ; la commande `backfill` reconstruit tout dans l'ordre | Évite de corrompre les intervalles de validité. |
| Qualité des données | 7 règles (Id Salesforce valide, étape connue, montant numérique et positif, cohérence `StageName` / `IsClosed` / `IsWon`…) ; mise en quarantaine avec motif | Rien n'est perdu silencieusement, les rejets sont analysables. |
| Bronze en texte | Tous les champs lus en `string` | L'ingestion ne casse jamais sur une valeur inattendue ; le typage est fait en silver. |

## Lancer le projet

Prérequis : Python 3.10+ et Java 17 (pour Spark).

```bash
pip install -r requirements.txt
export PYTHONPATH=src

# 1. Simuler 60 jours d'extractions Salesforce (doublons et lignes invalides inclus)
python -m opp_history.pipeline generate --start 2026-09-01 --days 60

# 2. Traiter tous les jours dans l'ordre
python -m opp_history.pipeline backfill

# 3. Exécution quotidienne d'un seul jour (ce que ferait le Data Pipeline planifié)
python -m opp_history.pipeline run --date 2026-10-30

# Tests
python -m pytest -q
```

Résultat sur le jeu simulé de 60 jours : 1 301 lignes brutes → 64 lignes en quarantaine,
34 doublons supprimés, 986 versions SCD2 pour 248 opportunités, 7 832 lignes de snapshot quotidien
et 757 transitions d'étape.

## Tests (pytest)

Le simulateur conserve l'état réel de chaque opportunité à la fin de chaque jour. Les tests
vérifient que :

1. **les snapshots reconstruits depuis l'historique SCD2 sont identiques à l'état réel**, pour chaque jour et chaque opportunité ;
2. l'historique respecte les invariants SCD2 (une seule version courante, intervalles contigus, pas deux versions identiques consécutives) ;
3. les compteurs de chaque exécution (insertions, mises à jour, lignes inchangées, doublons, rejets) correspondent exactement à ce qui a été injecté ;
4. les lignes invalides sont en quarantaine et jamais chargées ;
5. relancer un jour est idempotent ;
6. un chargement dans le désordre est refusé ;
7. les transitions d'étape sont cohérentes.

## Power BI

Les tables `gold_*` forment un schéma en étoile. `powerbi/measures.dax` contient des mesures de
départ (pipeline ouvert et pondéré en fin de période, variation vs M-1, opportunités glissées, taux
de gain, durée moyenne par étape) avec les relations attendues.

## Transposition sur Microsoft Fabric

> Cette partie décrit le déploiement visé ; elle n'a pas été exécutée dans le cadre de ce projet local.

| Local | Fabric |
|---|---|
| `generate` → `Files/landing/...` | **Copy activity** d'un Data Pipeline (connecteur Salesforce), requête filtrée sur `SystemModstamp` du jour, écrite dans `Files/landing/...` du Lakehouse |
| `python -m opp_history.pipeline run --date …` | **Notebook PySpark** appelant `run_day(lh, run_date)`, `run_date` passé en paramètre par le pipeline |
| Tables Parquet | Tables **Delta** : `TABLE_FORMAT=delta` (le `Lakehouse` utilise alors `format("delta")`) |
| Exécution manuelle | **Planification quotidienne** du Data Pipeline, alerte en cas d'échec |
| `powerbi/measures.dax` | Modèle sémantique **Direct Lake** sur les tables gold |

Évolution naturelle sur Delta : remplacer la réécriture complète de `silver_opportunity_history`
par un `MERGE` (fermeture des versions modifiées + insertion des nouvelles), et rendre la couche
gold incrémentale.

Salesforce propose aussi les objets `OpportunityHistory` et `OpportunityFieldHistory` (historique
natif, limité aux champs suivis et à une durée de rétention). Ce projet construit un historique
indépendant à partir d'extractions quotidiennes, ce qui permet de suivre n'importe quel champ et de
garder l'historique sans limite.

## Structure

```
src/opp_history/
  model.py          constantes métier (étapes, colonnes suivies, noms de tables)
  generate.py       simulateur d'extractions Salesforce
  lakehouse.py      accès Files/ & Tables/ (Parquet en local, Delta sur Fabric)
  bronze_silver.py  ingestion, typage, règles qualité, quarantaine, dédoublonnage
  scd2.py           historisation SCD Type 2 idempotente
  gold.py           snapshots quotidiens, transitions d'étape, dimensions
  pipeline.py       orchestration + CLI
tests/              tests pytest de bout en bout
powerbi/            mesures DAX
```
