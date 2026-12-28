# Documentation des règles de nettoyage — CDC BRFSS 2023

Ce document trace l'ensemble des règles de nettoyage et de prétraitement implémentées par **Kaoutar** dans [`src/clean_data.py`](../src/clean_data.py) et configurées dans [`src/cleaning_config.py`](../src/cleaning_config.py), conformément au **codebook officiel CDC BRFSS 2023** (`LLCP2023.XPT`).

## 1. Principe méthodologique

1. **Aucune imputation arbitraire** : les codes spéciaux désignant une non-réponse (*Ne sait pas / Refus / Manquant*) sont convertis en `NULL` et jamais en `0`.
2. **Respect des codes de durée `88`** : pour `PHYSHLTH`, `MENTHLTH` et `POORHLTH`, le code `88` signifie explicitement *0 jour* dans le codebook CDC et est donc recodé en `0`.
3. **Traçabilité automatique** : chaque exécution génère `reports/cleaning_audit_log.json` et `reports/cleaning_audit_log.md` indiquant le nombre exact et le pourcentage de lignes modifiées par règle.
4. **Déduplication** : contrôle systématique des doublons sur l'identifiant d'entretien `SEQNO`.

## 2. Tableau récapitulatif des règles appliquées

| Catégorie | Variables concernées | Codes recodés | Règle appliquée | Justification (Codebook CDC 2023) |
|---|---|---|---|---|
| **Comptage en jours** | `PHYSHLTH`, `MENTHLTH`, `POORHLTH` | `88` → `0` ; `77`, `99` → `NULL` ; hors `[0, 30]` → `NULL` | Recodage + contrôle de cohérence | Durée sur les 30 derniers jours (`88` = aucun jour) |
| **Alcool (hebdo)** | `_DRNKWK2` → `DRINKS_PER_WEEK` | `99900` → `NULL` ; hors `[0, 98999]` → `NULL` ; division par `100.0` | Mise à l'échelle + contrôle | Nombre de verres/semaine (2 décimales implicites). *Note : `SLEPTIM1` n'est pas inclus dans le tronc commun BRFSS 2023.* |
| **Questions 1 chiffre** | `GENHLTH`, `DIABETE4`, `CVDINFR4`, `CVDCRHD4`, `CVDSTRK3`, `ASTHMA3`, `CHCSCNC1`, `CHCOCNC1`, `CHCCOPD3`, `HAVARTH4`, `ADDEPEV3`, `CHCKDNY2`, `SMOKE100`, `USENOW3`, `EXERANY2`, `CHECKUP1`, `MEDCOST1`, `PERSDOC3`, `MARITAL` | `7`, `9` → `NULL` | Neutralisation non-réponses | `7` = Don't know / Not sure, `9` = Refused |
| **Variables calculées CDC** | `_RFHYPE6`, `_RFCHOL3`, `_SMOKER3`, `_TOTINDA`, `_RFDRHV8`, `_RFBING6`, `_EDUCAG`, `_INCOMG1` | `9` → `NULL` | Neutralisation non-réponses | `9` = Don't know / Refused / Missing |
| **Tranche d'âge** | `_AGEG5YR` | `14` → `NULL` | Neutralisation non-réponses | Catégories valides `1` (18-24) à `13` (80+) |
| **Assurance principale** | `PRIMINS1` (alias `PRIMINSR`) | `77`, `99` → `NULL` | Neutralisation non-réponses | Codes standards 2 chiffres |
| **Alcool / Poids / Taille** | `ALCDAY4`, `WEIGHT2`, `HEIGHT3` | `777/999` ou `7777/9999` → `NULL` | Neutralisation non-réponses | Codes standards 3-4 chiffres |
| **IMC calculé** | `_BMI5` → `BMI` | Division par `100.0` ; hors `[10.0, 90.0]` → `NULL` | Mise à l'échelle + filtre valeurs aberrantes | 2 décimales implicites dans le fichier CDC |
| **Doublons** | `SEQNO` | Doublons exacts retirés | `dropDuplicates(["SEQNO"])` | Unicité de chaque répondant |

## 3. Variables dérivées créées pour l'analyse et le ML

- **`BMI`** : IMC réel en kg/m² (`_BMI5 / 100.0`).
- **`DIABETES_BIN`** : variable cible binaire prête pour MLlib (`1` = diabète déclaré, `0` = non ; les codes `2` *grossesse seule* et `4` *pré-diabète* sont laissés à `NULL` pour garder une séparation binaire stricte).
- **`CHD_MI_BIN`** : indicateur cardiovasculaire binaire issu de `_MICHD` (`1` = infarctus ou maladie coronarienne, `0` = non).
- **`CHRONIC_COUNT`** : nombre de maladies chroniques déclarées (0 à 11).
- **`ANY_CHRONIC`** : `1` si `CHRONIC_COUNT >= 1`, sinon `0`.
- **`MULTI_MORBIDITY`** : `1` si `CHRONIC_COUNT >= 2`, sinon `0`.
- **`DRINKS_PER_WEEK`** : nombre moyen de verres d'alcool par semaine (`_DRNKWK2 / 100.0`).
- **`LIFESTYLE_RISK_SCORE`** : score indicatif (0 à 5) cumulant tabagisme actif, sédentarité, alcool excessif, obésité et hypertension déclarée (`_RFHYPE6 = 2`).
- **Libellés lisibles français (`*_LABEL`)** : pour un affichage direct dans Streamlit sans retraitement.

## 4. Rappel sur les alias CDC

Le résolveur automatique (`resolve_variable_mapping`) gère les variantes mineures de noms entre éditions BRFSS (ex. `PRIMINS1`/`PRIMINSR`, `CHCSCNC1`/`CHCSCNCR`, `_RFDRHV8`/`_RFDRHV7`). Chaque correspondance effective est enregistrée dans `reports/inspection_report.json`.
