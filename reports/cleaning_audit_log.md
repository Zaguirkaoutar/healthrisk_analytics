# Journal de nettoyage et prétraitement — BRFSS 2023

- **Date (UTC)** : `2026-12-24T14:41:58.857851+00:00`
- **Durée d'exécution Spark** : 55.94 s
- **Lignes avant / après** : 433,323 → **26,444** (doublons retirés : 406,879)
- **Colonnes brutes / préparées** : 350 → **70**

> **Précaution méthodologique** : Les codes spéciaux CDC (7/9, 77/99, 14, etc.) sont convertis en `NULL` et ne sont jamais imputés arbitrairement à 0 (seul le code `88` des questions de durée sur 30 jours signifie explicitement *0 jour* selon le codebook officiel).

## Trace des règles appliquées

| Variable | Type de règle | Description | Lignes affectées | % du dataset |
|---|---|---|---|---|
| `SEQNO` | `deduplication` | Suppression des doublons éventuels sur SEQNO | 406,879 | 93.897% |
| `PHYSHLTH` | `special_code_zero` | Code 88 (Aucun jour) recodé en 0 | 15,556 | 3.590% |
| `PHYSHLTH` | `special_code_null` | Codes 77 (NSP) / 99 (Refus) recodés en NULL | 588 | 0.136% |
| `PHYSHLTH` | `outlier_incoherent` | Valeurs hors [0, 30] -> NULL | 0 | 0.000% |
| `MENTHLTH` | `special_code_zero` | Code 88 (Aucun jour) recodé en 0 | 15,131 | 3.492% |
| `MENTHLTH` | `special_code_null` | Codes 77 (NSP) / 99 (Refus) recodés en NULL | 451 | 0.104% |
| `MENTHLTH` | `outlier_incoherent` | Valeurs hors [0, 30] -> NULL | 0 | 0.000% |
| `POORHLTH` | `special_code_zero` | Code 88 (Aucun jour) recodé en 0 | 7,769 | 1.793% |
| `POORHLTH` | `special_code_null` | Codes 77 (NSP) / 99 (Refus) recodés en NULL | 307 | 0.071% |
| `POORHLTH` | `outlier_incoherent` | Valeurs hors [0, 30] -> NULL | 0 | 0.000% |
| `_DRNKWK2` | `special_code_null` | Codes [99900] recodés en NULL | 1,737 | 0.401% |
| `_DRNKWK2` | `outlier_incoherent` | Valeurs hors [0, 98999] -> NULL | 0 | 0.000% |
| `_DRNKWK2 -> DRINKS_PER_WEEK` | `scaling` | Division par 100.0 (2 décimales implicites CDC) | 0 | 0.000% |
| `GENHLTH` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 80 | 0.018% |
| `DIABETE4` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 71 | 0.016% |
| `CVDINFR4` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 143 | 0.033% |
| `CVDCRHD4` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 211 | 0.049% |
| `CVDSTRK3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 97 | 0.022% |
| `ASTHMA3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 118 | 0.027% |
| `CHCSCNC1` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 155 | 0.036% |
| `CHCOCNC1` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 135 | 0.031% |
| `CHCCOPD3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 118 | 0.027% |
| `HAVARTH4` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 162 | 0.037% |
| `ADDEPEV3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 145 | 0.033% |
| `CHCKDNY2` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 109 | 0.025% |
| `SMOKE100` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 141 | 0.033% |
| `USENOW3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 45 | 0.010% |
| `EXERANY2` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 54 | 0.012% |
| `CHECKUP1` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 335 | 0.077% |
| `MEDCOST1` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 86 | 0.020% |
| `PERSDOC3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 272 | 0.063% |
| `MARITAL` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 337 | 0.078% |
| `_RFHYPE6` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 117 | 0.027% |
| `_RFCHOL3` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 189 | 0.044% |
| `_SMOKER3` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 1,109 | 0.256% |
| `_TOTINDA` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 54 | 0.012% |
| `_RFDRHV8` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 1,737 | 0.401% |
| `_RFBING6` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 1,766 | 0.408% |
| `_EDUCAG` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 168 | 0.039% |
| `_INCOMG1` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 5,007 | 1.155% |
| `_AGEG5YR` | `special_code_null` | Codes spéciaux [14] -> NULL | 487 | 0.112% |
| `_MICHD` | `special_code_null` | Codes spéciaux [7, 9] -> NULL | 0 | 0.000% |
| `PRIMINS1` | `special_code_null` | Codes spéciaux [77, 99] -> NULL | 1,106 | 0.255% |
| `ALCDAY4` | `special_code_null` | Codes spéciaux [777, 999] -> NULL | 277 | 0.064% |
| `WEIGHT2` | `special_code_null` | Codes spéciaux [7777, 9999] -> NULL | 1,417 | 0.327% |
| `HEIGHT3` | `special_code_null` | Codes spéciaux [7777, 9999] -> NULL | 661 | 0.153% |
| `_BMI5 -> BMI` | `scaling_and_outlier` | Division par 100.0 ; IMC hors [10.0, 90.0] -> NULL | 2 | 0.000% |

## Taux de valeurs manquantes après nettoyage

| Variable | NULL après nettoyage | % Manquant |
|---|---|---|
| `POORHLTH` | 11,010 | 41.64% |
| `_INCOMG1` | 5,007 | 18.93% |
| `_RFCHOL3` | 3,420 | 12.93% |
| `BMI` | 2,313 | 8.75% |
| `_BMI5` | 2,311 | 8.74% |
| `_BMI5CAT` | 2,311 | 8.74% |
| `WEIGHT2` | 1,915 | 7.24% |
| `_RFBING6` | 1,766 | 6.68% |
| `_DRNKWK2` | 1,737 | 6.57% |
| `_RFDRHV8` | 1,737 | 6.57% |
| `DRINKS_PER_WEEK` | 1,737 | 6.57% |
| `ALCDAY4` | 1,571 | 5.94% |
| `HEIGHT3` | 1,217 | 4.60% |
| `_SMOKER3` | 1,109 | 4.19% |
| `PRIMINS1` | 1,106 | 4.18% |
| `SMOKE100` | 1,089 | 4.12% |
| `USENOW3` | 1,030 | 3.90% |
| `DIABETES_BIN` | 828 | 3.13% |
| `PHYSHLTH` | 588 | 2.22% |
| `_AGEG5YR` | 487 | 1.84% |
| `MENTHLTH` | 451 | 1.71% |
| `MARITAL` | 337 | 1.27% |
| `CHECKUP1` | 335 | 1.27% |
| `PERSDOC3` | 272 | 1.03% |
| `_MICHD` | 229 | 0.87% |
| `CHD_MI_BIN` | 229 | 0.87% |
| `CVDCRHD4` | 211 | 0.80% |
| `_EDUCAG` | 168 | 0.64% |
| `HAVARTH4` | 162 | 0.61% |
| `CHCSCNC1` | 155 | 0.59% |