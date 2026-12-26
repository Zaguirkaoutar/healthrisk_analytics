# Journal de nettoyage et prétraitement — BRFSS 2023

- **Date (UTC)** : `2026-12-26T22:17:10.239756+00:00`
- **Durée d'exécution Spark** : 35.40 s
- **Lignes avant / après** : 433,323 → **433,323** (doublons retirés : 0)
- **Colonnes brutes / préparées** : 350 → **70**

> **Précaution méthodologique** : Les codes spéciaux CDC (7/9, 77/99, 14, etc.) sont convertis en `NULL` et ne sont jamais imputés arbitrairement à 0 (seul le code `88` des questions de durée sur 30 jours signifie explicitement *0 jour* selon le codebook officiel).

## Trace des règles appliquées

| Variable | Type de règle | Description | Lignes affectées | % du dataset |
|---|---|---|---|---|
| `(_STATE, SEQNO)` | `deduplication` | Suppression des doublons éventuels sur (_STATE, SEQNO) | 0 | 0.000% |
| `PHYSHLTH` | `special_code_zero` | Code 88 (Aucun jour) recodé en 0 | 256,565 | 59.209% |
| `PHYSHLTH` | `special_code_null` | Codes 77 (NSP) / 99 (Refus) recodés en NULL | 10,782 | 2.488% |
| `PHYSHLTH` | `outlier_incoherent` | Valeurs hors [0, 30] -> NULL | 0 | 0.000% |
| `MENTHLTH` | `special_code_zero` | Code 88 (Aucun jour) recodé en 0 | 257,026 | 59.315% |
| `MENTHLTH` | `special_code_null` | Codes 77 (NSP) / 99 (Refus) recodés en NULL | 8,105 | 1.870% |
| `MENTHLTH` | `outlier_incoherent` | Valeurs hors [0, 30] -> NULL | 0 | 0.000% |
| `POORHLTH` | `special_code_zero` | Code 88 (Aucun jour) recodé en 0 | 128,905 | 29.748% |
| `POORHLTH` | `special_code_null` | Codes 77 (NSP) / 99 (Refus) recodés en NULL | 5,693 | 1.314% |
| `POORHLTH` | `outlier_incoherent` | Valeurs hors [0, 30] -> NULL | 0 | 0.000% |
| `_DRNKWK2` | `special_code_null` | Codes [99900] recodés en NULL | 32,825 | 7.575% |
| `_DRNKWK2` | `outlier_incoherent` | Valeurs hors [0, 98999] -> NULL | 0 | 0.000% |
| `_DRNKWK2 -> DRINKS_PER_WEEK` | `scaling` | Division par 100.0 (2 décimales implicites CDC) | 0 | 0.000% |
| `GENHLTH` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 1,258 | 0.290% |
| `DIABETE4` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 979 | 0.226% |
| `CVDINFR4` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 2,565 | 0.592% |
| `CVDCRHD4` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 4,228 | 0.976% |
| `CVDSTRK3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 1,470 | 0.339% |
| `ASTHMA3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 1,698 | 0.392% |
| `CHCSCNC1` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 2,927 | 0.675% |
| `CHCOCNC1` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 2,334 | 0.539% |
| `CHCCOPD3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 2,063 | 0.476% |
| `HAVARTH4` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 2,556 | 0.590% |
| `ADDEPEV3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 2,584 | 0.596% |
| `CHCKDNY2` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 1,889 | 0.436% |
| `SMOKE100` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 2,894 | 0.668% |
| `USENOW3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 845 | 0.195% |
| `EXERANY2` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 1,249 | 0.288% |
| `CHECKUP1` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 5,779 | 1.334% |
| `MEDCOST1` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 1,536 | 0.354% |
| `PERSDOC3` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 4,231 | 0.976% |
| `MARITAL` | `special_code_null` | Codes 7 (Ne sait pas) / 9 (Refus) -> NULL | 4,282 | 0.988% |
| `_RFHYPE6` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 1,919 | 0.443% |
| `_RFCHOL3` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 3,273 | 0.755% |
| `_SMOKER3` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 23,062 | 5.322% |
| `_TOTINDA` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 1,251 | 0.289% |
| `_RFDRHV8` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 32,825 | 7.575% |
| `_RFBING6` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 33,409 | 7.710% |
| `_EDUCAG` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 2,325 | 0.537% |
| `_INCOMG1` | `special_code_null` | Code 9 (NSP / Refus / Manquant) -> NULL | 86,623 | 19.990% |
| `_AGEG5YR` | `special_code_null` | Codes spéciaux [14] -> NULL | 7,779 | 1.795% |
| `_MICHD` | `special_code_null` | Codes spéciaux [7, 9] -> NULL | 0 | 0.000% |
| `PRIMINS1` | `special_code_null` | Codes spéciaux [77, 99] -> NULL | 18,669 | 4.308% |
| `ALCDAY4` | `special_code_null` | Codes spéciaux [777, 999] -> NULL | 4,496 | 1.038% |
| `WEIGHT2` | `special_code_null` | Codes spéciaux [7777, 9999] -> NULL | 23,531 | 5.430% |
| `HEIGHT3` | `special_code_null` | Codes spéciaux [7777, 9999] -> NULL | 10,465 | 2.415% |
| `_BMI5 -> BMI` | `scaling_and_outlier` | Division par 100.0 ; IMC hors [10.0, 90.0] -> NULL | 26 | 0.006% |

## Taux de valeurs manquantes après nettoyage

| Variable | NULL après nettoyage | % Manquant |
|---|---|---|
| `POORHLTH` | 186,846 | 43.12% |
| `_INCOMG1` | 86,623 | 19.99% |
| `_RFCHOL3` | 55,084 | 12.71% |
| `BMI` | 40,561 | 9.36% |
| `_BMI5` | 40,535 | 9.35% |
| `_BMI5CAT` | 40,535 | 9.35% |
| `WEIGHT2` | 34,142 | 7.88% |
| `_RFBING6` | 33,409 | 7.71% |
| `_DRNKWK2` | 32,825 | 7.58% |
| `_RFDRHV8` | 32,825 | 7.58% |
| `DRINKS_PER_WEEK` | 32,825 | 7.58% |
| `ALCDAY4` | 29,940 | 6.91% |
| `_SMOKER3` | 23,062 | 5.32% |
| `SMOKE100` | 22,568 | 5.21% |
| `HEIGHT3` | 22,114 | 5.10% |
| `USENOW3` | 21,282 | 4.91% |
| `PRIMINS1` | 18,674 | 4.31% |
| `DIABETES_BIN` | 14,831 | 3.42% |
| `PHYSHLTH` | 10,785 | 2.49% |
| `MENTHLTH` | 8,108 | 1.87% |
| `_AGEG5YR` | 7,779 | 1.80% |
| `CHECKUP1` | 5,781 | 1.33% |
| `_MICHD` | 4,585 | 1.06% |
| `CHD_MI_BIN` | 4,585 | 1.06% |
| `MARITAL` | 4,289 | 0.99% |
| `CVDCRHD4` | 4,231 | 0.98% |
| `PERSDOC3` | 4,234 | 0.98% |
| `CHCSCNC1` | 2,930 | 0.68% |
| `ADDEPEV3` | 2,587 | 0.60% |
| `CVDINFR4` | 2,568 | 0.59% |