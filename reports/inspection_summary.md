# Rapport d'inspection — CDC BRFSS 2023 (données brutes)

- **Date (UTC)** : `2026-12-26T22:16:34.515278+00:00`
- **Source** : `C:\Users\huawe\Desktop\healthrisk_analytics\data\intermediate\brfss2023_raw.parquet`
- **Observations (lignes)** : **433,323** (attendu CDC : 433,323)
- **Variables (colonnes)** : **350**
- **Doublons sur `(_STATE, SEQNO)`** : 0
- *(Info : collisions `SEQNO` seul inter-États = 406879)*
- **Variables sélectionnées trouvées** : 48 / 48

## Taux de valeurs manquantes brutes (variables sélectionnées)

| Variable logique | Colonne source | Type Spark | NULL / NaN | % Manquant |
|---|---|---|---|---|
| `POORHLTH` | `POORHLTH` | `double` | 181,153 | 41.81% |
| `_RFCHOL3` | `_RFCHOL3` | `double` | 51,811 | 11.96% |
| `_BMI5` | `_BMI5` | `double` | 40,535 | 9.35% |
| `_BMI5CAT` | `_BMI5CAT` | `double` | 40,535 | 9.35% |
| `ALCDAY4` | `ALCDAY4` | `double` | 25,444 | 5.87% |
| `USENOW3` | `USENOW3` | `double` | 20,437 | 4.72% |
| `SMOKE100` | `SMOKE100` | `double` | 19,674 | 4.54% |
| `HEIGHT3` | `HEIGHT3` | `double` | 11,649 | 2.69% |
| `WEIGHT2` | `WEIGHT2` | `double` | 10,611 | 2.45% |
| `_MICHD` | `_MICHD` | `double` | 4,585 | 1.06% |
| `_STATE` | `_STATE` | `double` | 0 | 0.00% |
| `SEQNO` | `SEQNO` | `string` | 0 | 0.00% |
| `IMONTH` | `IMONTH` | `string` | 0 | 0.00% |
| `IDAY` | `IDAY` | `string` | 0 | 0.00% |
| `IYEAR` | `IYEAR` | `string` | 0 | 0.00% |
| `DISPCODE` | `DISPCODE` | `double` | 0 | 0.00% |
| `_LLCPWT` | `_LLCPWT` | `double` | 0 | 0.00% |
| `GENHLTH` | `GENHLTH` | `double` | 4 | 0.00% |
| `PHYSHLTH` | `PHYSHLTH` | `double` | 3 | 0.00% |
| `MENTHLTH` | `MENTHLTH` | `double` | 3 | 0.00% |
| `DIABETE4` | `DIABETE4` | `double` | 5 | 0.00% |
| `CVDINFR4` | `CVDINFR4` | `double` | 3 | 0.00% |
| `CVDCRHD4` | `CVDCRHD4` | `double` | 3 | 0.00% |
| `CVDSTRK3` | `CVDSTRK3` | `double` | 4 | 0.00% |
| `ASTHMA3` | `ASTHMA3` | `double` | 3 | 0.00% |
| `CHCSCNC1` | `CHCSCNC1` | `double` | 3 | 0.00% |
| `CHCOCNC1` | `CHCOCNC1` | `double` | 3 | 0.00% |
| `CHCCOPD3` | `CHCCOPD3` | `double` | 3 | 0.00% |
| `HAVARTH4` | `HAVARTH4` | `double` | 4 | 0.00% |
| `ADDEPEV3` | `ADDEPEV3` | `double` | 3 | 0.00% |
| `CHCKDNY2` | `CHCKDNY2` | `double` | 3 | 0.00% |
| `_RFHYPE6` | `_RFHYPE6` | `double` | 0 | 0.00% |
| `_SMOKER3` | `_SMOKER3` | `double` | 0 | 0.00% |
| `EXERANY2` | `EXERANY2` | `double` | 2 | 0.00% |
| `_TOTINDA` | `_TOTINDA` | `double` | 0 | 0.00% |
| `_DRNKWK2` | `_DRNKWK2` | `double` | 0 | 0.00% |
| `_RFDRHV8` | `_RFDRHV8` | `double` | 0 | 0.00% |
| `_RFBING6` | `_RFBING6` | `double` | 0 | 0.00% |
| `_AGEG5YR` | `_AGEG5YR` | `double` | 0 | 0.00% |
| `_SEX` | `_SEX` | `double` | 0 | 0.00% |
| `_IMPRACE` | `_IMPRACE` | `double` | 0 | 0.00% |
| `_EDUCAG` | `_EDUCAG` | `double` | 0 | 0.00% |
| `_INCOMG1` | `_INCOMG1` | `double` | 0 | 0.00% |
| `MARITAL` | `MARITAL` | `double` | 7 | 0.00% |
| `PRIMINS1` | `PRIMINS1` | `double` | 5 | 0.00% |
| `CHECKUP1` | `CHECKUP1` | `double` | 2 | 0.00% |
| `MEDCOST1` | `MEDCOST1` | `double` | 2 | 0.00% |
| `PERSDOC3` | `PERSDOC3` | `double` | 3 | 0.00% |