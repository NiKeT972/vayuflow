| Window | Bronze rows | pandas (s) | Spark (s) | Spark / pandas | Same output |
|---|---:|---:|---:|---:|---|
| 7 d | 18,455 | 10.2 | 32.5 | 3.19x | yes |
| 30 d | 128,919 | 28.4 | 55.9 | 1.97x | yes |
| 90 d | 342,309 | 71.8 | 148.6 | 2.07x | yes |
| 180 d | 667,282 | 231.7 | 256.9 | 1.11x | yes |

Spark session start-up, paid once per process: 7.5 s (not in the table).
