# E1 — worker sayısı (master e2-standard-2 + N × e2-standard-2, 64 partition, AQE kapalı, tek matris: sayım + yazım + top-20)

Tüm değerler `progress/results/e1_*.json` dosyalarından üretildi (`scripts/e1_table.py`). Hesap s = toplam − oturum açılışı (ana ölçü; speed-up bunun üzerinden). Executor ısınma s = oturum bitişinden, aynı anda çalışan executor sayısının koşudaki en yüksek değere ilk ulaştığı ana kadar (event log). Worker tepe bellek = MemTotal − MemAvailable (geri alınabilir page cache hariç). Saniye, ortalama ± örneklem std. Maliyet = koşunun gönderimden bitişe süresi × cluster saatlik ücreti (VM + Dataproc; disk ve depolama hariç).

## %25

| Worker | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Executor ısınma s | Speed-up | Executor (sayı × çekirdek, bellek) | Shuffle write GB | Disk spill GB | Executor tepe RSS GiB | Worker tepe bellek GiB | Worker tepe disk GiB | Koşu maliyeti $ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2 | 3 | 489 ± 16 | 563 ± 45 | 289 ± 9 | 165 ± 4 | 41 ± 2 | 1.00× | 4 × 1, 2893m | 3.59 | 0.00 | 2.27 | 6.12 / 7.76 | 18.7 / 39.14 | 0.045 |
| 3 | 3 | 402 ± 3 | 484 ± 40 | 236 ± 1 | 129 ± 2 | 53 ± 7 | 1.22× | 6 × 1, 2893m; 7 × 1, 2893m | 3.59 | 0.00 | 2.24 | 7.17 / 7.76 | 17.8 / 39.14 | 0.054 |
| 4 | 3 | 324 ± 7 | 417 ± 74 | 186 ± 6 | 101 ± 2 | 52 ± 5 | 1.51× | 8 × 1, 2893m; 9 × 1, 2893m | 3.59 | 0.00 | 2.27 | 6.71 / 7.76 | 17.5 / 39.14 | 0.059 |
| 5 | 3 | 308 ± 30 | 451 ± 175 | 175 ± 18 | 79 ± 7 | 70 ± 15 | 1.59× | 10 × 1, 2893m; 11 × 1, 2893m | 3.59 | 0.00 | 2.19 | 6.80 / 7.76 | 17.2 / 39.14 | 0.081 |

## %100

| Worker | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Executor ısınma s | Speed-up | Executor (sayı × çekirdek, bellek) | Shuffle write GB | Disk spill GB | Executor tepe RSS GiB | Worker tepe bellek GiB | Worker tepe disk GiB | Koşu maliyeti $ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2 | 3 | 1430 ± 20 | 1479 ± 16 | 873 ± 8 | 505 ± 11 | 43 ± 5 | 1.00× | 4 × 1, 2893m | 13.40 | 0.43 | 2.92 | 7.22 / 7.76 | 26.1 / 39.14 | 0.111 |
| 3 | 3 | 1068 ± 16 | 1123 ± 6 | 643 ± 9 | 371 ± 8 | 52 ± 10 | 1.34× | 6 × 1, 2893m | 13.40 | 0.43 | 2.92 | 7.21 / 7.76 | 22.6 / 39.14 | 0.134 |
| 4 | 3 | 772 ± 5 | 839 ± 16 | 478 ± 13 | 250 ± 5 | 52 ± 6 | 1.85× | 8 × 1, 2893m; 9 × 1, 2893m | 13.40 | 0.43 | 2.98 | 7.33 / 7.76 | 21.2 / 39.14 | 0.110 |
| 5 | 3 | 675 ± 43 | 746 ± 69 | 411 ± 23 | 212 ± 2 | 57 ± 16 | 2.12× | 10 × 1, 2893m; 11 × 1, 2893m | 13.40 | 0.43 | 2.93 | 7.24 / 7.76 | 20.1 / 39.14 | 0.118 |

## Cluster'lar ve harcama

| Cluster | Worker | $/saat | Açık kalma (dk) | Maliyet $ | Silindi mi |
|---|---|---|---|---|---|
| otto-smoke | 2 | 0.261 | 48.7 | 0.21 | evet |
| otto-w2 | 2 | 0.261 | 91.3 | 0.40 | evet |
| otto-w3 | 3 | 0.348 | 108.8 | 0.63 | evet |
| otto-w4 | 4 | 0.435 | 82.3 | 0.60 | evet |
| otto-w5 | 5 | 0.522 | 83.1 | 0.72 | evet |
| otto-hm4 | 4 | 0.529 | 81.4 | 0.72 | evet |
| otto-n2x4 | 4 | 0.555 | 72.4 | 0.67 | evet |
| otto-e4x2 | 2 | 0.435 | 76.4 | 0.55 | evet |
| otto-s8 | 0 | 0.348 | 38.3 | 0.22 | evet |
| otto-e3a | 4 | 0.435 | 122.6 | 0.89 | evet |
| otto-e3b | 4 | 0.435 | 106.6 | 0.77 | evet |
| otto-e5r1 | 4 | 0.435 | 119.0 | 0.86 | evet |
| otto-e5r2 | 4 | 0.435 | 122.4 | 0.89 | evet |
| otto-e5r3 | 4 | 0.435 | 113.0 | 0.82 | evet |
| otto-rec | 0 | 0.348 | 0.9 | 0.01 | HAYIR (açık) |

Toplam (VM + Dataproc ücreti, disk ve depolama hariç): **8.96 $**
