# E2 / E2b (64 partition, AQE kapalı, tek matris: sayım + yazım + top-20)

Tüm değerler `progress/results/*.json` dosyalarından üretildi (`scripts/e2_table.py`). Hesap s = toplam − oturum açılışı (ana ölçü); speed-up hesap süresi üzerinden, 4 × e2-standard-2'ye göre. Ortalama ± örneklem std. Node tepe bellek = MemTotal − MemAvailable (geri alınabilir page cache hariç). Maliyet = gönderimden bitişe süre × cluster saatlik ücreti (VM + Dataproc; disk ve depolama hariç).

## E2 — makine tipi (master e2-standard-2 + 4 worker), %25

| Yapı | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Executor ısınma s | Speed-up | Executor (sayı × çekirdek, bellek) | Shuffle write GB | Disk spill GB | Executor tepe RSS GiB | Node tepe bellek GiB | Node tepe disk GiB | $/saat | Koşu maliyeti $ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 4 × e2-standard-2 (E1) | 3 | 324 ± 7 | 417 ± 74 | 186 ± 6 | 101 ± 2 | 52 ± 5 | 1.00× | 8 × 1, 2893m; 9 × 1, 2893m | 3.59 | 0.00 | 2.27 | 6.71 / 7.76 | 17.5 / 39.14 | 0.435 | 0.059 |
| 4 × e2-highmem-2 | 3 | 328 ± 15 | 413 ± 41 | 192 ± 7 | 99 ± 9 | 55 ± 1 | 0.99× | 8 × 1, 5959m; 9 × 1, 5959m | 3.59 | 0.00 | 2.38 | 6.21 / 15.62 | 17.5 / 39.14 | 0.529 | 0.074 |
| 4 × n2-standard-2 | 3 | 297 ± 14 | 365 ± 21 | 175 ± 6 | 86 ± 3 | 50 ± 7 | 1.09× | 8 × 1, 2893m | 3.59 | 0.00 | 2.21 | 5.93 / 7.76 | 17.3 / 39.14 | 0.555 | 0.067 |

## E2 — makine tipi (master e2-standard-2 + 4 worker), %100

| Yapı | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Executor ısınma s | Speed-up | Executor (sayı × çekirdek, bellek) | Shuffle write GB | Disk spill GB | Executor tepe RSS GiB | Node tepe bellek GiB | Node tepe disk GiB | $/saat | Koşu maliyeti $ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 4 × e2-standard-2 (E1) | 3 | 772 ± 5 | 839 ± 16 | 478 ± 13 | 250 ± 5 | 52 ± 6 | 1.00× | 8 × 1, 2893m; 9 × 1, 2893m | 13.40 | 0.43 | 2.98 | 7.33 / 7.76 | 21.2 / 39.14 | 0.435 | 0.110 |
| 4 × e2-highmem-2 | 3 | 773 ± 41 | 851 ± 30 | 465 ± 9 | 257 ± 23 | 59 ± 18 | 1.00× | 8 × 1, 5959m; 9 × 1, 5959m | 13.40 | 0.00 | 2.94 | 12.27 / 15.62 | 21.2 / 39.14 | 0.529 | 0.132 |
| 4 × n2-standard-2 | 3 | 689 ± 3 | 741 ± 5 | 419 ± 6 | 231 ± 7 | 45 ± 2 | 1.12× | 8 × 1, 2893m | 13.40 | 0.43 | 2.88 | 7.26 / 7.76 | 21.5 / 39.14 | 0.555 | 0.122 |

## E2b — dikey / yatay (8 worker vCPU), %25

| Yapı | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Executor ısınma s | Speed-up | Executor (sayı × çekirdek, bellek) | Shuffle write GB | Disk spill GB | Executor tepe RSS GiB | Node tepe bellek GiB | Node tepe disk GiB | $/saat | Koşu maliyeti $ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 4 × e2-standard-2 (E1) | 3 | 324 ± 7 | 417 ± 74 | 186 ± 6 | 101 ± 2 | 52 ± 5 | 1.00× | 8 × 1, 2893m; 9 × 1, 2893m | 3.59 | 0.00 | 2.27 | 6.71 / 7.76 | 17.5 / 39.14 | 0.435 | 0.059 |
| 2 × e2-standard-4 | 3 | 275 ± 12 | 379 ± 39 | 145 ± 4 | 93 ± 8 | 42 ± 1 | 1.18× | 4 × 2, 5959m; 5 × 2, 5959m | 3.59 | 0.00 | 3.90 | 14.04 / 15.62 | 18.9 / 39.14 | 0.435 | 0.055 |
| 1 × e2-standard-8 (tek node) | 3 | 146 ± 4 | 158 ± 7 | 81 ± 2 | 55 ± 2 | 1 ± 1 | 2.21× | 2 × 4, 12633m | 3.59 | 0.00 | 7.26 | 23.44 / 31.35 | 20.7 / 78.5 | 0.348 | 0.017 |

## E2b — dikey / yatay (8 worker vCPU), %100

| Yapı | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Executor ısınma s | Speed-up | Executor (sayı × çekirdek, bellek) | Shuffle write GB | Disk spill GB | Executor tepe RSS GiB | Node tepe bellek GiB | Node tepe disk GiB | $/saat | Koşu maliyeti $ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 4 × e2-standard-2 (E1) | 3 | 772 ± 5 | 839 ± 16 | 478 ± 13 | 250 ± 5 | 52 ± 6 | 1.00× | 8 × 1, 2893m; 9 × 1, 2893m | 13.40 | 0.43 | 2.98 | 7.33 / 7.76 | 21.2 / 39.14 | 0.435 | 0.110 |
| 2 × e2-standard-4 | 3 | 701 ± 15 | 792 ± 34 | 425 ± 11 | 238 ± 1 | 38 ± 3 | 1.10× | 4 × 2, 5959m; 5 × 2, 5959m | 13.40 | 0.21 | 5.28 | 14.25 / 15.62 | 25.9 / 39.14 | 0.435 | 0.103 |
| 1 × e2-standard-8 (tek node) | 3 | 406 ± 1 | 416 ± 1 | 246 ± 2 | 147 ± 3 | 0 ± 0 | 1.90× | 2 × 4, 12633m | 13.40 | 0.00 | 9.96 | 28.36 / 31.35 | 32.2 / 78.5 | 0.348 | 0.042 |

## Cluster'lar ve harcama

| Cluster | Worker | Tip | $/saat | Açık kalma (dk) | Maliyet $ | Silindi mi |
|---|---|---|---|---|---|---|
| otto-smoke | 2 | e2-standard-2 | 0.261 | 48.7 | 0.21 | evet |
| otto-w2 | 2 | e2-standard-2 | 0.261 | 91.3 | 0.40 | evet |
| otto-w3 | 3 | e2-standard-2 | 0.348 | 108.8 | 0.63 | evet |
| otto-w4 | 4 | e2-standard-2 | 0.435 | 82.3 | 0.60 | evet |
| otto-w5 | 5 | e2-standard-2 | 0.522 | 83.1 | 0.72 | evet |
| otto-hm4 | 4 | e2-highmem-2 | 0.529 | 81.4 | 0.72 | evet |
| otto-n2x4 | 4 | n2-standard-2 | 0.555 | 72.4 | 0.67 | evet |
| otto-e4x2 | 2 | e2-standard-4 | 0.435 | 76.4 | 0.55 | evet |
| otto-s8 | 0 | e2-standard-8 | 0.348 | 38.3 | 0.22 | evet |
| otto-e3a | 4 | e2-standard-2 | 0.435 | 122.6 | 0.89 | evet |
| otto-e3b | 4 | e2-standard-2 | 0.435 | 106.6 | 0.77 | evet |
| otto-e5r1 | 4 | e2-standard-2 | 0.435 | 119.0 | 0.86 | evet |
| otto-e5r2 | 4 | e2-standard-2 | 0.435 | 122.4 | 0.89 | evet |
| otto-e5r3 | 4 | e2-standard-2 | 0.435 | 113.0 | 0.82 | evet |
| otto-rec | 0 | e2-standard-8 | 0.348 | 0.9 | 0.01 | HAYIR (açık) |

Toplam (VM + Dataproc ücreti, disk ve depolama hariç): **8.96 $**
