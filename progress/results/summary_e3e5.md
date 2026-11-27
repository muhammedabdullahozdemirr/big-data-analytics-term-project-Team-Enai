# E3 — partition sayısı ve AQE (master e2-standard-2 + 4 × e2-standard-2, %100, tek matris)

Tüm değerler `progress/results/*.json` dosyalarından (`scripts/e3e5_table.py`). Hesap s = toplam − oturum açılışı; ortalama ± örneklem std. Task sayısı = tüm stage'lerdeki task toplamı. Partition başına shuffle = en çok shuffle okuyan stage'in okuduğu bayt / o stage'in task sayısı. En yavaş/medyan = en çok task süresi harcayan stage'de. 64 partition satırı E1'den. Kaybedilen executor = YARN'ın container'ını öldürdüğü executor sayısı (çıkış kodu 143/137); Isınma = oturum bitişinden, aynı anda çalışan executor sayısının koşudaki en yüksek değere ilk ulaştığı ana kadar.

| Ayar | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Isınma s | Kaybedilen executor (tekrar başına) | Task sayısı | Reducer task | Partition başına shuffle MB | En yavaş / medyan task | Shuffle write GB | Bellek spill GB | Disk spill GB | Executor tepe RSS GiB | Worker tepe bellek GiB | Worker tepe disk GiB | Koşu maliyeti $ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 16, AQE kapalı | 3 | 1174 ± 95 | 1243 ± 72 | 932 ± 95 | 191 ± 14 | 57 ± 6 | 1 / 0 / 5 | 126 | 16 | 379.3 | 1.20 | 10.54 | 132.1 | 18.12 | 3.17 | 7.6 / 7.76 | 20.8 / 39.14 | 0.158 |
| 64, AQE kapalı (E1) | 3 | 772 ± 5 | 839 ± 16 | 478 ± 13 | 250 ± 5 | 52 ± 6 | 0 / 0 / 0 | 346 | 64 | 128.7 | 1.50 | 13.40 | 17.2 | 0.43 | 2.98 | 7.3 / 7.76 | 21.2 / 39.14 | 0.110 |
| 200, AQE kapalı | 3 | 812 ± 24 | 859 ± 25 | 483 ± 16 | 283 ± 6 | 47 ± 0 | 0 / 0 / 0 | 894 | 200 | 44.7 | 2.30 | 14.17 | 0.0 | 0.00 | 2.89 | 7.1 / 7.76 | 21.3 / 39.14 | 0.110 |
| 512, AQE kapalı | 3 | 901 ± 24 | 968 ± 26 | 554 ± 16 | 299 ± 9 | 55 ± 10 | 0 / 0 / 0 | 2170 | 512 | 18.1 | 3.97 | 14.74 | 15.5 | 2.39 | 2.90 | 7.3 / 7.76 | 21.5 / 39.14 | 0.124 |
| 200 başlangıç, AQE açık | 3 | 783 ± 23 | 836 ± 27 | 469 ± 5 | 268 ± 6 | 51 ± 14 | 0 / 0 / 0 | 454 | 200 | 43.7 | 1.81 | 13.98 | 0.0 | 0.00 | 2.90 | 7.2 / 7.76 | 21.1 / 39.14 | 0.106 |

# E5 — caching (aynı cluster yapısı, %100, üç matris + sayım top-20, 64 partition, AQE kapalı)

Cache yok: matris her eylemde yeniden hesaplanır. Bellek: `persist(MEMORY_AND_DISK)`. Parquet: matris HDFS'e yazılıp geri okunur. Cache tepe bellek/disk ve bellekten atılan blok sayısı event log'daki blok güncellemelerinden.

| Cache | Tekrar | Hesap s | Toplam s | Matris (+parmak izi) s | Top-20 toplam s (4 matris) | Isınma s | Kaybedilen executor (tekrar başına) | Shuffle write GB | Bellek spill GB | Disk spill GB | Cache tepe bellek GB | Cache tepe disk GB | Diskte blok (tepe) / toplam | Bellekten atılan blok | Executor tepe RSS GiB | Worker tepe bellek GiB | Worker tepe disk GiB | Koşu maliyeti $ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| yok | 3 | 3025 ± 177 | 3090 ± 143 | 677 ± 39 | 2297 ± 144 | 46 ± 1 | 1 / 3 / 1 | 72.18 | 161.6 | 11.01 | – | – | – | – | 3.24 | 7.7 / 7.76 | 27.1 / 39.14 | 0.380 |
| bellek | 3 | 1728 ± 102 | 1794 ± 125 | 829 ± 32 | 842 ± 67 | 47 ± 6 | 4 / 7 / 5 | 26.09 | 92.9 | 9.26 | 7.75 | 0.46 | 7 / 110 | 0.00 | 3.34 | 7.7 / 7.76 | 21.4 / 39.14 | 0.225 |
| parquet | 3 | 1454 ± 57 | 1517 ± 66 | 786 ± 35 | 614 ± 18 | 49 ± 4 | 1 / 0 / 0 | 26.09 | 92.9 | 9.26 | – | – | – | – | 3.21 | 7.5 / 7.76 | 23.7 / 39.14 | 0.190 |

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
| otto-rec | 0 | e2-standard-8 | 0.348 | 30.2 | 0.18 | evet |
| otto-e5b | 4 | e2-highmem-2 | 0.529 | 186.2 | 1.64 | evet |
| otto-e1b | 4 | e2-standard-2 | 0.435 | 49.9 | 0.36 | evet |

Toplam (VM + Dataproc ücreti, disk ve depolama hariç): **11.13 $**
