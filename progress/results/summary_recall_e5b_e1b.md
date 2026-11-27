# 27 Kasım gecesi — Recall@20, E5b, E1b

Bütün sayılar koşu JSON'larından.

## Recall@20 (resmi evaluator, 1,783,737 test oturumu)

Matrisler yalnızca local-train %100'den (163,441,169 olay, 10,584,517 oturum; 339,237,016 farklı / 1,121,484,736 ham çift), 1 x e2-standard-8 tek node'da kuruldu. Öneri mantığı `freshness/recs.py` (c1_recs ile aynı).
Değerlendirme cluster'da yapılamadı: cluster'ın internet çıkışı yok, `pip install polars` "Network is unreachable" ile bitti. Cluster'ın yazdığı top-20 dosyaları indirildi (satır / ürün / toplam parmak izleri cluster ile aynı) ve aynı kodla laptopta değerlendirildi.

| Matris | Train | clicks | carts | orders | ağırlıklı |
|---|---|---|---|---|---|
| popülerlik (proposal) | — | 0.00827 | 0.00648 | 0.00496 | 0.00575 |
| yalnız geçmiş + popülerlik dolgusu (komşu yok) | — | 0.32390 | 0.30177 | 0.52800 | 0.43972 |
| sayım, batch kuralı (proposal) | %20 | 0.47144 | 0.37543 | 0.57338 | 0.5038 |
| sayım, batch kuralı | %100 | 0.50212 | 0.39102 | 0.58335 | 0.51753 |
| zaman ağırlıklı (general) | %100 | 0.50175 | 0.39061 | 0.58317 | 0.51726 |
| click/cart/order ağırlıklı (1/6/3) | %100 | 0.49158 | 0.39363 | 0.58588 | 0.51878 |
| buy2buy | %100 | 0.40306 | 0.36688 | 0.57199 | 0.49356 |
| kayan kural, statik (Nurettin, `full_static_100pct.json`) | %100 | 0.50034 | 0.39004 | 0.58270 | 0.51667 |

## E5b — caching, 4 x e2-highmem-2 (üç matris, %100, 64 partition, AQE kapalı, 3 tekrar)

| Worker | Cache | Hesap (s) | Shuffle GB | Spill GB | Kayıp executor | Worker RAM tepe GiB | $/koşu | Executor |
|---|---|---|---|---|---|---|---|---|
| e2-standard-2 (E5) | yok | 3025 ± 177 | 72.18 | 11.01 | 1 / 3 / 1 | 7.71 / 7.76 | 0.380 | 2893m |
| e2-standard-2 (E5) | bellek | 1728 ± 102 | 26.09 | 9.26 | 4 / 7 / 5 | 7.69 / 7.76 | 0.225 | 2893m |
| e2-standard-2 (E5) | parquet | 1454 ± 57 | 26.09 | 9.26 | 1 / 0 / 0 | 7.54 / 7.76 | 0.190 | 2893m |
| e2-highmem-2 (E5b) | bellek | 1616 ± 15 | 26.44 | 0.00 | 0 / 0 / 0 | 13.91 / 15.62 | 0.257 | 5959m |
| e2-highmem-2 (E5b) | parquet | 1542 ± 41 | 26.44 | 0.00 | 0 / 0 / 0 | 13.45 / 15.62 | 0.252 | 5959m |

Cache'lenen verinin bellekteki tepe boyutu: E5 7.75 GB (+0.46 GB diskte), E5b 5.91 GB (diskte 0). Altı E5b koşusunda matris ve top-20 parmak izleri E1/E5 ile aynı.

## E1b — worker başına tek executor (4 x e2-standard-2, %100, 64 partition, AQE kapalı, 3 tekrar)

| Ayar | Executor | Hesap (s) | Toplam (s) | Isınma (s) | Spill GB | Worker RAM tepe GiB | Executor RSS tepe GiB | $/koşu |
|---|---|---|---|---|---|---|---|---|
| E1 (varsayılan) | 8 x 1 core, 2893m | 772 ± 5 | 839 ± 16 | 52 ± 6 | 0.43 | 7.33 / 7.76 | 2.98 | 0.110 |
| E1b | 4 x 2 core, 5900m | 695 ± 9 | 765 ± 41 | 36 ± 3 | 0.21 | 7.20 / 7.76 | 5.46 | 0.100 |

772 / 695 = 1.11x. 5900m: YARN container üst sınırı 6554 MB; %10 overhead ile 6490 MB.

## Executor ölümleri (`results/executor_death_causes.json`, log'lar `results/yarn_logs/` ve bucket `yarnlogs/`)

| Cluster | Kayıp | oom-killer kaydı | 10 s içinde eşleşen | YARN bellek sınırı öldürmesi |
|---|---|---|---|---|
| otto-e3a (16 partition) | 6 | 4 | 4 | 0 |
| otto-e3b | 0 | 0 | 0 | 0 |
| otto-e5r1 | 6 | 5 | 5 | 0 |
| otto-e5r2 | 10 | 8 | 8 | 0 |
| otto-e5r3 | 6 | 5 | 5 | 0 |
| otto-e5b | 0 | 0 | 0 | 0 |
| otto-e1b | 0 | 0 | 0 | 0 |

oom-killer mesajı: "A process is killed due to memory pressure: ... java -server -Xmx2893m ...". Eşleşmeyen 6 kayıpta (çıkış kodu 143) en yakın oom-killer kaydı 68–4314 s uzakta; NodeManager log'unda yalnızca "Exit code from container ... is : 143" var, neden yazmıyor. E5b'de 3 koşuda birer executor "Executor killed by driver." ile kaldırıldı (kayıp sayılmadı).
