# Tazelik deneyi: durum

## Tamamlandı
- N1: kayan çift kuralının Polars referansı `sliding.py` (`sliding_pairs`, `pair_counts`). `test_sliding.py` içindeki 13 birim testi geçiyor (aynı `ts`, 31. ve 32. event sınırı, tam 86400 s, aid tekrarı, saf Python referansıyla rastgele karşılaştırma).
- Batch sağlaması (`check_batch.py`, çıktı `n1_batch_check_20pct.json`): oturumların %20'sinde, 30 veya daha az event'li oturumlarda kayan kural ve batch kuralı birebir aynı sayımları veriyor (local-train 1,860,923 oturum, 95,085,434 çift; test haftası 340,077 oturum, 16,823,542 çift; uyuşmayan anahtar 0). Tüm oturumlarda kayan kural local-train'de 626,795,140, batch 224,480,678 ham çift üretiyor.

## Şu an
- N2: `c1_recs.py` ile 0.504 değerinin yeniden üretilmesi ve kayan kurallı statik matrisin Recall@20 ölçümü.

## Sırada
- N3-N4: sızıntı kontrollü snapshot'lar; günlük, saatlik ve 15 dakikalık varyantlar.
- N5: gün gün Recall@20 ve güncelleme gecikmesi.
