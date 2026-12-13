-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.
CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru, b.tarih, b.saat, b.ort_arac,
       g.ort_arac AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON b.kopru = g.kopru
 AND b.saat = g.saat
 AND g.tarih = date_sub(b.tarih, 7);

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.
SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: Spark BroadcastHashJoin (broadcast join) seçti. Planda BroadcastHashJoin [kopru, saat, date_sub(tarih, 7)], [kopru, saat, tarih], Inner, BuildRight satırında ve onun altındaki BroadcastExchange satırında gördüm.
-- Nedeni tablonun boyutu: join iki tarafta da lake.gold.kopru_saatlik tablosunu okuyor ve .files tablosuna göre bu tablo tek dosya, toplam 208,2 KB. Bu boyut broadcast eşiğinin (spark.sql.autoBroadcastJoinThreshold, varsayılan 10 MB) çok altında. Bu yüzden sağ taraftaki kopya her göreve gönderildi, 40.083 satırlık tablo shuffle edilip sıralanmadı.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: lake.gold.kopru_haftalik 1 dosyadan oluşuyor, ortalama dosya boyutu 262,3 KB (37.226 satır).
-- Partition eklemezdim. Tablo tek bir küçük dosyaya rahatça sığıyor, partition ise her parçada yüzlerce MB veri olduğunda kazandırır. Oturumdaki Uygulama 4 sonucunda gold tablosuna günlük partition eklemek 343 küçük dosya (ortalama 3,0 KB) üretmiş ve bütün yılı kapsayan sorguyu 0,5 saniyeden 1,8 saniyeye yavaşlatmıştı. Compaction partition sınırını aşamadığı için yanlış partition sonradan da kurtarılamaz.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: Yavuz Sultan Selim Köprüsü. Adım 2 sonucunda gece 03.00 için ort_oynama değeri en yüksek olan köprü bu (13,1 araç). Sırasıyla Haliç 7,2, 15 Temmuz Şehitler 6,0, Fatih Sultan Mehmet 5,5 ve Galata 4,5 geliyor.
-- Yavuz Sultan Selim Köprüsünün gece trafiği haftadan haftaya Galata Köprüsünün yaklaşık 3 katı oynadığı için geçen haftanın gece trafiğine en az orada güvenilebilir.