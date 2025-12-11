# UAS Sistem Paralel dan Terdistribusi - Distributed Log Aggregator

Halo! 👋 Ini adalah repository untuk tugas UAS mata kuliah **Sistem Paralel dan Terdistribusi**. 

Di project ini, saya membuat sebuah sistem **Log Aggregator** sederhana yang dirancang untuk menangani pengiriman data log secara terdistribusi. Fokus utamanya adalah memastikan data yang masuk tetap konsisten, tidak ada duplikasi (idempotency), dan bisa menangani banyak request sekaligus (concurrency).

**Link Video Demo**: [ https://youtu.be/HNBiHD1pHrM ]

---

## 🤔 Apa yang project ini lakukan?

Secara sederhana, sistem ini menerima "event" atau log dari berbagai sumber (Publisher), lalu menyimpannya ke database. Tapi, ada tantangannya:
1.  **Mencegah Data Ganda**: Kalau ada event yang dikirim dua kali (misalnya karena koneksi error lalu retry), sistem ini pinter, dia bakal tau itu data yang sama dan cuma simpan satu aja. Ini namanya *Idempotency*.
2.  **Dockerized**: Semuanya udah dibungkus pake Docker, jadi gak perlu ribet install database manual di laptop. Tinggal satu perintah, jalan semua.
3.  **API Ready**: Ada API yang bisa dipake buat kirim data, cek data, dan liat statistik sistem.

---

## 🛠️ Arsitektur Singkat

Sistem ini terdiri dari beberapa bagian yang jalan bareng-bareng:

1.  **Publisher**: Ini ceritanya adalah aplikasi lain yang ngirim-ngirim log ke kita. Dia sengaja saya buat kadang-kadang ngirim data duplikat buat ngetes sistemnya kuat apa enggak.
2.  **Aggregator (FastAPI)**: Ini otak utamanya. Dia yang terima data, ngecek "eh ini data baru apa udah pernah ada?", terus simpen ke database.
3.  **Storage (PostgreSQL)**: Tempat nyimpen data log-nya biar aman dan permanen.
4.  **Broker (Redis)**: (Opsional) Buat antrian pesan kalau traffic lagi padat banget.

Gambaran kasarnya gini:
```
[ Publisher ] ---> (Kirim Data JSON) ---> [ Aggregator API ] ---> [ Cek & Simpan ke DB ]
```

---

## 🚀 Cara Menjalankan (Gampang Banget!)

Pastikan di laptop kamu sudah terinstall **Docker** dan **Docker Compose** ya.

1.  **Clone atau Download** repo ini.
2.  Buka terminal di folder project ini.
3.  Jalankan perintah sakti ini:

```powershell
docker compose up --build
```

Tunggu sebentar sampai semua download dan setup selesai. Kalau sudah muncul tulisan log jalan terus, berarti sudah berhasil! 🎉

### Cara Stop
Kalau mau udahan, tekan `Ctrl+C` di terminal, atau ketik:
```powershell
docker compose down
```

---

## 📡 Cara Pakai API-nya

Kalau sistem sudah jalan, kamu bisa buka browser dan akses alamat ini:

-   **Dokumentasi API (Swagger UI)**: [http://localhost:8080/docs](http://localhost:8080/docs)
    *   Di sini kamu bisa coba-coba kirim data langsung lewat browser.
-   **Cek Kesehatan Sistem**: [http://localhost:8080/health](http://localhost:8080/health)
-   **Lihat Statistik**: [http://localhost:8080/stats](http://localhost:8080/stats)

### Contoh kalau mau kirim data manual (pake Postman/Curl)

**Kirim Event:**
`POST http://localhost:8080/publish`
```json
{
  "topic": "user.login",
  "event_id": "unik-123",
  "timestamp": "2025-12-11T10:00:00Z",
  "source": "aplikasi-saya",
  "payload": {
    "pesan": "Halo dunia!"
  }
}
```
Kalau kamu kirim JSON yang sama persis dua kali, yang kedua bakal dianggap sukses tapi gak akan nambah data baru di database (karena duplikat).

---

## 🧪 Cara Testing

Saya juga udah siapin script buat ngetes apakah fitur anti-duplikatnya beneran jalan.

1.  Pastikan sistem utamanya (Docker) lagi jalan.
2.  Buka terminal baru, masuk ke folder `tests`.
3.  Install dulu library buat ngetesnya:
    ```powershell
    pip install -r requirements.txt
    ```
4.  Jalankan test-nya:
    ```powershell
    pytest test_aggregator.py -v
    ```

Nanti bakal kelihatan laporan test-nya, apakah sistem berhasil menolak data duplikat dan menangani request yang banyak sekaligus.

---

## 📂 Struktur Folder

Biar gak bingung nyari file-nya:

*   `aggregator/`: Kodingan utama backend (Python FastAPI).
*   `publisher/`: Script buat simulasi kirim-kirim data.
*   `tests/`: Script buat testing otomatis.
*   `docker-compose.yml`: Konfigurasi Docker buat ngegabungin semuanya.
*   `LAPORAN.md`: Penjelasan teori lengkap (Bab 1-13) buat laporan UAS.

---

## 📝 Catatan Tambahan

*   Data database aman tersimpan di volume Docker, jadi kalau container dimatiin, datanya gak ilang.
*   Kalau mau hapus bersih semua data, pake perintah `docker compose down -v`.

Sekian penjelasan singkatnya. Semoga project ini bisa memenuhi kriteria penilaian UAS. Terima kasih! 🙏
