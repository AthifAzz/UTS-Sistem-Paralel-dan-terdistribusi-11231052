# Laporan UTS: Pub-Sub Log Aggregator dengan Idempotent Consumer dan Deduplication

**Mata Kuliah:** Sistem Terdistribusi dan Parallel  
**Tema:** Pub-Sub Log Aggregator  
**Bahasa:** Indonesia (istilah teknis dalam Bahasa Inggris)

---

## Bagian Teori (40%)

### T1 (Bab 1): Karakteristik Sistem Terdistribusi dan Trade-off pada Pub-Sub Log Aggregator

Sistem terdistribusi adalah kumpulan komputer independen yang tampak kepada penggunanya sebagai satu sistem koheren (Tanenbaum & Van Steen, 2017). Terdapat empat karakteristik utama:

1. **Concurrency** — Komponen berjalan secara paralel. Pada log aggregator, publisher dan consumer dapat berjalan bersamaan tanpa saling memblokir.
2. **No global clock** — Tidak ada jam global yang disepakati. Dua event yang dikirim publisher bisa tiba out-of-order di consumer. Ini relevan untuk ordering timestamp pada aggregator.
3. **Independent failures** — Setiap node dapat gagal secara mandiri. Publisher bisa crash tanpa mematikan aggregator, dan sebaliknya.
4. **Transparency** — Distribusi disembunyikan dari pengguna (location, replication, failure transparency).

**Trade-off utama pada desain Pub-Sub log aggregator:**
- **Availability vs. Consistency (CAP Theorem):** Jika aggregator memprioritaskan availability, event bisa diterima meski dedup store sedang tidak konsisten. Desain ini memilih **availability + eventual consistency**: publisher selalu mendapat respons `200 OK`, dan deduplication diselesaikan secara async di consumer.
- **Throughput vs. Latency:** Menggunakan asyncio.Queue (in-memory) meningkatkan throughput, tetapi mengorbankan durabilitas jika crash sebelum consumer sempat membaca.
- **At-least-once vs. Exactly-once:** Exactly-once delivery sangat mahal secara komputasi dan tidak selalu diperlukan jika consumer sudah idempotent (Tanenbaum & Van Steen, 2017).

---

### T2 (Bab 2): Arsitektur Client-Server vs. Publish-Subscribe

**Client-Server** adalah model dua-tier di mana client meminta layanan secara eksplisit kepada server. Komunikasi bersifat *synchronous* dan *tightly coupled*: client harus tahu alamat server, dan server harus merespons setiap request.

**Publish-Subscribe (Pub-Sub)** adalah model berbasis event di mana publisher mengirim event ke *topic* tanpa mengetahui siapa yang akan menerima. Subscriber mendaftar ke topic yang relevan dan menerima event secara *asynchronous*. Komponen bersifat *loosely coupled* (Tanenbaum & Van Steen, 2017).

| Aspek | Client-Server | Pub-Sub |
|---|---|---|
| Coupling | Tightly coupled | Loosely coupled |
| Skalabilitas | Terbatas (bottleneck di server) | Tinggi (banyak subscriber) |
| Latensi | Rendah (langsung) | Lebih tinggi (melalui broker) |
| Fault tolerance | Rendah | Tinggi |

**Kapan memilih Pub-Sub untuk aggregator?**  
Pub-Sub tepat untuk log aggregator karena: (1) banyak sumber log (publisher) yang tidak perlu tahu siapa yang memproses; (2) consumer dapat ditambah tanpa mengubah publisher; (3) event dapat dibufer jika consumer lambat. Pada implementasi ini, `asyncio.Queue` bertindak sebagai broker in-process yang ringan.

---

### T3 (Bab 3): At-Least-Once vs. Exactly-Once Delivery Semantics

**At-least-once delivery** menjamin bahwa setiap pesan akan dikirim *minimal satu kali*, tetapi mungkin lebih (akibat retry setelah timeout atau crash). Publisher pada sistem ini mensimulasikan at-least-once dengan mengirim kembali event yang sama jika respons tidak diterima.

**Exactly-once delivery** menjamin setiap pesan diproses tepat satu kali. Ini memerlukan mekanisme yang kompleks seperti *distributed transactions* atau *idempotency tokens* dengan *two-phase commit*, yang sangat mahal secara komputasi (Tanenbaum & Van Steen, 2017).

**Mengapa idempotent consumer krusial pada at-least-once?**  
Karena at-least-once delivery dapat menghasilkan duplikat, satu-satunya cara mencapai efek "exactly-once" secara praktis adalah memastikan consumer bersifat *idempotent*: memproses pesan yang sama dua kali menghasilkan efek yang sama seperti memprosesnya satu kali. Pada implementasi ini:

```
Idempotency key = (topic, event_id)
```

Jika key sudah ada di DedupStore (SQLite), consumer langsung skip tanpa error. Ini memastikan at-least-once delivery di publisher tidak menyebabkan double-processing di consumer.

---

### T4 (Bab 4): Skema Penamaan untuk `topic` dan `event_id`

**Skema topic:** Menggunakan format hierarkis dot-separated yang umum di sistem messaging:

```
<domain>.<entity>.<action>
Contoh: user.login, order.created, payment.processed, error.log
```

Format ini memungkinkan wildcard subscription (`order.*`) dan mudah difilter. Panjang maksimum 128 karakter untuk menghindari overhead storage.

**Skema event_id:** Menggunakan UUID v4 (Universally Unique Identifier):

```
event_id = str(uuid.uuid4())
Contoh: "550e8400-e29b-41d4-a716-446655440000"
```

UUID v4 bersifat *collision-resistant* secara probabilistik (kemungkinan tabrakan: 1 dalam 2^122) tanpa memerlukan koordinasi terpusat (Tanenbaum & Van Steen, 2017). Ini penting karena publisher yang berbeda dapat menghasilkan event_id secara independen.

**Dampak terhadap dedup:**  
Primary key di SQLite adalah `(topic, event_id)`, bukan hanya `event_id`. Ini penting karena dua topic berbeda dapat secara sah memiliki event_id yang sama (dari publisher berbeda). Deduplication hanya berlaku dalam konteks topic yang sama.

---

### T5 (Bab 5): Ordering — Apakah Total Ordering Diperlukan?

**Total ordering** berarti semua node sepakat pada urutan global semua event. Ini memerlukan mekanisme seperti *Lamport clocks* atau *vector clocks* (Tanenbaum & Van Steen, 2017).

**Untuk aggregator ini, total ordering tidak diperlukan**, dengan alasan:

1. **Tujuan utama adalah deduplication**, bukan replay event dalam urutan tertentu.
2. **Consumer stateless per event** — setiap event diproses secara independen.
3. **Overhead tinggi** — total ordering memerlukan koordinasi antar node yang tidak ada di single-node setup ini.

**Pendekatan praktis yang diusulkan:**  
Menggunakan **event timestamp (ISO8601) + monotonic counter** sebagai pendekatan *partial ordering*:

```python
event_id = f"{timestamp_iso8601}_{uuid4()[:8]}"
```

Ini memberikan ordering yang cukup untuk debugging (kapan event terjadi) tanpa overhead global. **Batasannya:** clock skew antar publisher dapat menyebabkan timestamp tidak akurat — ini bukan masalah untuk dedup, tetapi menjadi masalah jika urutan pemrosesan harus dijamin (Tanenbaum & Van Steen, 2017).

---

### T6 (Bab 6): Failure Modes dan Strategi Mitigasi

**Failure modes yang relevan untuk log aggregator:**

| Failure Mode | Deskripsi | Mitigasi |
|---|---|---|
| Duplikasi event | Publisher retry menyebabkan event yang sama dikirim dua kali | Idempotent consumer + DedupStore |
| Out-of-order delivery | Network latency menyebabkan event tiba tidak urut | Partial ordering via timestamp |
| Consumer crash | Consumer crash sebelum mark_processed | Restart otomatis; event di queue hilang (tradeoff) |
| Dedup store korup | SQLite file rusak | WAL mode + backup periodik |
| Queue overflow | Publisher terlalu cepat, queue penuh | QueueFull → HTTP 503 ke publisher |

**Strategi mitigasi utama:**

1. **Retry dengan exponential backoff:** Publisher harus retry dengan interval meningkat jika mendapat `503`.
2. **Durable dedup store:** SQLite dengan WAL mode memastikan data tidak hilang saat crash. Volume Docker (`/app/data`) memastikan persistensi lintas restart container.
3. **Logging duplikasi:** Setiap duplikat yang terdeteksi di-log dengan level `WARNING` untuk observability (Tanenbaum & Van Steen, 2017).
4. **Pre-filter di `/publish`:** Cek dedup sebelum event masuk queue mengurangi beban consumer dan mencegah queue overflow oleh duplikat.

---

### T7 (Bab 7): Eventual Consistency pada Aggregator

**Eventual consistency** adalah model konsistensi di mana sistem menjamin bahwa jika tidak ada update baru, semua replika akan *akhirnya* konvergen ke nilai yang sama (Tanenbaum & Van Steen, 2017).

Pada aggregator ini, eventual consistency dicapai melalui:

1. **Idempotency:** Event yang sama dapat dikirim berkali-kali, tetapi hanya akan muncul sekali di `GET /events`. Ini memastikan konsistensi akhir di sisi consumer.
2. **Dedup sebagai reconciliation mechanism:** DedupStore bertindak sebagai *ground truth* — jika ada inkonsistensi sementara (event ada di queue tapi belum di store), sistem akan *eventually* mencapai konsistensi saat consumer memproses event.
3. **Atomic INSERT OR IGNORE:** Operasi `mark_processed` menggunakan `INSERT OR IGNORE` di SQLite, memastikan tidak ada race condition meski consumer dipanggil berulang.

**Analogi:** Seperti DNS propagation — update akan *eventually* tersebar ke semua nameserver, dan query yang datang sebelum propagasi selesai mungkin mendapat data lama, tetapi akhirnya semua node akan konsisten.

---

### T8 (Bab 1–7): Metrik Evaluasi Sistem

| Metrik | Definisi | Relevansi ke Desain |
|---|---|---|
| **Throughput** | Jumlah event diproses per detik | Dipengaruhi ukuran queue dan kecepatan consumer |
| **Latency** | Waktu dari POST /publish hingga event masuk store | asyncio mengurangi blocking I/O latency |
| **Duplicate rate** | `duplicate_dropped / received * 100%` | Mengukur efektivitas dedup; target < actual duplicate rate publisher |
| **Queue depth** | Jumlah event pending di queue | Indikator backpressure; jika tinggi → scale consumer |
| **Dedup store size** | Jumlah baris di SQLite | Tumbuh linear; perlu archiving untuk produksi |

**Kaitan ke keputusan desain:**
- **asyncio.Queue** dipilih atas threading queue karena menghindari GIL Python dan lebih efisien untuk I/O-bound workload (network + SQLite).
- **SQLite dengan WAL** dipilih atas in-memory store karena tahan restart tanpa overhead jaringan layanan eksternal.
- **Pre-filter di endpoint** mengurangi throughput queue yang diisi duplikat, menjaga latency consumer tetap rendah.

---

## Bagian Implementasi (60%)

### Ringkasan Sistem dan Arsitektur

```
┌─────────────────────────────────────────────────────────────────┐
│                        Docker Container                         │
│                                                                 │
│  ┌──────────┐   POST /publish   ┌─────────────────────────────┐ │
│  │          │ ─────────────────▶│       FastAPI App           │ │
│  │ Publisher│                   │                             │ │
│  │ (client) │◀───────────────── │  ┌──────────────────────┐  │ │
│  └──────────┘    200 OK /       │  │   asyncio.Queue      │  │ │
│                  503 full       │  │  (in-memory buffer)  │  │ │
│                                 │  └──────────┬───────────┘  │ │
│                                 │             │               │ │
│                                 │  ┌──────────▼───────────┐  │ │
│                                 │  │  Idempotent Consumer │  │ │
│                                 │  │  (asyncio Task)      │  │ │
│                                 │  └──────────┬───────────┘  │ │
│                                 │             │               │ │
│                                 │  ┌──────────▼───────────┐  │ │
│                                 │  │    DedupStore        │  │ │
│                                 │  │    (SQLite WAL)      │  │ │
│                                 │  │  /app/data/dedup.db  │  │ │
│                                 │  └──────────────────────┘  │ │
│                                 └─────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

**Flow utama:**
1. Publisher mengirim `POST /publish` dengan batch event.
2. FastAPI melakukan validasi skema (Pydantic) dan pre-filter dedup.
3. Event yang lolos masuk ke `asyncio.Queue`.
4. Consumer async membaca queue, cek DedupStore, proses jika baru.
5. `GET /stats` dan `GET /events` memberikan observability.

### Keputusan Desain

1. **Idempotency:** Menggunakan `INSERT OR IGNORE` di SQLite agar atomic — tidak mungkin dua eksekusi concurrent sama-sama berhasil insert key yang sama.
2. **Dedup store:** SQLite dipilih karena lokal, embedded, tahan restart, dan tidak memerlukan layanan eksternal. WAL mode meningkatkan concurrency read/write.
3. **Ordering:** Total ordering tidak diimplementasikan (lihat T5). Timestamp di event bersifat informatif, bukan ordering constraint.
4. **Retry simulation:** Publisher mengirim ~20% duplikat untuk mensimulasikan at-least-once delivery. Semua duplikat berhasil dideteksi dan di-drop.

---

## Cara Build dan Run

### Menggunakan Docker (Wajib)

```bash
# Build image
docker build -t uts-aggregator .

# Run container
docker run -p 8080:8080 -v uts-data:/app/data uts-aggregator

# Test endpoint
curl http://localhost:8080/health
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"events":[{"topic":"test","event_id":"e1","timestamp":"2024-01-01T00:00:00Z","source":"demo","payload":{}}]}'
curl http://localhost:8080/stats
```

### Menggunakan Docker Compose (Bonus)

```bash
docker compose up --build
```

### Menjalankan Unit Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```

---

## Referensi

Tanenbaum, A. S., & Van Steen, M. (2017). *Distributed systems: Principles and paradigms* (3rd ed.). Pearson.
