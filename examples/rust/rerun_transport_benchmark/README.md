# Rerun × iceoryx2: Transportbenchmark (gRPC / RRD / Protobuf)

Dieses kleine Rust-Programm vergleicht **drei echte LogSink-Pfade** der Rerun-Codebasis. Die `LogMsg::ArrowMsg`-Nachrichten werden **vor** Beginn der Messung mit `RecordingStream::log()` erzeugt und in einem `CallbackSink` abgefangen. Jede Nachricht besitzt einen einmaligen `ChunkId`.

## Was wird gemessen?

```
Vorbereitete Arrow-LogMsg
     │
     ▼
Start-Zeitstempel (Instant, im Benchmarkprozess)
     │
     ▼
LogSink::send()
     │
     ├─ gRPC: GrpcSink -> MessageProxy -> re_grpc_client::stream
     │
     └─ iceoryx2: Iceoryx2Sink -> Subscriber -> Decoder
     │
     ▼
re_log_channel::LogReceiver::recv_timeout()
     │
     ▼
End-Zeitstempel (selber Benchmarkprozess)
```

* **E2E-Latenz p50/p95/p99 in µs:** Vor `LogSink::send()` bis **nach Deserialisierung** und Eintritt in den Empfangskanal. Gleiches `Instant`-Zeitmaß im selben Prozess; kein Uhrzeit-Abgleich zwischen Prozessen nötig.
* **Durchsatz:** Eindeutige, tatsächlich empfangene `ChunkId`s pro Sekunde. Zeitfenster: erster `send()`-Aufruf bis zur zuletzt empfangenen Nachricht.
* **Datenmenge:** `points × 3 × 4` Byte pro Nachricht als **nominaler** Float32-Nutzdatenanteil, nicht als komprimierte Paketgröße. Die ausgegebene MiB/s-Zahl ist daher *kein Wire-Throughput*.
* **`LogSink::send()`-Zeit:** Zusätzlich angezeigt, aber bei gRPC durch den asynchronen Hintergrund-Stream **nicht** mit End-to-End-Latenz verwechseln.

**Wichtig:** Wenn nicht alle `ChunkId`s ankommen oder doppelte IDs beobachtet werden, schlägt der Lauf fehl. Solche Durchsätze dürfen nicht als valide Ergebnisse gewertet werden.

## Einrichtung

1. Das Verzeichnis `rerun_transport_benchmark` nach **`examples/rust/transport_benchmark`** in deiner Rerun-Arbeitskopie kopieren. Die Rerun-Workspace-Konfiguration bindet `examples/rust/*` automatisch ein.
2. Für den gRPC-Modus einen lokalen Proxy starten (eigenes Terminal):

   ```bash
   pixi run rerun --serve-grpc
   ```

   Wenn deine Version kein `--serve-grpc` unterstützt, starte den Rerun Viewer selbst mit `pixi run rerun`; er bietet standardmäßig den Message-Proxy auf Port 9876 an. Andere gRPC-Clients und Viewer, die ebenfalls an Port 9876 binden, vorher schließen.

3. Nur im gRPC-Branch **ohne Iceoryx2Sink**:

   ```bash
   cargo run --release -p rerun-transport-bench -- grpc --count 1000 --points 256 --csv /tmp/rerun_bench.csv
   ```

4. Im Branch **mit Iceoryx2Sink und RRD**:

   ```bash
   cargo run --release -p rerun-transport-bench --features iceoryx -- rrd --count 1000 --points 256 --csv /tmp/rerun_bench.csv
   ```

5. Im Branch **mit Iceoryx2Sink und direktem Protobuf**:

   ```bash
   cargo run --release -p rerun-transport-bench --features iceoryx -- protobuf --count 1000 --points 256 --csv /tmp/rerun_bench.csv
   ```

Für den RRD/Protobuf-Modus braucht **kein Viewer** zu laufen. Die Receiver-Logik im Benchmark übernimmt dieselbe RRD- bzw. Protobuf-Dekodierung wie dein Viewer, nutzt jedoch einen eigenen Subscriber. **Achtung:** Der iceoryx2-Service heißt wie in deinem Sink fest `rerun/iceoryx`. Stelle sicher, dass keine weitere Anwendung gleichzeitig Nachrichten dorthin sendet. Wenn auf dem gRPC-Zweig die optionale `iceoryx2`-Crate nicht in Cargo.lock steht, kann Cargo sie bei der Auflösung neu aufnehmen; dies verändert ggf. die Lock-Datei, selbst wenn der `iceoryx`-Feature nicht aktiv ist.

## Messpläne

Beginne mit einem **Latenzlauf** mit Abstand zwischen den Nachrichten, um Queue-Stau und Paketverluste zu vermeiden:

```bash
# MODE / Features entsprechend der oben beschriebenen Variante auswählen
cargo run --release -p rerun-transport-bench --features iceoryx -- rrd --count 500 --points 256 --interval-us 1000 --csv /tmp/latency.csv
```

Danach den **Durchsatzlauf** ohne künstliche Sendepause:

```bash
cargo run --release -p rerun-transport-bench --features iceoryx -- rrd --count 5000 --points 256 --interval-us 0 --csv /tmp/throughput.csv
```

Wenn der Durchsatzlauf wegen Verlusten fehlschlägt, **nicht** als gültiges Ergebnis interpretieren. Die Subscriber-Queue ist auf 128 konfiguriert, und iceoryx2 verhält sich bei Überlast nicht notwendigerweise wie der gRPC-Sendepfad mit Backpressure. Starte zuerst mit kleinerem `--count` bzw. niedrigeren Sende-Raten (`--interval-us`) und protokolliere das Überlastverhalten gesondert.

Wiederhole jeden Lauf z. B. **10-mal**, immer `--release`, mit denselben Parametern und möglichst ruhigem Rechner. Führe die drei Varianten abwechselnd durch, damit Wärmeentwicklung und wechselnde Systemlast weniger verzerren.

## Warum wird die Testdaten-Erzeugung ausgeklammert?

Alle drei Varianten erhalten fertige Arrow-`LogMsg`s. Damit messen wir die Transport- und Codec-Kosten statt die Konstruktion von Archetypen, den SDK-Batcher oder die Viewer-GPU. Diese Teile wären Gegenstand **separater** End-to-End-Messungen von `rec.log()` bis zur Darstellung im Viewer.

Der gRPC-Pfad führt über einen lokalen Proxy-Prozess, die iceoryx2-Pfade direkt über Shared Memory. Dieser Unterschied ist **Teil der realen Architektur**, aber keine isolierte Aussage „gRPC vs. iceoryx2-Protokoll“. Außerdem nutzt das Benchmarkprogramm bei iceoryx2 einen Nachbau der produktiven Empfangsschleife statt `LogDataSource::stream_with_options()` selbst. Ergebnisse sollten deshalb als **Transport-plus-Codec-Benchmark** und nicht als vollständiger Viewer-Benchmark beschrieben werden.

## Wichtige Hinweise

- **Ungetestete Vorlage:** Die API-Verwendung ist gegen den veröffentlichten Branch `ekxide/rerun/feature/iceoryx2` geprüft, aber hier nicht kompiliert oder ausgeführt. Die lokale Version, insbesondere auf dem Protobuf-Branch, kann abweichen.
- **Keine heimlichen Tests:** Das Benchmarkprogramm führt nur Messungen aus, wenn du es explizit startest. Allgemeine Unit-/Integrations-/WASM-Tests sind davon unabhängig und bleiben zurückgestellt.
- **Größenvergleich:** `--points 256` beschreibt die Anzahl von 3D-Punkten pro Arrow-Nachricht, nicht die tatsächliche Größe der serialisierten Daten.
- **Zeitmessung:** Sender und Empfänger laufen im selben Benchmarkprozess. Beim gRPC-Weg ist der Proxy trotzdem ein eigener Prozess; die Zeiten werden aber ausschließlich vor dem Sender und nach dem Empfänger im Benchmarkprozess erfasst.
- **Nicht direkt in die PR übernehmen:** Das Benchmarkverzeichnis kann lokal/uncommitted bleiben oder später in einen separaten Benchmark-Branch übernommen werden.
