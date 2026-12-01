# Multi OCPP

Multi OCPP è un proxy WebSocket per OCPP 1.6, scritto in Go, che collega una
wallbox a uno o più Central System (backend OCPP).

## Scopo

L'obiettivo è permettere alla stessa wallbox di comunicare con più sistemi
backend attraverso un unico endpoint locale. Per esempio, un'installazione può
inoltrare i messaggi della wallbox sia al sistema di gestione abituale sia a un
servizio aggiuntivo che deve ricevere gli stessi eventi. La wallbox si configura
una sola volta verso Multi OCPP; è il proxy a gestire le connessioni ai backend.

Multi OCPP agisce da ponte: inoltra i messaggi OCPP senza convertirne il
contenuto e gestisce gli identificativi necessari per associare le risposte alla
richiesta corretta. Le chiamate inviate dalla wallbox vengono inoltrate agli
upstream configurati; le chiamate avviate da un upstream vengono inviate alla
wallbox e la relativa risposta torna al backend che le ha originate.

Per ogni Charge Point connesso, il proxy apre e mantiene una connessione
WebSocket verso ciascun upstream configurato, usando il sottoprotocollo
`ocpp1.6`. In caso di disconnessione da un upstream, tenta di riconnettersi.
L'indirizzo e le credenziali (HTTP Basic Auth) dei backend si impostano in
`config.json`; il Charge Point ID può essere inserito nei loro URL e credenziali
tramite `{charge_point_id}`.

Le chiamate iniziate dai Central System verso la wallbox sono serializzate per
Charge Point: il proxy inoltra una sola richiesta alla volta e invia la
successiva quando riceve `CALLRESULT` o `CALLERROR`. Se la wallbox si
disconnette prima di rispondere, il proxy segnala l'errore al Central System e
sblocca la coda. Non è configurato un timeout per una wallbox connessa che non
risponde: in quel caso le chiamate successive restano in attesa, evitando di
inoltrare comandi mentre il risultato del precedente è sconosciuto.

Il progetto si occupa del trasporto e dell'instradamento dei messaggi: non è un
Central System, non interpreta le operazioni per applicare logiche di ricarica e
non sostituisce i backend OCPP.

## Avvio

1. Copia `config.example.json` in `config.json` e sostituisci gli URL.
2. Avvia:

   ```sh
   go run . -config config.json
   ```

3. Configura la wallbox affinché si colleghi a:

   ```text
   ws://host:8887/ocpp/{charge_point_id}
   ```

Gli URL degli upstream possono contenere `{charge_point_id}`. Se non lo contengono, il proxy aggiunge automaticamente `/{charge_point_id}` alla fine del path. L'identificativo può essere usato anche in username e password con il segnaposto `{charge_point_id}`.

Il livello di logging si configura con `log_level`: `debug`, `info`, `warn` o
`error`. Per diagnosticare il traffico OCPP usa temporaneamente `"log_level":
"debug"`; i log includono direzione, azione e ID dei messaggi, ma non il payload
né le credenziali.

Per un upstream `wss://` è possibile impostare `"tls_skip_verify": true` per
disabilitare la verifica del certificato TLS. Questa opzione è insicura e va
usata solo temporaneamente per test o per server con certificati non validi:
un intermediario potrebbe impersonare il server e intercettare anche le
credenziali Basic Auth. Il valore predefinito è `false`.

```json
{
  "url": "wss://central.example.com/ocpp",
  "username": "{charge_point_id}",
  "password": "password",
  "tls_skip_verify": true
}
```

## Docker

Compila un'immagine locale per la piattaforma corrente:

```sh
docker build -t multi-ocpp:local .
```

Avviala montando il file di configurazione:

```sh
docker run --rm -p 8887:8887 \
  -v "$(pwd)/config.json:/app/config/config.json:ro" \
  multi-ocpp:local
```

### Comandi Make

I target Make semplificano test, build e pubblicazione dell'immagine. I valori
predefiniti sono `IMAGE=ghcr.io/mardok23/multi-ocpp` e `VERSION=latest`.

Esegui i test e compila l'immagine Docker per l'architettura della macchina:

```sh
make test
make build
```

Per compilare esplicitamente per ARM64, anche da una macchina AMD64:

```sh
make build TARGET_PLATFORM=linux/arm64
```

`build` crea un'immagine locale con il tag `$(IMAGE):$(VERSION)`. Per cambiarli,
passa le variabili sulla riga di comando, ad esempio:

```sh
make build IMAGE=multi-ocpp VERSION=v1.0.0
```

Per avviare l'immagine locale (richiede `config.json` nella directory corrente):

```sh
make run
```

Per pubblicare un'immagine multi-arch su un registry, effettua prima
l'autenticazione (`docker login`) e poi esegui:

```sh
make push IMAGE=ghcr.io/utente/multi-ocpp VERSION=v1.0.0
```

Il target `push` esegue i test, prepara un builder Docker Buildx e pubblica le
piattaforme indicate da `PLATFORM` (predefinito: `linux/amd64,linux/arm64`).
Puoi modificarle, ad esempio:

```sh
make push PLATFORM=linux/arm64 IMAGE=ghcr.io/utente/multi-ocpp VERSION=v1.0.0
```

Per verificare le piattaforme pubblicate:

```sh
make manifest IMAGE=ghcr.io/utente/multi-ocpp VERSION=v1.0.0
```

Per rimuovere il builder Buildx creato da Make:

```sh
make clean
```

### Pubblicazione automatica su GHCR

Il workflow GitHub Actions `.github/workflows/publish-image.yml` esegue i test e
pubblica l'immagine multi-arch su `ghcr.io/mardok23/multi-ocpp` quando viene
inviato un tag di versione SemVer. Non serve configurare un Personal Access
Token: usa `GITHUB_TOKEN` con permesso di scrittura dei package.

Per rilasciare una versione:

```sh
git tag v1.0.0
git push origin v1.0.0
```

Il workflow pubblica i tag `1.0.0`, `1.0`, `1` e `latest`. Dopo il primo
rilascio, rendi pubblico il package nelle impostazioni di GitHub Packages se
vuoi consentire il pull senza autenticazione.
