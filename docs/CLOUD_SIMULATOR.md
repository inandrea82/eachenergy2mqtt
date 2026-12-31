# Simulatore locale della telemetria

Dal repository sul server di sviluppo, con Python 3.12 e il fuso Europe/Rome disponibile, scegliere una delle quattro modalità seguenti. Il ricevitore è separato dal servizio e viene montato dal repository. Il trasmettitore è facoltativo e lascia invariati proxy, polling e topic MQTT.

## Invio dal container eachenergy2mqtt

Sul server di sviluppo con rete host, il file aggiuntivo `compose.simulator.yaml` abilita `LOCAL_SIMULATOR_ENABLED=true` e avvia il ricevitore in un container separato. Per mantenere questa modalità usare entrambi i file quando si ricreano i servizi. Con il solo file principale l'invio è disattivato per impostazione predefinita. La procedura presuppone che l'immagine locale sia già stata costruita.

```sh
docker compose -f docker-compose.yml -f compose.simulator.yaml up -d --no-build cloud-simulator
docker compose -f docker-compose.yml -f compose.simulator.yaml up -d --no-build eachenergy2mqtt
docker compose -f docker-compose.yml -f compose.simulator.yaml logs --tail 5 -f cloud-simulator
```

Il trasmettitore usa per impostazione predefinita `tcp://127.0.0.1:19050`. Copia dalla memoria del poller i 19 campi di status, pv, ac, grid e load, con i rispettivi orari. Non invia credenziali, seriali o richieste aggiuntive all'inverter. Il messaggio locale è una riga di JSON preceduta da `EE1`. Il ricevitore la identifica nei log con `source=native`. Per misurare la cadenza confrontare i campi `received_at`. Il campo `interval_s` riguarda invece gli istanti delle misure più vecchie dei due campioni.

La prima trasmissione parte quando tutti i gruppi sono nativi e completi, con età massima di 60 secondi. Se mancano letture valide si ricontrolla entro cinque secondi. Il periodo configurato decorre dall’inizio del tentativo. Si salta la trasmissione se la misura più vecchia dei cinque gruppi non è avanzata dall’ultimo invio confermato. Timeout di cinque secondi, nessuna coda di vecchie letture. Solo la ricevuta locale `accepted` viene registrata come successo. Il log del simulatore include le misure e ruota a 2 MB per file, massimo tre file.

### Parametri e separazione su due host

I parametri si leggono all'avvio. Dopo una modifica al file `.env` ricreare i servizi interessati con `docker compose up -d` e i file Compose appropriati. Un semplice restart non aggiorna le variabili Docker. I due indirizzi si configurano separatamente per evitare che una modifica della destinazione apra in automatico il ricevitore sulla LAN.

| Variabile | Ruolo | Predefinito |
|---|---|---|
| LOCAL_SIMULATOR_ENABLED | Abilita il mittente nel Compose principale. Il file aggiuntivo lo forza a true | false |
| SIMULATOR_URL | Destinazione del mittente | tcp://127.0.0.1:19050 |
| SIMULATOR_INTERVAL_SECONDS | Periodo intero da 1 a 86400 secondi. Impostarlo uguale sui due host per il calcolo della freschezza | 300 |
| SIMULATOR_LISTEN_URL | Indirizzo locale di ascolto sul ricevitore | tcp://127.0.0.1:19050 |
| SIMULATOR_ALLOWED_CLIENT | Unico IPv4 sorgente ammesso sul ricevitore | 127.0.0.1 |

### TLS con autenticazione del server

Il protocollo EE1 accetta `tcp://` in chiaro e `tls://` con TLS 1.2 o successivo, senza HTTP. Per TLS il mittente verifica la catena rispetto alla CA di laboratorio e confronta l'IP con il certificato. Il ricevitore non richiede un certificato client. Il filtro IP non autentica il mittente. Tenere il ricevitore in loopback o in una LAN fidata. Sono ammessi solo IP letterali di loopback o privati RFC 1918 con porta esplicita. Le fixture binarie sono ammesse solo dal client 127.0.0.1.

Generazione iniziale sul server del simulatore, da root con OpenSSL e Python 3.12. La procedura include sempre 127.0.0.1. Aggiungere solo gli altri IP del **server** effettivamente necessari.

```sh
PYTHONPATH=src python3 -B -m tools.simulator_certs --ip 192.168.1.50
openssl x509 -in .simulator-tls/server.crt -noout -dates -ext subjectAltName
```

La directory `.simulator-tls` è esclusa da Git. Vengono prodotti `ca.crt`, `server.crt` e `server.key`. La chiave della CA è temporanea e viene eliminata terminata l'emissione. Non vengono sovrascritti file esistenti. Il certificato del server dura 365 giorni. Per il rinnovo, prima della scadenza, generare un set nuovo con `--out` in una cartella privata fuori dal repository, sostituire la directory del laboratorio conservando il set precedente per il rollback e ricreare entrambi i container con la nuova CA. Non aggiungere la CA al sistema operativo.

Per attivare TLS sullo stesso host lasciare assenti le due URL nel file `.env` o impostarle entrambe a `tls://127.0.0.1:19443`. Il terzo file Compose imposta questi valori di default e monta i certificati in sola lettura. Usare tutti e tre i file per le successive ricreazioni in modalità TLS.

```sh
docker compose -f docker-compose.yml -f compose.simulator.yaml -f compose.simulator-tls.yaml up -d --no-build cloud-simulator
docker compose -f docker-compose.yml -f compose.simulator.yaml -f compose.simulator-tls.yaml up -d --no-build eachenergy2mqtt
docker compose -f docker-compose.yml -f compose.simulator.yaml -f compose.simulator-tls.yaml logs --tail 5 cloud-simulator
```

Il mittente riceve solo `SIMULATOR_CA_FILE`. Il simulatore riceve `SIMULATOR_CERT_FILE` e `SIMULATOR_KEY_FILE`. Un errore TLS non provoca una riconnessione in chiaro. Una URL non valida, un intervallo errato o una CA mancante disabilitano l'invio senza fermare il polling. Per tornare a TCP ripristinare URL tcp:// coerenti o rimuoverle da `.env` e ricreare i due servizi con i soli file principale e simulatore. Per il collaudo isolato, `sh tools/test_simulator_tls.sh` genera due CA temporanee e avvia la suite Docker senza rete esterna.

### Trasferimento futuro del mittente

Sul .10 copiare solo il certificato pubblico ca.crt e montarlo in sola lettura nel container mittente al percorso indicato qui sotto. Non trasferire server.key. Avviare il solo mittente.

```dotenv
LOCAL_SIMULATOR_ENABLED=true
SIMULATOR_URL=tls://192.168.1.50:19443
SIMULATOR_CA_FILE=/run/secrets/simulator-ca.crt
SIMULATOR_INTERVAL_SECONDS=300
```

Sul .50 avviare il solo servizio `cloud-simulator` con i tre file Compose per TLS.

```dotenv
SIMULATOR_LISTEN_URL=tls://192.168.1.50:19443
SIMULATOR_ALLOWED_CLIENT=192.168.1.10
SIMULATOR_INTERVAL_SECONDS=300
```

Prima del trasferimento adeguare separatamente il binding del proxy originale e fermare il vecchio poller. Le variabili del simulatore non cambiano quel binding.

Per ripristinare il solo servizio principale e rimuovere il ricevitore, con un breve riavvio del servizio principale, lasciare `LOCAL_SIMULATOR_ENABLED=false` nel file `.env` e usare i comandi seguenti.

```sh
docker compose -f docker-compose.yml up -d --no-build --no-deps eachenergy2mqtt
docker compose -f docker-compose.yml -f compose.simulator.yaml rm -s -f cloud-simulator
```

## Prova TCP automatica

```sh
PYTHONPATH=src python3 -B -m tools.cloud_simulator demo
```

Avvia un ricevitore su una porta temporanea di 127.0.0.1. Invia solo a quel ricevitore quattro esempi sintetici con l'orologio simulato ai minuti 0, 5, 5 e 10. Esiti attesi in ordine `accepted`, `accepted`, `duplicate`, `accepted`. La demo controlla le ricevute e termina. Per eseguirla completamente isolata si può usare l'immagine locale.

```sh
docker run --rm --network none -v "$PWD:/project:ro" -w /project \
  -e PYTHONPATH=/project/src eachenergy2mqtt:local python -B -m tools.cloud_simulator demo
```

## Catture storiche

```sh
PYTHONPATH=src python3 -B -m tools.cloud_simulator pcap /percorso/cattura.pcap --history
```

Legge PCAP classico, cerca frame completi del profilo storico entro ciascun record e usa l'ora di cattura come ricezione. Non apre connessioni. Il primo campione corrente valido seleziona un solo dispositivo. I record storici 81 sono contati separatamente. La ricerca per firma non ricompone TCP, non decifra TLS e non distingue le copie sui due lati di un proxy. I conteggi si riferiscono ai frame trovati. L'età è riferita alla fine della cattura. Senza campioni validi termina con codice 1. Non inserire catture o risultati personali nel repository.

## Prova con letture MQTT

Richiede mosquitto_sub e accesso in lettura ai cinque topic retained del broker. Sul server Docker si possono ricavare i parametri dal container già in esecuzione senza copiare il suo file di configurazione.

```sh
base=$(docker exec eachenergy2mqtt sh -c 'printf "%s/%s" "$MQTT_TOPIC_PREFIX" "$LOGGER_SERIAL"')
broker=$(docker exec eachenergy2mqtt printenv MQTT_HOST)
PYTHONPATH=src python3 -B -m tools.cloud_simulator mqtt --host "$broker" --prefix "$base" --once
```

Rimuovere `--once` per campionare fino a Ctrl+C secondo SIMULATOR_INTERVAL_SECONDS (300 secondi di default). La lettura usa la porta predefinita di mosquitto_sub e il suo profilo locale. Non usare wildcard. Solo questa modalità richiede la rete locale. Legge status, pv, ac, grid e load, seleziona i 19 campi comuni e li consegna in memoria allo stesso registro della demo. Non codifica i dati reali in pacchetti SOLARMAN. L'istante del campione è quello della misura meno recente. Un gruppo assente, datato oltre 60 secondi, futuro o malformato impedisce l'aggiornamento. In modalità singola il codice di uscita è zero solo se il campione è accettato.

## Ricevitore TCP locale

```sh
PYTHONPATH=src python3 -B -m tools.cloud_simulator serve
```

Eseguire manualmente solo se il container ricevitore è fermo o scegliere una porta diversa. L'indirizzo predefinito è 127.0.0.1, porta 19050. L'opzione `--port` prevale sulla porta di SIMULATOR_LISTEN_URL. Oltre al formato locale EE1, accetta il profilo di telemetria 4210 del PHS6K-M1, 646 byte completi, con identità sintetica di test. Per ogni frame risponde con una riga JSON marcata `simulation`. Un'intestazione incompatibile chiude la sessione. Il simulatore non implementa handshake o autenticazione applicativa SOLARMAN, ACK proprietari, comandi o aggiornamenti firmware. Non è un endpoint per il logger reale o per l'app del produttore.

## Interpretazione

L'output JSON mostra i conteggi cumulativi, l'ultima lettura, la sua età in secondi e l'intervallo rispetto alla precedente. Lo stato è limitato a 288 letture in RAM per esecuzione. Un duplicato, un conflitto a pari data o un valore precedente non rinnovano la freschezza. Dopo il periodo configurato più 60 secondi senza una misura recente, `stale` è vero al controllo successivo. Le ricevute positive attestano il comportamento locale e non provano la compatibilità con il cloud attuale.
