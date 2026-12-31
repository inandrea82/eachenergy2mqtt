# Servizio autonomo per il domoserver

La candidata `1.0.0-rc2` usa il logger locale e il broker MQTT. Home Assistant può essere spento senza interrompere le letture. Il laboratorio sullo .50 rimane disponibile con `docker-compose.yml` e il target Docker `laboratory`. Il tag `v0.4.0-rc6` conserva la versione precedente alla separazione.

## Funzionamento

- Il processo `production.py` avvia il polling dei [16 gruppi](../POLLING.md). Il client gestisce una sola richiesta alla volta sulla connessione TCP persistente al logger. Dopo tre timeout consecutivi di invio o risposta chiude la connessione. Alla richiesta successiva la riapre. La connessione viene rinnovata anche dopo 255 sequenze.
- MQTT e il mittente opzionale del simulatore leggono la stessa memoria. Un errore di rete del broker o del simulatore non ferma il polling. Il broker conserva l'ultimo stato valido pubblicato. Dopo un riavvio del processo le età locali tornano disponibili alla prima lettura valida di ciascun gruppo. Vedi [topic e disponibilità](MQTT.md).
- Il bridge su `127.0.0.1:8899` accetta letture Modbus RTU **incapsulate in SOLARMAN** con funzioni 03 e 04. Un client Modbus TCP standard richiede un adattatore. Il bridge controlla seriale, tipo, limiti e CRC, ricostruisce la richiesta e usa la stessa connessione del polling. Ammette fino a otto client locali e una sola operazione del bridge alla volta. Se occupato, chiude la connessione del secondo richiedente. Le letture manuali non aggiornano lo stato MQTT.
- `MODBUS_ENABLED=false` spegne il listener. Un indirizzo esterno al loopback o `MODBUS_WRITE_ENABLED=true` impedisce l'avvio del bridge e del servizio. Eventuali comandi futuri richiederanno uno sviluppo dedicato. Il supporto effettivo delle letture Modbus da parte del logger va verificato sul dispositivo.
- L'immagine esclude proxy cloud, osservazione passiva, gestione degli ACK e ricevitore del simulatore. La connessione autonoma del logger al fornitore resta invariata. Questo servizio non filtra gli aggiornamenti remoti.

## Preparazione e test sullo .50

Da una copia dei sorgenti, con Docker e OpenSSL disponibili e l'immagine di laboratorio già costruita come indicato nel [README](../README.md), eseguire i controlli isolati.

```sh
sh tools/test_simulator_tls.sh
docker build --target production -t eachenergy2mqtt:1.0.0-rc2 .
docker run --rm --network none --read-only --cap-drop ALL \
  -v "$PWD/tests:/tests:ro" -e PYTHONPATH=/app:/tests \
  eachenergy2mqtt:1.0.0-rc2 python -B -m unittest -v test_production test_native_bridge
docker compose --env-file .env.production.example -f compose.production.yaml config --quiet
```

Per l'installazione creare un file privato `.env.production` a partire da `.env.production.example`, con permessi 600. Sostituire IP e seriale di esempio e inserire le credenziali MQTT. Tenere invariati seriale reale e prefissi MQTT per conservare gli identificatori di Home Assistant. Verificare con `docker compose --env-file .env.production -f compose.production.yaml config --quiet`. Evitare di stampare la configurazione risolta con i segreti.

| Impostazione | Predefinito | Uso |
| --- | --- | --- |
| `LOGGER_IP`, `LOGGER_SERIAL` | obbligatori | Destinazione del polling e seriale decimale del logger |
| `NATIVE_PORT` | 8899 | Porta remota del logger |
| `POLL_INTERVAL` | 30 s | Intervallo base per le misure rapide |
| `POLL_EQUIPMENT_INTERVAL` | 1800 s | Configurazione inverter all'avvio e ogni 30 minuti |
| `POLL_DAILY_INTERVAL` | 86400 s | Identificazione inverter e batteria e dettagli celle all'avvio e ogni 24 ore |
| `NATIVE_CONNECT_TIMEOUT`, `NATIVE_REQUEST_TIMEOUT` | 3 s ciascuno | Limiti per connessione e singole fasi della richiesta |
| `NATIVE_REQUEST_RETRIES` | 2 | Tentativi aggiuntivi per il polling. Il bridge non ripete le richieste |
| `NATIVE_RETRY_DELAY`, `NATIVE_RECONNECT_DELAY` | 2 s, 5 s | Attesa prima di ritentare o riconnettersi |
| `MQTT_HOST`, `MQTT_PORT` | 127.0.0.1, 1883 | Broker sullo stesso host |
| `MQTT_STALE_AFTER` | 60 s | Soglia per lo stato del logger. Tenerla superiore all'intervallo base |
| `MODBUS_HOST`, `MODBUS_PORT` | 127.0.0.1, 8899 | Listener locale, separato dalla porta remota |
| `LOG_LEVEL`, `LOG_SUMMARY_INTERVAL` | INFO, 300 s | Riepilogo sintetico. DEBUG comprende i valori letti |
| `LOCAL_SIMULATOR_ENABLED` | false | Invio facoltativo di cinque gruppi nativi freschi |
| `SIMULATOR_INTERVAL_SECONDS` | 300 | Intervallo minimo fra invii, da 1 a 86400 secondi |

## Migrazione e manutenzione

Il Compose di produzione usa la rete host per raggiungere il broker locale e il logger. Il container usa UID 10001, filesystem in sola lettura e nessuna capability aggiuntiva. Non richiede una copia dei sorgenti. I log Docker ruotano su tre file da 2 MiB.

1. Prima della migrazione verificare dal .10 la raggiungibilità del logger e del broker, la disponibilità della porta locale del bridge e l'architettura dell'immagine. Salvare la versione e la configurazione precedenti per il ripristino.
2. Per Alpine diskless esportare l'immagine con `docker image save -o /tmp/eachenergy2mqtt-1.0.0-rc2.tar eachenergy2mqtt:1.0.0-rc2`. Sul .10 il percorso persistente dello stack è `/media/data/docker/home-stack`. Il servizio OpenRC carica gli archivi da `docker-images/` e avvia il Compose principale. Integrare il servizio nel Compose avviato al boot e associare le variabili al relativo ambiente. Verificare eventuali collisioni dei nomi con gli altri servizi dello stack. Un file Compose separato richiede un riferimento esplicito all'avvio.
3. Al passaggio concordato fermare il vecchio servizio prima di avviare il nuovo. Due istanze sullo stesso logger potrebbero contendersi la connessione e pubblicare sugli stessi topic. Verificare i log con `docker logs --tail 50 eachenergy2mqtt`, la disponibilità del servizio, lo stato del logger, i tempi di lettura e le entità in Home Assistant. Controllare anche la persistenza al successivo riavvio del .10.
4. Per cambiare l'ambiente ricreare solo il servizio con Compose usando gli stessi file e variabili dell'avvio. Un semplice restart mantiene l'ambiente precedente. Per il ripristino fermare l'istanza del .10, annullarne l'avvio automatico e riattivare sullo .50 il laboratorio con sorgenti, immagine e configurazione salvati. Il laboratorio monta `./src` direttamente, quindi conservare anche la revisione dei sorgenti.

## Simulatore facoltativo sullo .50

Il profilo base lascia l'invio spento. Per un test TLS impostare `SIMULATOR_URL=tls://192.168.1.50:19443` e l'intervallo nel file privato. Aggiungere `-f compose.production-simulator-tls.yaml` dopo il Compose di produzione. Questo file abilita esplicitamente il mittente e monta soltanto `.simulator-tls/ca.crt`. Il certificato del ricevitore deve comprendere l'IP usato. La chiave privata resta sullo .50. Per il test in chiaro sulla LAN privata usare il solo Compose base con `LOCAL_SIMULATOR_ENABLED=true` e URL `tcp://IP:porta`.

Il ricevitore va avviato separatamente sullo .50 limitando `SIMULATOR_ALLOWED_CLIENT` al .10, senza riavviare il vecchio poller. Il formato di test è descritto in [CLOUD_SIMULATOR.md](CLOUD_SIMULATOR.md). Il mittente ignora i campioni incompleti, vecchi o già inviati.
