# Letture locali del PHS6K-M1

Il profilo di polling usa soltanto interrogazioni native con funzione 0x01 sulla porta TCP 8899. Il riferimento è il documento Each Energy Communication protocols 2.7.6.2. Le pagine indicate sono quelle del file PDF, inclusa la cronologia iniziale.

## Frequenze di acquisizione

Il polling nativo usa un solo profilo di 16 gruppi. La produzione lo avvia sempre, con `POLL_INTERVAL=30`. In laboratorio si abilita con `NATIVE_POLLING_ENABLED=true` e l'intervallo base è `NATIVE_POLL_INTERVAL=30`. Il vecchio parametro `NATIVE_EXTENDED` viene ignorato. Le scadenze partono dall'inizio del ciclo.

| Intervallo | Gruppi MQTT e selettori | Pagine PDF |
|---|---|---|
| 30 s | status 02, pv 34, ac 06, grid 09, load 08, import 0A, ac_power 07, backup B3 | 14–19, 23–25, 37–38, 54–57, 136–137, 145–150 |
| 30 s con tensione valida, 120 s senza | battery B0, battery_energy B1 | 109–114 |
| 120 s | production 03, hardware D1 | 18–19, 172–174 |
| 300 s | equipment 05, cells B6 | 51–53, 115–117 |
| 3600 s | battery_info B2, inverter 01 | 11–13, 133–135 |

Una singola risposta può contenere sia potenza istantanea sia contatori. Separare i singoli campi di quella risposta non fa risparmiare richieste. I contatori di consumo e prelievo arrivano quindi ogni 30 secondi. Il gruppo hardware contiene anche l'avviso secondario. Il gruppo equipment comprende modalità operativa e tensione bus.

La prima lettura interroga tutti i gruppi. Senza tensione batteria valida il profilo prevede 1.106 richieste per ora. Con batteria attiva ne prevede 1.286. Interrogare tutti i gruppi ogni 30 secondi ne richiederebbe 1.920. Le stime escludono tentativi ripetuti e letture sostituite da dati cloud. Dopo il ritorno della tensione possono trascorrere fino a due minuti prima della rilevazione, oltre a eventuali ritardi di comunicazione.

## Interpretazione

- I dati su eachenergy2mqtt/<seriale>/<gruppo>/state sono conservati dal broker. Controllare last_success e source per distinguere una misura nuova da una conservata.
- La disponibilità del logger indica un contatto recente. La freschezza dei singoli gruppi si verifica su ciascun topic diagnostics. Un gruppo lento può avere un'età superiore ai 60 secondi anche in condizioni normali.
- Il riepilogo `NATIVE POLL SUMMARY` mostra cicli, errori, timeout e riconnessioni. Con `LOG_LEVEL=DEBUG` si vedono anche valori, scadenze, gruppi saltati e ritentativi.
- Il codice 3 del campo stato batteria corrisponde a idle. Il SOC 255 non è una percentuale valida. In assenza di misure BMS i campi non disponibili sono null. Le temperature estreme delle celle restano in formato grezzo perché l'ordine tra applicazione dell'offset e conversione in gradi va verificato.
- I codici di avviso di status, backup e hardware sono distinti. Il documento identifica i campi ma non specifica il significato dei bit dell'avviso accumulo. Il gruppo B3 riguarda il backup monofase, B5 è trifase e resta escluso.
- Il dispositivo provato riporta zero per i flag di interrogazione generatore e stringhe e nessun gruppo batteria aggiuntivo. Le relative richieste opzionali restano escluse.
