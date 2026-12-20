# ikp_mqs_12

MQS: servis za slanje poruka između procesa i servisa, sa ponovnim slanjem i DLQ. Projekat 12 iz IKP-a.

Autori: Bogdan Pećanac (PR149/2023) i Aleksandar Petrović (PR153/2023).

## Sadržaj

- `MQS/` rešenje za Visual Studio (`MQS.sln`) sa sedam projekata:
  - `Structures`, `Net`, `MqsClient`: statičke biblioteke (strukture podataka, mreža i protokol, biblioteka za procese)
  - `Mqs`: servis
  - `TestApp`: pošiljalac i primalac za probu
  - `UnitTests`: jedinični testovi
  - `StressTest`: dva stress testa
- `MQS/scenarios/`: `.bat` skripte koje pokreću servis i TestApp i proveravaju ispis
- `MQS/docs/`: dokumentacija (`Dokumentacija_MQS.pdf` i `.docx`)
- `MQS/docs/rezultati/`: rezultati merenja i UMDH izveštaji

## Prevođenje

Visual Studio 2022 (toolset v143). Otvori `MQS/MQS.sln`, izaberi **x64** i **Debug** i uradi Build Solution. Izvršni fajlovi se prave u `MQS/x64/Debug`. Skripte i stress testovi očekuju da su svi programi u istom folderu, pa prevedi ceo solution.

## Pokretanje servisa

```
Mqs.exe <idServisa 1|2> <T u ms> <port za procese> <port veze> <adresa drugog servisa ili -> <idRedova...>
```

Dva servisa na istom računaru:

```
Mqs.exe 1 5000 6000 7000 - 1 2 3
Mqs.exe 2 5000 6001 7000 127.0.0.1 10 11
```

Servis 1 sluša na portu veze, servis 2 se povezuje na njega. Enter ili Ctrl+C gasi servis. Broj blokova u buffer pool-u se menja promenljivom okruženja `MQS_POOL_BLOCKS` (podrazumevano 16384).

## TestApp

Primalac čeka poruke iz reda 1, a pošiljalac šalje 100 poruka od 128 bajtova sa potvrdom:

```
TestApp.exe receiver 6000 1
TestApp.exe sender 6000 1 100 128 1
```

Ostale komande: `dead <port> <queueId>` ispisuje neisporučene poruke, a `resend <port> <queueId> <messageId>` ih šalje ponovo.

## Testovi

Jedinični testovi, iz foldera sa izvršnim fajlovima:

```
UnitTests.exe
```

Na kraju ispiše `Provera: <broj>, neuspelo: 0`, a izlazni kod je 0 kad sve prođe.

Scenariji (servis ne sme da radi dok se pokreću):

```
MQS\scenarios\sve.bat
```

Pokreće svih 13 scenarija redom i na kraju ispiše `Ukupno neuspelih provera: 0`. Svaki scenario može i sam, na primer `MQS\scenarios\dlq.bat`. Skripte uzimaju programe iz `MQS\x64\Debug`; ako su programi u drugom folderu, postavi `MQS_BIN` na taj folder, na primer `set MQS_BIN=C:\putanja\do\foldera`.

Stress testovi, iz foldera sa izvršnim fajlovima:

```
StressTest.exe stress1 brzo
StressTest.exe stress1 poruke=10000 csv=stress1.csv
StressTest.exe stress2 csv=stress2.csv
```

`stress1` meri propusnost sa potvrdama i bez njih za 1, 4 i 16 redova, a `brzo` je kratka provera. Njegove opcije su `poruke`, `velicine`, `potvrde`, `redovi`, `pokretanja`, `t`, `rok`, `port`, `bin` i `csv`.

`stress2` šalje 10.000 poruka koje niko ne preuzima i proverava da sve završe u DLQ-u, za lokalne i udaljene redove. Njegove opcije su `poruke`, `velicina`, `t`, `ponovo`, `varijanta`, `dodatak`, `port`, `bin` i `csv`.

Bez `csv=` rezultati se ispisuju samo na ekran.