# Raport de evaluare - Sistem Publish/Subscribe Content-Based

## 1. Configuratia experimentului

Implementarea evaluata foloseste o arhitectura publish/subscribe content-based cu noduri executate ca procese separate.

**Infrastructura:**

- 3 brokeri conectati in topologie liniara: `broker_1 -- broker_2 -- broker_3`
- 3 subscriberi: `sub_1` cu 3334 subscriptii, `sub_2` cu 3333, `sub_3` cu 3333
- 2 publisheri: `pub_1` si `pub_2`
- durata feed-ului: `180 secunde`
- interval de publicare: `0.2 secunde`
- rutare subscriptii: hash-based cu `SHA256`
- mod de executie: `node_execution_mode = "multiprocess"`

**Protocol de comunicatie:**

- mesajele de publicatie dintre publisheri si brokeri sunt serializate cu Protocol Buffers
- subscriptiile, notificarile si mesajele de inregistrare folosesc JSON peste TCP

**Scenarii evaluate:**

- `EQ_25`: aproximativ 25% dintre conditiile pe campul `company` folosesc operatorul `=`
- `EQ_100`: 100% dintre conditiile pe campul `company` folosesc operatorul `=`

**Date de intrare:**

- 50000 publicatii generate, cu campurile `company`, `value`, `drop`, `variation`, `date`
- 10000 subscriptii pentru fiecare scenariu
- 7 companii posibile: `Google`, `Apple`, `Microsoft`, `Amazon`, `Meta`, `Tesla`, `Netflix`

## 2. Rezultate

### Tabel comparativ

| Metrica                      |          EQ_25 |        EQ_100 |
| ---------------------------- | -------------: | ------------: |
| Subscriptii inregistrate     |         10,000 |        10,000 |
| Publicatii emise             |          1,758 |         1,762 |
| Publicatii distincte livrate |          1,758 |         1,762 |
| Rata livrare publicatii      |           100% |          100% |
| Notificari livrate           |      3,686,262 |     1,726,087 |
| Latenta medie                |       74.58 ms |      45.73 ms |
| Notificari per publicatie    |       2,096.85 |        979.62 |
| Throughput                   | 20,459 notif/s | 9,575 notif/s |
| Durata feed                  |     180.18 sec |    180.27 sec |
| Mod executie                 |   multiprocess |  multiprocess |

### Distributia subscriptiilor pe brokeri

| Broker   | EQ_25 | EQ_100 |
| -------- | ----: | -----: |
| broker_1 | 3,420 |  3,420 |
| broker_2 | 3,305 |  3,305 |
| broker_3 | 3,275 |  3,275 |

Distributia este identica in cele doua scenarii, ceea ce confirma ca rutarea hash-based depinde de identificatorii subscriberului si ai subscriptiei, nu de continutul expresiilor de matching.

## 3. Analiza rezultatelor

### a) Corectitudine functionala

In ambele scenarii, toate publicatiile emise au fost livrate in retea, iar numarul de publicatii distincte livrate este egal cu numarul total de publicatii emise:

- `EQ_25`: 1,758 din 1,758
- `EQ_100`: 1,762 din 1,762

Acest rezultat confirma functionarea corecta a:

- mecanismului de forwarding intre brokeri
- deduplicarii publicatiilor
- livrarii notificarilor catre subscriberii potriviti

### b) Volumul de matching

Scenariul `EQ_25` genereaza semnificativ mai multe potriviri decat `EQ_100`:

- `EQ_25`: 3,686,262 notificari
- `EQ_100`: 1,726,087 notificari

Raportat la numarul de publicatii, sistemul produce:

- aproximativ `2,096.85` notificari per publicatie in `EQ_25`
- aproximativ `979.62` notificari per publicatie in `EQ_100`

Explicatia este selectivitatea mai ridicata a operatorului `=` pe campul `company`. Cum exista doar 7 valori posibile, o conditie de egalitate reduce mult mai puternic spatiul de potrivire decat operatorii de inegalitate.

### c) Latenta de livrare

Latenta medie este mai mica in `EQ_100`:

- `EQ_25`: `74.58 ms`
- `EQ_100`: `45.73 ms`

Aceasta diferenta este consistenta cu volumul mai mic de notificari generat in `EQ_100`. Cu mai putine match-uri per publicatie, brokerii executa mai putine trimiteri TCP si mai putine operatii de procesare pe fluxul de livrare.

### d) Throughput

Throughput-ul absolut este mai mare in `EQ_25`, deoarece sistemul produce si livreaza mai multe notificari:

- `EQ_25`: `20,459 notificari/secunda`
- `EQ_100`: `9,575 notificari/secunda`

Acest lucru nu inseamna ca `EQ_25` este mai eficient, ci doar ca volumul de livrare este mai mare. Din perspectiva selectivitatii, `EQ_100` filtreaza mai strict si reduce traficul total din sistem.

### e) Echilibrarea incarcarii intre brokeri

Numarul de subscriptii stocate local pe brokeri este aproape uniform:

- `broker_1`: 3420
- `broker_2`: 3305
- `broker_3`: 3275

Abaterea este mica si acceptabila pentru un mecanism de hash distribution, ceea ce arata ca incarcarea este impartita rezonabil intre nodurile de rutare.

## 4. Concluzii

1. Sistemul functioneaza corect in ambele scenarii evaluate, cu rata de livrare de 100% pentru publicatiile emise.

2. Rutarea hash-based distribuie echilibrat subscriptiile intre brokeri si mentine o repartizare stabila a incarcarii.

3. Scenariul `EQ_100` este mai selectiv si reduce substantial numarul total de notificari generate.

4. Reducerea volumului de matching in `EQ_100` duce la o latenta medie mai mica si la un trafic total mai redus in sistem.

5. Scenariul `EQ_25` produce un volum mult mai mare de notificari, ceea ce confirma ca operatorii de inegalitate pe campul `company` cresc considerabil rata de potrivire.

6. Implementarea actuala sustine fara probleme 10,000 de subscriptii si milioane de notificari pe durata unui feed de 3 minute.

## 5. Impactul serializarii Protocol Buffers

Publicatiile sunt transmise de la publisheri catre brokeri folosind Protocol Buffers, ceea ce reduce dimensiunea mesajelor fata de JSON si mentine un format binar strict.

### Comparatie JSON vs Protobuf pentru publicatii

| Metrica          | JSON       | Protobuf   | Diferenta           |
| ---------------- | ---------- | ---------- | ------------------- |
| Dimensiune mesaj | 237 bytes  | 150 bytes  | -37% mai compact    |
| Viteza encode    | 469K msg/s | 304K msg/s | JSON 1.5x mai rapid |
| Viteza decode    | 660K msg/s | 418K msg/s | JSON 1.6x mai rapid |

### Interpretare

- Protobuf reduce cantitatea de date transmisa pe retea pentru publicatii.
- In Python, JSON ramane foarte rapid la serializare si deserializare.
- La rata actuala de publicare, diferenta de cost CPU nu domina performanta end-to-end.
- Avantajele principale ale Protobuf sunt compactarea si schema strict tipizata a mesajelor.
