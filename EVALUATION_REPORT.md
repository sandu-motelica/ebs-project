# Raport de evaluare - Sistem Publish/Subscribe Content-Based

## 1. Configuratia experimentului

**Infrastructura:**
- 3 brokeri conectati in topologie liniara: broker_1 -- broker_2 -- broker_3
- 3 subscriberi (sub_1: 3334 subscriptii, sub_2: 3333, sub_3: 3333 = 10000 total)
- 2 publisheri (pub_1: 1000 publicatii, pub_2: 1000 publicatii)
- Interval publicare: 0.2s, durata feed: 180 secunde (3 minute)
- Rutare subscriptii: hash-based (SHA256) distribuit pe toti brokerii
- Protocol: JSON-over-TCP asincron (asyncio)

**Scenarii de matching:**
- **EQ_25**: Campul `company` foloseste operatorul `=` in ~25% din subscriptii; restul de 75% folosesc operatori de inegalitate (`<`, `>`, `<=`, `>=`)
- **EQ_100**: Campul `company` foloseste operatorul `=` in 100% din subscriptii

**Setul de date:**
- 50000 publicatii generate (campuri: company, value, drop, variation, date)
- 10000 subscriptii per scenariu, cu frecvente de aparitie pe campuri: company 90%, value 50%, variation 40%, drop 30%, date 20%
- 7 companii posibile: Google, Apple, Microsoft, Amazon, Meta, Tesla, Netflix

## 2. Rezultate

### Tabel comparativ

| Metrica                              | EQ_25 (25% egalitate) | EQ_100 (100% egalitate) |
|--------------------------------------|----------------------:|------------------------:|
| Subscriptii inregistrate             |                10,000 |                  10,000 |
| Publicatii emise                     |                 1,763 |                   1,778 |
| Publicatii distincte livrate         |                 1,763 |                   1,778 |
| Rata livrare publicatii              |                  100% |                    100% |
| **Notificari livrate (3 min)**       |          **3,696,749**|           **1,741,799** |
| **Latenta medie (ms)**               |             **41.37** |              **27.99**  |
| Notificari per publicatie            |               2,096.9 |                   979.6 |
| Throughput (notificari/sec)          |              ~20,537  |                ~9,677   |
| Durata feed (sec)                    |               180.04  |                 180.03  |

### Distributia subscriptiilor pe brokeri

| Broker   | EQ_25  | EQ_100 |
|----------|-------:|-------:|
| broker_1 |  3,420 |  3,420 |
| broker_2 |  3,305 |  3,305 |
| broker_3 |  3,275 |  3,275 |

Distributia pe brokeri este identica in ambele scenarii, ceea ce confirma ca algoritmul de rutare hash-based (SHA256 pe subscriber_id + subscription_id) este deterministic si independent de continutul subscriptiilor.

## 3. Analiza rezultatelor

### a) Publicatii livrate cu succes

In ambele scenarii, **100% din publicatiile emise au fost livrate** cu succes prin reteaua de brokeri. Fiecare publicatie a trecut prin toti cei 3 brokeri (topology liniara cu forwarding), confirmand corectitudinea mecanismului de rutare si deduplicare.

- EQ_25: 1,763 publicatii → 3,696,749 notificari
- EQ_100: 1,778 publicatii → 1,741,799 notificari

### b) Latenta medie de livrare

Latenta medie in scenariul EQ_100 (27.99 ms) este cu **32% mai mica** decat in EQ_25 (41.37 ms). Explicatia: cu mai putine match-uri per publicatie, fiecare broker are mai putine notificari de trimis, reducand overhead-ul de I/O si concurenta pe conexiunile TCP.

### c) Rata de potrivire (matching rate)

Aceasta este cea mai semnificativa diferenta intre cele doua scenarii:

- **EQ_25**: ~2,097 notificari per publicatie
- **EQ_100**: ~980 notificari per publicatie
- **Raport: EQ_25 genereaza de 2.14x mai multe match-uri decat EQ_100**

**Explicatie:** Campul `company` are doar 7 valori posibile. Cand se foloseste operatorul `=`, o subscriptie va potrivi doar publicatiile care au exact acea companie (probabilitate ~1/7 = 14.3%). In schimb, operatorii de inegalitate (`<=`, `>=`, `<`, `>`) pe string-uri (comparatie lexicografica) vor potrivi in medie mai multe valori, crescand semnificativ numarul de match-uri.

De exemplu, o subscriptie `(company, >=, "Meta")` va potrivi publicatiile cu company in {Meta, Microsoft, Netflix, Tesla} = 4 din 7 valori (57%), fata de `(company, =, "Meta")` care potriveste doar 1 din 7 (14.3%).

## 4. Concluzii

1. **Sistemul functioneaza corect**: Toate publicatiile sunt livrate prin intreaga retea de brokeri, cu 100% rata de livrare in ambele scenarii.

2. **Rutarea hash-based asigura distributie echilibrata**: Subscriptiile sunt distribuite uniform pe brokeri (~33% per broker), independent de continut.

3. **Operatorii de egalitate reduc semnificativ volumul de notificari**: EQ_100 genereaza de ~2x mai putine notificari decat EQ_25, ceea ce se traduce in:
   - Latenta mai mica (28 ms vs 41 ms)
   - Throughput mai mic ca numar absolut (9,677 vs 20,537 notificari/sec), dar mai eficient per publicatie

4. **Trade-off selectivitate vs. volum**: Subscriptiile cu operatori de egalitate sunt mai selective (filtreaza mai precis), ceea ce reduce traficul in retea si imbunatateste performanta. Subscriptiile cu operatori de inegalitate sunt mai permisive, generand mai mult trafic dar oferind o acoperire mai larga a datelor.

5. **Scalabilitate**: Sistemul a procesat cu succes 10,000 de subscriptii si a livrat pana la ~3.7 milioane de notificari in 3 minute, demonstrand capacitatea de a gestiona volume semnificative de date in timp real.

## 5. Impactul serializarii Protocol Buffers

Publicatiile sunt transmise de la publisheri catre brokeri folosind serializare binara Protocol Buffers, in timp ce restul mesajelor (subscriptii, notificari, inregistrari) raman in format JSON.

### Comparatie JSON vs Protobuf (per mesaj publicatie)

| Metrica              | JSON       | Protobuf   | Diferenta            |
|----------------------|------------|------------|----------------------|
| Dimensiune mesaj     | 237 bytes  | 150 bytes  | **-37% mai compact** |
| Viteza encode        | 469K msg/s | 304K msg/s | JSON 1.5x mai rapid  |
| Viteza decode        | 660K msg/s | 418K msg/s | JSON 1.6x mai rapid  |

### Interpretare

- **Avantajul principal este pe retea**: mesajele Protobuf sunt cu ~37% mai mici, reducand consumul de bandwidth. Pe o retea distribuita reala (nu localhost), aceasta reducere devine semnificativa la volume mari de publicatii.
- **In Python, JSON este mai rapid la serializare/deserializare** deoarece modulul `json` este implementat in C si foarte optimizat, in timp ce libraria `protobuf` in Python are overhead suplimentar. In limbaje precum C++, Java sau Go, Protobuf ar fi semnificativ mai rapid decat JSON.
- **La volumul curent** (~10 mesaje/secunda per publisher), diferenta de performanta CPU nu este observabila in latenta end-to-end, ambele formate fiind mult mai rapide decat rata de publicare.
- **Protobuf ofera tipizare stricta** prin schema `.proto`, ceea ce previne erori de serializare si asigura compatibilitate intre versiuni diferite ale publisherilor si brokerilor.
