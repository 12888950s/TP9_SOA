# TP9 - Intégration et Manipulation de Données avec Kafka

## Informations générales

- **Matière :** SoA et Microservices
- **Année universitaire :** 2025/2026
- **Classe :** 4Info
- **Réalisé par :** Souha Guezguez

---

## Description du projet

Ce projet consiste à mettre en place une application de streaming de données avec **Apache Kafka**, **Node.js**, **KafkaJS**, **MongoDB** et **Express.js**.

L'application permet de produire des événements sous forme de messages JSON, de les envoyer vers un topic Kafka, de les consommer avec un consumer Node.js, puis de les enregistrer dans une base de données MongoDB.

Une API REST permet ensuite de récupérer les messages enregistrés.

---

## Objectifs réalisés

- Installation et démarrage de Kafka en mode KRaft.
- Création du topic Kafka `test-topic`.
- Création d'un producer Kafka avec KafkaJS.
- Création d'un consumer Kafka avec KafkaJS.
- Production automatique de messages JSON.
- Consommation des messages depuis Kafka.
- Parsing des messages JSON consommés.
- Enregistrement des messages dans MongoDB.
- Création d'une API REST avec Express.js.
- Récupération des messages via les endpoints REST.
- Test du flux complet avec MongoDB Compass et Postman.

---

## Technologies utilisées

- Apache Kafka 4.2
- Mode KRaft
- Node.js
- KafkaJS
- Express.js
- MongoDB
- Mongoose
- MongoDB Compass
- dotenv
- Postman
- Git / GitHub

---

## Architecture globale

```text
Producer Kafka
      |
      v
Topic Kafka : test-topic
      |
      v
Consumer Kafka
      |
      v
MongoDB : tp9_kafka / kafkamessages
      |
      v
API REST Express
      |
      v
Postman
```

---

## Architecture du projet

```text
tp9_soa/
│
├── models/
│   └── KafkaMessage.js
│
├── producer.js
├── consumer.js
├── server.js
├── db.js
├── package.json
├── package-lock.json
├── README.md
├── .env
└── .gitignore
```

> Le fichier `.env` n'est pas envoyé sur GitHub pour protéger les informations de configuration.

---

## Rôle des fichiers

### `producer.js`

Ce fichier représente le producteur Kafka.

Il génère chaque seconde un événement JSON contenant des données simulées d'un capteur :

- `deviceId`
- `temperature`
- `humidity`
- `createdAt`

Ces messages sont envoyés vers le topic Kafka :

```text
test-topic
```

### `consumer.js`

Ce fichier représente le consommateur Kafka.

Il permet de :

- se connecter au broker Kafka ;
- s'abonner au topic `test-topic` ;
- consommer les messages produits ;
- parser les messages JSON ;
- enregistrer les messages dans MongoDB avec les informations suivantes :
  - topic ;
  - partition ;
  - offset ;
  - key ;
  - payload.

### `db.js`

Ce fichier contient la configuration de connexion à MongoDB avec Mongoose.

### `models/KafkaMessage.js`

Ce fichier contient le modèle Mongoose utilisé pour stocker les messages Kafka dans MongoDB.

Chaque document contient :

- `topic`
- `partition`
- `offset`
- `key`
- `payload`
- `createdAt`
- `updatedAt`

### `server.js`

Ce fichier contient l'API REST Express.

Il expose les endpoints permettant de consulter les messages stockés dans MongoDB.

---

## Configuration Kafka

Kafka est utilisé en mode **KRaft**, sans ZooKeeper.

### Démarrage de Kafka

Dans le dossier Kafka :

```bash
bin/kafka-server-start.sh config/server.properties
```

Sous Windows, le démarrage a été effectué avec **Git Bash**.

### Création du topic

Le topic utilisé dans le projet est :

```text
test-topic
```

Commande de création :

```bash
bin/kafka-topics.sh --create --partitions 3 --replication-factor 1 --topic test-topic --bootstrap-server localhost:9092
```

Commande de vérification :

```bash
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

Résultat attendu :

```text
test-topic
```

---

## Installation du projet

### 1. Cloner le projet

```bash
git clone https://github.com/12888950s/TP9_SOA.git
```

### 2. Accéder au dossier du projet

```bash
cd tp9_SOA
```

### 3. Installer les dépendances

```bash
npm install
```

---

## Configuration du fichier `.env`

Créer un fichier `.env` à la racine du projet :

```env
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=test-topic

MONGO_URI=mongodb://localhost:27017/tp9_kafka

PORT=3000
```

---

## Scripts npm

Le fichier `package.json` contient les scripts suivants :

```json
"scripts": {
  "producer": "node producer.js",
  "consumer": "node consumer.js",
  "server": "node server.js"
}
```

---

## Exécution du projet

Avant de lancer l'application Node.js, Kafka doit être démarré et le topic `test-topic` doit exister.

### 1. Lancer l'API REST

Dans un premier terminal :

```bash
npm run server
```

Résultat attendu :

```text
Connexion MongoDB réussie
API REST démarrée sur http://localhost:3000
```

### 2. Lancer le consumer Kafka

Dans un deuxième terminal :

```bash
npm run consumer
```

Résultat attendu :

```text
Connexion MongoDB réussie
Consumer Kafka connecté
Abonnement au topic : test-topic
```

### 3. Lancer le producer Kafka

Dans un troisième terminal :

```bash
npm run producer
```

Résultat attendu :

```text
Producer Kafka connecté
Message produit : ...
```

Dans le terminal du consumer, les messages consommés et enregistrés doivent apparaître.

---

## Base de données MongoDB

La base MongoDB utilisée est :

```text
tp9_kafka
```

La collection créée automatiquement par Mongoose est :

```text
kafkamessages
```

Exemple de document enregistré :

```json
{
  "topic": "test-topic",
  "partition": 0,
  "offset": "301",
  "key": "sensor-01",
  "payload": {
    "deviceId": "sensor-01",
    "temperature": 29.56,
    "humidity": 41.94,
    "createdAt": "2026-05-10T20:29:18.326Z"
  },
  "createdAt": "2026-05-10T20:29:18.328Z",
  "updatedAt": "2026-05-10T20:29:18.328Z"
}
```

---

## API REST

L'API REST est disponible sur :

```text
http://localhost:3000
```

### Endpoints disponibles

| Méthode | Route | Description |
|---|---|---|
| GET | `/messages` | Récupérer tous les messages Kafka enregistrés |
| GET | `/messages/:id` | Récupérer un message par son identifiant MongoDB |

---

## Tests avec Postman

### Récupérer tous les messages

```text
GET http://localhost:3000/messages
```

### Récupérer un message par ID

```text
GET http://localhost:3000/messages/ID_DU_MESSAGE
```

Exemple :

```text
GET http://localhost:3000/messages/6a00a9e9eb0deb1f26...
```

---

## Fonctionnement complet validé

Le flux complet testé est le suivant :

```text
1. Kafka est lancé en mode KRaft.
2. Le topic test-topic existe.
3. Le producer envoie des messages JSON vers Kafka.
4. Le consumer lit les messages du topic.
5. Le consumer enregistre les messages dans MongoDB.
6. MongoDB Compass affiche les documents enregistrés.
7. L'API REST permet de récupérer les messages.
8. Postman permet de tester GET /messages et GET /messages/:id.
```

---

## Captures de test

### 1. Démarrage de Kafka

![Kafka Start](screenshots/kafka-start.png)

### 2. Vérification du topic Kafka

![Kafka Topic](screenshots/kafka-topic.png)

### 3. Consumer Kafka

![Consumer Kafka](screenshots/consumer.png)

### 4. Messages enregistrés dans MongoDB Compass

![MongoDB Compass](screenshots/mongodb-compass.png)

### 5. Test REST - GET /messages

![GET Messages](screenshots/get-messages.png)

### 6. Test REST - GET /messages/:id

![GET Message By ID](screenshots/get-message-by-id.png)


## Auteur

**Souha Guezguez**
