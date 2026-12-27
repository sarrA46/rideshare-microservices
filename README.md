# RideShare (partie B)
Lancer : `docker compose up --build`. API : http://localhost:8080 ; RabbitMQ : http://localhost:15672 (guest/guest).

| Route | Service (port interne) |
|---|---|
| /api/v1/rides | ride-service (8081) |
| /api/v1/drivers | matching-service (8082) |
| /api/v1/pricing | pricing-service (8083) |

## Scénarios (bash)
1. Nominal
```
curl -X PUT localhost:8080/api/v1/drivers/1/position -H 'Content-Type: application/json' -d '{"lat":35.0,"lon":9.6}'
curl -X POST localhost:8080/api/v1/rides -H 'Content-Type: application/json' -d '{"passengerId":"p1","lat":35.0,"lon":9.6}'
curl localhost:8080/api/v1/rides/1        # MATCHED
curl -X POST localhost:8080/api/v1/rides/1/start
curl -X POST localhost:8080/api/v1/rides/1/complete
curl localhost:8080/api/v1/pricing
```
2. Panne : `docker compose stop matching-service`, envoyer 5 POST /rides, voir 5 messages dans `matching.ride-requested`, puis `docker compose start matching-service`.
3. Échec : POST /rides avec `"passengerId":"fail"` ; après 3 essais le message est dans `shop.dlq`.
4. Doublon : exécuter deux fois la commande ci-dessous (même eventId), puis vérifier avec `curl localhost:8080/api/v1/drivers` qu’un seul conducteur est réservé (avoir au moins deux conducteurs libres).
```
curl -u guest:guest -X POST localhost:15672/api/exchanges/%2F/shop.events/publish -H 'Content-Type: application/json' -d '{"routing_key":"ride.requested","properties":{"content_type":"application/json"},"payload_encoding":"string","payload":"{\"eventId\":\"dup-1\",\"type\":\"RideRequested\",\"version\":1,\"occurredAt\":\"2026-12-27T10:00:00Z\",\"payload\":{\"rideId\":999,\"passengerId\":\"p9\",\"lat\":35.0,\"lon\":9.6}}"}'
```

## Événements (exchange topic shop.events)
| Événement | Clé | Producteur | Consommateurs |
|---|---|---|---|
| RideRequested | ride.requested | ride | matching, pricing |
| DriverMatched | driver.matched | matching | ride |
| DriverUnavailable | driver.unavailable | matching | ride, pricing |
| RideStarted | ride.started | ride | aucun (prévu : notification) |
| RideCompleted | ride.completed | ride | matching, pricing |

Une queue durable par consommateur ; échecs vers shop.dlx puis shop.dlq.

## Écarts avec la cible du dossier
Positions en PostgreSQL (cible : Redis), pas d’outbox, pas d’authentification, pas de notification-service (option).
