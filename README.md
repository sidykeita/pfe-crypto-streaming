\# pfe-crypto-streaming



Plateforme Big Data temps réel pour l'analyse de données financières (projet de fin d'études, Master Data Engineer, IEF2I).



Le système lit en continu les transactions de Bitcoin, d'Ethereum et de Solana sur Binance, calcule une moyenne mobile, un écart-type et un z-score sur 60 secondes, déclenche une alerte quand le prix sort de la norme, et affiche le tout dans Grafana.



\## Architecture



Architecture Kappa : toutes les données sont traitées comme un flux continu, sans traitement par lots.



```

Binance (WebSocket) -> producer -> Redpanda -> processor -> InfluxDB -> Grafana

```



| Service | Rôle |

|---|---|

| producer | lit le flux Binance et publie les messages bruts dans Redpanda |

| redpanda | conserve les messages dans deux topics (`crypto.prices.raw` et `crypto.prices.enriched`) |

| processor | programme Faust : valide, calcule les indicateurs, détecte les alertes, écrit dans InfluxDB |

| influxdb | stocke les résultats |

| grafana | affiche le tableau de bord |



\## Lancer le projet



1\. Se placer dans le dossier du projet, puis créer le fichier de configuration à partir du modèle :

&#x20;  ```

&#x20;  Copy-Item .env.example .env

&#x20;  ```

&#x20;  (sous Linux ou macOS : `cp .env.example .env`). Ouvrir `.env` et remplacer chaque valeur : mots de passe au choix, et pour `INFLUXDB\_ADMIN\_TOKEN` une longue chaîne aléatoire. Mettre \*\*la même valeur\*\* pour `INFLUXDB\_READ\_TOKEN`.



2\. Démarrer toute la plateforme :

&#x20;  ```

&#x20;  docker compose up -d --build

&#x20;  ```



3\. Ouvrir Grafana sur http://localhost:3000 (identifiants `GRAFANA\_ADMIN\_USER` et `GRAFANA\_ADMIN\_PASSWORD`). Le tableau de bord est chargé automatiquement.



4\. Pour arrêter la plateforme :

&#x20;  ```

&#x20;  docker compose stop

&#x20;  ```



Note : utiliser le jeton administrateur pour la lecture est une simplification du prototype. En entreprise, Grafana recevrait un jeton en lecture seule, créé par un script d'initialisation.

