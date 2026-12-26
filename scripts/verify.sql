SELECT source, COUNT(*) AS n, ROUND(SUM(montant_eur),2) AS montant FROM alertes GROUP BY source;
SELECT COUNT(*) AS clients_scores, SUM(nb_alertes > 0) AS clients_avec_alertes FROM risque_client;
SELECT COUNT(*) AS lignes_cube FROM volume_pays;
SELECT * FROM stream_metrics ORDER BY ts DESC LIMIT 5;
