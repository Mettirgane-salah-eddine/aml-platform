#!/bin/bash
# Runs only on the first start (empty volume).
mysql -uroot -p"$MYSQL_ROOT_PASSWORD" <<SQL
CREATE DATABASE IF NOT EXISTS banque;
CREATE DATABASE IF NOT EXISTS aml_serving;

CREATE TABLE banque.transactions (
  id_transaction BIGINT AUTO_INCREMENT PRIMARY KEY,
  date_transaction DATETIME(3) NOT NULL,
  id_compte_source VARCHAR(20) NOT NULL,
  id_compte_dest VARCHAR(20) NOT NULL,
  montant DECIMAL(14,2) NOT NULL,
  devise CHAR(3) NOT NULL,
  pays_source CHAR(2) NOT NULL,
  pays_dest CHAR(2) NOT NULL,
  canal VARCHAR(20) NOT NULL,
  statut VARCHAR(20) NOT NULL
) AUTO_INCREMENT = 100000000;

CREATE TABLE aml_serving.alertes (
  id_transaction BIGINT NOT NULL, source VARCHAR(10) NOT NULL,
  date_transaction DATETIME, compte_hash CHAR(64), montant_eur DOUBLE,
  pays_dest CHAR(2), motif VARCHAR(32), score DOUBLE, created_at DATETIME,
  PRIMARY KEY (id_transaction, source),
  INDEX idx_alertes_source_created (source, created_at),
  INDEX idx_alertes_compte (compte_hash));
CREATE TABLE aml_serving.stream_metrics (
  ts DATETIME NOT NULL, nb_events INT, nb_alerts INT, INDEX (ts));
CREATE TABLE aml_serving.risque_client (
  client_hash CHAR(64), nb_tx BIGINT, nb_alertes BIGINT, montant_suspect DOUBLE, score_max DOUBLE);
CREATE TABLE aml_serving.volume_pays (
  mois VARCHAR(7), pays_dest VARCHAR(5), canal VARCHAR(20), source VARCHAR(10),
  nb_tx BIGINT, volume_eur DOUBLE, built_at DATETIME);

CREATE USER 'debezium'@'%' IDENTIFIED BY '$DEBEZIUM_PASSWORD';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT, LOCK TABLES ON *.* TO 'debezium'@'%';
CREATE USER 'app'@'%' IDENTIFIED BY '$APP_PASSWORD';
GRANT SELECT, INSERT ON banque.* TO 'app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON aml_serving.* TO 'app'@'%';
-- read-only account for analysts, Superset and Grafana
CREATE USER 'analyste'@'%' IDENTIFIED BY '$ANALYST_PASSWORD';
GRANT SELECT ON aml_serving.* TO 'analyste'@'%';
FLUSH PRIVILEGES;
SQL
