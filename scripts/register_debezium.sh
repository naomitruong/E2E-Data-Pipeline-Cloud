#!/bin/bash
#register_debezium.sh
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @debezium/connectors/mysql-source.json | python3 -m json.tool
