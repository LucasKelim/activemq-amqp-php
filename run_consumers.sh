#!/usr/bin/env zsh
# Script auxiliar para iniciar 5 instâncias simultâneas do consumidor AMQP 1.0
# Uso:
#   ./run_consumers.sh          (Modo padrão: queue://dw2.mensagens)
#   ./run_consumers.sh fanout   (Modo Fan-out: topic://dw2.fanout)

MODE="${1:-queue}"

echo "======================================================================"
echo " Iniciando 5 instâncias simultâneas do Consumidor AMQP 1.0 (Modo: ${MODE:u})"
echo " Cada instância lerá exatamente 1 mensagem e encerrará."
echo "======================================================================"

for i in 1 2 3 4 5; do
  docker compose run --rm -T php src/consumer.php --instance=$i --mode=$MODE &
done

wait
echo "======================================================================"
echo " Todas as 5 instâncias finalizaram sua leitura!"
echo "======================================================================"
