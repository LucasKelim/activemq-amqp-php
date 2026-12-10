#!/usr/bin/env zsh
# Script auxiliar para iniciar 5 instâncias simultâneas do consumidor AMQP 1.0
# Uso:
#   ./run_consumers.sh          (Modo padrão: queue://dw2.mensagens)
#   ./run_consumers.sh fanout   (Modo Fan-out: topic://dw2.fanout)

MODE="${1:-queue}"

CYAN='\033[36m'
GREEN='\033[32m'
BOLD='\033[1m'
RESET='\033[0m'
LINE='────────────────────────────────────────────────────────────────────'

printf "${CYAN}┌%s┐${RESET}\n" "$LINE"
printf "${CYAN}│${RESET} ${BOLD}CONSUMIDORES AMQP 1.0 — 5 INSTÂNCIAS SIMULTÂNEAS (MODO: %s)${RESET}\n" "${MODE:u}"
printf "${CYAN}│${RESET} Cada instância lê exatamente 1 mensagem (link-credit=1) e encerra\n"
printf "${CYAN}└%s┘${RESET}\n\n" "$LINE"

for i in 1 2 3 4 5; do
  docker compose run --rm -T php src/consumer.php --instance=$i --mode=$MODE &
done

wait
rm -f .stdout.lock

printf "\n${GREEN}%s${RESET}\n" "$LINE"
printf "${GREEN}${BOLD} ✔ Todas as 5 instâncias concluíram a leitura única e encerraram.${RESET}\n"
printf "${GREEN}%s${RESET}\n" "$LINE"
